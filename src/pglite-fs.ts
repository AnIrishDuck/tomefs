/**
 * PGlite filesystem adapter for tomefs.
 *
 * Extends PGlite's MemoryFS to mount tomefs as an Emscripten FS inside
 * PGlite's WASM module. This lets PGlite store its Postgres data files
 * on tomefs's bounded, page-cached filesystem instead of the default
 * in-memory MEMFS or IDBFS.
 *
 * Usage:
 *   import { PGlite } from '@electric-sql/pglite';
 *   import { TomeFSPGlite } from 'tomefs/pglite';
 *
 *   const fs = new TomeFSPGlite({ maxPages: 4096 });
 *   const pg = new PGlite({ fs });
 */

import { createTomeFS } from "./tomefs.js";
import type { TomeFS } from "./tomefs.js";
import { SyncMemoryBackend } from "./sync-memory-backend.js";
import type { SyncStorageBackend } from "./sync-storage-backend.js";
import type { SyncPageCache } from "./sync-page-cache.js";

/** PGlite's data directory inside the WASM filesystem. */
const PGLITE_DATA = "/pglite/data";

/**
 * Derive crash-safe Postgres start parameters for PGlite on tomefs.
 *
 * PGlite starts Postgres with `-F` (fsync off). That is harmless on
 * snapshot filesystems (MEMFS/IDBFS), whose persistent image only changes
 * at an explicit sync. tomefs is different: under cache pressure it writes
 * evicted dirty pages to the backend *between* syncs, and large syncs may
 * be split into several backend transactions. With fsync off Postgres
 * never forces WAL (or pg_control's checkpoint record) to the backend
 * before the data that depends on it, so a crash in that window can leave
 * a data directory that fails recovery ("could not locate a valid
 * checkpoint record") or is silently inconsistent.
 *
 * Turning fsync on restores Postgres's write-ahead ordering: tomefs
 * implements fsync as an atomic per-file flush (pages + metadata), so WAL
 * is in the backend before any page it describes can be evicted there.
 * `wal_sync_method=fsync` is required because Emscripten implements
 * fdatasync (the default method) as a no-op that never reaches the
 * filesystem.
 *
 * Usage:
 *   const pg = new PGlite({
 *     fs,
 *     startParams: crashSafeStartParams(PGlite.defaultStartParams),
 *   });
 *
 * @param defaultStartParams PGlite's defaults (`PGlite.defaultStartParams`).
 */
export function crashSafeStartParams(defaultStartParams: readonly string[]): string[] {
  return [
    ...defaultStartParams.filter((p) => p !== "-F"),
    "-c",
    "fsync=on",
    "-c",
    "wal_sync_method=fsync",
  ];
}

/** Return type of createTomeFSPGlite — a PGlite Filesystem with tomefs internals exposed. */
export interface TomeFSPGliteAdapter {
  init(pg: any, emscriptenOptions: any): Promise<{ emscriptenOpts: any }>;
  syncToFs(relaxedDurability?: boolean): Promise<void>;
  closeFs(): Promise<void>;
  readonly storageBackend: SyncStorageBackend;
  readonly tomefsInstance: TomeFS | null;
  readonly pageCache: SyncPageCache | undefined;
}

/** Options for creating a TomeFSPGlite adapter. */
export interface TomeFSPGliteOptions {
  /** Storage backend. Defaults to SyncMemoryBackend (in-memory). */
  backend?: SyncStorageBackend;
  /** Maximum pages in the LRU cache. Default: 4096 (32 MB). */
  maxPages?: number;
  /**
   * PGlite's MemoryFS class. Must be provided since PGlite is a peer
   * dependency and we avoid importing it directly.
   *
   * Usage: `import { MemoryFS } from '@electric-sql/pglite'`
   */
  MemoryFS: new () => any;
}

/**
 * Create a TomeFSPGlite adapter instance.
 *
 * Returns a PGlite Filesystem that extends MemoryFS with a preRun hook
 * to mount tomefs at /pglite/data. Inherits dumpTar and other methods
 * from MemoryFS.
 *
 * Usage:
 *   import { PGlite, MemoryFS } from '@electric-sql/pglite';
 *   import { createTomeFSPGlite } from 'tomefs/pglite';
 *
 *   const fs = createTomeFSPGlite({ MemoryFS, maxPages: 4096 });
 *   const pg = new PGlite({ fs });
 */
export function createTomeFSPGlite(options: TomeFSPGliteOptions): any {
  const backend: SyncStorageBackend = options.backend ?? new SyncMemoryBackend();
  const maxPages = options.maxPages ?? 4096;
  const { MemoryFS } = options;

  // Extend MemoryFS to inherit dumpTar, closeFs, etc.
  const adapter = new MemoryFS();
  let moduleFS: any = null;
  let tomefs: any = null;

  // Store original init
  const originalInit = adapter.init.bind(adapter);

  // Override init to add tomefs mount
  adapter.init = async (pg: any, emscriptenOptions: any) => {
    // Call parent init to store pg reference (needed for dumpTar)
    const result = await originalInit(pg, emscriptenOptions);

    // Add preRun hook that mounts tomefs. The hook is idempotent —
    // Emscripten may run preRun hooks multiple times during module
    // initialization (e.g., when PGlite restarts the WASM module).
    // Only the first invocation creates and mounts tomefs.
    return {
      emscriptenOpts: {
        ...result.emscriptenOpts,
        preRun: [
          ...(result.emscriptenOpts.preRun || []),
          (mod: any) => {
            if (tomefs) return; // Already mounted
            moduleFS = mod.FS;
            tomefs = createTomeFS(mod.FS, { backend, maxPages });
            mod.FS.mkdirTree(PGLITE_DATA);
            mod.FS.mount(tomefs, {}, PGLITE_DATA);
          },
        ],
      },
    };
  };

  // Sync tomefs dirty state to the backend, then flush to persistent storage
  // if the backend supports it. PreloadBackend has a two-phase persistence
  // model: syncfs writes to its in-memory store, then flush() propagates to
  // the underlying async backend (IDB/OPFS). Without this auto-flush, data
  // written through PreloadBackend would never reach persistent storage.
  // SyncMemoryBackend and SabClient don't have flush(), so the check is a
  // no-op for those backends.
  const syncAndFlush = async () => {
    await new Promise<void>((resolve, reject) => {
      moduleFS.syncfs(false, (err: Error | null) => {
        if (err) reject(err);
        else resolve();
      });
    });
    if (backend.flush) {
      await backend.flush();
    }
  };

  // Override syncToFs to flush tomefs + propagate to persistent storage
  adapter.syncToFs = async (_relaxedDurability?: boolean) => {
    if (!moduleFS) return;
    await syncAndFlush();
  };

  // Override closeFs to persist all state before shutdown.
  // During pg.close(), Postgres modifies files (WAL, temp cleanup), so we
  // must re-persist both pages AND metadata — not just flush pages.
  const originalCloseFs = adapter.closeFs.bind(adapter);
  adapter.closeFs = async () => {
    let syncError: Error | null = null;
    if (moduleFS) {
      try {
        await syncAndFlush();
      } catch (e) {
        syncError = e as Error;
      }
    }
    try {
      await originalCloseFs();
    } catch (closeError) {
      if (syncError) throw syncError;
      throw closeError;
    }
    if (syncError) throw syncError;
  };

  // Expose internals for testing
  Object.defineProperty(adapter, "storageBackend", {
    get: () => backend,
  });
  Object.defineProperty(adapter, "tomefsInstance", {
    get: () => tomefs,
  });
  Object.defineProperty(adapter, "pageCache", {
    get: () => tomefs?.pageCache,
  });

  return adapter;
}
