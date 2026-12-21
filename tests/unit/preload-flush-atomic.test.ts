/**
 * PreloadBackend.flush() must be all-or-nothing when the remote supports
 * applyChanges.
 *
 * With deletions, renames or truncations pending, flush() used to issue
 * several separate remote operations. A tab closed between them left the
 * remote holding a mixture of two filesystem states — for Postgres, new WAL
 * next to old data files — and the database could not start again.
 *
 * Ethos §9 (adversarial), §10 (graceful degradation).
 */
import { describe, it, expect } from "vitest";
import { MemoryBackend } from "../../src/memory-backend.js";
import { PreloadBackend } from "../../src/preload-backend.js";
import { PAGE_SIZE } from "../../src/types.js";
import type { StorageBackend } from "../../src/storage-backend.js";
import type { FileMeta } from "../../src/types.js";

const MUTATING = new Set([
  "writePage",
  "writePages",
  "deleteFile",
  "deleteFiles",
  "deletePagesFrom",
  "renameFile",
  "writeMeta",
  "writeMetas",
  "deleteMeta",
  "deleteMetas",
  "syncAll",
  "deleteAll",
  "applyChanges",
]);

/**
 * A remote that counts mutating operations and "loses power" before the
 * Nth one: that call and every later call fail and change nothing. `gate`,
 * when set, holds applyChanges open so a test can act while it is in flight.
 */
function crashingRemote(inner: MemoryBackend, crashBefore = Infinity) {
  const state = {
    mutations: [] as string[],
    crashed: false,
    gate: null as Promise<void> | null,
  };
  const remote = new Proxy(inner, {
    get(target, prop: string) {
      const value = (target as any)[prop];
      if (typeof value !== "function") return value;
      if (!MUTATING.has(prop)) return value.bind(target);
      return async (...args: unknown[]) => {
        if (state.crashed || state.mutations.length + 1 >= crashBefore) {
          state.crashed = true;
          throw new Error("remote crashed");
        }
        state.mutations.push(prop);
        // Capture arguments now, as a real backend does when it issues
        // its requests, then optionally hold the operation open.
        const result = value.apply(target, args);
        if (state.gate) await state.gate;
        return result;
      };
    },
  }) as unknown as StorageBackend;
  return { remote, state };
}

function page(fill: number): Uint8Array {
  return new Uint8Array(PAGE_SIZE).fill(fill);
}

function meta(size: number): FileMeta {
  return { size, mode: 0o100644, ctime: 1, mtime: 1 };
}

/** Everything a fresh PreloadBackend would see on this remote. */
async function image(remote: MemoryBackend): Promise<Record<string, unknown>> {
  const out: Record<string, unknown> = {};
  for (const path of (await remote.listFiles()).sort()) {
    const m = await remote.readMeta(path);
    const max = await remote.maxPageIndex(path);
    const pages: Array<number | null> = [];
    for (let i = 0; i <= max; i++) {
      const p = await remote.readPage(path, i);
      pages.push(p ? p[0] : null);
    }
    out[path] = { size: m?.size, pages };
  }
  return out;
}

/** Seed a remote with three files, as left by an earlier complete flush. */
async function seed(): Promise<MemoryBackend> {
  const remote = new MemoryBackend();
  await remote.syncAll(
    [
      { path: "/wal", pageIndex: 0, data: page(1) },
      { path: "/wal", pageIndex: 1, data: page(2) },
      { path: "/data", pageIndex: 0, data: page(3) },
      { path: "/data", pageIndex: 1, data: page(4) },
      { path: "/data", pageIndex: 2, data: page(5) },
      { path: "/tmp", pageIndex: 0, data: page(6) },
    ],
    [
      { path: "/wal", meta: meta(2 * PAGE_SIZE) },
      { path: "/data", meta: meta(3 * PAGE_SIZE) },
      { path: "/tmp", meta: meta(PAGE_SIZE) },
    ],
  );
  return remote;
}

/** A burst of changes that needs deletes, a rename, a truncation and writes. */
function mutate(backend: PreloadBackend): void {
  // Truncate /data and extend it again past the truncation point.
  backend.deletePagesFrom("/data", 1);
  backend.writePage("/data", 1, page(40));
  backend.writeMeta("/data", meta(2 * PAGE_SIZE));
  // Recycle the WAL file: rename over an existing path.
  backend.writePage("/wal.new", 0, page(10));
  backend.writeMeta("/wal.new", meta(PAGE_SIZE));
  backend.renameFile("/wal.new", "/wal");
  backend.deleteMeta("/wal.new");
  backend.writeMeta("/wal", meta(PAGE_SIZE));
  // Drop a temporary file and create another.
  backend.deleteFile("/tmp");
  backend.deleteMeta("/tmp");
  backend.writePage("/fresh", 0, page(70));
  backend.writeMeta("/fresh", meta(PAGE_SIZE));
}

const AFTER = {
  "/data": { size: 2 * PAGE_SIZE, pages: [3, 40] },
  "/fresh": { size: PAGE_SIZE, pages: [70] },
  "/wal": { size: PAGE_SIZE, pages: [10] },
};

describe("PreloadBackend flush atomicity", () => {
  it("applies deletes, truncations and writes in one remote operation @fast", async () => {
    const inner = await seed();
    const { remote, state } = crashingRemote(inner);
    const backend = new PreloadBackend(remote);
    await backend.init();

    mutate(backend);
    await backend.flush();

    expect(state.mutations).toEqual(["applyChanges"]);
    expect(await image(inner)).toEqual(AFTER);
  });

  it("an interrupted flush leaves the remote exactly as it was @fast", async () => {
    const inner = await seed();
    const before = await image(inner);
    const { remote } = crashingRemote(inner, 1);
    const backend = new PreloadBackend(remote);
    await backend.init();

    mutate(backend);
    await expect(backend.flush()).rejects.toThrow("remote crashed");

    expect(await image(inner)).toEqual(before);
  });

  it("a failed flush can be retried and then matches memory", async () => {
    const inner = await seed();
    let fail = true;
    const flaky = new Proxy(inner, {
      get(target, prop: string) {
        const value = (target as any)[prop];
        if (prop !== "applyChanges") {
          return typeof value === "function" ? value.bind(target) : value;
        }
        return async (...args: unknown[]) => {
          if (fail) throw new Error("quota exceeded");
          return value.apply(target, args);
        };
      },
    }) as unknown as StorageBackend;
    const backend = new PreloadBackend(flaky);
    await backend.init();

    mutate(backend);
    await expect(backend.flush()).rejects.toThrow("quota exceeded");
    // More work arrives before the retry.
    backend.writePage("/fresh", 1, page(71));
    backend.writeMeta("/fresh", meta(2 * PAGE_SIZE));
    backend.deleteFile("/data");
    backend.deleteMeta("/data");

    fail = false;
    await backend.flush();

    expect(await image(inner)).toEqual({
      "/fresh": { size: 2 * PAGE_SIZE, pages: [70, 71] },
      "/wal": { size: PAGE_SIZE, pages: [10] },
    });
    // Nothing is left pending.
    await backend.flush();
    expect(backend.dirtyPageCount + backend.dirtyMetaCount).toBe(0);
  });

  it("changes made while a flush is in flight are not lost", async () => {
    const inner = await seed();
    const { remote, state } = crashingRemote(inner);
    const backend = new PreloadBackend(remote);
    await backend.init();

    // Flush 1 recreates /tmp (delete + new pages) and is held open.
    backend.deleteFile("/tmp");
    backend.writePage("/tmp", 0, page(60));
    backend.writePage("/tmp", 1, page(61));
    backend.writeMeta("/tmp", meta(2 * PAGE_SIZE));
    let release!: () => void;
    state.gate = new Promise<void>((r) => (release = r));
    const first = backend.flush();
    await Promise.resolve();

    // While it is in flight: /tmp is deleted again, /data is truncated, and
    // /wal is rewritten.
    backend.deleteFile("/tmp");
    backend.deleteMeta("/tmp");
    backend.deletePagesFrom("/data", 1);
    backend.writeMeta("/data", meta(PAGE_SIZE));
    backend.writePage("/wal", 0, page(11));

    release();
    await first;
    state.gate = null;
    await backend.flush();

    expect(await image(inner)).toEqual({
      "/data": { size: PAGE_SIZE, pages: [3] },
      "/wal": { size: 2 * PAGE_SIZE, pages: [11, 2] },
    });
    // The deleted file's pages are really gone, not just its metadata.
    expect(await inner.maxPageIndex("/tmp")).toBe(-1);
  });

  it("without applyChanges the fallback still reaches the same final state", async () => {
    const inner = await seed();
    const noAtomic = new Proxy(inner, {
      get(target, prop: string) {
        if (prop === "applyChanges") return undefined;
        const value = (target as any)[prop];
        return typeof value === "function" ? value.bind(target) : value;
      },
    }) as unknown as StorageBackend;
    const backend = new PreloadBackend(noAtomic);
    await backend.init();

    mutate(backend);
    await backend.flush();

    expect(await image(inner)).toEqual(AFTER);
  });
});
