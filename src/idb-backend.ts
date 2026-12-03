import type { StorageBackend, StorageChangeSet } from "./storage-backend.js";
import type { FileMeta } from "./types.js";

/** Object store names used by IdbBackend. */
const PAGES_STORE = "pages";
const META_STORE = "file_meta";

/** Default database name. */
const DEFAULT_DB_NAME = "tomefs";

/** Default database version. */
const DEFAULT_DB_VERSION = 1;

/** Options for creating an IdbBackend. */
export interface IdbBackendOptions {
  /** Database name. Default: "tomefs". */
  dbName?: string;
  /** Database version. Default: 1. */
  dbVersion?: number;
  /** Pre-opened IDBDatabase instance (overrides dbName/dbVersion). */
  db?: IDBDatabase;
  /**
   * Transaction durability hint for readwrite transactions.
   *
   * - `'default'` — browser decides (typically relaxed)
   * - `'relaxed'` — may acknowledge before data hits persistent storage
   * - `'strict'` — waits until data is confirmed on persistent storage
   *
   * For database filesystems, `'strict'` ensures that data persisted via
   * syncAll is truly crash-safe. The tradeoff is higher write latency.
   * Default: undefined (browser default behavior).
   */
  durability?: IDBTransactionDurability;
}

/**
 * IndexedDB storage backend.
 *
 * Stores file pages and metadata in two object stores:
 * - `pages`: keyed by compound key [path, pageIndex] → Uint8Array (8 KB)
 * - `file_meta`: keyed by path → FileMeta
 *
 * Compound keys enable efficient range queries (all pages for a file).
 * Batch writes use a single IDB transaction for atomicity.
 */
export class IdbBackend implements StorageBackend {
  private db: IDBDatabase | null;
  private readonly dbName: string;
  private readonly dbVersion: number;
  private readonly durability: IDBTransactionDurability | undefined;
  private initPromise: Promise<IDBDatabase> | null = null;

  constructor(options?: IdbBackendOptions) {
    this.db = options?.db ?? null;
    this.dbName = options?.dbName ?? DEFAULT_DB_NAME;
    this.dbVersion = options?.dbVersion ?? DEFAULT_DB_VERSION;
    this.durability = options?.durability;
  }

  /**
   * Open (or create) the IndexedDB database.
   * Idempotent — returns the same db if already open.
   */
  private async getDb(): Promise<IDBDatabase> {
    if (this.db) return this.db;
    if (this.initPromise) return this.initPromise;

    this.initPromise = new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(this.dbName, this.dbVersion);

      request.onupgradeneeded = () => {
        const db = request.result;
        if (!db.objectStoreNames.contains(PAGES_STORE)) {
          db.createObjectStore(PAGES_STORE);
        }
        if (!db.objectStoreNames.contains(META_STORE)) {
          db.createObjectStore(META_STORE);
        }
      };

      request.onsuccess = () => {
        this.db = request.result;
        resolve(this.db);
      };

      request.onerror = () => {
        this.initPromise = null;
        reject(request.error);
      };

      request.onblocked = () => {
        this.initPromise = null;
        reject(new Error(
          `IndexedDB open blocked: database "${this.dbName}" is held by another connection`,
        ));
      };
    });

    return this.initPromise;
  }

  /** Build the compound key for a page: [path, pageIndex]. */
  private pageKey(path: string, pageIndex: number): [string, number] {
    return [path, pageIndex];
  }

  /** Create a readwrite transaction with the configured durability hint. */
  private rwTransaction(
    db: IDBDatabase,
    storeNames: string | string[],
  ): IDBTransaction {
    return this.durability
      ? db.transaction(storeNames, "readwrite", { durability: this.durability })
      : db.transaction(storeNames, "readwrite");
  }

  async readPage(
    path: string,
    pageIndex: number,
  ): Promise<Uint8Array | null> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const request = store.get(this.pageKey(path, pageIndex));

      request.onsuccess = () => {
        const result = request.result;
        if (result == null) {
          resolve(null);
        } else {
          resolve(new Uint8Array(result));
        }
      };

      request.onerror = () => reject(request.error);
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async readPages(
    path: string,
    pageIndices: number[],
  ): Promise<Array<Uint8Array | null>> {
    if (pageIndices.length === 0) return [];
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const results: Array<Uint8Array | null> = new Array(pageIndices.length);
      let completed = 0;

      for (let i = 0; i < pageIndices.length; i++) {
        const request = store.get(this.pageKey(path, pageIndices[i]));
        request.onsuccess = () => {
          results[i] =
            request.result == null ? null : new Uint8Array(request.result);
          completed++;
          if (completed === pageIndices.length) resolve(results);
        };
        request.onerror = () => reject(request.error);
      }

      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async readPageBatch(
    entries: Array<{ path: string; pageIndex: number }>,
  ): Promise<Array<Uint8Array | null>> {
    if (entries.length === 0) return [];
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const results: Array<Uint8Array | null> = new Array(entries.length);
      let completed = 0;

      for (let i = 0; i < entries.length; i++) {
        const request = store.get(this.pageKey(entries[i].path, entries[i].pageIndex));
        request.onsuccess = () => {
          results[i] =
            request.result == null ? null : new Uint8Array(request.result);
          completed++;
          if (completed === entries.length) resolve(results);
        };
        request.onerror = () => reject(request.error);
      }

      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async writePage(
    path: string,
    pageIndex: number,
    data: Uint8Array,
  ): Promise<void> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);
      store.put(new Uint8Array(data), this.pageKey(path, pageIndex));

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async writePages(
    pages: Array<{ path: string; pageIndex: number; data: Uint8Array }>,
  ): Promise<void> {
    if (pages.length === 0) return;

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);

      for (const { path, pageIndex, data } of pages) {
        store.put(new Uint8Array(data), this.pageKey(path, pageIndex));
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deleteFile(path: string): Promise<void> {
    const db = await this.getDb();

    // Use IDB key range to target only this file's pages.
    // Compound keys are [path, pageIndex] where pageIndex is a number.
    // In IDB key ordering, strings sort after numbers, so [path, ""]
    // sorts after [path, <any number>], bounding just this file's pages.
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);
      const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
      store.delete(range);

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deleteFiles(paths: string[]): Promise<void> {
    if (paths.length === 0) return;
    if (paths.length === 1) {
      await this.deleteFile(paths[0]);
      return;
    }

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);

      for (const path of paths) {
        const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
        store.delete(range);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deletePagesFrom(
    path: string,
    fromPageIndex: number,
  ): Promise<void> {
    const db = await this.getDb();

    // Use IDB key range to target pages at and beyond fromPageIndex.
    // Lower bound [path, fromPageIndex] captures the first page to delete;
    // upper bound [path, ""] captures all higher-numbered pages for this path.
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);
      const range = IDBKeyRange.bound(
        [path, fromPageIndex],
        [path, ""],
        false,
        true,
      );
      store.delete(range);

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async countPages(path: string): Promise<number> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
      const request = store.count(range);

      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async countPagesBatch(paths: string[]): Promise<number[]> {
    if (paths.length === 0) return [];
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const results = new Array<number>(paths.length);
      let completed = 0;

      for (let i = 0; i < paths.length; i++) {
        const range = IDBKeyRange.bound([paths[i], 0], [paths[i], ""], false, true);
        const request = store.count(range);
        request.onsuccess = () => {
          results[i] = request.result;
          completed++;
          if (completed === paths.length) resolve(results);
        };
        request.onerror = () => reject(request.error);
      }

      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async maxPageIndex(path: string): Promise<number> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      // Open a reverse cursor over this file's key range to find the highest index.
      const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
      const request = store.openCursor(range, "prev");

      request.onsuccess = () => {
        const cursor = request.result;
        if (!cursor) {
          resolve(-1);
        } else {
          const [, pageIndex] = cursor.key as [string, number];
          resolve(pageIndex);
        }
      };

      request.onerror = () => reject(request.error);
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async maxPageIndexBatch(paths: string[]): Promise<number[]> {
    if (paths.length === 0) return [];
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(PAGES_STORE, "readonly");
      const store = tx.objectStore(PAGES_STORE);
      const results = new Array<number>(paths.length).fill(-1);
      let completed = 0;

      for (let i = 0; i < paths.length; i++) {
        const range = IDBKeyRange.bound([paths[i], 0], [paths[i], ""], false, true);
        const request = store.openCursor(range, "prev");
        request.onsuccess = () => {
          const cursor = request.result;
          if (cursor) {
            const [, pageIndex] = cursor.key as [string, number];
            results[i] = pageIndex;
          }
          completed++;
          if (completed === paths.length) resolve(results);
        };
        request.onerror = () => reject(request.error);
      }

      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async renameFile(oldPath: string, newPath: string): Promise<void> {
    if (oldPath === newPath) return;
    const db = await this.getDb();

    // Single transaction: delete destination pages, then cursor-copy old → new.
    // Clearing the destination first prevents orphan pages when the destination
    // has more pages than the source (mirrors OpfsBackend behavior).
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);

      // Delete any pre-existing pages at the destination path.
      const destRange = IDBKeyRange.bound(
        [newPath, 0],
        [newPath, ""],
        false,
        true,
      );
      store.delete(destRange);

      // Cursor over old pages: copy to new key, delete old.
      const range = IDBKeyRange.bound([oldPath, 0], [oldPath, ""], false, true);
      const request = store.openCursor(range);

      request.onsuccess = () => {
        const cursor = request.result;
        if (!cursor) return; // iteration complete, tx will auto-commit
        const [, pageIndex] = cursor.key as [string, number];
        store.put(cursor.value, this.pageKey(newPath, pageIndex));
        cursor.delete();
        cursor.continue();
      };

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async readMeta(path: string): Promise<FileMeta | null> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(META_STORE, "readonly");
      const store = tx.objectStore(META_STORE);
      const request = store.get(path);

      request.onsuccess = () => {
        resolve(request.result ?? null);
      };

      request.onerror = () => reject(request.error);
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async readMetas(paths: string[]): Promise<Array<FileMeta | null>> {
    if (paths.length === 0) return [];
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(META_STORE, "readonly");
      const store = tx.objectStore(META_STORE);
      const results: Array<FileMeta | null> = new Array(paths.length);
      let completed = 0;

      for (let i = 0; i < paths.length; i++) {
        const request = store.get(paths[i]);
        request.onsuccess = () => {
          results[i] = request.result ?? null;
          completed++;
          if (completed === paths.length) resolve(results);
        };
        request.onerror = () => reject(request.error);
      }

      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async writeMeta(path: string, meta: FileMeta): Promise<void> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, META_STORE);
      const store = tx.objectStore(META_STORE);
      store.put({ ...meta }, path);

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async writeMetas(
    entries: Array<{ path: string; meta: FileMeta }>,
  ): Promise<void> {
    if (entries.length === 0) return;

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, META_STORE);
      const store = tx.objectStore(META_STORE);

      for (const { path, meta } of entries) {
        store.put({ ...meta }, path);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deleteMeta(path: string): Promise<void> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, META_STORE);
      const store = tx.objectStore(META_STORE);
      store.delete(path);

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deleteMetas(paths: string[]): Promise<void> {
    if (paths.length === 0) return;

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, META_STORE);
      const store = tx.objectStore(META_STORE);

      for (const path of paths) {
        store.delete(path);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async listFiles(): Promise<string[]> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(META_STORE, "readonly");
      const store = tx.objectStore(META_STORE);
      const request = store.getAllKeys();

      request.onsuccess = () => {
        resolve(request.result as string[]);
      };

      request.onerror = () => reject(request.error);
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async syncAll(
    pages: Array<{ path: string; pageIndex: number; data: Uint8Array }>,
    metas: Array<{ path: string; meta: FileMeta }>,
  ): Promise<void> {
    if (pages.length === 0 && metas.length === 0) return;

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      // Single transaction spanning both stores — pages and metadata
      // are committed atomically. A crash can never leave pages updated
      // without their corresponding metadata (or vice versa).
      const tx = this.rwTransaction(db, [PAGES_STORE, META_STORE]);
      const pageStore = tx.objectStore(PAGES_STORE);
      const metaStore = tx.objectStore(META_STORE);

      for (const { path, pageIndex, data } of pages) {
        pageStore.put(new Uint8Array(data), this.pageKey(path, pageIndex));
      }

      for (const { path, meta } of metas) {
        metaStore.put({ ...meta }, path);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async deleteAll(paths: string[]): Promise<void> {
    if (paths.length === 0) return;

    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      const tx = this.rwTransaction(db, [PAGES_STORE, META_STORE]);
      const pageStore = tx.objectStore(PAGES_STORE);
      const metaStore = tx.objectStore(META_STORE);

      for (const path of paths) {
        const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
        pageStore.delete(range);
        metaStore.delete(path);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  async applyChanges(changes: StorageChangeSet): Promise<void> {
    const db = await this.getDb();
    return new Promise((resolve, reject) => {
      // One transaction over both stores. Requests run in the order they
      // are issued, so deletions take effect before the writes below.
      const tx = this.rwTransaction(db, [PAGES_STORE, META_STORE]);
      const pageStore = tx.objectStore(PAGES_STORE);
      const metaStore = tx.objectStore(META_STORE);

      for (const path of changes.deleteFiles) {
        pageStore.delete(IDBKeyRange.bound([path, 0], [path, ""], false, true));
      }
      for (const { path, fromPageIndex } of changes.truncations) {
        pageStore.delete(
          IDBKeyRange.bound([path, fromPageIndex], [path, ""], false, true),
        );
      }
      for (const path of changes.deleteMetas) {
        metaStore.delete(path);
      }
      for (const { path, pageIndex, data } of changes.pages) {
        pageStore.put(new Uint8Array(data), this.pageKey(path, pageIndex));
      }
      for (const { path, meta } of changes.metas) {
        metaStore.put({ ...meta }, path);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });
  }

  /**
   * Remove pages whose path has no corresponding metadata entry.
   *
   * Scans the pages store for all unique paths, checks each against the
   * meta store, and deletes all page entries for orphaned paths. Returns
   * the number of orphaned paths cleaned up.
   *
   * Orphaned pages can accumulate when a crash occurs between a page
   * eviction (which writes pages via writePages) and the next syncfs
   * (which writes metadata via syncAll). The pages exist in the pages
   * store but have no metadata entry — invisible to listFiles() and
   * unreachable via the normal restore path.
   */
  async cleanupOrphanedPages(): Promise<number> {
    const db = await this.getDb();

    // Phase 1: collect all unique paths from the pages store and all
    // paths from the meta store in a single readonly transaction.
    const { pagePaths, metaPaths } = await new Promise<{
      pagePaths: Set<string>;
      metaPaths: Set<string>;
    }>((resolve, reject) => {
      const tx = db.transaction([PAGES_STORE, META_STORE], "readonly");
      const pageStore = tx.objectStore(PAGES_STORE);
      const metaStore = tx.objectStore(META_STORE);

      const pagePaths = new Set<string>();
      const metaPaths = new Set<string>();

      const cursorReq = pageStore.openKeyCursor();
      cursorReq.onsuccess = () => {
        const cursor = cursorReq.result;
        if (cursor) {
          const [path] = cursor.key as [string, number];
          pagePaths.add(path);
          // Skip to the next path group: [path, ""] sorts after all
          // [path, <number>] keys (strings > numbers in IDB ordering),
          // so this advances past all pages for the current path in one
          // step. O(unique_paths) instead of O(total_pages).
          cursor.continue([path, ""]);
        }
      };
      cursorReq.onerror = () => reject(cursorReq.error);

      const metaReq = metaStore.getAllKeys();
      metaReq.onsuccess = () => {
        for (const key of metaReq.result) {
          metaPaths.add(key as string);
        }
      };
      metaReq.onerror = () => reject(metaReq.error);

      tx.oncomplete = () => resolve({ pagePaths, metaPaths });
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });

    // Phase 2: identify orphaned paths (pages exist, no metadata).
    const orphanPaths: string[] = [];
    for (const path of pagePaths) {
      if (!metaPaths.has(path)) {
        orphanPaths.push(path);
      }
    }

    if (orphanPaths.length === 0) return 0;

    // Phase 3: delete all pages for orphaned paths in a single transaction.
    await new Promise<void>((resolve, reject) => {
      const tx = this.rwTransaction(db, PAGES_STORE);
      const store = tx.objectStore(PAGES_STORE);

      for (const path of orphanPaths) {
        const range = IDBKeyRange.bound([path, 0], [path, ""], false, true);
        store.delete(range);
      }

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
      tx.onabort = () => reject(tx.error || new Error("IDB transaction aborted"));
    });

    return orphanPaths.length;
  }

  /** Close the database connection. */
  close(): void {
    if (this.db) {
      this.db.close();
      this.db = null;
      this.initPromise = null;
    }
  }

  /**
   * Delete the entire database. Useful for cleanup in tests.
   * The backend must not be used after calling this.
   */
  async destroy(): Promise<void> {
    this.close();
    return new Promise((resolve, reject) => {
      const request = indexedDB.deleteDatabase(this.dbName);
      request.onsuccess = () => resolve();
      request.onerror = () => reject(request.error);
    });
  }
}
