/**
 * PGlite + tomefs crash consistency at arbitrary backend writes.
 *
 * dirty-shutdown.test.ts abandons an instance *between* statements. Real
 * crashes (tab kill, OOM, power loss) also land in the middle of a
 * statement — in particular mid-CHECKPOINT and mid-VACUUM, when Postgres
 * is rewriting many pages and tomefs is evicting dirty pages to the
 * backend. This suite captures the backend image at the Nth backend write
 * during such statements and requires that Postgres recovers from every
 * one of them.
 *
 * The instances run with crashSafeStartParams() (fsync on). With PGlite's
 * default `-F`, the very first backend write of a CHECKPOINT under cache
 * pressure is an unrecoverable crash point: the image holds data/control
 * pages whose WAL never reached the backend, and startup aborts.
 *
 * Ethos §8 (real PGlite access patterns), §9 (target the seams).
 */

import { describe, it, expect } from "vitest";
import { PGlite, MemoryFS } from "@electric-sql/pglite";
import { createTomeFSPGlite, crashSafeStartParams } from "../../src/pglite-fs.js";
import { SyncMemoryBackend } from "../../src/sync-memory-backend.js";
import { CACHE_CONFIGS } from "./harness.js";

/** Deep copy of everything a crash would leave in the backend. */
function durableImage(b: SyncMemoryBackend): SyncMemoryBackend {
  const copy = new SyncMemoryBackend();
  for (const path of b.listFiles()) copy.writeMeta(path, { ...b.readMeta(path)! });
  const pages = (b as unknown as { pages: Map<string, Uint8Array> }).pages;
  for (const [key, data] of pages) {
    const sep = key.lastIndexOf("\0");
    copy.writePage(key.slice(0, sep), Number(key.slice(sep + 1)), data.slice());
  }
  return copy;
}

/** Backend that captures its durable image at the Nth write after arming. */
class TrapBackend extends SyncMemoryBackend {
  private countdown = -1;
  captured: SyncMemoryBackend | null = null;

  arm(n: number): void {
    this.captured = null;
    this.countdown = n;
  }
  disarm(): SyncMemoryBackend | null {
    this.countdown = -1;
    return this.captured;
  }
  private tick(): void {
    if (this.countdown > 0 && --this.countdown === 0) {
      this.captured = durableImage(this);
    }
  }
  writePage(path: string, pageIndex: number, data: Uint8Array): void {
    super.writePage(path, pageIndex, data);
    this.tick();
  }
  writePages(pages: Array<{ path: string; pageIndex: number; data: Uint8Array }>): void {
    super.writePages(pages);
    this.tick();
  }
  syncAll(
    pages: Array<{ path: string; pageIndex: number; data: Uint8Array }>,
    metas: Array<{ path: string; meta: any }>,
  ): void {
    super.syncAll(pages, metas);
    this.tick();
  }
}

async function open(backend: SyncMemoryBackend, maxPages: number): Promise<any> {
  const fs = createTomeFSPGlite({ MemoryFS, backend, maxPages });
  const pg = new PGlite({
    fs,
    startParams: crashSafeStartParams((PGlite as any).defaultStartParams),
  } as any);
  await pg.waitReady;
  return pg;
}

/**
 * Structural checks that hold at any crash point: heap and both indexes
 * agree, no duplicate keys, no rows from a transaction that never
 * committed, and the database accepts writes and a VACUUM afterwards.
 */
async function verify(pg: any): Promise<void> {
  const rows = async (sql: string) => (await pg.query(sql)).rows;

  await pg.exec("SET enable_indexscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off");
  const [heap] = await rows(
    "SELECT count(*)::int c, coalesce(sum(id::bigint),0)::text ids, coalesce(sum(hashtext(k)::bigint),0)::text ks FROM t",
  );
  await pg.exec("RESET ALL; SET enable_seqscan=off; SET enable_indexonlyscan=off");
  const [pk] = await rows(
    "SELECT count(*)::int c, coalesce(sum(id::bigint),0)::text ids FROM (SELECT id FROM t WHERE id >= -2000000000 ORDER BY id) x",
  );
  const [kx] = await rows(
    "SELECT count(*)::int c, coalesce(sum(hashtext(k)::bigint),0)::text ks FROM (SELECT k FROM t WHERE k >= '' ORDER BY k) x",
  );
  await pg.exec("RESET ALL");

  expect({ c: pk.c, ids: pk.ids }).toEqual({ c: heap.c, ids: heap.ids });
  expect({ c: kx.c, ks: kx.ks }).toEqual({ c: heap.c, ks: heap.ks });
  expect(await rows("SELECT id FROM t GROUP BY id HAVING count(*) > 1 LIMIT 1")).toEqual([]);
  expect((await rows("SELECT count(*)::int c FROM t WHERE batch = -1"))[0].c).toBe(0);

  await pg.query(
    "INSERT INTO t VALUES (-5, 0, 'probe', 0, '') ON CONFLICT (id) DO UPDATE SET v = t.v + 1",
  );
  await pg.exec("VACUUM t");
}

const STATEMENTS: Array<{ name: string; run: (pg: any, i: number) => Promise<void> }> = [
  { name: "CHECKPOINT", run: async (pg) => { await pg.exec("CHECKPOINT"); } },
  { name: "VACUUM", run: async (pg) => { await pg.exec("VACUUM t"); } },
  {
    name: "bulk UPDATE",
    run: async (pg, i) => {
      await pg.query(`UPDATE t SET k = md5(k), v = v + 1 WHERE id % 3 = ${i % 3}`);
    },
  },
  { name: "REINDEX", run: async (pg) => { await pg.exec("REINDEX TABLE t"); } },
];

describe("crash at the Nth backend write of a statement (fsync on)", () => {
  for (const size of ["tiny", "medium"] as const) {
    const maxPages = CACHE_CONFIGS[size];

    for (const stmt of STATEMENTS) {
      it(`${stmt.name} — cache=${size} (${maxPages} pages)${stmt.name === "CHECKPOINT" && size === "tiny" ? " @fast" : ""}`, async () => {
        const backend = new TrapBackend();
        const pg = await open(backend, maxPages);
        try {
          await pg.exec(`
            CREATE TABLE t (id int primary key, batch int not null, k text not null, v int not null, pad text);
            CREATE INDEX t_k ON t(k);
          `);
          await pg.query(
            `INSERT INTO t SELECT g, 1, md5((g*7919)::text), g, repeat(md5(g::text), 6) FROM generate_series(0, 1499) g`,
          );

          let captured = 0;
          for (let n = 1; n <= 6; n++) {
            // Dirty some heap + index pages, and leave rows from a rolled
            // back transaction behind so recovery has something to hide.
            await pg.query(`UPDATE t SET v = v + 1, k = md5(k) WHERE id % 25 = $1`, [n]);
            await pg
              .transaction(async (tx: any) => {
                await tx.query(
                  `INSERT INTO t SELECT 1000000 + g, -1, 'x', g, '' FROM generate_series(0, 199) g`,
                );
                throw new Error("rollback");
              })
              .catch(() => {});

            backend.arm(n);
            await stmt.run(pg, n);
            const image = backend.disarm();
            if (!image) continue; // statement made fewer than n backend writes
            captured++;

            const recovered = await open(image, maxPages);
            try {
              await verify(recovered);
            } finally {
              await recovered.close();
            }
          }
          expect(captured).toBeGreaterThan(0);
        } finally {
          await pg.close();
        }
      }, 180_000);
    }
  }
});
