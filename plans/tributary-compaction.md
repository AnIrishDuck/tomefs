# Plan: Stream Compaction via Snapshots (tributary)

> This plan targets the `AnIrishDuck/tributary` repository. It lives here
> because the planning session had read-only access to tributary; move it to
> `tributary/plans/compaction.md` when work starts. File paths below are
> relative to the tributary repo root. Nothing here has been prototyped —
> it is based on reading the code at tributary `8ec20e2`.

A new device currently has to download, decrypt and replay every blob in a
stream before it is usable. This plan adds **snapshots**: a compacted copy of
a stream's synced state at sequence N that a fresh device loads in bulk,
followed by an ordinary sync of the tail after N.

**Goal: faster bootstrap.** Reclaiming server storage is out of scope. The
data stream is never truncated, rewritten or renumbered, so the log stays the
source of truth and every snapshot failure falls back to full replay.

---

## Status of decisions

| Decision | Status |
|---|---|
| Goal is bootstrap speed; no log truncation | Confirmed |
| Snapshots live in streams, not a server table | Confirmed |
| Manifest is a separate stream, read by its last entry only, via a new primitive | Confirmed |
| Snapshot is built in a fresh database: last snapshot + intermediate commands | Confirmed |
| One fresh snapshot stream per snapshot, key held in the manifest | Proposed |
| Snapshot entries are ordinary SQL log entries | Proposed |
| Restore into a staging schema, then swap atomically | Proposed |
| Compaction is triggered from the CLI first | Proposed |
| tributary ships an equivalence test helper for apps | Proposed |

---

## Constraints found in the current code

- **Sequence numbers must stay stable.** The `migrations` table stores
  `blob_index` (`tributary-client/src/migrations.ts`) and
  `plans/sql-cache.md` uses the blob index as a validity oracle.
- **`totalCount` is used as the head sequence.** The server returns
  `count(*)` (`supabase/functions/shared/database.ts:281`) and the client
  compares it to sequence numbers (`tributaryStream.ts:327`, `:741`). This is
  why nothing may be deleted from the data stream under this plan.
- **Sync does not enforce the hash chain.** It only logs the expected hash
  (`tributaryStream.ts:576-618`). Bootstrap must verify its own anchor.
- **Replay skips blobs that fail to apply** and records them in
  `tributary.sync_errors` (`tributaryStream.ts:697`). The compactor must use
  the same apply code or its state will differ from what devices have.
- **Stream schemas mix synced and local-only tables.** `stream.local()`
  writes into the same schema and nothing records which tables are synced.
  This is why snapshots are built from a clean replay, not from a live device.
- **`GET /{pubkey}/latest` already returns the latest blob with data, prior
  hash and signature** (`routes.ts`, `handleLatest`). The client method
  `getLatestBlobMetadata` discards the data. No server change is needed.

---

## Architecture

Three kinds of stream per compacted data stream:

```
data stream        1 ──────────────── N ── N+1 … head     (unchanged, append-only)
                                      │
snapshot stream S  [schema][rows…][indexes]                (one stream per snapshot)
                                      ▲
manifest stream    m1 ── m2 ── m3 (head)                   (read last entry only)
                               └─ current → S, covers 1..N, chain hash at N
```

### Data stream

Unchanged. No new entry types, so old clients are unaffected.

### Snapshot stream

- One freshly generated Ed25519 keypair per snapshot. The whole stream is the
  snapshot, so there is no range bookkeeping, concurrent compactors cannot
  interleave, and a crashed compaction leaves only an unreferenced stream.
- Entries are ordinary `TransactionLogEntry` values with schema-relative SQL,
  batched to roughly 1 MB each: table definitions first, then rows as
  multi-row inserts, then indexes and constraints.
- Restore therefore reuses the paged, resumable fetch-and-apply path that
  sync already has.

### Manifest stream

- Keypair derived deterministically from the data stream's private key, so
  any holder of the stream key can find it with no stored pointer.
- Each entry is a complete JSON document; readers fetch only the head.
- Being a stream, it gives forward compatibility (version field, unknown
  version means full replay) and a place to fix mistakes (repoint, revoke).

```jsonc
{
  "v": 1,
  "dataStreamId": "<pubkey>",
  "current": {                      // null means "no usable snapshot"
    "id": "<random id>",
    "base": "<id of the snapshot this was built from, or null>",
    "sequence": 12345,              // covers data blobs 1..N
    "chainHash": "<data stream chain hash at N>",
    "stream": { "privateKey": "<snapshot stream key>" },
    "entryCount": 42,
    "headHash": "<snapshot stream chain hash at its last entry>",
    "encoding": "sql-v1",
    "pgVersion": "<postgres major version>",
    "tables": [{ "name": "block", "rows": 9000, "digest": "<sha256>" }],
    "schemaDigest": "<sha256 of the catalog description>",
    "createdAt": "<iso timestamp>"
  },
  "revoked": ["<snapshot id>", "..."]   // flat list, includes descendants
}
```

### Local state

- `tributary.streams` gains `bootstrap_snapshot_id` and `bootstrap_sequence`.
- A `tributary.bootstraps` table tracks an in-progress restore (snapshot id,
  staging schema, entries applied) so it can resume.

---

## Flows

### Compact

1. Read the manifest head. Open a fresh in-memory PGlite.
2. If there is a current, non-revoked snapshot, restore it; otherwise start
   empty.
3. Replay the data stream from the snapshot's sequence to the head N using
   the shared apply code. Record the chain hash at N.
4. Dump the schema as `sql-v1` entries and compute digests.
5. Generate a keypair and append the entries to the new snapshot stream.
6. Append a new manifest. The append is a compare-and-set because it must
   chain from the head that was read. On conflict, re-read: if the new head
   already covers N or later, abandon; otherwise retry the append.

### Bootstrap

Runs inside `sync()` when the stream has never synced and has no local data.

1. Read the manifest head. If there is none, the version is unknown, or
   `current` is null, do a normal sync.
2. Verify the manifest's signature and `dataStreamId`.
3. Apply snapshot entries page by page into a staging schema, recording
   progress. Check `entryCount` and `headHash` at the end.
4. Compare per-table row counts with the manifest.
5. In one transaction: drop the stream's schema, rename the staging schema
   into place, set `last_sync_index = N` and the bootstrap columns.
6. Verify the anchor: the first tail blob must chain from `chainHash` (or the
   data stream's latest hash must equal it when there is no tail).
7. Any failure at any step: discard the staging schema and do a normal sync.

### Revoke and re-bootstrap

- To retract a snapshot, append a manifest whose `revoked` list includes it
  and every snapshot built on it, with `current` pointing at a good snapshot
  or null.
- A device checks the manifest head on its first sync of a session and
  periodically after. If its `bootstrap_snapshot_id` is revoked, it discards
  the schema and bootstraps again (or fully replays).

---

## Rules for application writers

1. **Local tables must be derivable from synced state.** Bootstrap and
   re-bootstrap drop the whole stream schema, including local tables and the
   `local_migrations` tracking table. Non-derivable local data belongs
   outside the stream schema.
2. **Derived state is rebuilt from table state**, not from blobs as they
   arrive.
3. **Synced SQL must be deterministic.** No `NOW()`, random defaults or
   sequences in synced tables.
4. **Compaction preserves state exactly.** An app that wants a smaller
   snapshot deletes data with an ordinary write.

Scribe already satisfies rules 1–3: its local tables are indexes and caches,
drafts live in a key-value store, `indexAll` is state-based, and timestamps
and UUIDs are passed as parameters. How images reference blob objects was not
checked.

---

## Prompt 0: Spike — the `sql-v1` dump

**Goal**: Decide how to emit schema and data from a clean PGlite as
schema-relative SQL, and prove it round-trips on scribe's synced schema.

### Options to evaluate
- PGlite's `pg_dump` tooling. Not a dependency today and not checked against
  the pinned `@electric-sql/pglite` 0.3.11. Its output is schema-qualified,
  and schema names can differ per device.
- A catalog-driven dump: column definitions from `pg_attribute`, constraints
  from `pg_get_constraintdef`, indexes from `pg_get_indexdef` (also
  schema-qualified, needs stripping), rows read in primary-key order.

### Exit criteria
- Round-trips scribe's synced tables, including the partial expression index
  `collection_one_root` and the `block` unique constraint.
- Output contains no schema names.
- A written list of unsupported constructs (sequences, extensions, triggers,
  foreign keys) and what the dump does when it meets one: fail the
  compaction, never emit a wrong snapshot.

### Estimated size: throwaway, ~150 LOC

---

## Prompt 1: Stream primitives (`tributary-client`)

**Goal**: Extract the log layer so three consumers can share it, and add the
head-read primitive.

### Files to create / modify
- **Create** `tributary-client/src/blobLog.ts` — encrypt, chain, sign,
  append, read a page, read the head. No PGlite dependency.
- **Create** `tributary-client/src/tributaryHead.ts` — `TributaryHead<T>`.
- **Create** `tributary-client/src/applyEntries.ts` — the savepoint-per-blob
  apply loop lifted out of `TributaryStream.sync()`.
- **Modify** `tributary-client/src/tributaryStream.ts` — use the three above;
  no behaviour change.
- **Modify** `server.ts`, `tributaryServer.ts`, `fakeServer.ts` — add
  `getLatestBlob(pubkey)` returning data (existing endpoint).
- **Modify** `kdf.ts` — derive the manifest keypair from a stream key.
- **Modify** `index.ts` — exports.

### API

```typescript
class TributaryHead<T> {
  constructor(options: { server: Server; privateKey: Uint8Array })
  /** Latest entry, verified standalone (hash + signature). */
  read(): Promise<{ value: T; sequence: number; hash: string } | null>
  /** Append. Rejects if the head moved since `expected` was read. */
  write(value: T, expected: { hash: string } | null): Promise<void>
  /** Walk backwards; debugging and rollback only. */
  history(limit: number): Promise<Array<{ value: T; sequence: number }>>
}
```

### Test coverage
- Existing `tributary-client` suite passes unchanged after the extraction.
- Read returns the last write; empty stream returns null.
- Concurrent writers: exactly one wins, the other gets a conflict.
- Tampered data, hash or signature on the head is rejected.
- A reader that has seen sequence k rejects a head below k.

### Estimated size: ~350 LOC code + ~300 LOC tests

---

## Prompt 2: Snapshot write and restore (`tributary-client`)

**Goal**: Produce a snapshot stream from a clean database and restore it into
a schema.

### Files to create
- `tributary-client/src/snapshot.ts` — `dumpSchema`, `writeSnapshot`,
  `restoreSnapshot`, digests.
- `tributary-client/src/testUtils.ts` — add `assertSnapshotEquivalent`.
- `tributary-client/test/snapshot.test.ts`.

### What to implement
- `dumpSchema(pglite, schema)` yields `sql-v1` entries per the spike.
- `writeSnapshot(server, entries)` creates the keypair, appends, returns the
  key, entry count and head hash.
- `restoreSnapshot(server, key, pglite, targetSchema, progress)` applies
  pages through `applyEntries`, resumable from a recorded entry index.
- Digests: per-table SHA-256 over rows in a canonical order, plus a schema
  digest over the catalog description. Computed in SQL where possible.

### Test coverage
- Dump, write, restore into a second database: schema digest and table
  digests match the source.
- Restore interrupted mid-way resumes and ends identical.
- Truncated snapshot stream (wrong entry count or head hash) is rejected.
- Unsupported construct makes `dumpSchema` throw.

### Estimated size: ~400 LOC code + ~350 LOC tests

---

## Prompt 3: Compaction (`tributary-client` + `tributary-cli`)

**Goal**: The compact flow, the manifest type, and a way to run it.

### Files to create / modify
- **Create** `tributary-client/src/compaction.ts` — `Manifest` type,
  `compact(streamKey, server, { createDb })`, `verifySnapshot(...)`.
- **Create** `tributary-client/test/compaction.test.ts`.
- **Modify** `tributary-cli/src/index.ts` — `compact` and `verify-snapshot`
  commands.

### Notes
- `createDb` lets the caller supply the scratch database. The default is an
  in-memory PGlite; a caller can pass one backed by a bounded filesystem.
- `verifySnapshot` replays the data stream from blob 1 into a clean database
  and compares digests at N with the manifest.

### Test coverage
- **Equivalence (the core test):** restore the snapshot and sync the tail;
  the result equals a full replay. Run it over a workload with schema
  changes, updates, deletes, multi-statement transactions and a blob that
  fails to apply.
- Second compaction builds on the first and still passes equivalence.
- Two concurrent compactors: one manifest wins, the other abandons.
- Writes appended during compaction are untouched and appear in the tail.
- `verify-snapshot` fails on a deliberately corrupted snapshot.

### Estimated size: ~300 LOC code + ~400 LOC tests

---

## Prompt 4: Bootstrap in `sync()` (`tributary-client`)

**Goal**: Fresh streams load from the current snapshot transparently.

### Files to modify
- `tributary-client/src/tributaryStream.ts` — bootstrap path, staging schema
  swap, anchor verification, fallback.
- `tributary-client/src/tributaryClient.ts` — new columns and the
  `tributary.bootstraps` table (additive, `IF NOT EXISTS`).
- `SyncStatus` — add a phase and snapshot progress, keeping `currentIndex`,
  `finalIndex` and `complete()` meaningful for existing callers.

### Test coverage
- Fresh client bootstraps, then syncs the tail; equals full replay.
- App queries never observe a partially loaded schema.
- No manifest, unknown version, null `current`, missing snapshot stream,
  count mismatch and anchor mismatch each fall back to full replay.
- A stream with existing local data never bootstraps.
- Crash between pages resumes; crash before the swap leaves the old state.

### Estimated size: ~300 LOC code + ~350 LOC tests

---

## Prompt 5: Revocation and re-bootstrap (`tributary-client` + CLI)

**Goal**: Recover devices that loaded a bad snapshot.

### What to implement
- CLI `revoke-snapshot <id>`: walks manifest history to collect descendants
  and appends the new manifest.
- Manifest check on first sync per session and on an interval.
- Re-bootstrap for a device whose snapshot is revoked, reusing the staging
  swap.

### Test coverage
- Revoked device re-bootstraps and converges with a never-bootstrapped one.
- Revoking a base snapshot also covers snapshots built on it.
- Local tables are gone after re-bootstrap and the app's local migrations
  recreate them.

### Estimated size: ~200 LOC code + ~250 LOC tests

---

## Prompt 6: Scribe wiring (`apps/scribe`)

**Goal**: Scribe benefits from bootstrap and can compact.

### Files to modify
- `scribe-react-sync/src/syncLoop.ts` — call `indexAll` with a `limit` and
  loop (today it is unbounded, line 301, which after a restore means indexing
  the whole library in one pass); surface the snapshot phase in status.
- `scribe-cli/src/index.ts` — `library compact`.
- `apps/scribe/docs/security.md`, `docs/security.md` — the home library's
  snapshot contains every `linked_stream_key`; document the snapshot and
  manifest streams as places secondary keys are stored.
- `apps/scribe/docs/migrations.md` — add the four rules above.

### Test coverage
- Using `assertSnapshotEquivalent`: build a library through the scribe-data
  API, compact, bootstrap a second client, and compare synced tables and the
  results of `indexAll`.
- Home library bootstrap registers linked libraries, which then bootstrap
  from their own snapshots.

### Estimated size: ~150 LOC code + ~200 LOC tests

---

## Not in this plan

- Deleting or truncating data stream blobs.
- Garbage-collecting old snapshot streams (per-snapshot streams make this a
  whole-stream delete later).
- Incremental (delta) snapshots.
- Automatic compaction triggers in the browser. The scratch replay holds a
  second database in memory, which is a concern on Android WebViews.
- Read-only access grants. A holder of only the encryption key cannot derive
  the manifest keypair, so a future grant must include the manifest stream's
  public key.

## Open questions

1. **Dump mechanism** — settled by Prompt 0.
2. **Stale manifest on a fresh device.** A server can serve an old head and a
   fresh device cannot tell. This is the same class as withholding tail blobs
   and sits inside the documented "active server compromise" exclusion, but
   the security doc should say so.
3. **Digest cost on large tables.** Hashing every row in SQL may be slow or
   memory-heavy; measure in Prompt 2 and chunk if needed.
4. **Manifest check interval** for revocation — pick with real sync-loop
   timings.

## Key files reference

| File | Relevance |
|---|---|
| `tributary-client/src/tributaryStream.ts` | Write path, sync, apply loop, crypto to extract |
| `tributary-client/src/server.ts`, `fakeServer.ts`, `tributaryServer.ts` | `getLatestBlob` addition |
| `tributary-client/src/tributaryClient.ts` | `tributary` schema tables |
| `tributary-client/src/kdf.ts` | Manifest key derivation |
| `tributary-client/src/migrations.ts` | `blob_index` dependency on stable sequences |
| `supabase/functions/shared/routes.ts` | `handleLatest`, `handleUpload` chain check |
| `apps/scribe/scribe-data/src/migrations.ts` | Synced vs local tables |
| `apps/scribe/scribe-react-sync/src/syncLoop.ts` | Sync tick, indexing, status |
| `docs/security.md` | Threat model, key storage rules |
