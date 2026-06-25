---
name: compdb-phases-7-10
description: Implementation plan for CompDB phases 7-10, task breakdown, ownership, and sequencing
metadata:
  type: project
---

CompDB is an LSM-tree key-value database in Rust using compio (single-threaded async). Phases 1-6 are largely done. Phases 7-10 are the active work as of 2026-06-25.

**Why:** MVP delivery — phases 7-10 cover block cache, table cache, compaction, iterators/snapshots, and polish.

**How to apply:** Use this as the authoritative task map when coordinating implementors and reviewers.

## Crate layout
- `compdb-algo` (crates/compdb-algo/src/): types, error, varint, memtable, skiplist, bloom
- `compdb-io` (crates/compdb-io/src/): sstable, wal, manifest, block
- `compdb-kv` (crates/compdb-kv/src/): db (main integration layer), cache, iter

## Already implemented (phases 1-7 partial)
- `cache.rs` — BlockCache (LRU), CacheKey — DONE (committed)
- `iter.rs` — AsyncKvIterator trait + SsTableIter — DONE (committed)
- `db.rs` — core Db, WriteBatch, put/get/delete/flush/recover — DONE (committed)
- Phases 1-6 foundation all committed

## Task breakdown (phases 7-10)

### T7B: TableCache + db.rs wiring
Files: `crates/compdb-kv/src/table_cache.rs` (new), `crates/compdb-kv/src/db.rs`, `crates/compdb-algo/src/types.rs` (Options.max_open_files), `crates/compdb-kv/src/lib.rs`
Prerequisites: BlockCache (done), SsTableReader (done)
State: PENDING → dispatched wave 1

### T8B: MergeIterator
Files: `crates/compdb-kv/src/merge_iter.rs` (new)
Prerequisites: AsyncKvIterator (done)
State: PENDING → dispatched wave 1

### T9A: Snapshot + SnapshotRegistry
Files: `crates/compdb-kv/src/snapshot.rs` (new)
Prerequisites: Phase 6 DB types (done)
State: PENDING → dispatched wave 1

### T8C: Compaction scheduler + executor
Files: `crates/compdb-kv/src/compaction.rs` (new)
Prerequisites: T8B, T7B, T9A
State: BLOCKED (wave 2)

### T8D: Compaction integration db.rs
Files: `crates/compdb-kv/src/db.rs`
Prerequisites: T8C, T9A
State: BLOCKED (wave 3)

### T9B: DbIterator + Db::iter/range
Files: `crates/compdb-kv/src/db_iter.rs` (new), `crates/compdb-kv/src/db.rs`
Prerequisites: T8B, T9A
State: BLOCKED (wave 3)

### T10A: Polish (Db::close, write stall, docs)
Files: `crates/compdb-kv/src/db.rs`
Prerequisites: T8D, T9B
State: BLOCKED (wave 4)

## Sequencing
Wave 1 (parallel): T7B, T8B, T9A
Wave 2: T8C (after all wave 1 merged)
Wave 3 (parallel): T8D, T9B
Wave 4: T10A

## MVP defer list
- Compression (lz4/snappy)
- SQPOLL mode
- Vectored I/O for WAL
- Metrics/statistics
- Benchmarks (write throughput, read latency)
- Stress tests
- ProactorBuilder tuning (single_issuer, coop_taskrun, defer_taskrun)

## In-flight uncommitted work
- crates/compdb-algo/src/memtable.rs (untracked — phase 2 impl, does NOT overlap phases 7-10)
- crates/compdb-algo/src/skiplist.rs (untracked — phase 2 impl, does NOT overlap phases 7-10)
- crates/compdb-algo/src/lib.rs (modified — does NOT overlap phases 7-10)
