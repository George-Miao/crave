# Implementation Phases

## Phase 1: Foundation

**Goal**: Basic types, error handling, and project structure.

- [x] Set up workspace `Cargo.toml` with dependencies (see [13-dependencies.md](13-dependencies.md))
- [x] Define `types` module: `InternalKey`, `SequenceNumber`, `ValueType` (including `Seek` sentinel), `Entry`, `Options`, `Block`, `LookupResult`
- [x] Define `error` module with `snafu` error types
- [x] Implement `InternalKey` encoding/decoding, comparison (`Ord` + `PartialOrd`), and `lookup_key()` constructor
- [x] Implement `SequenceNumber` with 2^56 ceiling enforcement
- [x] Implement varint encoding/decoding utilities
- [x] Unit tests for all of the above

## Phase 2: MemTable

**Goal**: Working in-memory sorted store.

- [x] Implement arena-based skip list (indices into `Vec<Node>`, no `Box`/`unsafe`)
- [x] Implement `MemTable` with `insert(&self)`, `get(&self) -> LookupResult`, `iter()`
- [x] Interior mutability via `RefCell` for the arena (single-writer invariant)
- [x] Memory accounting (`Cell<usize>`)
- [x] Unit tests: insert/get, ordering, tombstones, iteration, `LookupResult` variants

## Phase 3: WAL

**Goal**: Durable write logging.

- [x] Implement record format (block-based writer/reader)
- [x] Implement unified payload format: `seq(8) + count(4) + entries` (single write = batch of 1)
- [x] Implement `WalWriter` with `append(&mut self, seq, entries)` and sync (using compio file I/O)
- [x] Implement `WalReader` for recovery (reconstruct `InternalKey` per entry using `seq + i`)
- [x] Unit tests: write/read roundtrip, multi-block records, CRC verification
- [ ] Integration test: write entries, "crash" (drop), recover from WAL

## Phase 4: SSTable

**Goal**: On-disk sorted file format.

- [ ] Implement `BlockBuilder` (prefix compression, restart points)
- [ ] Implement `Block` reader (binary search with restart points, `Block { data: Bytes, restarts: Vec<u32> }`)
- [ ] Implement `SsTableWriter` (data blocks, index block, 40-byte footer) using `AsyncWriteAt` + `BufWriter`
- [ ] Implement `SsTableReader` with `get(&self, key) -> Result<LookupResult>`
  - `AsyncReadManagedAt` (buffer pool) for io_uring — zero-allocation block reads
  - `AsyncReadAt` fallback for non-io_uring platforms (compio handles transparently)
- [ ] Implement bloom filter (builder with `Vec<u64>` hashes, reader — operates on **user keys** only)
- [ ] Implement `AsyncKvIterator` for `SsTableIter` (async next)
- [ ] Configure `ProactorBuilder::buffer_pool_buffer_len` to match SSTable block size
- [ ] Unit tests: block roundtrip, SSTable write/read, bloom filter accuracy, footer magic
- [ ] Benchmark: SSTable read latency (managed vs owned buffers)

## Phase 5: Manifest & Recovery

**Goal**: Persistent metadata and crash recovery.

- [ ] Implement `VersionEdit` encoding/decoding (including `PrevLogNumber` and `Snapshot` tags)
- [ ] Implement `ManifestWriter` (open/create with `flock`, append version edits)
- [ ] Implement manifest compaction (in-place: append snapshot record + truncate, preserving flock inode)
- [ ] Implement `ManifestReader` (scan for last Snapshot tag, replay edits)
- [ ] Implement full recovery flow (flock MANIFEST → replay edits → find `log_number` + `prev_log_number` → replay WALs)
- [ ] Implement orphan-file cleanup on recovery (delete `*.sst`/`*.wal` not referenced by the recovered Version)
- [ ] Implement directory fsync after file create/rename/delete (durable file existence)
- [ ] Integration test: create DB, write data, close, reopen, verify data
- [ ] Crash test: kill mid-flush, verify orphan cleanup + recovery correctness

## Phase 6: Read/Write Integration

**Goal**: Assemble the pieces into a working database.

- [ ] Implement `Db { inner: Rc<DbInner> }` with `RefCell`/`Cell` interior mutability
- [ ] All public methods take `&self`
- [ ] Implement `Db::open` (recovery or fresh start)
- [ ] Implement `Db::put` / `Db::delete` (WAL + memtable, using `InternalKey::lookup_key` for reads)
- [ ] Implement `Db::get` (memtable → imm_memtable → L0 → L1..Lmax, returning owned `LookupResult`)
- [ ] Enforce RefCell invariant: borrow guard dropped before every `.await`
- [ ] Implement memtable flush (freeze → SSTable → manifest update → delete old WAL)
- [ ] Implement write stall / backpressure (soft/hard L0 limits, pending-imm-memtable check)
- [ ] Implement `WriteBatch` (inserted whole; threshold check only at batch boundary)
- [ ] Integration tests: basic CRUD, persistence across restarts

## Phase 7: Block Cache & Table Cache

**Goal**: Efficient read caching and bounded open-file count.

- [ ] Implement LRU block cache (`get(&self) -> Option<Block>`, `insert(&self)` — owned returns, RefCell-safe)
- [ ] Implement `TableCache` (bounded LRU of `Rc<SsTableReader>`, keyed by file number)
- [ ] Add `max_open_files` to `Options`; route the read path through `TableCache::get_reader`
- [ ] `TableCache::get_reader` releases RefCell borrow before awaiting file open on miss
- [ ] On file deletion, evict from both `TableCache` and `BlockCache`
- [ ] Integrate caches into SSTable read path
- [ ] Unit tests: cache hit/miss/eviction (both caches)
- [ ] Test: open more SSTables than `max_open_files`, verify no fd exhaustion
- [ ] Benchmark: read performance with/without cache

## Phase 8: Compaction

**Goal**: Background compaction to maintain performance.

- [ ] Implement `AsyncKvIterator` trait and `MergeIterator` (binary heap, async next)
- [ ] Implement compaction scheduler (pick files/levels)
- [ ] Implement compaction executor: takes owned `CompactionTask` + `Range<u64>` file numbers, returns `CompactionResult`
- [ ] Implement version/tombstone dropping (drop old version iff `seq < smallest_snapshot`; drop tombstone iff also `is_bottom_level`)
- [ ] Capture `smallest_snapshot` + `is_bottom_level` on the main thread when building the task
- [ ] Use `Dispatcher` to run compaction on worker threads (separate compio runtimes, `'static` closures)
- [ ] Pre-allocate file-number range on main thread, move by value into dispatch closure
- [ ] Use `AsyncReadMultiAt` for streaming sequential block reads during compaction
- [ ] Use `CancelToken` for graceful compaction cancellation on shutdown
- [ ] Integrate compaction into DB engine (trigger after flush, periodic check)
- [ ] Update manifest after compaction; apply `VersionEdit` on main thread
- [ ] File reference counting via `Rc<Version>` — delete obsolete files only when refcount drops
- [ ] Delete obsolete files
- [ ] Integration tests: write enough data to trigger compaction, verify correctness

## Phase 9: Iterators & Snapshots

**Goal**: Range scans and consistent reads.

- [ ] Implement `DbIterator` (merge iterator over memtable + SSTables via `AsyncKvIterator`)
- [ ] Implement `Snapshot { sequence, version: Rc<Version>, inner: Rc<DbInner> }`
- [ ] Implement `Db::iter` and `Db::range`
- [ ] Ensure snapshots prevent premature tombstone/value deletion in compaction
- [ ] Integration tests: iteration correctness, snapshot isolation

## Phase 10: Polish & Optimization

**Goal**: Production readiness.

- [ ] Compression support (optional: lz4 or snappy for blocks)
- [ ] Proper `Db::close` with `CancelToken`-based graceful shutdown
- [ ] `ProactorBuilder` tuning: `single_issuer`, `coop_taskrun`, `defer_taskrun`
- [ ] Optional SQPOLL mode for ultra-low-latency deployments
- [ ] Vectored I/O (`IoVectoredBuf`) for WAL batch writes
- [ ] Metrics / statistics (read/write amplification, cache hit rate, buffer pool utilization)
- [ ] Documentation and examples
- [ ] Benchmarks: write throughput, read latency, managed-IO vs standard, mixed workload
- [ ] Stress tests: large datasets, crash recovery scenarios

## Dependencies

See [13-dependencies.md](13-dependencies.md).

## File Naming Convention

Database files on disk:

```plain
<db_path>/
├── MANIFEST          # Version history (also serves as flock for exclusive access)
├── 000001.wal        # Active WAL
├── 000002.sst        # SSTable files
├── 000003.sst
└── ...
```

File numbers are monotonically increasing and globally unique within a database.
No separate `LOCK` or `CURRENT` file is needed — exclusive access is enforced via `flock()` on `MANIFEST`.
