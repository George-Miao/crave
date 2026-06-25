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
- [x] Integration test: write entries, "crash" (drop), recover from WAL

## Phase 4: SSTable

**Goal**: On-disk sorted file format.

- [x] Implement `BlockBuilder` (prefix compression, restart points)
- [x] Implement `Block` reader (binary search with restart points, `Block { data: Bytes, restarts: Vec<u32> }`)
- [x] Implement `SsTableWriter` (data blocks, index block, 40-byte footer) using `AsyncWriteAt` + `BufWriter`
- [ ] Implement `SsTableReader` with `get(&self, key) -> Result<LookupResult>`
  - `AsyncReadManagedAt` (buffer pool) for io_uring — zero-allocation block reads
  - `AsyncReadAt` fallback for non-io_uring platforms (compio handles transparently)
- [x] Implement bloom filter (builder with `Vec<u64>` hashes, reader — operates on **user keys** only)
- [x] Implement `AsyncKvIterator` for `SsTableIter` (async next)
- [ ] Configure `ProactorBuilder::buffer_pool_buffer_len` to match SSTable block size
- [x] Unit tests: block roundtrip, SSTable write/read, bloom filter accuracy, footer magic
- [ ] Benchmark: SSTable read latency (managed vs owned buffers)

## Phase 5: Manifest & Recovery

**Goal**: Persistent metadata and crash recovery.

- [x] Implement `VersionEdit` encoding/decoding (including `PrevLogNumber` and `Snapshot` tags)
- [x] Implement `ManifestWriter` (open/create with `flock`, append version edits)
- [ ] Implement manifest compaction (in-place: append snapshot record + truncate, preserving flock inode)
- [x] Implement `ManifestReader` (scan for last Snapshot tag, replay edits)
- [x] Implement full recovery flow (flock MANIFEST → replay edits → find `log_number` + `prev_log_number` → replay WALs)
- [x] Implement orphan-file cleanup on recovery (delete `*.sst`/`*.wal` not referenced by the recovered Version)
- [x] Implement directory fsync after file create/rename/delete (durable file existence)
- [x] Integration test: create DB, write data, close, reopen, verify data
- [ ] Crash test: kill mid-flush, verify orphan cleanup + recovery correctness

## Phase 6: Read/Write Integration

**Goal**: Assemble the pieces into a working database.

- [x] Implement `Db { inner: Rc<DbInner> }` with `RefCell`/`Cell` interior mutability
- [x] All public methods take `&self`
- [x] Implement `Db::open` (recovery or fresh start)
- [x] Implement `Db::put` / `Db::delete` (WAL + memtable, using `InternalKey::lookup_key` for reads)
- [x] Implement `Db::get` (memtable → imm_memtable → L0 → L1..Lmax, returning owned `LookupResult`)
- [x] Enforce RefCell invariant: borrow guard dropped before every `.await`
- [x] Implement memtable flush (freeze → SSTable → manifest update → delete old WAL)
- [x] Implement write stall / backpressure (soft/hard L0 limits, pending-imm-memtable check)
- [x] Implement `WriteBatch` (inserted whole; threshold check only at batch boundary)
- [x] Integration tests: basic CRUD, persistence across restarts

## Phase 7: Block Cache & Table Cache

**Goal**: Efficient read caching and bounded open-file count.

- [x] Implement LRU block cache (`get(&self) -> Option<Block>`, `insert(&self)` — owned returns, RefCell-safe)
- [x] Implement `TableCache` (bounded LRU of `Rc<SsTableReader>`, keyed by file number)
- [x] Add `max_open_files` to `Options`; route the read path through `TableCache::get_reader`
- [x] `TableCache::get_reader` releases RefCell borrow before awaiting file open on miss
- [x] On file deletion, evict from both `TableCache` and `BlockCache`
- [x] Integrate caches into SSTable read path
- [x] Unit tests: cache hit/miss/eviction (both caches)
- [ ] Test: open more SSTables than `max_open_files`, verify no fd exhaustion
- [ ] Benchmark: read performance with/without cache

## Phase 8: Compaction

**Goal**: Background compaction to maintain performance.

- [x] Implement `AsyncKvIterator` trait and `MergeIterator` (binary heap, async next)
- [x] Implement compaction scheduler (pick files/levels)
- [x] Implement compaction executor: takes owned `CompactionTask` + `Range<u64>` file numbers, returns `CompactionResult`
- [x] Implement version/tombstone dropping (drop old version iff `seq < smallest_snapshot`; drop tombstone iff also `is_bottom_level`)
- [x] Capture `smallest_snapshot` + `is_bottom_level` on the main thread when building the task
- [x] Use `Dispatcher` to run compaction on worker threads (separate compio runtimes, `'static` closures)
- [x] Pre-allocate file-number range on main thread, move by value into dispatch closure
- [x] Use `AsyncReadMultiAt` for streaming sequential block reads during compaction
- [x] Use `CancelToken` for graceful compaction cancellation on shutdown
- [x] Integrate compaction into DB engine (trigger after flush, periodic check)
- [x] Update manifest after compaction; apply `VersionEdit` on main thread
- [x] File reference counting via `Rc<Version>` — delete obsolete files only when refcount drops
- [x] Delete obsolete files
- [x] Integration tests: write enough data to trigger compaction, verify correctness

## Phase 9: Iterators & Snapshots

**Goal**: Range scans and consistent reads.

- [x] Implement `DbIterator` (merge iterator over memtable + SSTables via `AsyncKvIterator`)
- [x] Implement `Snapshot { sequence, version: Rc<Version>, inner: Rc<DbInner> }`
- [x] Implement `Db::iter` and `Db::range`
- [x] Ensure snapshots prevent premature tombstone/value deletion in compaction
- [x] Integration tests: iteration correctness, snapshot isolation

## Phase 10: Standalone Server (feature = "remote")

**Goal**: Standalone binary that wraps the embedded library and exposes it over a wire protocol (TCP/QUIC).

All code in this phase is gated behind `#[cfg(feature = "remote")]`.

### Wire Protocol & Network (`src/remote/protocol.rs`, `src/remote/server.rs`)

- [x] Add `deku` (0.18, default features minus `bits`) to `[dependencies]` under `optional = true`
- [x] Add `clap` (4, features: `derive`) to `[dependencies]` under `optional = true`
- [x] Add `compio` `net` feature under the `remote` feature gate
- [x] Define `remote` feature in `Cargo.toml`: enables `deku`, `clap`, `compio/net`, `futures-util`
- [x] Add `[[bin]]` target `crave` with `required-features = ["remote"]`
- [x] Define `FrameHeader` struct with `#[derive(DekuRead, DekuWrite)]` (16 bytes, big-endian)
- [x] Define `Magic`, `Opcode`, `Status` enums with `#[deku(id_type = "u8")]`
- [x] Define payload structs (`BatchPayload`, `ScanDescriptor`, `ScanEntry`, `HelloRequest`, `HelloResponse`) with deku derives
- [x] Implement `compio::io::framed::frame::Framer` — reads 16-byte header, extracts `body_length` to determine frame boundary
- [x] Implement `compio::io::framed::codec::Encoder`/`Decoder` using `deku` `from_bytes`/`to_bytes`
- [x] Implement `Server` struct: `TcpListener` accept loop, spawn per-connection handler task
- [x] Per-connection handler: wrap stream in `Framed`, decode requests, dispatch to `Db` methods, encode responses
- [ ] Handle pipelining: process requests in order, write responses in order (matched by request_id)
- [x] Implement resource limits: max body size (reject oversized frames), max concurrent iterators per connection, idle timeout
- [ ] Server-side iterator registry: `HashMap<u32, DbIterator>` per connection, bounded to 64
- [ ] Server-side snapshot registry: `HashMap<u64, Snapshot>` per connection
- [x] Unit tests: roundtrip encode/decode for all frame types via deku
- [ ] Integration test: start server, connect client, exercise Get/Put/Delete/Scan over TCP

### CLI & Configuration (`src/cli.rs`)

- [x] Define `#[derive(clap::Parser)]` struct `Cli` with subcommands: `serve`
- [x] `serve` subcommand args: `--bind` (addr:port), `--data-dir` (path), `--quic` (flag), `--tls-cert`, `--tls-key`
- [x] Map CLI args to `Options` + server config
- [ ] Implement config file support (optional): TOML config at `<data-dir>/crave.toml`, CLI overrides

### Binary Entry Point (`src/main.rs`)

- [x] `#[compio::main]` entry point
- [x] Parse CLI, open `Db`, start `Server`, register signal handler (`compio::signal`) for graceful shutdown
- [x] On SIGINT/SIGTERM: stop accepting, `Db::close()`, exit

## Phase 11: QUIC Transport (feature = "quic")

**Goal**: Add QUIC as an alternative transport alongside TCP, providing 0-RTT connections, stream multiplexing, and built-in TLS 1.3.

All code in this phase is gated behind `#[cfg(feature = "quic")]`. Design reference: [15-quic-transport.md](15-quic-transport.md).

### Dependencies & Feature Gate (`Cargo.toml`)

- [ ] Add `compio-quic` (0.8, features: `ring`) to `[dependencies]` under `optional = true`
- [ ] Add `rustls-pemfile` (2) to `[dependencies]` under `optional = true`
- [ ] Define `quic` feature in `Cargo.toml`: enables `remote`, `compio-quic`, `rustls-pemfile`

### Transport Abstraction (`src/remote/transport.rs`)

- [ ] Define `QuicBiStream` struct wrapping `compio_quic::SendStream` + `compio_quic::RecvStream`
- [ ] Implement compio `AsyncRead` and `AsyncWrite` for `QuicBiStream`
- [ ] Define `Transport` enum: `Tcp(TcpStream)`, `Quic(QuicBiStream)`
- [ ] Implement `AsyncRead` and `AsyncWrite` delegation on `Transport`
- [ ] Unit tests: verify `Transport::Tcp` passes through correctly

### QUIC Endpoint (`src/remote/quic.rs`)

- [ ] Define `QuicConfig` struct: `bind_addr`, `cert_path`, `key_path`, `max_streams`, `idle_timeout_ms`
- [ ] Implement `load_certs(path: &Path) -> Result<Vec<CertificateDer>>` using `rustls-pemfile`
- [ ] Implement `load_private_key(path: &Path) -> Result<PrivateKeyDer>` using `rustls-pemfile`
- [ ] Implement `build_server_config(config: &QuicConfig) -> Result<quinn_proto::ServerConfig>`
- [ ] Implement `run_quic(endpoint: Endpoint, db: Db) -> Result<()>` accept loop
- [ ] Implement `handle_quic_connection(db: Db, conn: Connection)` — accept bidirectional streams in a loop
- [ ] Detect stream-per-request vs shared-stream mode per stream
- [ ] Graceful shutdown: close endpoint on signal, drain in-flight streams
- [ ] Unit tests: `build_server_config` with valid/invalid PEM files
- [ ] Unit tests: `load_certs` and `load_private_key` error paths

### Server Integration (`src/remote/server.rs`)

- [ ] Refactor `handle_connection` to accept `Transport` instead of `TcpStream`
- [ ] Add `quic_config: Option<QuicConfig>` field to `ServerConfig`
- [ ] Extend `Server::run` to spawn both TCP and QUIC accept loops when `quic_config` is `Some`
- [ ] Add `ServerError::Tls` and `ServerError::Quic` error variants
- [ ] Validate `--tls-cert` and `--tls-key` are provided when `--quic` is set (fail at startup with clear message)

### CLI & Main Integration (`src/cli.rs`, `src/main.rs`)

- [ ] Wire `ServeArgs::quic` / `tls_cert` / `tls_key` into `QuicConfig` construction
- [ ] Add compile-time check: if `--quic` is passed but `quic` feature is not enabled, print error and exit
- [ ] Integration test: start server with `--quic`, connect QUIC client, exercise Get/Put/Delete

### End-to-End Testing

- [ ] Integration test: QUIC stream-per-request mode (one request per stream, half-close)
- [ ] Integration test: QUIC shared-stream mode (multiple requests on one stream, pipelined)
- [ ] Integration test: concurrent TCP + QUIC on same server instance
- [ ] Integration test: reject connection with invalid/expired TLS certificate

## Phase 12: Polish & Optimization

**Goal**: Production readiness.

- [ ] Compression support (optional: lz4 or snappy for blocks)
- [x] Proper `Db::close` with graceful shutdown
- [x] `ProactorBuilder` tuning: `single_issuer`, `coop_taskrun`, `defer_taskrun` (via `#[compio::main]` attributes in `src/main.rs`)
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
