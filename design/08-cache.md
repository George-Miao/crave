# Caches

## Block Cache

The block cache stores recently/frequently accessed SSTable data blocks in memory to avoid repeated disk reads. This is especially important for read-heavy workloads.

## Design: LRU Cache

Use a simple LRU (Least Recently Used) eviction policy:

- Hash map for O(1) lookups by (file_number, block_offset)
- Doubly-linked list for O(1) eviction and promotion
- Capacity bounded by total bytes of cached blocks

## Cache Key

```rust
/// Uniquely identifies a block within the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub file_number: u64,
    pub block_offset: u64,
}
```

## Interface

```rust
pub struct BlockCache {
    capacity: usize,
    current_size: usize,
    map: HashMap<CacheKey, *mut LruNode>,
    head: *mut LruNode, // most recently used
    tail: *mut LruNode, // least recently used
}

struct LruNode {
    key: CacheKey,
    block: Block,
    size: usize,
    prev: *mut LruNode,
    next: *mut LruNode,
}

impl BlockCache {
    pub fn new(capacity: usize) -> Self;

    /// Get a block from the cache, promoting it to most-recently-used.
    ///
    /// Returns an **owned** `Block` (cheap — `Block.data` is `Bytes`, which is
    /// reference-counted and clones in O(1)). An owned return is required because
    /// the cache lives inside a `RefCell`; the borrow guard cannot outlive the call.
    ///
    /// **Invariant**: The `RefCell` borrow is acquired and released entirely within
    /// this synchronous function. It must NEVER be held across an `.await` point.
    pub fn get(&self, key: &CacheKey) -> Option<Block>;

    /// Insert a block into the cache, evicting LRU entries if necessary.
    ///
    /// **Invariant**: Same as `get` — borrow acquired and released within this call.
    pub fn insert(&self, key: CacheKey, block: Block);

    /// Remove all entries for a given file (e.g., after file deletion).
    pub fn evict_file(&self, file_number: u64);

    /// Current memory usage.
    pub fn size(&self) -> usize;
}
```

## Safety

The raw pointer LRU implementation will be contained in an `unsafe` block within the cache module. Alternatively, we can use a safe implementation with `Rc<RefCell<>>` or an existing crate like `lru`. For a first implementation, using a safe `VecDeque`-based approach or `IndexMap` is acceptable.

## Thread Safety

Since compio is thread-per-core, the cache does NOT need to be `Send`/`Sync`. It lives on a single thread alongside the DB instance. This simplifies the implementation significantly.

## Cache Miss Path

```mermaid
flowchart TD
    A["1. Compute CacheKey\n(file_number, block_offset)"] --> B{"2. Cache hit?"}
    B -- hit --> R["Return block reference"]
    B -- miss --> C["3. Read block from file\n(io_uring: read_managed_at → BufferRef)\n(fallback: read_at → Vec)"]
    C --> D["4. Decompress if needed"]
    D --> E["5. Verify CRC"]
    E --> F["6. Copy decoded block into Bytes\n(BufferRef returned to pool)"]
    F --> G["7. Insert into cache\n(may evict LRU entries)"]
    G --> R
```

### Interaction with Buffer Pool

The kernel's `BufferPool` is for **transient** I/O buffers — they must be returned quickly so the pool doesn't starve. The block cache stores **decoded, verified** blocks as `Bytes` (from the `bytes` crate, which implements `IoBuf`). The flow is:

```mermaid
flowchart LR
    A["read_managed_at"] --> B["BufferRef\n(kernel buffer)"]
    B --> C["Decode / decompress / verify"]
    C --> D["Copy into Bytes"]
    D --> E["BufferRef dropped\n→ returned to kernel pool"]
    D --> F["Bytes stored in cache\n(shared via cheap clone)"]
```

This ensures the buffer pool stays small (e.g., 128 buffers) while the cache can grow large (e.g., 64 MiB of decoded blocks).

---

## Table Cache

A database with many levels can hold **thousands** of SSTables. Keeping an open
`SsTableReader` (and its file descriptor) for every one of them exhausts the
process fd limit (`ulimit -n`). The table cache bounds the number of simultaneously
open SSTable readers — it is a **core component**, not an optimization: without it
the database fails once the live file count exceeds the fd limit.

## Design: LRU of open readers

Keyed by `file_number`. On a read, look up the reader; on a miss, open the file
(reading its footer, index block, and bloom filter into memory) and insert it,
evicting the least-recently-used reader if at capacity. Eviction closes the file
(and, on io_uring, frees its fixed-file slot).

```rust
pub struct TableCache {
    db_path: PathBuf,
    options: Options,
    /// Bounded LRU of open readers keyed by file number.
    /// Capacity is a count of open files (e.g. min(max_open_files, ulimit-headroom)).
    readers: RefCell<LruMap<u64, Rc<SsTableReader>>>,
}

impl TableCache {
    pub fn new(db_path: PathBuf, options: Options, max_open_files: usize) -> Self;

    /// Get (or open + cache) the reader for a file. Returns an `Rc` so the reader
    /// stays alive for the duration of the caller's read even if evicted meanwhile.
    ///
    /// **Invariant**: the `RefCell` borrow is released before any `.await`. The
    /// open-on-miss path awaits file I/O, so it is structured as:
    /// (1) borrow → check → release; (2) await open if missing; (3) borrow → insert → release.
    pub async fn get_reader(&self, file_number: u64) -> Result<Rc<SsTableReader>>;

    /// Drop a reader (e.g. after the file is deleted by compaction). Also evicts
    /// its blocks from the `BlockCache` via `evict_file`.
    pub fn evict(&self, file_number: u64);
}
```

Returning `Rc<SsTableReader>` (rather than a borrow) is what makes the
borrow-release-before-await discipline possible: the caller holds an owned handle
across its block reads, so eviction of the LRU entry never invalidates an
in-flight read.

## Configuration

Add to `Options`:

```rust
/// Maximum number of SSTable files kept open simultaneously. Default: 1000.
pub max_open_files: usize,
```

`max_open_files` should be chosen with headroom below the OS `ulimit -n`.

## Relationship to the block cache

- **Table cache** bounds *open files* (fds + per-file index/bloom in memory).
- **Block cache** bounds *decoded data blocks* in memory.

A point lookup goes: `TableCache::get_reader(file_number)` → reader checks bloom
filter (already in memory) → binary-searches its index → `BlockCache` lookup for
the target data block → on miss, read from the reader's file. Both caches are
per-runtime (not shared with compaction workers, which open files directly on
their own runtimes).
