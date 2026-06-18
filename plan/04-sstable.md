# SSTable (Sorted String Table)

## Purpose

SSTables are the immutable on-disk format for sorted key-value data. Each SSTable contains a sorted sequence of key-value pairs organized into blocks for efficient random access.

## File Layout

```mermaid
block-beta
    columns 1
    block:data0["Data Block 0"]
    end
    block:data1["Data Block 1"]
    end
    block:dataN["..."]
    end
    block:dataLast["Data Block N"]
    end
    block:bloom["Meta Block: Bloom Filter"]
    end
    block:metaIdx["Meta Index Block"]
    end
    block:idx["Index Block"]
    end
    block:footer["Footer (40 bytes)"]
    end
```

## Data Block Format

Each data block contains sorted key-value pairs with prefix compression:

```mermaid
---
title: Data Block
---
packet-beta
  0-31: "Entry 0"
  32-47: "Entry 1"
  48-55: "..."
  56-71: "Entry N"
  72-87: "Restart[0]"
  88-95: "..."
  96-127: "NumRestarts (4)"
```

### Entry Format (with prefix compression)

```mermaid
---
title: Entry Format (prefix compression)
---
packet-beta
  0-15: "shared_len (varint)"
  16-31: "unshared_len (varint)"
  32-47: "value_len (varint)"
  48-79: "key_delta"
  80-111: "value"
```

- `shared_len`: varint, number of bytes shared with the previous key
- `unshared_len`: varint, number of bytes NOT shared (the delta)
- `value_len`: varint, length of the value
- `key_delta`: the unshared portion of the key (unshared_len bytes)
- `value`: the value bytes (value_len bytes)

### Restart Points

Every N entries (default: 16), a "restart point" is emitted where `shared_len = 0` (full key stored). This enables binary search within a block.

The restart array at the end of the block stores offsets to each restart point.

### Block Trailer

After the block data:

```mermaid
---
title: Block Trailer
---
packet-beta
  0-7: "compression (1)"
  8-39: "CRC32 (4)"
```

## Index Block

The index block maps the last key of each data block to its `BlockHandle`:

```rust
struct BlockHandle {
    offset: u64,
    size: u64,
}
```

Entries in the index block use the same format as data block entries, where:

- Key: a short separator key >= last key of block i, < first key of block i+1
- Value: encoded BlockHandle (offset + size as varints)

## Meta Index Block

Maps meta block names to their BlockHandles:

- `"filter.bloom"` → BlockHandle of bloom filter block

## Footer (40 bytes)

```mermaid
---
title: Footer (40 bytes)
---
packet-beta
  0-31: "meta_index_handle (varint)"
  32-63: "index_handle (varint)"
  64-127: "padding + magic (8 bytes)"
```

- `meta_index_handle`: BlockHandle of the meta index block (varint encoded)
- `index_handle`: BlockHandle of the index block (varint encoded)
- Padding to reach 32 bytes
- Magic number (8 bytes): `0x00_C0_4D_DB_01_00_00_00` (identifies valid SSTable)

## SSTable Writer

```rust
pub struct SsTableWriter {
    file: compio::fs::File,
    offset: u64,
    // Block building state
    data_block: BlockBuilder,
    index_block: BlockBuilder,
    // Bloom filter builder
    bloom_builder: BloomFilterBuilder,
    // Pending index entry
    pending_index_entry: bool,
    last_key: Vec<u8>,
    // Options
    block_size: usize,
    // Block handles for index
    pending_handle: BlockHandle,
}

impl SsTableWriter {
    pub async fn create(path: impl AsRef<Path>, options: &Options) -> Result<Self>;

    /// Add a key-value pair. Keys MUST be added in sorted order.
    pub async fn add(&mut self, key: &InternalKey, value: &[u8]) -> Result<()>;

    /// Finalize the SSTable: write meta blocks, index, and footer.
    pub async fn finish(self) -> Result<SsTableMeta>;
}
```

## SSTable Reader

```rust
pub struct SsTableReader {
    file: compio::fs::File,
    file_size: u64,
    index_block: Block,
    bloom_filter: BloomFilter,
    meta: SsTableMeta,
}

impl SsTableReader {
    /// Open an existing SSTable file. The engine never calls this directly on the
    /// read path — it goes through `TableCache::get_reader(file_number)` (see the
    /// cache doc), which bounds the number of simultaneously open files to avoid
    /// fd exhaustion. `open` reads the footer, index block, and bloom filter into
    /// memory; those stay resident for the reader's lifetime in the table cache.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self>;

    /// Point lookup: check bloom filter, then binary search index, then read data block.
    ///
    /// **Bloom filter key stripping**: The bloom filter is built from **user keys**
    /// (the InternalKey trailer is stripped before hashing). The caller passes an
    /// `InternalKey`, but `get` extracts the user key portion for the bloom check.
    ///
    /// **Seek key**: The caller should pass `InternalKey::lookup_key(user_key, seq)`
    /// which uses `ValueType::Seek` to ensure the seek lands correctly on the
    /// newest version with sequence <= `seq`.
    pub async fn get(&self, key: &InternalKey) -> Result<LookupResult>;

    /// Create an async iterator over all entries in sorted order.
    pub async fn iter(&self) -> Result<SsTableIter>;

    /// Read a specific block by handle (owned buffer path).
    async fn read_block(&self, handle: BlockHandle) -> Result<Block>;

    /// Read a block using the kernel-managed buffer pool (io_uring path).
    /// The kernel selects a pre-registered buffer and fills it at the given offset.
    /// Returns a BufferRef that is automatically returned to the pool on drop.
    async fn read_block_managed(&self, handle: BlockHandle) -> Result<Block>;

    /// Stream consecutive blocks using multishot read (for compaction/scan).
    /// Issues a single io_uring SQE that produces a stream of filled buffers.
    fn stream_blocks(&self, start: u64, end: u64) -> impl Stream<Item = Result<Block>>;
}
```

## Leveraging Compio

The SSTable reader is the primary beneficiary of compio's advanced features:

### Buffer Pool (Managed I/O)

- `AsyncReadManagedAt::read_managed_at(len, pos)` reads a block using a **kernel-managed buffer pool**
- On io_uring: the kernel picks a pre-registered buffer, fills it at the offset, returns a `BufferRef`
- Zero allocation on the hot read path — the pool is configured once at startup
- `ProactorBuilder::buffer_pool_buffer_len` is set to match SSTable block size (4 KiB)
- `ProactorBuilder::buffer_pool_size` determines concurrency (e.g., 128 buffers)

### Multishot Reads

- `AsyncReadMultiAt::read_multi_at(len, pos)` returns a `Stream` of buffers
- One submission → multiple completions (io_uring multishot)
- Ideal for compaction's sequential read pattern

### Fallback Strategy (non-Linux)

- On macOS/Windows: compio falls back to polling-based I/O under the same `AsyncReadAt` API
- Managed buffer pool and multishot reads degrade gracefully (return owned `Vec<u8>` buffers)
- The `BlockReader` trait abstracts over managed vs owned buffer paths

## SSTable Metadata

```rust
/// Metadata about an SSTable file, stored in the manifest.
#[derive(Debug, Clone)]
pub struct SsTableMeta {
    /// Unique file number.
    pub file_number: u64,
    /// File size in bytes.
    pub file_size: u64,
    /// Smallest internal key in this SSTable.
    pub smallest_key: InternalKey,
    /// Largest internal key in this SSTable.
    pub largest_key: InternalKey,
    /// Number of entries.
    pub entry_count: u64,
}
```
