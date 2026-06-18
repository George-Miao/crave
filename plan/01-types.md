# Types and Core Abstractions

## Key Types

```rust
/// Sequence number for MVCC ordering.
/// Monotonically increasing, assigned on each write.
/// Uses `NonZero<u64>` for niche optimization (`Option<SequenceNumber>` is 8 bytes).
/// Sequence numbers start at 1; 0 is reserved as the niche.
///
/// **Ceiling**: The on-disk trailer encodes the sequence in 56 bits (`seq << 8 | val_type`),
/// so the maximum valid sequence number is 2^56 - 1 (~7.2 × 10^16).
/// The constructor must enforce this limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceNumber(NonZero<u64>);

impl SequenceNumber {
    /// Maximum sequence number representable in the 56-bit on-disk trailer.
    pub const MAX: u64 = (1 << 56) - 1;

    /// Create a new sequence number, panicking if it exceeds the 56-bit ceiling.
    pub fn new(n: u64) -> Self { /* assert n <= MAX, NonZero */ }
}

/// Distinguishes puts from deletes in the log/SSTable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum ValueType {
    /// A put operation (key has a value).
    Put = 1,
    /// A delete (tombstone).
    Delete = 2,
    /// Seek sentinel — NOT stored on disk or in the WAL.
    /// Used exclusively to construct lookup keys for point queries.
    /// Because the comparator sorts value_type DESC, a lookup key
    /// `(user_key, seq, Seek)` lands on the first entry with that
    /// user_key and seq <= the target, regardless of stored type.
    ///
    /// Must remain the highest-valued variant so the seek lands correctly.
    Seek = 255,
}

/// Internal key used throughout the engine.
/// Combines user key + sequence number + value type.
/// Ordering: user_key ASC, sequence_number DESC, value_type DESC
/// (newest version of a key sorts first among same user keys)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalKey {
    pub user_key: Vec<u8>,
    pub sequence: SequenceNumber,
    pub value_type: ValueType,
}

impl InternalKey {
    /// Construct a lookup key for point queries.
    ///
    /// Uses `ValueType::Seek` (the maximum type value) so that the seek
    /// lands on the first entry with the given user_key whose sequence
    /// is <= `sequence`, regardless of the stored entry's value type.
    pub fn lookup_key(user_key: Vec<u8>, sequence: SequenceNumber) -> Self {
        Self { user_key, sequence, value_type: ValueType::Seek }
    }
}

/// A complete key-value entry as stored internally.
#[derive(Debug, Clone)]
pub struct Entry {
    pub key: InternalKey,
    pub value: Vec<u8>, // empty for deletes
}
```

## InternalKey Encoding (on disk)

```mermaid
---
title: InternalKey Encoding (on disk)
---
packet-beta
  0-47: "user_key bytes (variable len)"
  48-111: "8-byte trailer (seq << 8 | val_type)"
```

The trailer packs sequence number and value type into a single u64:

- Bits [8..64]: sequence number (56 bits — enough for ~7.2 × 10^16 operations)
- Bits [0..8]: value type

## Comparator

```rust
/// Internal key comparison:
/// 1. Compare user_key in ascending byte order
/// 2. Compare sequence number in descending order (newer first)
/// 3. Compare value type in descending order
///
/// Both `Ord` and `PartialOrd` are hand-implemented to ensure consistency.
impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.user_key.cmp(&other.user_key)
            .then(self.sequence.cmp(&other.sequence).reverse())
            .then(self.value_type.cmp(&other.value_type).reverse())
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
```

## Configuration

```rust
/// Database configuration.
#[derive(Debug, Clone)]
pub struct Options {
    /// Maximum size of a single memtable before flushing (bytes).
    /// Default: 64 MiB
    pub memtable_size: usize,

    /// SSTable block size (uncompressed). Default: 4 KiB
    pub block_size: usize,

    /// Number of bits per key in bloom filter. Default: 10
    pub bloom_bits_per_key: usize,

    /// Maximum number of L0 files before triggering compaction. Default: 4
    pub l0_compaction_trigger: usize,

    /// Size ratio between levels. Default: 10
    pub level_size_multiplier: usize,

    /// Maximum number of levels. Default: 7
    pub max_levels: usize,

    /// Block cache capacity (bytes). Default: 64 MiB
    pub block_cache_capacity: usize,

    /// Maximum number of SSTable files kept open simultaneously (table cache
    /// capacity). Bounds file-descriptor usage; choose with headroom below the
    /// OS `ulimit -n`. Default: 1000
    pub max_open_files: usize,

    /// Whether to sync WAL on every write. Default: true
    pub sync_writes: bool,

    /// Compression algorithm for SSTable blocks. Default: None (initially)
    pub compression: CompressionType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionType {
    None,
    // Future: Snappy, Lz4, Zstd
}
```

## Block

A `Block` is a decoded, verified SSTable data block stored as owned bytes.
It is the unit of caching in the block cache and the unit of reading from SSTable files.

```rust
/// A decoded SSTable data block.
///
/// Contains the raw block bytes (after decompression and CRC verification)
/// plus the pre-parsed restart point offsets for binary search.
///
/// Stored in the block cache as `Bytes` so it can be cheaply cloned/shared.
#[derive(Debug, Clone)]
pub struct Block {
    /// The raw block data (entries + restart array + num_restarts).
    /// Backed by `Bytes` for cheap cloning and `IoBuf` compatibility.
    pub data: Bytes,
    /// Pre-parsed restart point offsets, extracted from the trailer.
    pub restarts: Vec<u32>,
}
```

The block cache, SSTable reader, and merge iterator all operate on this type.
On the read path, a `BufferRef` from the kernel pool is decoded/verified and
copied into a `Block` (backed by `Bytes`), then the `BufferRef` is returned
to the pool.
