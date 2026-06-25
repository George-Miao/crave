//! Core types shared across the CraveDB engine.
//!
//! This module defines the fundamental data structures used throughout the
//! database: keys, entries, configuration, and block representations.

use std::{cmp::Ordering, fmt, num::NonZero};

use bytes::Bytes;

use crate::error::DecodeError;

// ---------------------------------------------------------------------------
// SequenceNumber
// ---------------------------------------------------------------------------

/// Sequence number for MVCC ordering.
///
/// Monotonically increasing, assigned on each write. Uses `NonZero<u64>` for
/// niche optimization (`Option<SequenceNumber>` is 8 bytes). Sequence numbers
/// start at 1; 0 is reserved as the niche.
///
/// The on-disk trailer encodes the sequence in 56 bits (`seq << 8 | val_type`),
/// so the maximum valid sequence number is 2^56 − 1 (~7.2 × 10^16).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceNumber(NonZero<u64>);

impl SequenceNumber {
    /// Maximum sequence number representable in the 56-bit on-disk trailer.
    pub const MAX: u64 = (1 << 56) - 1;

    /// Create a new sequence number.
    ///
    /// # Panics
    ///
    /// Panics if `n` is 0 or exceeds [`Self::MAX`].
    pub fn new(n: u64) -> Self {
        assert!(n > 0, "sequence number must be non-zero");
        assert!(
            n <= Self::MAX,
            "sequence number {n} exceeds maximum {}",
            Self::MAX
        );
        // SAFETY: we just asserted n > 0
        Self(NonZero::new(n).expect("already verified non-zero"))
    }

    /// Returns the underlying `u64` value.
    pub fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

// ---------------------------------------------------------------------------
// ValueType
// ---------------------------------------------------------------------------

/// Distinguishes puts from deletes in the log/SSTable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum ValueType {
    /// A put operation (key has a value).
    Put    = 1,
    /// A delete (tombstone).
    Delete = 2,
    /// Seek sentinel — NOT stored on disk or in the WAL.
    ///
    /// Used exclusively to construct lookup keys for point queries. Because the
    /// comparator sorts value_type DESC, a lookup key `(user_key, seq, Seek)`
    /// lands on the first entry with that user_key and seq ≤ the target,
    /// regardless of stored type.
    ///
    /// Must remain the highest-valued variant so the seek lands correctly.
    Seek   = 255,
}

impl TryFrom<u8> for ValueType {
    type Error = DecodeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Put),
            2 => Ok(Self::Delete),
            255 => Ok(Self::Seek),
            other => Err(DecodeError::InvalidValueType { value: other }),
        }
    }
}

// ---------------------------------------------------------------------------
// InternalKey
// ---------------------------------------------------------------------------

/// Internal key used throughout the engine.
///
/// Combines user key + sequence number + value type.
///
/// Ordering: user_key ASC, sequence_number DESC, value_type DESC (newest
/// version of a key sorts first among same user keys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalKey {
    /// The user-supplied key bytes.
    pub user_key: Vec<u8>,
    /// The MVCC sequence number.
    pub sequence: SequenceNumber,
    /// Whether this entry is a put or delete.
    pub value_type: ValueType,
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.user_key
            .cmp(&other.user_key)
            .then(self.sequence.cmp(&other.sequence).reverse())
            .then(self.value_type.cmp(&other.value_type).reverse())
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl InternalKey {
    /// Construct a lookup key for point queries.
    ///
    /// Uses [`ValueType::Seek`] (the maximum type value) so that the seek lands
    /// on the first entry with the given user_key whose sequence is ≤
    /// `sequence`, regardless of the stored entry's value type.
    pub fn lookup_key(user_key: Vec<u8>, sequence: SequenceNumber) -> Self {
        Self {
            user_key,
            sequence,
            value_type: ValueType::Seek,
        }
    }

    /// Encode the 8-byte trailer: `(sequence << 8) | (value_type as u64)`.
    pub fn encode_trailer(&self) -> u64 {
        (self.sequence.get() << 8) | (self.value_type as u64)
    }

    /// Decode a trailer into its sequence number and value type components.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if the sequence number is zero, exceeds the
    /// 56-bit maximum, or the value type discriminant is invalid.
    pub fn decode_trailer(trailer: u64) -> Result<(SequenceNumber, ValueType), DecodeError> {
        let seq_raw = trailer >> 8;
        let vt_raw = (trailer & 0xFF) as u8;

        if seq_raw == 0 {
            return Err(DecodeError::ZeroSequence);
        }
        if seq_raw > SequenceNumber::MAX {
            return Err(DecodeError::SequenceOverflow {
                value: seq_raw,
                max: SequenceNumber::MAX,
            });
        }

        let seq = SequenceNumber::new(seq_raw);
        let vt = ValueType::try_from(vt_raw)?;
        Ok((seq, vt))
    }

    /// Returns the encoded length in bytes: user_key length + 8 (trailer).
    pub fn encoded_len(&self) -> usize {
        self.user_key.len() + 8
    }

    /// Encode this internal key by appending user_key bytes followed by the
    /// 8-byte little-endian trailer to `buf`.
    pub fn encode_to(&self, buf: &mut Vec<u8>) {
        buf.reserve(self.encoded_len());
        buf.extend_from_slice(&self.user_key);
        buf.extend_from_slice(&self.encode_trailer().to_le_bytes());
    }

    /// Decode an internal key from a byte slice produced by
    /// [`Self::encode_to`].
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if the buffer is too short or contains invalid
    /// trailer data.
    pub fn decode_from(buf: &[u8]) -> Result<Self, DecodeError> {
        if buf.len() < 8 {
            return Err(DecodeError::BufferTooShort {
                expected: 8,
                actual: buf.len(),
            });
        }

        let trailer_start = buf.len() - 8;
        let user_key = buf[..trailer_start].to_vec();
        let trailer = u64::from_le_bytes(
            buf[trailer_start..]
                .try_into()
                .expect("slice is exactly 8 bytes"),
        );

        let (sequence, value_type) = Self::decode_trailer(trailer)?;
        Ok(Self {
            user_key,
            sequence,
            value_type,
        })
    }
}

// ---------------------------------------------------------------------------
// Entry
// ---------------------------------------------------------------------------

/// A complete key-value entry as stored internally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The internal key (user key + sequence + value type).
    pub key: InternalKey,
    /// The value bytes. Empty for delete tombstones.
    pub value: Vec<u8>,
}

// ---------------------------------------------------------------------------
// LookupResult
// ---------------------------------------------------------------------------

/// Result of a point-lookup operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupResult {
    /// The key was found with the given value.
    Found(Vec<u8>),
    /// A delete tombstone was found for this key.
    Deleted,
    /// The key is not present.
    NotFound,
}

// ---------------------------------------------------------------------------
// CompressionType
// ---------------------------------------------------------------------------

/// Compression algorithm for SSTable blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompressionType {
    /// No compression.
    #[default]
    None,
}

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

/// Database configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// Maximum size of a single memtable before flushing (bytes). Default: 64
    /// MiB.
    pub memtable_size: usize,

    /// SSTable block size (uncompressed). Default: 4 KiB.
    pub block_size: usize,

    /// Number of bits per key in bloom filter. Default: 10.
    pub bloom_bits_per_key: usize,

    /// Maximum number of L0 files before triggering compaction. Default: 4.
    pub l0_compaction_trigger: usize,

    /// Size ratio between levels. Default: 10.
    pub level_size_multiplier: usize,

    /// Maximum number of levels. Default: 7.
    pub max_levels: usize,

    /// Block cache capacity (bytes). Default: 64 MiB.
    pub block_cache_capacity: usize,

    /// Maximum number of SSTable files kept open simultaneously (table cache
    /// capacity). Bounds file-descriptor usage; choose with headroom below
    /// the OS `ulimit -n`. Default: 1000.
    pub max_open_files: usize,

    /// Whether to sync WAL on every write. Default: true.
    pub sync_writes: bool,

    /// Compression algorithm for SSTable blocks. Default: None.
    pub compression: CompressionType,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memtable_size: 64 * 1024 * 1024,
            block_size: 4 * 1024,
            bloom_bits_per_key: 10,
            l0_compaction_trigger: 4,
            level_size_multiplier: 10,
            max_levels: 7,
            block_cache_capacity: 64 * 1024 * 1024,
            max_open_files: 1000,
            sync_writes: true,
            compression: CompressionType::None,
        }
    }
}

// ---------------------------------------------------------------------------
// Block
// ---------------------------------------------------------------------------

/// A decoded SSTable data block.
///
/// Contains the raw block bytes (after decompression and CRC verification) plus
/// the pre-parsed restart point offsets for binary search.
///
/// Stored in the block cache as [`Bytes`] so it can be cheaply cloned/shared.
#[derive(Debug, Clone)]
pub struct Block {
    /// The raw block data (entries + restart array + num_restarts). Backed by
    /// [`Bytes`] for cheap cloning and shared ownership.
    pub data: Bytes,
    /// Pre-parsed restart point offsets, extracted from the trailer.
    pub restarts: Vec<u32>,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -- SequenceNumber tests --

    #[test]
    fn sequence_number_valid() {
        let one = SequenceNumber::new(1);
        assert_eq!(one.get(), 1);

        let max = SequenceNumber::new(SequenceNumber::MAX);
        assert_eq!(max.get(), SequenceNumber::MAX);
    }

    #[test]
    #[should_panic(expected = "non-zero")]
    fn sequence_number_zero_panics() {
        SequenceNumber::new(0);
    }

    #[test]
    #[should_panic(expected = "exceeds maximum")]
    fn sequence_number_overflow_panics() {
        SequenceNumber::new(SequenceNumber::MAX + 1);
    }

    // -- ValueType tests --

    #[test]
    fn value_type_round_trip() {
        assert_eq!(ValueType::try_from(1).unwrap(), ValueType::Put);
        assert_eq!(ValueType::try_from(2).unwrap(), ValueType::Delete);
        assert_eq!(ValueType::try_from(255).unwrap(), ValueType::Seek);
    }

    #[test]
    fn value_type_invalid() {
        assert!(ValueType::try_from(0).is_err());
        assert!(ValueType::try_from(3).is_err());
        assert!(ValueType::try_from(128).is_err());
    }

    // -- InternalKey ordering tests --

    #[test]
    fn internal_key_ordering_same_user_key_seq_desc() {
        let k1 = InternalKey {
            user_key: b"hello".to_vec(),
            sequence: SequenceNumber::new(10),
            value_type: ValueType::Put,
        };
        let k2 = InternalKey {
            user_key: b"hello".to_vec(),
            sequence: SequenceNumber::new(5),
            value_type: ValueType::Put,
        };
        // Higher sequence sorts first (less)
        assert!(k1 < k2);
    }

    #[test]
    fn internal_key_ordering_same_user_key_value_type_desc() {
        let k1 = InternalKey {
            user_key: b"hello".to_vec(),
            sequence: SequenceNumber::new(10),
            value_type: ValueType::Delete, // 2
        };
        let k2 = InternalKey {
            user_key: b"hello".to_vec(),
            sequence: SequenceNumber::new(10),
            value_type: ValueType::Put, // 1
        };
        // Higher value_type sorts first (less)
        assert!(k1 < k2);
    }

    #[test]
    fn internal_key_ordering_different_user_keys() {
        let k1 = InternalKey {
            user_key: b"aaa".to_vec(),
            sequence: SequenceNumber::new(1),
            value_type: ValueType::Put,
        };
        let k2 = InternalKey {
            user_key: b"bbb".to_vec(),
            sequence: SequenceNumber::new(100),
            value_type: ValueType::Put,
        };
        // user_key ASC
        assert!(k1 < k2);
    }

    // -- InternalKey encode/decode --

    #[test]
    fn internal_key_encode_decode_round_trip() {
        let key = InternalKey {
            user_key: b"test_key".to_vec(),
            sequence: SequenceNumber::new(42),
            value_type: ValueType::Put,
        };

        let mut buf = Vec::new();
        key.encode_to(&mut buf);
        assert_eq!(buf.len(), key.encoded_len());

        let decoded = InternalKey::decode_from(&buf).unwrap();
        assert_eq!(decoded, key);
    }

    #[test]
    fn internal_key_encode_decode_empty_user_key() {
        let key = InternalKey {
            user_key: Vec::new(),
            sequence: SequenceNumber::new(1),
            value_type: ValueType::Delete,
        };

        let mut buf = Vec::new();
        key.encode_to(&mut buf);
        assert_eq!(buf.len(), 8);

        let decoded = InternalKey::decode_from(&buf).unwrap();
        assert_eq!(decoded, key);
    }

    #[test]
    fn internal_key_decode_too_short() {
        let buf = [0u8; 7];
        let result = InternalKey::decode_from(&buf);
        assert!(matches!(
            result,
            Err(DecodeError::BufferTooShort {
                expected: 8,
                actual: 7
            })
        ));
    }

    // -- lookup_key --

    #[test]
    fn internal_key_lookup_key_uses_seek() {
        let lk = InternalKey::lookup_key(b"foo".to_vec(), SequenceNumber::new(99));
        assert_eq!(lk.user_key, b"foo");
        assert_eq!(lk.sequence.get(), 99);
        assert_eq!(lk.value_type, ValueType::Seek);
    }

    // -- Options default --

    #[test]
    fn options_default_values() {
        let opts = Options::default();
        assert_eq!(opts.memtable_size, 64 * 1024 * 1024);
        assert_eq!(opts.block_size, 4 * 1024);
        assert_eq!(opts.bloom_bits_per_key, 10);
        assert_eq!(opts.l0_compaction_trigger, 4);
        assert_eq!(opts.level_size_multiplier, 10);
        assert_eq!(opts.max_levels, 7);
        assert_eq!(opts.block_cache_capacity, 64 * 1024 * 1024);
        assert_eq!(opts.max_open_files, 1000);
        assert!(opts.sync_writes);
        assert_eq!(opts.compression, CompressionType::None);
    }

    // -- LookupResult --

    #[test]
    fn lookup_result_variants() {
        let found = LookupResult::Found(b"value".to_vec());
        let deleted = LookupResult::Deleted;
        let not_found = LookupResult::NotFound;

        assert_eq!(found, LookupResult::Found(b"value".to_vec()));
        assert_ne!(found, deleted);
        assert_ne!(deleted, not_found);
    }
}
