//! Core types shared across the CraveDB engine.
//!
//! This module defines the fundamental data structures used throughout the
//! database: keys, entries, configuration, and block representations.

use std::{cmp::Ordering, fmt, num::NonZero};

use bytes::Bytes;

use crate::error::DecodeError;

/// Order-preserving internal-key encoding version.
const INTERNAL_KEY_ENCODING_V1: &[u8; 4] = b"CRK\x01";

/// Sequence number for MVCC ordering.
///
/// Monotonically increasing, assigned on each write. Uses `NonZero<u64>` for
/// niche optimization (`Option<SequenceNumber>` is 8 bytes). Sequence numbers
/// start at 1; 0 is reserved as the niche.
///
/// The ordered on-disk trailer stores the complement of the 56-bit sequence
/// number so bytewise comparison places newer versions first.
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

impl ValueType {
    /// Return the stable persisted discriminant.
    pub fn to_u8(self) -> u8 {
        match self {
            Self::Put => 1,
            Self::Delete => 2,
            Self::Seek => 255,
        }
    }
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

    /// Returns the encoded length in bytes.
    ///
    /// The format starts with a version marker. Zero bytes in the user key are
    /// escaped, then a two-byte terminator and an eight-byte ordered trailer
    /// are appended.
    pub fn encoded_len(&self) -> usize {
        self.user_key.len()
            + self.user_key.iter().filter(|&&byte| byte == 0).count()
            + INTERNAL_KEY_ENCODING_V1.len()
            + 10
    }

    /// Encode this internal key into its order-preserving on-disk form.
    ///
    /// The encoding starts with a fixed version marker. User-key zero bytes are
    /// escaped as `00 FF` and the key ends in `00 00`. The trailer stores the
    /// complemented sequence and value type in big-endian order. The resulting
    /// byte order is identical to [`Self::cmp`].
    pub fn encode_to(&self, buf: &mut Vec<u8>) {
        buf.reserve(self.encoded_len());
        buf.extend_from_slice(INTERNAL_KEY_ENCODING_V1);
        for &byte in &self.user_key {
            buf.push(byte);
            if byte == 0 {
                buf.push(0xFF);
            }
        }
        buf.extend_from_slice(&[0, 0]);

        let ordered_sequence = SequenceNumber::MAX - self.sequence.get();
        let ordered_value_type = u8::MAX - self.value_type.to_u8();
        let ordered_trailer = (ordered_sequence << 8) | u64::from(ordered_value_type);
        buf.extend_from_slice(&ordered_trailer.to_be_bytes());
    }

    /// Decode an internal key from a byte slice produced by
    /// [`Self::encode_to`].
    ///
    /// The former unversioned, unescaped, little-endian representation is
    /// incompatible and is explicitly rejected.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if the buffer is too short, has an unsupported
    /// encoding version, does not contain a valid ordered user-key encoding, or
    /// contains invalid trailer data.
    pub fn decode_from(buf: &[u8]) -> Result<Self, DecodeError> {
        const MIN_ENCODED_LEN: usize = INTERNAL_KEY_ENCODING_V1.len() + 10;
        const TRAILER_LEN: usize = 8;

        if buf.len() < MIN_ENCODED_LEN {
            return Err(DecodeError::BufferTooShort {
                expected: MIN_ENCODED_LEN,
                actual: buf.len(),
            });
        }

        if !buf.starts_with(INTERNAL_KEY_ENCODING_V1) {
            return Err(DecodeError::InvalidValueType { value: buf[0] });
        }

        let trailer_start = buf.len() - TRAILER_LEN;
        let encoded_user_key = &buf[INTERNAL_KEY_ENCODING_V1.len()..trailer_start];
        if !encoded_user_key.ends_with(&[0, 0]) {
            return Err(DecodeError::InvalidValueType {
                value: encoded_user_key[encoded_user_key.len() - 1],
            });
        }

        let mut user_key = Vec::with_capacity(encoded_user_key.len() - 2);
        let mut offset = 0;
        while offset < encoded_user_key.len() - 2 {
            let byte = encoded_user_key[offset];
            if byte != 0 {
                user_key.push(byte);
                offset += 1;
                continue;
            }

            if encoded_user_key[offset + 1] != 0xFF {
                return Err(DecodeError::InvalidValueType {
                    value: encoded_user_key[offset + 1],
                });
            }
            user_key.push(0);
            offset += 2;
        }

        let mut trailer_bytes = [0; TRAILER_LEN];
        trailer_bytes.copy_from_slice(&buf[trailer_start..]);
        let ordered_trailer = u64::from_be_bytes(trailer_bytes);
        let ordered_sequence = ordered_trailer >> 8;
        let sequence_raw = SequenceNumber::MAX - ordered_sequence;
        if sequence_raw == 0 {
            return Err(DecodeError::ZeroSequence);
        }
        let sequence = SequenceNumber::new(sequence_raw);
        let ordered_value_type = ordered_trailer.to_be_bytes()[TRAILER_LEN - 1];
        let value_type = ValueType::try_from(u8::MAX - ordered_value_type)?;

        Ok(Self {
            user_key,
            sequence,
            value_type,
        })
    }
}

/// A complete key-value entry as stored internally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The internal key (user key + sequence + value type).
    pub key: InternalKey,
    /// The value bytes. Empty for delete tombstones.
    pub value: Vec<u8>,
}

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

/// Compression algorithm for SSTable blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompressionType {
    /// No compression.
    #[default]
    None,
}

/// Database configuration.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// Maximum size of one user key in bytes. Default: 1 MiB.
    pub max_user_key_bytes: usize,

    /// Maximum size of one value in bytes. Default: 64 MiB.
    pub max_value_bytes: usize,

    /// Maximum number of entries in one atomic write batch. Default: 100,000.
    pub max_batch_entries: usize,

    /// Maximum encoded size of one atomic write batch. Default: 64 MiB.
    pub max_batch_bytes: usize,

    /// Maximum number of point-in-time snapshots held at once. Default: 1024.
    pub max_live_snapshots: usize,

    /// Maximum number of database cursors held at once. Default: 1024.
    pub max_live_cursors: usize,

    /// Maximum bytes staged by one transaction before commit. Default: 64 MiB.
    pub max_transaction_staged_bytes: usize,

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
        const MIB: usize = 1024 * 1024;

        Self {
            max_user_key_bytes: MIB,
            max_value_bytes: 64 * MIB,
            max_batch_entries: 100_000,
            max_batch_bytes: 64 * MIB,
            max_live_snapshots: 1024,
            max_live_cursors: 1024,
            max_transaction_staged_bytes: 64 * MIB,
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
        assert_eq!(buf.len(), 14);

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
                expected: 14,
                actual: 7
            })
        ));
    }

    #[test]
    fn encoded_order_matches_internal_key_order() {
        let user_keys = [
            Vec::new(),
            vec![0],
            vec![0, 0],
            b"a".to_vec(),
            b"a\0".to_vec(),
            b"a\0b".to_vec(),
            b"aa".to_vec(),
            vec![0x7F],
            vec![0xFF],
            vec![0xFF, 0],
        ];
        let sequences = [1, 2, 255, 256, 65_535, SequenceNumber::MAX];
        let value_types = [ValueType::Put, ValueType::Delete, ValueType::Seek];

        let mut keys = Vec::new();
        for user_key in user_keys {
            for sequence in sequences {
                for value_type in value_types {
                    keys.push(InternalKey {
                        user_key: user_key.clone(),
                        sequence: SequenceNumber::new(sequence),
                        value_type,
                    });
                }
            }
        }
        keys.push(keys[7].clone());
        keys.push(keys[7].clone());

        let mut expected = keys.clone();
        expected.sort();

        let mut encoded: Vec<Vec<u8>> = keys
            .iter()
            .map(|key| {
                let mut bytes = Vec::new();
                key.encode_to(&mut bytes);
                bytes
            })
            .collect();
        encoded.sort();
        let decoded: Vec<InternalKey> = encoded
            .iter()
            .map(|bytes| InternalKey::decode_from(bytes).unwrap())
            .collect();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn legacy_little_endian_internal_key_is_rejected() {
        let mut legacy = b"legacy".to_vec();
        legacy.extend_from_slice(&((7_u64 << 8) | 1).to_le_bytes());

        assert!(InternalKey::decode_from(&legacy).is_err());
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
        assert_eq!(opts.max_user_key_bytes, 1024 * 1024);
        assert_eq!(opts.max_value_bytes, 64 * 1024 * 1024);
        assert_eq!(opts.max_batch_entries, 100_000);
        assert_eq!(opts.max_batch_bytes, 64 * 1024 * 1024);
        assert_eq!(opts.max_live_snapshots, 1024);
        assert_eq!(opts.max_live_cursors, 1024);
        assert_eq!(opts.max_transaction_staged_bytes, 64 * 1024 * 1024);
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
