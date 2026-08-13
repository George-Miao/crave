//! SSTable block builder and reader with prefix compression.
//!
//! Blocks are the basic unit of storage in SSTables. Each block contains a
//! sequence of key-value entries with prefix compression, followed by a restart
//! point array for binary search.
//!
//! # Block Format
//!
//! ```text
//! entries || restart_offsets (4 bytes each, LE) || num_restarts (4 bytes LE)
//! ```
//!
//! # Entry Format (prefix compressed)
//!
//! ```text
//! shared_len (varint) | unshared_len (varint) | value_len (varint) | key_delta | value
//! ```
//!
//! At restart points, `shared_len = 0` and the full key is stored.

use bytes::Bytes;
use snafu::Snafu;

use crate::{
    error::DecodeError,
    types::Block,
    varint::{decode_varint_u32, encode_varint_u32},
};

/// Default interval between restart points.
const RESTART_INTERVAL: usize = 16;

/// Errors from block decoding operations.
#[derive(Debug, Snafu)]
pub enum BlockError {
    /// Block data is too short to contain a valid restart array.
    #[snafu(display("block too short: {len} bytes, need at least 4 for num_restarts"))]
    TooShort {
        /// The actual length of the block data.
        len: usize,
    },

    /// The restart array is malformed.
    #[snafu(display("invalid restart array: num_restarts={num_restarts}, data_len={data_len}"))]
    InvalidRestarts {
        /// The declared number of restart points.
        num_restarts: u32,
        /// The total data length.
        data_len: usize,
    },

    /// Failed to decode a varint in block entry.
    #[snafu(display("varint decode error in block: {source}"))]
    Varint {
        /// The underlying decode error.
        source: DecodeError,
    },
}

/// Builds an SSTable data block with prefix compression and restart points.
///
/// Keys must be added in sorted order. Every `restart_interval` entries, a full
/// key is stored (no prefix sharing) to enable binary search over restart
/// points.
#[derive(Debug)]
pub struct BlockBuilder {
    /// Accumulated block data (entries with prefix compression).
    buffer: Vec<u8>,
    /// Offsets of restart points within `buffer`.
    restarts: Vec<u32>,
    /// Number of entries since the last restart point.
    entries_since_restart: usize,
    /// The last key added (for computing shared prefix).
    last_key: Vec<u8>,
    /// Total number of entries.
    entry_count: usize,
    /// Restart interval (default: 16).
    restart_interval: usize,
}

impl Default for BlockBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockBuilder {
    /// Create a new block builder with the default restart interval (16).
    pub fn new() -> Self {
        Self::with_restart_interval(RESTART_INTERVAL)
    }

    /// Create a new block builder with a custom restart interval.
    ///
    /// # Panics
    ///
    /// Panics if `restart_interval` is 0.
    pub fn with_restart_interval(restart_interval: usize) -> Self {
        assert!(restart_interval > 0, "restart_interval must be > 0");
        Self {
            buffer: Vec::new(),
            restarts: vec![0], // First entry is always a restart point at offset 0.
            entries_since_restart: 0,
            last_key: Vec::new(),
            entry_count: 0,
            restart_interval,
        }
    }

    /// Add an encoded key and value to the block.
    ///
    /// The `key` is the full order-preserving [`crate::types::InternalKey`]
    /// encoding. Keys MUST be added in ascending bytewise order.
    pub fn add(&mut self, key: &[u8], value: &[u8]) {
        let shared = if self.entries_since_restart >= self.restart_interval {
            // Start a new restart point.
            // Block size is bounded by the target block size (typically 4 KiB),
            // so the buffer length always fits in u32.
            #[allow(clippy::cast_possible_truncation)]
            self.restarts.push(self.buffer.len() as u32);
            self.entries_since_restart = 0;
            0
        } else {
            // Compute shared prefix length with last key.
            shared_prefix_len(&self.last_key, key)
        };

        let unshared = key.len() - shared;
        let value_len = value.len();

        // Encode: shared_len | unshared_len | value_len | key_delta | value
        // Key and value lengths are bounded by block size (typically 4 KiB),
        // so they always fit in u32.
        #[allow(clippy::cast_possible_truncation)]
        encode_varint_u32(shared as u32, &mut self.buffer);
        #[allow(clippy::cast_possible_truncation)]
        encode_varint_u32(unshared as u32, &mut self.buffer);
        #[allow(clippy::cast_possible_truncation)]
        encode_varint_u32(value_len as u32, &mut self.buffer);
        self.buffer.extend_from_slice(&key[shared..]);
        self.buffer.extend_from_slice(value);

        // Update state.
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.entries_since_restart += 1;
        self.entry_count += 1;
    }

    /// Returns the current estimated size of the block (data + restarts +
    /// trailer).
    ///
    /// This is useful for deciding when a block is "full" based on target block
    /// size.
    pub fn estimated_size(&self) -> usize {
        // buffer + restart offsets (4 bytes each) + num_restarts (4 bytes)
        self.buffer.len() + self.restarts.len() * 4 + 4
    }

    /// Returns the number of entries added.
    #[cfg(test)]
    pub fn entry_count(&self) -> usize {
        self.entry_count
    }

    /// Returns true if no entries have been added.
    pub fn is_empty(&self) -> bool {
        self.entry_count == 0
    }

    /// Finish building the block. Returns raw block bytes.
    ///
    /// Format: `entries || restart_offsets (4 bytes each, LE) || num_restarts
    /// (4 bytes LE)`
    pub fn finish(mut self) -> Vec<u8> {
        // Append restart offsets.
        for &offset in &self.restarts {
            self.buffer.extend_from_slice(&offset.to_le_bytes());
        }
        // Append num_restarts.
        // Number of restart points is bounded by entries / restart_interval,
        // which is bounded by block size. Always fits in u32.
        #[allow(clippy::cast_possible_truncation)]
        let num_restarts = self.restarts.len() as u32;
        self.buffer.extend_from_slice(&num_restarts.to_le_bytes());
        self.buffer
    }

    /// Reset the builder for reuse without reallocating.
    #[cfg(test)]
    pub fn reset(&mut self) {
        self.buffer.clear();
        self.restarts.clear();
        self.restarts.push(0);
        self.entries_since_restart = 0;
        self.last_key.clear();
        self.entry_count = 0;
    }
}

/// Decode raw block bytes into a [`Block`].
///
/// Extracts the restart array from the trailer and returns the decoded block.
/// The input should be the raw block data (after CRC/compression verification).
///
/// # Errors
///
/// Returns [`BlockError::TooShort`] if the data is shorter than 4 bytes, or
/// [`BlockError::InvalidRestarts`] if the restart array metadata is
/// inconsistent.
pub fn decode_block(data: Bytes) -> Result<Block, BlockError> {
    let len = data.len();
    if len < 4 {
        return Err(BlockError::TooShort { len });
    }

    // Last 4 bytes: num_restarts (u32 LE).
    let num_restarts = u32::from_le_bytes(
        data[len - 4..len]
            .try_into()
            .expect("slice is exactly 4 bytes"),
    );

    // Validate that the restart array fits within the data.
    let restart_array_size = num_restarts as usize * 4 + 4; // offsets + num_restarts field
    if restart_array_size > len {
        return Err(BlockError::InvalidRestarts {
            num_restarts,
            data_len: len,
        });
    }

    // Parse restart offsets.
    let restarts_start = len - restart_array_size;
    let mut restarts = Vec::with_capacity(num_restarts as usize);
    for i in 0..num_restarts as usize {
        let offset = restarts_start + i * 4;
        let restart = u32::from_le_bytes(
            data[offset..offset + 4]
                .try_into()
                .expect("slice is exactly 4 bytes"),
        );
        restarts.push(restart);
    }

    Ok(Block { data, restarts })
}

/// Search for a key in a decoded block using restart-point binary search.
///
/// Returns the value if found, or `None` if not present.
/// The `target` is an encoded InternalKey (bytewise comparison).
pub fn block_search(block: &Block, target: &[u8]) -> Option<Vec<u8>> {
    let mut iter = BlockIter::new(block);
    iter.seek(target);
    // After seek, the iterator is positioned at the first key >= target.
    // Check if it's an exact match.
    let (key, value) = iter.next_entry()?;
    if key == target { Some(value) } else { None }
}

/// Iterator over entries in a block.
///
/// Supports sequential iteration and seeking via restart-point binary search.
#[derive(Debug)]
pub struct BlockIter {
    /// Raw block data (includes entries + restart trailer).
    data: Bytes,
    /// Pre-parsed restart point offsets.
    restarts: Vec<u32>,
    /// Current read offset within the data region.
    current_offset: usize,
    /// The reconstructed key at the current position.
    current_key: Vec<u8>,
    /// Offset just past the last entry (start of restart array).
    data_end: usize,
}

impl BlockIter {
    /// Create a new iterator over the given block.
    pub fn new(block: &Block) -> Self {
        let data_end = block
            .data
            .len()
            .saturating_sub(block.restarts.len() * 4 + 4);
        Self {
            data: block.data.clone(),
            restarts: block.restarts.clone(),
            current_offset: 0,
            current_key: Vec::new(),
            data_end,
        }
    }

    /// Advance to the next entry. Returns `(key, value)` or `None` when
    /// exhausted.
    pub fn next_entry(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if self.current_offset >= self.data_end {
            return None;
        }

        let buf = &self.data[self.current_offset..self.data_end];

        // Decode shared_len, unshared_len, value_len varints.
        let (shared_len, n1) = decode_varint_u32(buf).ok()?;
        let (unshared_len, n2) = decode_varint_u32(&buf[n1..]).ok()?;
        let (value_len, n3) = decode_varint_u32(&buf[n1 + n2..]).ok()?;

        let header_size = n1 + n2 + n3;
        let shared_len = shared_len as usize;
        let unshared_len = unshared_len as usize;
        let value_len = value_len as usize;

        let key_start = header_size;
        let value_start = key_start + unshared_len;
        let entry_end = value_start + value_len;

        if entry_end > buf.len() {
            return None;
        }

        // Reconstruct key: shared prefix from current_key + unshared delta.
        self.current_key.truncate(shared_len);
        self.current_key
            .extend_from_slice(&buf[key_start..key_start + unshared_len]);

        let value = buf[value_start..entry_end].to_vec();
        self.current_offset += entry_end;

        Some((self.current_key.clone(), value))
    }

    /// Seek to the first entry with key >= `target`.
    ///
    /// Uses binary search over restart points to find the starting position,
    /// then iterates linearly.
    pub fn seek(&mut self, target: &[u8]) {
        // Binary search restart points.
        let restart_idx = self.binary_search_restarts(target);

        // Position at the found restart point.
        let offset = self.restarts[restart_idx] as usize;
        self.current_offset = offset;
        self.current_key.clear();

        // Linear scan from restart point until we find key >= target.
        loop {
            let saved_offset = self.current_offset;
            let saved_key = self.current_key.clone();
            match self.next_entry() {
                Some((ref key, _)) if key.as_slice() < target => {
                    // Keep going.
                }
                Some(_) => {
                    // Found key >= target; rewind to this entry.
                    self.current_offset = saved_offset;
                    self.current_key = saved_key;
                    return;
                }
                None => {
                    // Exhausted; position at end.
                    return;
                }
            }
        }
    }

    /// Binary search restart points to find the last restart whose first key is
    /// <= target.
    fn binary_search_restarts(&self, target: &[u8]) -> usize {
        let mut lo = 0usize;
        let mut hi = self.restarts.len();

        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let key = self.decode_restart_key(mid);
            match key.as_slice().cmp(target) {
                std::cmp::Ordering::Less | std::cmp::Ordering::Equal => {
                    lo = mid + 1;
                }
                std::cmp::Ordering::Greater => {
                    hi = mid;
                }
            }
        }

        // lo is now the first restart point whose key > target.
        // We want the one before it (the last restart point whose key <= target).
        lo.saturating_sub(1)
    }

    /// Decode the first key at a given restart point.
    ///
    /// At restart points, `shared_len` is always 0, so the full key is stored.
    fn decode_restart_key(&self, restart_idx: usize) -> Vec<u8> {
        let offset = self.restarts[restart_idx] as usize;
        if offset >= self.data_end {
            return Vec::new();
        }
        let buf = &self.data[offset..self.data_end];

        // shared_len should be 0 at restart points.
        let Ok((_shared_len, n1)) = decode_varint_u32(buf) else {
            return Vec::new();
        };
        let Ok((unshared_len, n2)) = decode_varint_u32(&buf[n1..]) else {
            return Vec::new();
        };
        let Ok((_value_len, n3)) = decode_varint_u32(&buf[n1 + n2..]) else {
            return Vec::new();
        };

        let key_start = n1 + n2 + n3;
        let key_end = key_start + unshared_len as usize;
        if key_end > buf.len() {
            return Vec::new();
        }

        buf[key_start..key_end].to_vec()
    }
}

/// Compute the length of the shared prefix between two byte slices.
fn shared_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{InternalKey, SequenceNumber, ValueType};

    /// Build an order-preserving encoded internal key.
    fn make_key(user_key: &[u8], seq: u64) -> Vec<u8> {
        let key = InternalKey {
            user_key: user_key.to_vec(),
            sequence: SequenceNumber::new(seq),
            value_type: ValueType::Put,
        };
        let mut encoded = Vec::new();
        key.encode_to(&mut encoded);
        encoded
    }

    #[test]
    fn build_and_decode_roundtrip() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..20)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100 - i))
            .collect();

        for key in &keys {
            builder.add(key, b"value");
        }

        assert_eq!(builder.entry_count(), 20);
        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        // With restart_interval=4, we expect restart points at entries 0, 4, 8, 12, 16.
        assert_eq!(block.restarts.len(), 5);
    }

    #[test]
    fn prefix_compression() {
        let mut builder = BlockBuilder::with_restart_interval(16);
        // Keys with long shared prefix.
        let keys: Vec<Vec<u8>> = (0..10)
            .map(|i| make_key(format!("shared_prefix_key_{i:04}").as_bytes(), 100 - i))
            .collect();

        let uncompressed_size: usize = keys.iter().map(|k| k.len() + b"val".len()).sum::<usize>();

        for key in &keys {
            builder.add(key, b"val");
        }

        let raw = builder.finish();
        // The compressed block data (minus trailer) should be smaller than
        // uncompressed.
        let data_portion = raw.len() - (4 + 4); // minus restart array
        assert!(
            data_portion < uncompressed_size,
            "expected prefix compression savings: data={data_portion} vs \
             uncompressed={uncompressed_size}"
        );
    }

    #[test]
    fn block_search_found() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..16)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100 - i))
            .collect();

        for key in &keys {
            builder.add(key, format!("value_{}", key.len()).as_bytes());
        }

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        // Search for middle key.
        let target = &keys[8];
        let result = block_search(&block, target);
        assert!(result.is_some());
        assert_eq!(
            result.unwrap(),
            format!("value_{}", target.len()).as_bytes()
        );
    }

    #[test]
    fn block_search_not_found() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..10)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100))
            .collect();

        for key in &keys {
            builder.add(key, b"v");
        }

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        // Search for a key that doesn't exist.
        let missing = make_key(b"key_9999", 100);
        assert_eq!(block_search(&block, &missing), None);
    }

    #[test]
    fn block_iter_order() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..20)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100 - i))
            .collect();

        for key in &keys {
            builder.add(key, b"v");
        }

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();
        let mut iter = BlockIter::new(&block);

        let mut prev: Option<Vec<u8>> = None;
        let mut count = 0;
        while let Some((key, _)) = iter.next_entry() {
            if let Some(ref p) = prev {
                assert!(p.as_slice() < key.as_slice(), "keys not in sorted order");
            }
            prev = Some(key);
            count += 1;
        }
        assert_eq!(count, 20);
    }

    #[test]
    fn block_iteration_and_seek_follow_internal_key_order() {
        let mut keys = Vec::new();
        for user_key in [
            Vec::new(),
            vec![0],
            b"a".to_vec(),
            b"a\0".to_vec(),
            b"aa".to_vec(),
            vec![0xFF],
        ] {
            for sequence in [1, 2, 255, SequenceNumber::MAX] {
                for value_type in [ValueType::Put, ValueType::Delete] {
                    keys.push(InternalKey {
                        user_key: user_key.clone(),
                        sequence: SequenceNumber::new(sequence),
                        value_type,
                    });
                }
            }
        }
        keys.push(keys[5].clone());
        keys.sort();

        let encoded: Vec<Vec<u8>> = keys
            .iter()
            .map(|key| {
                let mut bytes = Vec::new();
                key.encode_to(&mut bytes);
                bytes
            })
            .collect();
        let mut builder = BlockBuilder::with_restart_interval(3);
        for key in &encoded {
            builder.add(key, b"value");
        }

        let block = decode_block(Bytes::from(builder.finish())).unwrap();
        let mut iter = BlockIter::new(&block);
        let mut decoded = Vec::new();
        while let Some((key, _)) = iter.next_entry() {
            decoded.push(InternalKey::decode_from(&key).unwrap());
        }
        assert_eq!(decoded, keys);

        for target in encoded.iter().step_by(5) {
            iter.seek(target);
            let (found, _) = iter.next_entry().unwrap();
            assert_eq!(&found, target);
        }
    }

    #[test]
    fn block_iter_seek() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..20)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100 - i))
            .collect();

        for key in &keys {
            builder.add(key, b"v");
        }

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();
        let mut iter = BlockIter::new(&block);

        // Seek to key_0010 (index 10).
        let target = &keys[10];
        iter.seek(target);
        let (found_key, _) = iter.next_entry().unwrap();
        assert_eq!(found_key, *target);
    }

    #[test]
    fn restart_points() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let keys: Vec<Vec<u8>> = (0..16)
            .map(|i| make_key(format!("key_{i:04}").as_bytes(), 100 - i))
            .collect();

        for key in &keys {
            builder.add(key, b"v");
        }

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        // 16 entries with interval 4: restart at 0, 4, 8, 12 → 4 points.
        assert_eq!(block.restarts.len(), 4);
        // First restart is always 0.
        assert_eq!(block.restarts[0], 0);
    }

    #[test]
    fn empty_block() {
        let builder = BlockBuilder::new();
        assert!(builder.is_empty());
        assert_eq!(builder.entry_count(), 0);

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        // Even an empty block has the initial restart point at offset 0.
        assert_eq!(block.restarts.len(), 1);
        assert_eq!(block.restarts[0], 0);

        // Iterator yields nothing.
        let mut iter = BlockIter::new(&block);
        assert!(iter.next_entry().is_none());
    }

    #[test]
    fn single_entry_block() {
        let mut builder = BlockBuilder::new();
        let key = make_key(b"only_key", 1);
        builder.add(&key, b"only_value");

        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();

        let result = block_search(&block, &key);
        assert_eq!(result, Some(b"only_value".to_vec()));
    }

    #[test]
    fn decode_block_too_short() {
        let result = decode_block(Bytes::from_static(&[0, 1, 2]));
        assert!(matches!(result, Err(BlockError::TooShort { len: 3 })));
    }

    #[test]
    fn decode_block_invalid_restarts() {
        // Claim 1000 restarts in only 8 bytes of data.
        let mut data = vec![0u8; 4];
        data.extend_from_slice(&1000u32.to_le_bytes());
        let result = decode_block(Bytes::from(data));
        assert!(matches!(result, Err(BlockError::InvalidRestarts { .. })));
    }

    #[test]
    fn builder_reset() {
        let mut builder = BlockBuilder::with_restart_interval(4);
        let key = make_key(b"key", 1);
        builder.add(&key, b"value");
        assert_eq!(builder.entry_count(), 1);

        builder.reset();
        assert!(builder.is_empty());
        assert_eq!(builder.entry_count(), 0);

        // Can reuse after reset.
        builder.add(&key, b"value2");
        assert_eq!(builder.entry_count(), 1);
        let raw = builder.finish();
        let block = decode_block(Bytes::from(raw)).unwrap();
        assert_eq!(block_search(&block, &key), Some(b"value2".to_vec()));
    }
}
