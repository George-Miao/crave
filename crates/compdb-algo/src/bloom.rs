//! Bloom filter for SSTable point-query acceleration.
//!
//! A bloom filter is a space-efficient probabilistic data structure that
//! answers set membership queries. It may produce false positives but never
//! false negatives.

use xxhash_rust::xxh3::xxh3_64;

/// Builder for constructing a bloom filter during SSTable creation.
///
/// Keys are hashed with xxh3 and stored as 64-bit hashes. When [`Self::finish`]
/// is called, the filter bitset is constructed using double-hashing.
#[derive(Debug)]
pub struct BloomFilterBuilder {
    bits_per_key: usize,
    /// Full 64-bit hashes of added keys.
    key_hashes: Vec<u64>,
}

impl BloomFilterBuilder {
    /// Create a new builder with the given bits-per-key setting.
    ///
    /// A value of 10 gives approximately 1% false positive rate.
    pub fn new(bits_per_key: usize) -> Self {
        Self {
            bits_per_key,
            key_hashes: Vec::new(),
        }
    }

    /// Add a **user key** hash to the filter.
    ///
    /// The caller must strip the InternalKey trailer before calling this.
    pub fn add_key(&mut self, key: &[u8]) {
        self.key_hashes.push(xxh3_64(key));
    }

    /// Build the final filter bytes.
    ///
    /// The format is: `filter_bits || k (1 byte)` where `k` is the number of
    /// hash functions.
    pub fn finish(self) -> Vec<u8> {
        let k = compute_k(self.bits_per_key);
        let num_bits = compute_num_bits(self.key_hashes.len(), self.bits_per_key);
        let num_bytes = num_bits / 8;

        let mut filter = vec![0u8; num_bytes as usize];

        for &hash in &self.key_hashes {
            for bit_pos in probe_positions(hash, k, num_bits) {
                filter[bit_pos as usize / 8] |= 1 << (bit_pos % 8);
            }
        }

        filter.push(k);
        filter
    }
}

/// A read-only bloom filter for point queries.
///
/// Returns `false` → key is definitely NOT present.
/// Returns `true` → key MAY be present (false positive possible).
#[derive(Debug)]
pub struct BloomFilter {
    /// The filter bitset.
    data: Vec<u8>,
    /// Number of hash functions (k).
    num_hash_functions: u8,
}

impl BloomFilter {
    /// Decode a bloom filter from its serialized bytes.
    ///
    /// The last byte is `k` (number of hash functions), the rest is the bitset.
    /// Returns `None` if the data is empty.
    pub fn from_bytes(mut data: Vec<u8>) -> Option<Self> {
        if data.is_empty() {
            return None;
        }
        let num_hash_functions = data.pop()?;
        Some(Self {
            data,
            num_hash_functions,
        })
    }

    /// Check if a **user key** may be in the set.
    ///
    /// The key must have the InternalKey trailer stripped.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.data.is_empty() {
            return false;
        }

        let num_bits = u32::try_from(self.data.len()).expect("bloom filter data too large") * 8;
        let hash = xxh3_64(key);

        for bit_pos in probe_positions(hash, self.num_hash_functions, num_bits) {
            if self.data[bit_pos as usize / 8] & (1 << (bit_pos % 8)) == 0 {
                return false;
            }
        }

        true
    }
}

/// Compute the number of hash functions `k` from bits-per-key.
///
/// `k = round(bits_per_key * ln(2))`, clamped to `[1, 30]`.
fn compute_k(bits_per_key: usize) -> u8 {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let k = (bits_per_key as f64 * 0.69).round() as u8;
    k.clamp(1, 30)
}

/// Compute the total number of bits for the filter.
///
/// `num_bits = max(key_count * bits_per_key, 64)`, rounded up to next multiple
/// of 8.
fn compute_num_bits(key_count: usize, bits_per_key: usize) -> u32 {
    let raw = u32::try_from((key_count * bits_per_key).max(64)).expect("bloom filter too large");
    // Round up to next multiple of 8.
    raw.div_ceil(8) * 8
}

/// Generate probe bit positions using double hashing.
///
/// Splits a 64-bit hash into two 32-bit halves and uses them to simulate `k`
/// independent hash functions.
fn probe_positions(hash: u64, k: u8, num_bits: u32) -> impl Iterator<Item = u32> {
    #[allow(clippy::cast_possible_truncation)]
    let h1 = hash as u32;
    #[allow(clippy::cast_possible_truncation)]
    let h2 = (hash >> 32) as u32;
    (0..k).map(move |i| h1.wrapping_add(h2.wrapping_mul(u32::from(i))) % num_bits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_filter() {
        let builder = BloomFilterBuilder::new(10);
        let data = builder.finish();
        let filter = BloomFilter::from_bytes(data).unwrap();

        assert!(!filter.may_contain(b"hello"));
        assert!(!filter.may_contain(b"world"));
        assert!(!filter.may_contain(b""));
    }

    #[test]
    fn single_key() {
        let mut builder = BloomFilterBuilder::new(10);
        builder.add_key(b"hello");
        let data = builder.finish();
        let filter = BloomFilter::from_bytes(data).unwrap();

        assert!(filter.may_contain(b"hello"));
    }

    #[test]
    fn multiple_keys() {
        let mut builder = BloomFilterBuilder::new(10);
        for i in 0..100u32 {
            builder.add_key(&i.to_le_bytes());
        }
        let data = builder.finish();
        let filter = BloomFilter::from_bytes(data).unwrap();

        for i in 0..100u32 {
            assert!(
                filter.may_contain(&i.to_le_bytes()),
                "key {i} should be present"
            );
        }
    }

    #[test]
    fn false_positive_rate() {
        let mut builder = BloomFilterBuilder::new(10);
        for i in 0..10_000u32 {
            builder.add_key(&i.to_le_bytes());
        }
        let data = builder.finish();
        let filter = BloomFilter::from_bytes(data).unwrap();

        // Test 10000 keys that were NOT added (offset by 10000).
        let false_positives = (10_000..20_000u32)
            .filter(|i| filter.may_contain(&i.to_le_bytes()))
            .count();

        let fp_rate = false_positives as f64 / 10_000.0;
        assert!(
            fp_rate < 0.02,
            "false positive rate {fp_rate:.4} exceeds 2%"
        );
    }

    #[test]
    fn from_bytes_roundtrip() {
        let mut builder = BloomFilterBuilder::new(10);
        let keys: Vec<Vec<u8>> = (0..50u32).map(|i| i.to_le_bytes().to_vec()).collect();
        for key in &keys {
            builder.add_key(key);
        }
        let data = builder.finish();
        let filter = BloomFilter::from_bytes(data).unwrap();

        for key in &keys {
            assert!(filter.may_contain(key));
        }
    }

    #[test]
    fn from_bytes_empty() {
        assert!(BloomFilter::from_bytes(vec![]).is_none());
    }

    #[test]
    fn bits_per_key_affects_size() {
        let build = |bits_per_key: usize| -> usize {
            let mut builder = BloomFilterBuilder::new(bits_per_key);
            for i in 0..100u32 {
                builder.add_key(&i.to_le_bytes());
            }
            builder.finish().len()
        };

        let size_5 = build(5);
        let size_10 = build(10);
        let size_20 = build(20);

        assert!(
            size_5 < size_10,
            "5 bpk ({size_5}) should be < 10 bpk ({size_10})"
        );
        assert!(
            size_10 < size_20,
            "10 bpk ({size_10}) should be < 20 bpk ({size_20})"
        );
    }
}
