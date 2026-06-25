# Bloom Filter

## Purpose

Bloom filters are used to quickly determine if a key is *definitely not* in an SSTable, avoiding expensive disk reads for keys that don't exist.

## Design

Use a standard bloom filter with:

- Configurable bits per key (default: 10 → ~1% false positive rate)
- Number of hash functions: `k = bits_per_key * ln(2) ≈ bits_per_key * 0.69`
- Hash function: use a single hash (e.g., xxhash or FNV) with double-hashing technique to derive k probes

## Interface

```rust
/// Builder for constructing a bloom filter during SSTable creation.
pub struct BloomFilterBuilder {
    bits_per_key: usize,
    /// Full 64-bit hashes of added keys (split into two u32 halves during probing).
    keys: Vec<u64>,
}

impl BloomFilterBuilder {
    pub fn new(bits_per_key: usize) -> Self;

    /// Add a **user key** (not InternalKey) hash to the filter.
    /// The InternalKey trailer must be stripped before calling this.
    pub fn add_key(&mut self, key: &[u8]);

    /// Build the final filter bytes.
    pub fn finish(self) -> Vec<u8>;
}

/// A read-only bloom filter for querying.
pub struct BloomFilter {
    data: Vec<u8>,
    num_hash_functions: u8,
}

impl BloomFilter {
    /// Decode a bloom filter from bytes.
    pub fn from_bytes(data: Vec<u8>) -> Self;

    /// Check if a key *may* be in the set. The key must be a **user key**
    /// (InternalKey trailer stripped).
    /// Returns false → definitely not present.
    /// Returns true → possibly present (check SSTable).
    pub fn may_contain(&self, key: &[u8]) -> bool;
}
```

## Encoding

The bloom filter is stored as a meta block in the SSTable:

```mermaid
---
title: Bloom Filter Encoding
---
packet-beta
  0-63: "filter bits (variable length)"
  64-71: "k (1 byte)"
```

Where `k` is the number of hash functions.

## Hash Strategy

Use double-hashing to derive k hash positions from a single 64-bit hash:

```rust
fn bloom_hash(key: &[u8]) -> u64 { /* xxhash or similar */ }

/// `num_bits` is `data.len() * 8` (total bit count of the filter).
fn probe_positions(hash: u64, k: u8, num_bits: u32) -> impl Iterator<Item = u32> {
    let h1 = hash as u32;
    let h2 = (hash >> 32) as u32;
    (0..k).map(move |i| (h1.wrapping_add(h2.wrapping_mul(i as u32))) % num_bits)
}
```
