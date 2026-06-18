//! Data structures and algorithms for CompDB.
//!
//! This crate provides pure, I/O-free components including:
//! - MemTable (skip-list based sorted map)
//! - Bloom filter
//! - Block cache (LRU)
//! - Compaction logic (leveled)
//! - Shared types (InternalKey, ValueType, etc.)
