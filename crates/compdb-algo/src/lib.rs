//! Data structures and algorithms for CompDB.
//!
//! This crate provides pure, I/O-free components including:
//! - MemTable (skip-list based sorted map)
//! - Bloom filter
//! - Block cache (LRU)
//! - Compaction logic (leveled)
//! - Shared types (InternalKey, ValueType, etc.)

pub mod types;

pub mod error;

pub mod varint;

pub(crate) mod skiplist;

pub mod memtable;

pub mod bloom;

pub mod cache;
