//! CompDB: an LSM-tree key-value database built on compio.
//!
//! This is the top-level crate that integrates the I/O layer ([`compdb_io`])
//! and algorithm layer ([`compdb_algo`]) into a complete database engine,
//! exposing the public API for get, put, delete, scan, and batch operations.

pub mod cache;
pub mod compaction;
pub mod db;
pub mod db_iter;
pub mod iter;
pub mod merge_iter;
pub mod snapshot;
pub mod table_cache;

pub use cache::BlockCache;
pub use db::{Db, Error, WriteBatch};
pub use db_iter::DbIterator;
pub use iter::{AsyncKvIterator, SsTableIter};
pub use merge_iter::{IterSource, MemTableIteratorAdapter, MergeIterator, VecIterator};
pub use snapshot::Snapshot;
pub use table_cache::TableCache;
