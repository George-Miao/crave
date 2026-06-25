//! Crave is an embedded LSM-tree key-value database built on compio.
//!
//! The public API is intentionally small: open a [`Db`], configure it with
//! [`Options`], write with [`WriteBatch`], create point-in-time [`Snapshot`]s,
//! and scan with [`DbIterator`]. WAL handling, SSTables, caches, compaction,
//! and other storage internals remain private implementation details.
//!
//! # Example
//!
//! ```no_run
//! use crave::{Db, Options, WriteBatch};
//!
//! # async fn demo() -> Result<(), crave::Error> {
//! let db = Db::open("./example-db", Options::default()).await?;
//! db.put(b"hello", b"world").await?;
//!
//! let mut batch = WriteBatch::new();
//! batch.put(b"key1", b"value1");
//! batch.delete(b"old-key");
//! db.write(batch).await?;
//!
//! let value = db.get(b"hello").await?;
//! assert_eq!(value.as_deref(), Some(b"world".as_slice()));
//!
//! db.close().await?;
//! # Ok(())
//! # }
//! ```

mod algo;
mod engine;
mod io;

#[doc(inline)]
pub use self::{
    algo::types::Options,
    engine::db::{Db, Error, WriteBatch},
    engine::db_iter::DbIterator,
    engine::snapshot::Snapshot,
};
pub(crate) use self::{
    algo::{bloom, error, memtable, skiplist, types, varint},
    engine::{compaction, db, db_iter, iter, merge_iter, snapshot, table_cache},
    io::{block, manifest, sstable, util, wal},
};

#[cfg(feature = "remote")]
pub mod cli;
#[cfg(feature = "remote")]
pub mod remote;
