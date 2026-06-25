//! CompDB: an LSM-tree key-value database built on compio.
//!
//! This is the top-level crate that integrates the I/O layer ([`compdb_io`])
//! and algorithm layer ([`compdb_algo`]) into a complete database engine,
//! exposing the public API for get, put, delete, scan, and batch operations.

pub mod db;

pub use db::{Db, Error, WriteBatch};
