//! Standalone server mode for CraveDB.
//!
//! This module provides the wire protocol and TCP server
//! for running CraveDB as a standalone network-accessible database server.
//! All types in this module are gated behind the `remote` feature.

pub mod protocol;
pub mod server;
