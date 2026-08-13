//! Standalone TCP mode for the single-node Crave document database.
//!
//! [`DocumentClient`] provides the typed client surface. [`Server`] accepts
//! versioned frames and gives every connection one reusable document session.

pub mod client;
pub mod document_protocol;
pub mod protocol;
pub mod server;

#[doc(inline)]
pub use self::{
    client::{ClientConfig, ClientError, DocumentClient},
    document_protocol::{
        DocumentRequest, DocumentResponse, DocumentWireCodec, ErrorCode, WireError,
    },
    server::{CraveCodec, CraveFramer, Server, ServerConfig, ServerError, WireFrame},
};
