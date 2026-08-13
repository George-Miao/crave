//! Wire protocol types and codec for the CraveDB binary protocol.
//!
//! This module defines the frame format, opcodes, and payload structures with
//! big-endian byte order. Version 2 adds typed document operations while
//! retaining the original key-value frame layout.

use deku::prelude::*;

/// Current frame protocol version.
pub const PROTOCOL_VERSION: u8 = 0x02;

/// Header size in bytes.
pub const HEADER_SIZE: usize = 16;

/// Maximum body size (256 MiB).
pub const MAX_BODY_SIZE: u32 = 256 * 1024 * 1024;

/// Maximum key size (64 KiB).
pub const MAX_KEY_SIZE: u16 = u16::MAX;

/// Maximum concurrent iterators per connection.
pub const MAX_ITERATORS_PER_CONNECTION: usize = 64;

/// Capability bits advertised in [`HelloResponse`].
pub mod capability {
    /// Server supports zstd body compression.
    pub const COMPRESS_ZSTD: u32 = 1 << 0;
    /// Server supports snapshot operations.
    pub const SNAPSHOT: u32 = 1 << 1;
    /// Server supports pipelined requests.
    pub const PIPELINE: u32 = 1 << 2;
    /// Server supports typed document commands.
    pub const DOCUMENT: u32 = 1 << 3;
    /// Server supports explicit document transactions.
    pub const TRANSACTIONS: u32 = 1 << 4;
    /// Server supports bounded document cursors.
    pub const CURSORS: u32 = 1 << 5;
    /// Server supports cancellation of active document requests.
    pub const CANCELLATION: u32 = 1 << 6;
    /// Server enforces request timeouts.
    pub const TIMEOUTS: u32 = 1 << 7;
    /// Server returns typed structured error payloads.
    pub const STRUCTURED_ERRORS: u32 = 1 << 8;
}

/// Header flag constants.
pub mod flags {
    /// Client expects to pipeline additional requests without waiting for
    /// responses.
    pub const PIPELINE: u8 = 0x80;
    /// Body payload is zstd-compressed.
    pub const COMPRESS: u8 = 0x40;
    /// Operation uses a snapshot (snapshot ID in body prefix).
    pub const SNAPSHOT: u8 = 0x20;
}

/// Magic byte identifying a frame as a request or response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    id_type = "u8",
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
pub enum Magic {
    /// Client request frame.
    #[deku(id = 0xC0)]
    Request,
    /// Server response frame.
    #[deku(id = 0xC1)]
    Response,
}

/// Command opcode identifying the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    id_type = "u8",
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
#[repr(u8)]
pub enum Opcode {
    /// Fetch value for a key.
    Get                 = 0x01,
    /// Insert or update a key-value pair.
    Put                 = 0x02,
    /// Delete (tombstone) a key.
    Delete              = 0x03,
    /// Atomic batch of puts and deletes.
    WriteBatch          = 0x04,
    /// Open an iterator over a key range.
    Scan                = 0x05,
    /// Fetch next entries from an open iterator.
    ScanNext            = 0x06,
    /// Close a server-side iterator.
    ScanClose           = 0x07,
    /// Create a snapshot.
    SnapshotOpen        = 0x08,
    /// Release a snapshot.
    SnapshotClose       = 0x09,
    /// Force memtable flush.
    Flush               = 0x0A,
    /// Keepalive / latency probe.
    Ping                = 0x0B,
    /// Connection handshake.
    Hello               = 0x0C,
    /// Graceful connection shutdown.
    Close               = 0x0D,
    /// Executes one typed document command.
    DocumentCommand     = 0x20,
    /// Begins an explicit document transaction.
    TransactionBegin    = 0x21,
    /// Commits the active document transaction.
    TransactionCommit   = 0x22,
    /// Rolls back the active document transaction.
    TransactionRollback = 0x23,
    /// Opens a bounded document cursor.
    CursorOpen          = 0x24,
    /// Fetches the next batch from a document cursor.
    CursorNext          = 0x25,
    /// Closes a document cursor.
    CursorClose         = 0x26,
    /// Cancels one active request by request identifier.
    Cancel              = 0x27,
}

/// Response status code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    id_type = "u8",
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
#[repr(u8)]
pub enum Status {
    /// Success.
    Ok                 = 0x00,
    /// Key does not exist.
    NotFound           = 0x01,
    /// Malformed request.
    InvalidArgument    = 0x02,
    /// Database corruption detected.
    Corruption         = 0x03,
    /// I/O failure.
    IoError            = 0x04,
    /// Database is shutting down.
    Closed             = 0x05,
    /// Internal server error (body contains UTF-8 message).
    ServerError        = 0x06,
    /// The peer requested an unsupported protocol or payload version.
    UnsupportedVersion = 0x07,
    /// A transaction or uniqueness condition conflicted.
    Conflict           = 0x08,
    /// A configured resource bound was exceeded.
    ResourceExhausted  = 0x09,
    /// The request is not valid in the current session state.
    InvalidState       = 0x0A,
    /// The request exceeded its execution deadline.
    Timeout            = 0x0B,
    /// The request was cancelled before completion.
    Cancelled          = 0x0C,
}

/// Fixed 16-byte frame header.
///
/// Every message (request or response) begins with this header, followed
/// by `body_length` bytes of payload.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct FrameHeader {
    /// Identifies the frame as request or response.
    pub magic: Magic,
    /// Bit flags (see [`flags`] module).
    pub flags: u8,
    /// Command opcode.
    pub opcode: Opcode,
    /// Response status (zero in requests).
    pub status: Status,
    /// Byte length of the body following the header.
    pub body_length: u32,
    /// Client-assigned opaque identifier, echoed in the response.
    pub request_id: u32,
    /// Byte length of the key within the body.
    pub key_length: u16,
    /// Reserved for future use (must be zero).
    pub reserved: u16,
}

/// Batch entry type discriminator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    id_type = "u8",
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
pub enum BatchEntryType {
    /// A put operation within a batch.
    Put    = 0x01,
    /// A delete operation within a batch.
    Delete = 0x02,
}

/// A single entry within a [`BatchPayload`].
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
pub struct BatchEntry {
    /// Whether this entry is a put or delete.
    pub entry_type: BatchEntryType,
    /// Length of the key in bytes.
    #[deku(update = "self.key.len()")]
    pub key_len: u16,
    /// The key bytes.
    #[deku(count = "key_len")]
    pub key: Vec<u8>,
    /// Length of the value in bytes (only present for Put entries).
    #[deku(cond = "*entry_type == BatchEntryType::Put", default = "0")]
    #[deku(update = "self.value.len()")]
    pub value_len: u32,
    /// The value bytes (only present for Put entries).
    #[deku(cond = "*entry_type == BatchEntryType::Put", count = "value_len")]
    pub value: Vec<u8>,
}

/// Payload for a [`Opcode::WriteBatch`] request.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct BatchPayload {
    /// Number of entries in the batch.
    #[deku(update = "self.entries.len()")]
    pub entry_count: u32,
    /// The batch entries.
    #[deku(count = "entry_count")]
    pub entries: Vec<BatchEntry>,
}

/// Descriptor for a [`Opcode::Scan`] request.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct ScanDescriptor {
    /// Snapshot ID (0 for current state).
    pub snapshot_id: u64,
    /// Length of the start bound.
    #[deku(update = "self.start.len()")]
    pub start_len: u16,
    /// Inclusive lower bound (empty = beginning).
    #[deku(count = "start_len")]
    pub start: Vec<u8>,
    /// Length of the end bound.
    #[deku(update = "self.end.len()")]
    pub end_len: u16,
    /// Exclusive upper bound (empty = unbounded).
    #[deku(count = "end_len")]
    pub end: Vec<u8>,
    /// Max entries per `ScanNext` batch (0 = server default).
    pub limit: u32,
}

/// A single key-value entry in scan results.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(
    ctx = "endian: deku::ctx::Endian",
    ctx_default = "deku::ctx::Endian::Big",
    endian = "endian"
)]
pub struct ScanEntry {
    /// Length of the key.
    #[deku(update = "self.key.len()")]
    pub key_len: u16,
    /// The key bytes.
    #[deku(count = "key_len")]
    pub key: Vec<u8>,
    /// Length of the value.
    #[deku(update = "self.value.len()")]
    pub value_len: u32,
    /// The value bytes.
    #[deku(count = "value_len")]
    pub value: Vec<u8>,
}

/// Request payload for [`Opcode::ScanNext`].
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct ScanNextRequest {
    /// Server-assigned iterator handle.
    pub iter_id: u32,
    /// Maximum entries to return in this batch.
    pub count: u32,
}

/// Response payload for [`Opcode::ScanNext`].
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct ScanNextResponse {
    /// `0x01` if more entries remain, `0x00` if exhausted.
    pub has_more: u8,
    /// Number of entries in this response.
    #[deku(update = "self.entries.len()")]
    pub entry_count: u32,
    /// The scan result entries.
    #[deku(count = "entry_count")]
    pub entries: Vec<ScanEntry>,
}

/// Request payload for [`Opcode::Hello`].
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct HelloRequest {
    /// Client's requested protocol version.
    pub protocol_version: u8,
    /// Length of the client name string.
    #[deku(update = "self.client_name.len()")]
    pub client_name_len: u8,
    /// UTF-8 encoded client name.
    #[deku(count = "client_name_len")]
    pub client_name: Vec<u8>,
}

/// Response payload for [`Opcode::Hello`].
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct HelloResponse {
    /// Server's chosen protocol version.
    pub protocol_version: u8,
    /// Length of the server name string.
    #[deku(update = "self.server_name.len()")]
    pub server_name_len: u8,
    /// UTF-8 encoded server name (e.g. `"crave/0.1.0"`).
    #[deku(count = "server_name_len")]
    pub server_name: Vec<u8>,
    /// Bitmask of supported capabilities (see [`capability`]).
    pub capabilities: u32,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_header_roundtrip() {
        let header = FrameHeader {
            magic: Magic::Request,
            flags: flags::PIPELINE | flags::COMPRESS,
            opcode: Opcode::Get,
            status: Status::Ok,
            body_length: 42,
            request_id: 7,
            key_length: 5,
            reserved: 0,
        };

        let bytes = header.to_bytes().expect("serialize header");
        let ((_rest, _offset), decoded) =
            FrameHeader::from_bytes((&bytes, 0)).expect("deserialize header");

        assert_eq!(header, decoded);
    }

    #[test]
    fn test_magic_values() {
        let req_bytes = Magic::Request.to_bytes().expect("serialize Request magic");
        assert_eq!(req_bytes, vec![0xC0]);

        let resp_bytes = Magic::Response
            .to_bytes()
            .expect("serialize Response magic");
        assert_eq!(resp_bytes, vec![0xC1]);
    }

    #[test]
    fn test_batch_payload_roundtrip() {
        let payload = BatchPayload {
            entry_count: 2,
            entries: vec![
                BatchEntry {
                    entry_type: BatchEntryType::Put,
                    key_len: 3,
                    key: b"foo".to_vec(),
                    value_len: 3,
                    value: b"bar".to_vec(),
                },
                BatchEntry {
                    entry_type: BatchEntryType::Delete,
                    key_len: 3,
                    key: b"baz".to_vec(),
                    value_len: 0,
                    value: vec![],
                },
            ],
        };

        let bytes = payload.to_bytes().expect("serialize batch payload");
        let ((_rest, _offset), decoded) =
            BatchPayload::from_bytes((&bytes, 0)).expect("deserialize batch payload");

        assert_eq!(payload, decoded);
    }

    #[test]
    fn test_scan_descriptor_roundtrip() {
        let desc = ScanDescriptor {
            snapshot_id: 0,
            start_len: 3,
            start: b"aaa".to_vec(),
            end_len: 3,
            end: b"zzz".to_vec(),
            limit: 100,
        };

        let bytes = desc.to_bytes().expect("serialize scan descriptor");
        let ((_rest, _offset), decoded) =
            ScanDescriptor::from_bytes((&bytes, 0)).expect("deserialize scan descriptor");

        assert_eq!(desc, decoded);
    }

    #[test]
    fn test_hello_roundtrip() {
        let req = HelloRequest {
            protocol_version: PROTOCOL_VERSION,
            client_name_len: 9,
            client_name: b"my-client".to_vec(),
        };
        let req_bytes = req.to_bytes().expect("serialize hello request");
        let ((_rest, _offset), req_decoded) =
            HelloRequest::from_bytes((&req_bytes, 0)).expect("deserialize hello request");
        assert_eq!(req, req_decoded);

        let resp = HelloResponse {
            protocol_version: PROTOCOL_VERSION,
            server_name_len: 11,
            server_name: b"crave/0.1.0".to_vec(),
            capabilities: capability::COMPRESS_ZSTD | capability::SNAPSHOT | capability::PIPELINE,
        };
        let resp_bytes = resp.to_bytes().expect("serialize hello response");
        let ((_rest, _offset), resp_decoded) =
            HelloResponse::from_bytes((&resp_bytes, 0)).expect("deserialize hello response");
        assert_eq!(resp, resp_decoded);
    }

    #[test]
    fn document_v2_assignments_are_stable() {
        assert_eq!(PROTOCOL_VERSION, 2);
        assert_eq!(Opcode::DocumentCommand as u8, 0x20);
        assert_eq!(Opcode::TransactionBegin as u8, 0x21);
        assert_eq!(Opcode::TransactionCommit as u8, 0x22);
        assert_eq!(Opcode::TransactionRollback as u8, 0x23);
        assert_eq!(Opcode::CursorOpen as u8, 0x24);
        assert_eq!(Opcode::CursorNext as u8, 0x25);
        assert_eq!(Opcode::CursorClose as u8, 0x26);
        assert_eq!(Opcode::Cancel as u8, 0x27);
        assert_eq!(Status::UnsupportedVersion as u8, 0x07);
        assert_eq!(Status::Conflict as u8, 0x08);
        assert_eq!(Status::ResourceExhausted as u8, 0x09);
        assert_eq!(Status::InvalidState as u8, 0x0A);
        assert_eq!(Status::Timeout as u8, 0x0B);
        assert_eq!(Status::Cancelled as u8, 0x0C);
        assert_eq!(capability::DOCUMENT, 1 << 3);
        assert_eq!(capability::TRANSACTIONS, 1 << 4);
        assert_eq!(capability::CURSORS, 1 << 5);
        assert_eq!(capability::CANCELLATION, 1 << 6);
        assert_eq!(capability::TIMEOUTS, 1 << 7);
        assert_eq!(capability::STRUCTURED_ERRORS, 1 << 8);
    }

    #[test]
    fn test_header_size() {
        let header = FrameHeader {
            magic: Magic::Request,
            flags: 0,
            opcode: Opcode::Ping,
            status: Status::Ok,
            body_length: 0,
            request_id: 0,
            key_length: 0,
            reserved: 0,
        };

        let bytes = header.to_bytes().expect("serialize header");
        assert_eq!(bytes.len(), HEADER_SIZE);
    }
}
