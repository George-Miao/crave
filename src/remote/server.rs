//! TCP server and connection handler.
//!
//! This module implements the CraveDB standalone TCP server, including:
//! - Wire frame encoding/decoding via compio's `Framed` API
//! - Connection acceptance and per-connection task spawning
//! - Request dispatch to the underlying [`Db`](crate::Db) engine

use std::net::SocketAddr;

use compio::{
    buf::{IoBuf, IoBufMut, Slice},
    io::framed::{
        Framed,
        codec::{Decoder, Encoder},
        frame::{Frame, Framer},
    },
    net::{TcpListener, TcpStream},
};
use futures_util::{SinkExt, StreamExt};
use snafu::Snafu;

use super::protocol::{
    FrameHeader, HEADER_SIZE, HelloResponse, MAX_BODY_SIZE, Magic, Opcode, PROTOCOL_VERSION,
    Status, capability,
};

// ---------------------------------------------------------------------------
// WireFrame
// ---------------------------------------------------------------------------

/// A complete wire frame (header + raw body bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    /// The parsed frame header.
    pub header: FrameHeader,
    /// The raw body bytes (may be empty).
    pub body: Vec<u8>,
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Errors produced by the CraveDB TCP server.
#[derive(Debug, Snafu)]
pub enum ServerError {
    /// An I/O error occurred.
    #[snafu(display("I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A protocol-level error (e.g. malformed frame).
    #[snafu(display("Protocol error: {message}"))]
    Protocol {
        /// Description of the protocol violation.
        message: String,
    },

    /// The frame body exceeds the maximum allowed size.
    #[snafu(display("Frame too large: {size} bytes (max {max})"))]
    FrameTooLarge {
        /// Actual body size.
        size: u32,
        /// Maximum allowed size.
        max: u32,
    },

    /// An error from the database engine.
    #[snafu(display("Database error: {source}"))]
    Database {
        /// The underlying database error.
        source: crate::Error,
    },
}

impl From<std::io::Error> for ServerError {
    fn from(source: std::io::Error) -> Self {
        Self::Io { source }
    }
}

impl From<deku::DekuError> for ServerError {
    fn from(err: deku::DekuError) -> Self {
        Self::Protocol {
            message: err.to_string(),
        }
    }
}

// ---------------------------------------------------------------------------
// CraveFramer
// ---------------------------------------------------------------------------

/// Frame boundary detector for CraveDB's wire protocol.
///
/// Reads the 16-byte header to extract `body_length`, then waits until
/// the full frame (header + body) is available in the buffer.
#[derive(Debug, Default, Clone, Copy)]
pub struct CraveFramer;

impl<B: IoBufMut> Framer<B> for CraveFramer {
    fn enclose(&mut self, _buf: &mut B) {
        // No-op: the Encoder already produces a fully-framed message
        // (header + body), so no additional framing bytes are needed.
    }

    fn extract(&mut self, buf: &Slice<B>) -> std::io::Result<Option<Frame>> {
        let data = buf.as_init();
        if data.len() < HEADER_SIZE {
            return Ok(None);
        }

        // body_length is at offset 4 in the header, big-endian u32.
        let body_length = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);

        if body_length > MAX_BODY_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("frame body too large: {body_length} bytes"),
            ));
        }

        let total = HEADER_SIZE + body_length as usize;
        if data.len() < total {
            return Ok(None);
        }

        // The entire frame (header + body) is the payload for the Decoder.
        Ok(Some(Frame::new(0, total, 0)))
    }
}

// ---------------------------------------------------------------------------
// CraveCodec
// ---------------------------------------------------------------------------

/// Codec for encoding/decoding CraveDB wire frames.
#[derive(Debug, Default, Clone, Copy)]
pub struct CraveCodec;

impl Encoder<WireFrame, Vec<u8>> for CraveCodec {
    type Error = ServerError;

    fn encode(&mut self, item: WireFrame, buf: &mut Vec<u8>) -> Result<(), Self::Error> {
        use deku::prelude::DekuContainerWrite;

        let header_bytes = item.header.to_bytes().map_err(ServerError::from)?;
        buf.extend_from_slice(&header_bytes);
        buf.extend_from_slice(&item.body);
        Ok(())
    }
}

impl<B: IoBuf> Decoder<WireFrame, B> for CraveCodec {
    type Error = ServerError;

    fn decode(&mut self, buf: &Slice<B>) -> Result<WireFrame, Self::Error> {
        use deku::prelude::DekuContainerRead;

        let data = buf.as_init();
        let ((_rest, _offset), header) =
            FrameHeader::from_bytes((data, 0)).map_err(ServerError::from)?;
        let body = data[HEADER_SIZE..].to_vec();
        Ok(WireFrame { header, body })
    }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

/// Configuration for the CraveDB TCP server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Address to bind to.
    pub bind_addr: SocketAddr,
    /// Maximum concurrent connections (0 = unlimited).
    pub max_connections: usize,
}

/// The CraveDB TCP server.
///
/// Accepts incoming connections and spawns a task per connection to handle
/// requests against the wrapped [`Db`](crate::Db).
#[derive(Debug, Clone)]
pub struct Server {
    config: ServerConfig,
    db: crate::Db,
}

impl Server {
    /// Creates a new server wrapping the given database.
    pub fn new(db: crate::Db, config: ServerConfig) -> Self {
        Self { config, db }
    }

    /// Runs the server, accepting connections in a loop.
    ///
    /// This method runs indefinitely until an I/O error occurs on the
    /// listener. Shutdown is handled externally (e.g. via signal racing
    /// at the `main` level).
    ///
    /// # Errors
    ///
    /// Returns [`ServerError`] if binding or accepting fails.
    pub async fn run(&self) -> Result<(), ServerError> {
        let listener = TcpListener::bind(&self.config.bind_addr).await?;

        loop {
            let (stream, _addr) = listener.accept().await?;
            let db = self.db.clone();
            compio::runtime::spawn(async move {
                if let Err(e) = handle_connection(db, stream).await {
                    eprintln!("connection error: {e}");
                }
            })
            .detach();
        }
    }
}

// ---------------------------------------------------------------------------
// Connection handler
// ---------------------------------------------------------------------------

/// Handles a single client connection by reading frames, dispatching them,
/// and writing responses.
async fn handle_connection(db: crate::Db, stream: TcpStream) -> Result<(), ServerError> {
    let mut framed = Framed::symmetric(CraveCodec, CraveFramer).with_duplex(stream);

    while let Some(result) = framed.next().await {
        let request = result?;

        // Graceful close requested by client.
        if request.header.opcode == Opcode::Close {
            let response = make_response(&request.header, Status::Ok, vec![]);
            framed.send(response).await?;
            break;
        }

        let response = dispatch(&db, request).await;
        framed.send(response).await?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

/// Dispatches a request frame to the appropriate handler.
async fn dispatch(db: &crate::Db, frame: WireFrame) -> WireFrame {
    let (status, body) = match frame.header.opcode {
        Opcode::Ping => (Status::Ok, vec![]),
        Opcode::Get => dispatch_get(db, &frame).await,
        Opcode::Put => dispatch_put(db, &frame).await,
        Opcode::Delete => dispatch_delete(db, &frame).await,
        Opcode::Hello => dispatch_hello(&frame),
        Opcode::WriteBatch
        | Opcode::Scan
        | Opcode::ScanNext
        | Opcode::ScanClose
        | Opcode::SnapshotOpen
        | Opcode::SnapshotClose
        | Opcode::Flush
        | Opcode::Close => (Status::ServerError, b"not yet implemented".to_vec()),
    };

    make_response(&frame.header, status, body)
}

/// Constructs a response [`WireFrame`] echoing the request's opcode and id.
///
/// If the body exceeds [`MAX_BODY_SIZE`], it is truncated to fit.
fn make_response(request_header: &FrameHeader, status: Status, mut body: Vec<u8>) -> WireFrame {
    let max = MAX_BODY_SIZE as usize;
    if body.len() > max {
        body.truncate(max);
    }
    // SAFETY: body.len() <= MAX_BODY_SIZE (u32) after truncation, so this
    // conversion is infallible.
    #[allow(clippy::cast_possible_truncation)]
    let body_length = body.len() as u32;
    WireFrame {
        header: FrameHeader {
            magic: Magic::Response,
            flags: 0,
            opcode: request_header.opcode,
            status,
            body_length,
            request_id: request_header.request_id,
            key_length: 0,
            reserved: 0,
        },
        body,
    }
}

/// Handles a `Hello` handshake request.
fn dispatch_hello(_frame: &WireFrame) -> (Status, Vec<u8>) {
    use deku::prelude::DekuContainerWrite;

    let server_name = b"crave/0.1.0".to_vec();
    // SAFETY: "crave/0.1.0" is 11 bytes, always fits in u8.
    #[allow(clippy::cast_possible_truncation)]
    let server_name_len = server_name.len() as u8;
    let resp = HelloResponse {
        protocol_version: PROTOCOL_VERSION,
        server_name_len,
        server_name,
        capabilities: capability::PIPELINE | capability::SNAPSHOT,
    };

    match resp.to_bytes() {
        Ok(bytes) => (Status::Ok, bytes),
        Err(e) => (Status::ServerError, e.to_string().into_bytes()),
    }
}

/// Handles a `Get` request: extracts the key and reads from the database.
async fn dispatch_get(db: &crate::Db, frame: &WireFrame) -> (Status, Vec<u8>) {
    let key_len = usize::from(frame.header.key_length);
    if key_len > frame.body.len() {
        return (Status::InvalidArgument, b"key length exceeds body".to_vec());
    }
    let key = &frame.body[..key_len];

    match db.get(key).await {
        Ok(Some(value)) => (Status::Ok, value),
        Ok(None) => (Status::NotFound, vec![]),
        Err(e) => (Status::ServerError, e.to_string().into_bytes()),
    }
}

/// Handles a `Put` request: extracts key and value, then writes.
async fn dispatch_put(db: &crate::Db, frame: &WireFrame) -> (Status, Vec<u8>) {
    let key_len = usize::from(frame.header.key_length);
    if key_len > frame.body.len() {
        return (Status::InvalidArgument, b"key length exceeds body".to_vec());
    }
    let key = &frame.body[..key_len];
    let value = &frame.body[key_len..];

    match db.put(key, value).await {
        Ok(()) => (Status::Ok, vec![]),
        Err(e) => (Status::ServerError, e.to_string().into_bytes()),
    }
}

/// Handles a `Delete` request: extracts the key and tombstones it.
async fn dispatch_delete(db: &crate::Db, frame: &WireFrame) -> (Status, Vec<u8>) {
    let key_len = usize::from(frame.header.key_length);
    if key_len > frame.body.len() {
        return (Status::InvalidArgument, b"key length exceeds body".to_vec());
    }
    let key = &frame.body[..key_len];

    match db.delete(key).await {
        Ok(()) => (Status::Ok, vec![]),
        Err(e) => (Status::ServerError, e.to_string().into_bytes()),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote::protocol::{FrameHeader, Magic, Opcode, Status};

    fn sample_put_header(key_len: u16, body_len: u32) -> FrameHeader {
        FrameHeader {
            magic: Magic::Request,
            flags: 0,
            opcode: Opcode::Put,
            status: Status::Ok,
            body_length: body_len,
            request_id: 42,
            key_length: key_len,
            reserved: 0,
        }
    }

    #[test]
    fn framer_extract_incomplete_header() {
        let buf: Vec<u8> = vec![0xC0, 0x00, 0x01]; // less than HEADER_SIZE
        let slice = buf.slice(..);
        let mut framer = CraveFramer;
        let result = framer.extract(&slice);
        assert!(result.is_ok());
        assert_eq!(result.expect("should be Ok"), None);
    }

    #[test]
    fn framer_extract_complete_frame() {
        use deku::prelude::DekuContainerWrite;

        let header = sample_put_header(3, 8);
        let header_bytes = header.to_bytes().expect("serialize header");
        let body = b"keyhello";

        let mut buf = Vec::with_capacity(HEADER_SIZE + body.len());
        buf.extend_from_slice(&header_bytes);
        buf.extend_from_slice(body);

        let slice = buf.slice(..);
        let mut framer = CraveFramer;
        let frame = framer.extract(&slice).expect("extract").expect("Some");
        assert_eq!(frame.len(), HEADER_SIZE + 8);
    }

    #[test]
    fn framer_extract_incomplete_body() {
        use deku::prelude::DekuContainerWrite;

        let header = sample_put_header(3, 100); // body_length=100 but we only provide header
        let header_bytes = header.to_bytes().expect("serialize header");

        let buf = header_bytes;
        let slice = buf.slice(..);
        let mut framer = CraveFramer;
        let result = framer.extract(&slice).expect("no error");
        assert_eq!(result, None);
    }

    #[test]
    fn framer_extract_rejects_oversized() {
        let mut buf = vec![0u8; HEADER_SIZE];
        // magic=0xC0, flags=0, opcode=0x01, status=0
        buf[0] = 0xC0;
        // Set body_length to MAX_BODY_SIZE + 1
        let too_large = MAX_BODY_SIZE + 1;
        buf[4..8].copy_from_slice(&too_large.to_be_bytes());

        let slice = buf.slice(..);
        let mut framer = CraveFramer;
        let result = framer.extract(&slice);
        assert!(result.is_err());
    }

    #[test]
    fn codec_roundtrip() {
        use deku::prelude::DekuContainerWrite;

        let header = sample_put_header(3, 8);
        let body = b"keyhello".to_vec();
        let frame = WireFrame {
            header: header.clone(),
            body: body.clone(),
        };

        let mut codec = CraveCodec;
        let mut encoded = Vec::new();
        codec.encode(frame.clone(), &mut encoded).expect("encode");

        // Verify the encoded bytes match header + body
        let expected_header = header.to_bytes().expect("header bytes");
        assert_eq!(&encoded[..HEADER_SIZE], &expected_header[..]);
        assert_eq!(&encoded[HEADER_SIZE..], &body[..]);

        // Decode
        let slice = encoded.slice(..);
        let decoded = codec.decode(&slice).expect("decode");
        assert_eq!(decoded, frame);
    }

    #[test]
    fn make_response_echoes_request_id() {
        let req_header = FrameHeader {
            magic: Magic::Request,
            flags: 0,
            opcode: Opcode::Get,
            status: Status::Ok,
            body_length: 5,
            request_id: 99,
            key_length: 5,
            reserved: 0,
        };

        let resp = make_response(&req_header, Status::NotFound, vec![]);
        assert_eq!(resp.header.magic, Magic::Response);
        assert_eq!(resp.header.opcode, Opcode::Get);
        assert_eq!(resp.header.status, Status::NotFound);
        assert_eq!(resp.header.request_id, 99);
        assert_eq!(resp.header.body_length, 0);
    }
}
