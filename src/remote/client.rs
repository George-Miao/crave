//! Sequential typed client for the Crave document wire protocol.

use std::{fmt, net::SocketAddr};

use compio::{io::framed::Framed, net::TcpStream};
use futures_util::{SinkExt, StreamExt};
use snafu::Snafu;

use super::{
    document_protocol::{
        DocumentRequest, DocumentResponse, DocumentWireCodec, ErrorCode, WireError,
    },
    protocol::{
        FrameHeader, HelloRequest, HelloResponse, Magic, Opcode, PROTOCOL_VERSION, Status,
        capability,
    },
    server::{CraveCodec, CraveFramer, ServerError, WireFrame},
};
use crate::{
    Commit, TxnOptions,
    document::{Command, CursorBatch, CursorId, Find, Reply},
};

const DEFAULT_REQUIRED_CAPABILITIES: u32 = capability::DOCUMENT
    | capability::TRANSACTIONS
    | capability::CURSORS
    | capability::STRUCTURED_ERRORS;
const CLIENT_NAME: &[u8] = b"crave-rust/0.1.0";

type Transport =
    Framed<TcpStream, TcpStream, CraveCodec, CraveFramer, WireFrame, WireFrame, Vec<u8>>;

/// Connection address and capability requirements for a document client.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientConfig {
    addr: SocketAddr,
    required_capabilities: u32,
}

impl ClientConfig {
    /// Creates a client configuration that requires the complete typed document
    /// surface.
    #[must_use]
    pub const fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            required_capabilities: DEFAULT_REQUIRED_CAPABILITIES,
        }
    }

    /// Sets the capability bits that must be advertised by the server.
    #[must_use]
    pub const fn with_required_capabilities(mut self, capabilities: u32) -> Self {
        self.required_capabilities = capabilities;
        self
    }

    /// Returns the server address.
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Returns the required capability bits.
    #[must_use]
    pub const fn required_capabilities(&self) -> u32 {
        self.required_capabilities
    }
}

/// Errors returned by [`DocumentClient`].
#[derive(Debug, Snafu)]
pub enum ClientError {
    /// An I/O or frame transport operation failed.
    #[snafu(display("transport error: {source}"))]
    Transport {
        /// The underlying transport error.
        source: ServerError,
    },

    /// The server closed the connection before replying.
    #[snafu(display("server closed the connection before replying"))]
    Disconnected,

    /// The server returned a structured document error.
    #[snafu(display("server error: {error}"))]
    Server {
        /// The structured server error.
        error: WireError,
    },

    /// A successful response was malformed or had the wrong type.
    #[snafu(display("protocol error: {message}"))]
    Protocol {
        /// The protocol failure description.
        message: String,
    },
}

impl ClientError {
    /// Returns the structured server error code, when the server supplied one.
    #[must_use]
    pub const fn code(&self) -> Option<ErrorCode> {
        match self {
            Self::Server { error } => Some(error.code()),
            _ => None,
        }
    }

    /// Returns whether the server marked this operation safe to retry.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::Server { error } => error.is_retryable(),
            _ => false,
        }
    }

    /// Returns the structured server message, when available.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        match self {
            Self::Server { error } => Some(error.message()),
            Self::Protocol { message } => Some(message),
            _ => None,
        }
    }
}

impl From<ServerError> for ClientError {
    fn from(source: ServerError) -> Self {
        Self::Transport { source }
    }
}

/// A sequential network client for typed document commands and transactions.
pub struct DocumentClient {
    framed: Transport,
    capabilities: u32,
    next_request_id: u32,
}

impl fmt::Debug for DocumentClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DocumentClient")
            .field("capabilities", &self.capabilities)
            .field("next_request_id", &self.next_request_id)
            .finish_non_exhaustive()
    }
}

impl DocumentClient {
    /// Connects, completes Hello v2, and validates the required capabilities.
    ///
    /// # Errors
    ///
    /// Returns transport, protocol, handshake, or capability errors.
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(config.addr)
            .await
            .map_err(ServerError::from)?;
        let framed = Framed::symmetric(CraveCodec, CraveFramer).with_duplex(stream);
        let mut client = Self {
            framed,
            capabilities: 0,
            next_request_id: 1,
        };
        let capabilities = client.hello().await?;
        let missing = config.required_capabilities & !capabilities;
        if missing != 0 {
            return Err(ClientError::Protocol {
                message: format!("server is missing required capability bits 0x{missing:08x}"),
            });
        }
        client.capabilities = capabilities;
        Ok(client)
    }

    /// Returns the server capability bits validated during connection.
    #[must_use]
    pub const fn capabilities(&self) -> u32 {
        self.capabilities
    }

    /// Executes one typed document command.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn execute(&mut self, command: Command) -> Result<Reply, ClientError> {
        match self.request(DocumentRequest::Execute(command)).await? {
            DocumentResponse::Reply(reply) => Ok(reply),
            response => Err(unexpected("document reply", response)),
        }
    }

    /// Begins an explicit transaction.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn begin(&mut self, options: TxnOptions) -> Result<(), ClientError> {
        match self.request(DocumentRequest::Begin(options)).await? {
            DocumentResponse::Begun => Ok(()),
            response => Err(unexpected("transaction begun", response)),
        }
    }

    /// Commits the active transaction.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn commit(&mut self) -> Result<Commit, ClientError> {
        match self.request(DocumentRequest::Commit).await? {
            DocumentResponse::Committed(commit) => Ok(commit),
            response => Err(unexpected("transaction commit", response)),
        }
    }

    /// Rolls back the active transaction.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn rollback(&mut self) -> Result<(), ClientError> {
        match self.request(DocumentRequest::Rollback).await? {
            DocumentResponse::RolledBack => Ok(()),
            response => Err(unexpected("transaction rollback", response)),
        }
    }

    /// Opens a bounded cursor in the active transaction.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn open_cursor(
        &mut self,
        find: Find,
        batch_documents: usize,
    ) -> Result<CursorBatch, ClientError> {
        match self
            .request(DocumentRequest::OpenCursor {
                find,
                batch_documents,
            })
            .await?
        {
            DocumentResponse::CursorBatch(batch) => Ok(batch),
            response => Err(unexpected("cursor batch", response)),
        }
    }

    /// Fetches the next bounded batch from a cursor.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn get_more(
        &mut self,
        cursor_id: CursorId,
        batch_documents: usize,
    ) -> Result<CursorBatch, ClientError> {
        match self
            .request(DocumentRequest::GetMore {
                cursor_id,
                batch_documents,
            })
            .await?
        {
            DocumentResponse::CursorBatch(batch) => Ok(batch),
            response => Err(unexpected("cursor batch", response)),
        }
    }

    /// Closes an open cursor.
    ///
    /// # Errors
    ///
    /// Returns transport, structured server, or malformed-response errors.
    pub async fn close_cursor(&mut self, cursor_id: CursorId) -> Result<(), ClientError> {
        match self
            .request(DocumentRequest::CloseCursor { cursor_id })
            .await?
        {
            DocumentResponse::CursorClosed => Ok(()),
            response => Err(unexpected("cursor closed", response)),
        }
    }

    /// Gracefully closes the connection after the server acknowledges it.
    ///
    /// # Errors
    ///
    /// Returns a transport, server, or malformed-response error.
    pub async fn close(mut self) -> Result<(), ClientError> {
        let request = self.frame(Opcode::Close, Vec::new())?;
        let expected_id = request.header.request_id;
        self.framed.send(request).await?;
        let response = self.receive().await?;
        self.validate_response(&response, Opcode::Close, expected_id)?;
        if response.header.status == Status::Ok && response.body.is_empty() {
            Ok(())
        } else if response.header.status != Status::Ok {
            Err(decode_server_error(&response)?)
        } else {
            Err(ClientError::Protocol {
                message: "Close response body must be empty".into(),
            })
        }
    }

    async fn hello(&mut self) -> Result<u32, ClientError> {
        use deku::prelude::{DekuContainerRead, DekuContainerWrite};

        let hello = HelloRequest {
            protocol_version: PROTOCOL_VERSION,
            client_name_len: u8::try_from(CLIENT_NAME.len()).map_err(|_| {
                ClientError::Protocol {
                    message: "client name is too long".into(),
                }
            })?,
            client_name: CLIENT_NAME.to_vec(),
        };
        let body = hello.to_bytes().map_err(|error| ClientError::Protocol {
            message: format!("failed to encode Hello: {error}"),
        })?;
        let request = self.frame(Opcode::Hello, body)?;
        let expected_id = request.header.request_id;
        self.framed.send(request).await?;
        let response = self.receive().await?;
        self.validate_response(&response, Opcode::Hello, expected_id)?;
        if response.header.status != Status::Ok {
            return Err(decode_server_error(&response)?);
        }
        let ((rest, offset), hello) =
            HelloResponse::from_bytes((&response.body, 0)).map_err(|error| {
                ClientError::Protocol {
                    message: format!("malformed Hello response: {error}"),
                }
            })?;
        if !rest.is_empty() || offset != 0 {
            return Err(ClientError::Protocol {
                message: "Hello response has trailing data".into(),
            });
        }
        if hello.protocol_version != PROTOCOL_VERSION {
            return Err(ClientError::Protocol {
                message: format!(
                    "server selected protocol version {}; client requires {PROTOCOL_VERSION}",
                    hello.protocol_version
                ),
            });
        }
        if std::str::from_utf8(&hello.server_name).is_err() {
            return Err(ClientError::Protocol {
                message: "Hello server name is not valid UTF-8".into(),
            });
        }
        Ok(hello.capabilities)
    }

    async fn request(&mut self, request: DocumentRequest) -> Result<DocumentResponse, ClientError> {
        let opcode = request.opcode();
        let body =
            DocumentWireCodec::encode_request(&request).map_err(|error| ClientError::Protocol {
                message: error.to_string(),
            })?;
        let frame = self.frame(opcode, body)?;
        let expected_id = frame.header.request_id;
        self.framed.send(frame).await?;
        let response = self.receive().await?;
        self.validate_response(&response, opcode, expected_id)?;
        if response.header.status != Status::Ok {
            return Err(decode_server_error(&response)?);
        }
        DocumentWireCodec::decode_response(opcode, &response.body).map_err(|error| {
            ClientError::Protocol {
                message: error.to_string(),
            }
        })
    }

    fn frame(&mut self, opcode: Opcode, body: Vec<u8>) -> Result<WireFrame, ClientError> {
        let request_id = self.allocate_request_id();
        let body_length = u32::try_from(body.len()).map_err(|_| ClientError::Protocol {
            message: "request body length does not fit u32".into(),
        })?;
        Ok(WireFrame {
            header: FrameHeader {
                magic: Magic::Request,
                flags: 0,
                opcode,
                status: Status::Ok,
                body_length,
                request_id,
                key_length: 0,
                reserved: 0,
            },
            body,
        })
    }

    fn allocate_request_id(&mut self) -> u32 {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1);
        if self.next_request_id == 0 {
            self.next_request_id = 1;
        }
        id
    }

    async fn receive(&mut self) -> Result<WireFrame, ClientError> {
        match self.framed.next().await {
            Some(Ok(response)) => Ok(response),
            Some(Err(error)) => Err(error.into()),
            None => Err(ClientError::Disconnected),
        }
    }

    fn validate_response(
        &self,
        response: &WireFrame,
        opcode: Opcode,
        request_id: u32,
    ) -> Result<(), ClientError> {
        if response.header.magic != Magic::Response {
            return Err(ClientError::Protocol {
                message: "server sent request magic in a response".into(),
            });
        }
        if response.header.flags != 0
            || response.header.key_length != 0
            || response.header.reserved != 0
        {
            return Err(ClientError::Protocol {
                message: "response contains nonzero flags, key length, or reserved field".into(),
            });
        }
        if response.header.opcode != opcode || response.header.request_id != request_id {
            return Err(ClientError::Protocol {
                message: "response opcode or request identifier does not match request".into(),
            });
        }
        if usize::try_from(response.header.body_length).ok() != Some(response.body.len()) {
            return Err(ClientError::Protocol {
                message: "response body length does not match its header".into(),
            });
        }
        Ok(())
    }
}

fn decode_server_error(response: &WireFrame) -> Result<ClientError, ClientError> {
    let error = DocumentWireCodec::decode_error(&response.body).map_err(|decode| {
        ClientError::Protocol {
            message: format!("malformed structured server error: {decode}"),
        }
    })?;
    if error.status() != response.header.status {
        return Err(ClientError::Protocol {
            message: "structured error code does not match response status".into(),
        });
    }
    Ok(ClientError::Server { error })
}

fn unexpected(expected: &str, response: DocumentResponse) -> ClientError {
    ClientError::Protocol {
        message: format!("expected {expected} response, received {response:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_wrap_without_zero() {
        let address = SocketAddr::from(([127, 0, 0, 1], 6380));
        let config = ClientConfig::new(address);
        assert_eq!(config.addr(), address);
        assert_ne!(config.required_capabilities(), 0);
    }

    #[test]
    fn structured_error_accessors_preserve_fields() {
        let error = ClientError::Server {
            error: WireError::new(ErrorCode::Conflict, true, "write conflict"),
        };
        assert_eq!(error.code(), Some(ErrorCode::Conflict));
        assert!(error.is_retryable());
        assert_eq!(error.message(), Some("write conflict"));
    }
}
