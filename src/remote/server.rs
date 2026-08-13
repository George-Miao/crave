//! TCP server, framing, and per-connection document sessions.

use std::{
    cell::Cell,
    collections::VecDeque,
    future::{Future, pending},
    net::SocketAddr,
    rc::Rc,
    time::Duration,
};

use compio::{
    buf::{IoBuf, IoBufMut, Slice},
    io::framed::{
        Framed,
        codec::{Decoder, Encoder},
        frame::{Frame, Framer},
    },
    net::{TcpListener, TcpStream},
    runtime::{CancelToken, JoinHandle},
    time::timeout,
};
use futures_util::{FutureExt, SinkExt, StreamExt};
use snafu::Snafu;

use super::{
    document_protocol::{
        DocumentRequest, DocumentResponse, DocumentWireCodec, ErrorCode, WireError,
    },
    protocol::{
        FrameHeader, HEADER_SIZE, HelloRequest, HelloResponse, MAX_BODY_SIZE, Magic, Opcode,
        PROTOCOL_VERSION, Status, capability, flags,
    },
};
use crate::{
    Db,
    document::{DocumentDatabase, Session, SessionOptions},
};

const DEFAULT_MAX_CONNECTIONS: usize = 1024;
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_QUEUED_REQUESTS: usize = 64;
const SERVER_NAME: &[u8] = b"crave/0.1.0";
const SERVER_CAPABILITIES: u32 = capability::PIPELINE
    | capability::DOCUMENT
    | capability::TRANSACTIONS
    | capability::CURSORS
    | capability::CANCELLATION
    | capability::TIMEOUTS
    | capability::STRUCTURED_ERRORS;

type Transport =
    Framed<TcpStream, TcpStream, CraveCodec, CraveFramer, WireFrame, WireFrame, Vec<u8>>;

/// A complete wire frame containing its parsed header and raw body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireFrame {
    /// The parsed frame header.
    pub header: FrameHeader,
    /// The raw body bytes.
    pub body: Vec<u8>,
}

/// Errors produced by the TCP server or frame transport.
#[derive(Debug, Snafu)]
pub enum ServerError {
    /// An I/O error occurred.
    #[snafu(display("I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A frame could not be encoded or decoded.
    #[snafu(display("protocol error: {message}"))]
    Protocol {
        /// The protocol failure description.
        message: String,
    },

    /// A server limit was zero.
    #[snafu(display("invalid server configuration: {message}"))]
    Config {
        /// The rejected configuration description.
        message: String,
    },

    /// The document database could not be initialized.
    #[snafu(display("document database error: {source}"))]
    Document {
        /// The underlying document error.
        source: crate::document::Error,
    },
}

impl From<std::io::Error> for ServerError {
    fn from(source: std::io::Error) -> Self {
        Self::Io { source }
    }
}

impl From<deku::DekuError> for ServerError {
    fn from(error: deku::DekuError) -> Self {
        Self::Protocol {
            message: error.to_string(),
        }
    }
}

/// Frame boundary detector for the Crave binary protocol.
#[derive(Debug, Default, Clone, Copy)]
pub struct CraveFramer;

impl<B: IoBufMut> Framer<B> for CraveFramer {
    fn enclose(&mut self, _buf: &mut B) {}

    fn extract(&mut self, buf: &Slice<B>) -> std::io::Result<Option<Frame>> {
        let data = buf.as_init();
        if data.len() < HEADER_SIZE {
            return Ok(None);
        }
        let body_length = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
        if body_length > MAX_BODY_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("frame body uses {body_length} bytes; limit is {MAX_BODY_SIZE}"),
            ));
        }
        let total = HEADER_SIZE + body_length as usize;
        if data.len() < total {
            return Ok(None);
        }
        Ok(Some(Frame::new(0, total, 0)))
    }
}

/// Encoder and decoder for complete Crave wire frames.
#[derive(Debug, Default, Clone, Copy)]
pub struct CraveCodec;

impl Encoder<WireFrame, Vec<u8>> for CraveCodec {
    type Error = ServerError;

    fn encode(&mut self, item: WireFrame, buf: &mut Vec<u8>) -> Result<(), Self::Error> {
        use deku::prelude::DekuContainerWrite;

        let actual = u32::try_from(item.body.len()).map_err(|_| ServerError::Protocol {
            message: "frame body length does not fit u32".into(),
        })?;
        if actual != item.header.body_length {
            return Err(ServerError::Protocol {
                message: format!(
                    "header body length {} does not match {} bytes",
                    item.header.body_length, actual
                ),
            });
        }
        if actual > MAX_BODY_SIZE {
            return Err(ServerError::Protocol {
                message: format!("frame body uses {actual} bytes; limit is {MAX_BODY_SIZE}"),
            });
        }
        buf.extend_from_slice(&item.header.to_bytes().map_err(ServerError::from)?);
        buf.extend_from_slice(&item.body);
        Ok(())
    }
}

impl<B: IoBuf> Decoder<WireFrame, B> for CraveCodec {
    type Error = ServerError;

    fn decode(&mut self, buf: &Slice<B>) -> Result<WireFrame, Self::Error> {
        let data = buf.as_init();
        if data.len() < HEADER_SIZE {
            return Err(ServerError::Protocol {
                message: "frame is shorter than its header".into(),
            });
        }
        let header = FrameHeader {
            magic: decode_magic(data[0]),
            flags: data[1],
            opcode: decode_opcode(data[2]),
            status: decode_status(data[3]),
            body_length: u32::from_be_bytes([data[4], data[5], data[6], data[7]]),
            request_id: u32::from_be_bytes([data[8], data[9], data[10], data[11]]),
            key_length: u16::from_be_bytes([data[12], data[13]]),
            reserved: u16::from_be_bytes([data[14], data[15]]),
        };
        let body = data[HEADER_SIZE..].to_vec();
        let actual = u32::try_from(body.len()).map_err(|_| ServerError::Protocol {
            message: "frame body length does not fit u32".into(),
        })?;
        if actual != header.body_length {
            return Err(ServerError::Protocol {
                message: format!(
                    "header body length {} does not match {actual} bytes",
                    header.body_length
                ),
            });
        }
        Ok(WireFrame { header, body })
    }
}

fn decode_magic(raw: u8) -> Magic {
    if raw == 0xC0 {
        Magic::Request
    } else {
        Magic::Response
    }
}

fn decode_opcode(raw: u8) -> Opcode {
    match raw {
        0x01 => Opcode::Get,
        0x02 => Opcode::Put,
        0x03 => Opcode::Delete,
        0x04 => Opcode::WriteBatch,
        0x05 => Opcode::Scan,
        0x06 => Opcode::ScanNext,
        0x07 => Opcode::ScanClose,
        0x08 => Opcode::SnapshotOpen,
        0x09 => Opcode::SnapshotClose,
        0x0A => Opcode::Flush,
        0x0B => Opcode::Ping,
        0x0C => Opcode::Hello,
        0x0D => Opcode::Close,
        0x20 => Opcode::DocumentCommand,
        0x21 => Opcode::TransactionBegin,
        0x22 => Opcode::TransactionCommit,
        0x23 => Opcode::TransactionRollback,
        0x24 => Opcode::CursorOpen,
        0x25 => Opcode::CursorNext,
        0x26 => Opcode::CursorClose,
        0x27 => Opcode::Cancel,
        _ => Opcode::Flush,
    }
}

fn decode_status(raw: u8) -> Status {
    match raw {
        0x00 => Status::Ok,
        0x01 => Status::NotFound,
        0x02 => Status::InvalidArgument,
        0x03 => Status::Corruption,
        0x04 => Status::IoError,
        0x05 => Status::Closed,
        0x06 => Status::ServerError,
        0x07 => Status::UnsupportedVersion,
        0x08 => Status::Conflict,
        0x09 => Status::ResourceExhausted,
        0x0A => Status::InvalidState,
        0x0B => Status::Timeout,
        0x0C => Status::Cancelled,
        _ => Status::ServerError,
    }
}

/// Validated limits and bind address for a TCP server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    bind_addr: SocketAddr,
    max_connections: usize,
    request_timeout: Duration,
    max_queued_requests: usize,
    session_options: SessionOptions,
}

impl ServerConfig {
    /// Creates a server configuration with safe default limits.
    #[must_use]
    pub fn new(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_queued_requests: DEFAULT_MAX_QUEUED_REQUESTS,
            session_options: SessionOptions::default(),
        }
    }

    /// Sets the maximum number of live TCP connections.
    ///
    /// # Errors
    ///
    /// Returns an error when `limit` is zero.
    pub fn with_max_connections(mut self, limit: usize) -> Result<Self, ServerError> {
        validate_nonzero("maximum connections", limit)?;
        self.max_connections = limit;
        Ok(self)
    }

    /// Sets the deadline applied to each dispatched request.
    ///
    /// # Errors
    ///
    /// Returns an error when `duration` is zero.
    pub fn with_request_timeout(mut self, duration: Duration) -> Result<Self, ServerError> {
        if duration.is_zero() {
            return Err(ServerError::Config {
                message: "request timeout must be greater than zero".into(),
            });
        }
        self.request_timeout = duration;
        Ok(self)
    }

    /// Sets the number of normal requests that can wait behind an active
    /// request.
    ///
    /// # Errors
    ///
    /// Returns an error when `limit` is zero.
    pub fn with_max_queued_requests(mut self, limit: usize) -> Result<Self, ServerError> {
        validate_nonzero("maximum queued requests", limit)?;
        self.max_queued_requests = limit;
        Ok(self)
    }

    /// Sets the validated limits used by every connection session.
    #[must_use]
    pub fn with_session_options(mut self, options: SessionOptions) -> Self {
        self.session_options = options;
        self
    }

    /// Returns the TCP bind address.
    #[must_use]
    pub const fn bind_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    /// Returns the maximum number of live connections.
    #[must_use]
    pub const fn max_connections(&self) -> usize {
        self.max_connections
    }

    /// Returns the per-request deadline.
    #[must_use]
    pub const fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Returns the maximum number of queued requests per connection.
    #[must_use]
    pub const fn max_queued_requests(&self) -> usize {
        self.max_queued_requests
    }

    /// Returns the limits used by every connection session.
    #[must_use]
    pub const fn session_options(&self) -> SessionOptions {
        self.session_options
    }
}

fn validate_nonzero(name: &str, value: usize) -> Result<(), ServerError> {
    if value == 0 {
        return Err(ServerError::Config {
            message: format!("{name} must be greater than zero"),
        });
    }
    Ok(())
}

/// A single-node TCP document database server.
#[derive(Debug, Clone)]
pub struct Server {
    config: ServerConfig,
    db: Db,
}

impl Server {
    /// Creates a server over an open storage database.
    #[must_use]
    pub fn new(db: Db, config: ServerConfig) -> Self {
        Self { config, db }
    }

    /// Runs until listener failure.
    ///
    /// # Errors
    ///
    /// Returns a bind, accept, or document database initialization error.
    pub async fn run(&self) -> Result<(), ServerError> {
        self.run_until(pending::<()>()).await
    }

    /// Runs until `shutdown` resolves, then cancels and awaits every
    /// connection.
    ///
    /// Each connection owns one session. Cancelling its task drops that
    /// session, which rolls back an active transaction and releases every
    /// cursor.
    ///
    /// # Errors
    ///
    /// Returns a bind, accept, or document database initialization error.
    pub async fn run_until<F>(&self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future,
    {
        let database = DocumentDatabase::open(self.db.clone())
            .await
            .map_err(|source| ServerError::Document { source })?;
        let listener = TcpListener::bind(&self.config.bind_addr).await?;
        let stop = CancelToken::new();
        let mut connections: Vec<JoinHandle<Result<(), ServerError>>> = Vec::new();
        let live = Rc::new(Cell::new(0usize));
        let shutdown = shutdown.fuse();
        futures_util::pin_mut!(shutdown);

        loop {
            let accept = listener.accept().fuse();
            futures_util::pin_mut!(accept);
            futures_util::select! {
                _ = shutdown => break,
                accepted = accept => {
                    let (stream, _peer) = accepted?;
                    if live.get() >= self.config.max_connections {
                        drop(stream);
                        continue;
                    }
                    let config = self.config.clone();
                    let db = self.db.clone();
                    let database = database.clone();
                    let connection_stop = stop.clone();
                    let live = live.clone();
                    live.set(live.get() + 1);
                    connections.push(compio::runtime::spawn(async move {
                        let _live = LiveConnection(live);
                        handle_connection(db, database, config, stream, connection_stop).await
                    }));
                },
            }
        }

        stop.cancel();
        for connection in connections {
            let _ = connection.cancel().await;
        }
        Ok(())
    }
}

struct LiveConnection(Rc<Cell<usize>>);

impl Drop for LiveConnection {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

enum ActiveExit {
    Completed(WireFrame),
    Cancelled(WireFrame),
    TimedOut(WireFrame),
    Close(WireFrame),
    Disconnected,
    Shutdown,
}

async fn handle_connection(
    db: Db,
    database: DocumentDatabase,
    config: ServerConfig,
    stream: TcpStream,
    stop: CancelToken,
) -> Result<(), ServerError> {
    let mut framed = Framed::symmetric(CraveCodec, CraveFramer).with_duplex(stream);
    if !handshake(&mut framed, stop.clone()).await? {
        return Ok(());
    }

    let mut session = database.session(config.session_options);
    let mut queue = VecDeque::new();
    loop {
        let request = if let Some(request) = queue.pop_front() {
            request
        } else {
            let incoming = framed.next().fuse();
            let stopped = stop.clone().wait().fuse();
            futures_util::pin_mut!(incoming, stopped);
            futures_util::select! {
                _ = stopped => break,
                incoming = incoming => match incoming {
                    Some(Ok(frame)) => frame,
                    Some(Err(error)) => return Err(error),
                    None => break,
                },
            }
        };

        if let Err(error) = validate_request_frame(&request) {
            framed.send(error_response(&request.header, error)).await?;
            continue;
        }
        match request.header.opcode {
            Opcode::Close => {
                framed
                    .send(make_response(&request.header, Status::Ok, Vec::new()))
                    .await?;
                break;
            }
            Opcode::Cancel => {
                let error = WireError::new(
                    ErrorCode::InvalidState,
                    false,
                    "there is no active request to cancel",
                );
                framed.send(error_response(&request.header, error)).await?;
            }
            Opcode::Hello => {
                let error = WireError::new(
                    ErrorCode::InvalidState,
                    false,
                    "the connection handshake is already complete",
                );
                framed.send(error_response(&request.header, error)).await?;
            }
            _ => match run_active(
                ActiveContext {
                    db: &db,
                    database: &database,
                    config: &config,
                    stop: stop.clone(),
                },
                &mut session,
                &mut framed,
                &mut queue,
                request,
            )
            .await?
            {
                ActiveExit::Completed(response) => framed.send(response).await?,
                ActiveExit::Cancelled(response) | ActiveExit::TimedOut(response) => {
                    rollback(&mut session);
                    framed.send(response).await?;
                }
                ActiveExit::Close(response) => {
                    rollback(&mut session);
                    framed.send(response).await?;
                    break;
                }
                ActiveExit::Disconnected | ActiveExit::Shutdown => break,
            },
        }
    }
    rollback(&mut session);
    Ok(())
}

async fn handshake(framed: &mut Transport, stop: CancelToken) -> Result<bool, ServerError> {
    loop {
        let incoming = framed.next().fuse();
        let stopped = stop.clone().wait().fuse();
        futures_util::pin_mut!(incoming, stopped);
        let request = futures_util::select! {
            _ = stopped => return Ok(false),
            incoming = incoming => match incoming {
                Some(Ok(frame)) => frame,
                Some(Err(error)) => return Err(error),
                None => return Ok(false),
            },
        };
        if let Err(error) = validate_request_frame(&request) {
            framed.send(error_response(&request.header, error)).await?;
            continue;
        }
        if request.header.opcode != Opcode::Hello {
            let error = WireError::new(
                ErrorCode::InvalidState,
                false,
                "Hello v2 must complete before database requests",
            );
            framed.send(error_response(&request.header, error)).await?;
            continue;
        }
        let hello = match decode_hello(&request.body) {
            Ok(hello) => hello,
            Err(error) => {
                framed.send(error_response(&request.header, error)).await?;
                continue;
            }
        };
        if hello.protocol_version != PROTOCOL_VERSION {
            let error = WireError::new(
                ErrorCode::UnsupportedVersion,
                false,
                format!(
                    "protocol version {} is unsupported; server requires {PROTOCOL_VERSION}",
                    hello.protocol_version
                ),
            );
            framed.send(error_response(&request.header, error)).await?;
            continue;
        }
        if std::str::from_utf8(&hello.client_name).is_err() {
            let error = WireError::new(
                ErrorCode::InvalidArgument,
                false,
                "Hello client name is not valid UTF-8",
            );
            framed.send(error_response(&request.header, error)).await?;
            continue;
        }
        framed.send(hello_response(&request.header)?).await?;
        return Ok(true);
    }
}

fn decode_hello(body: &[u8]) -> Result<HelloRequest, WireError> {
    use deku::prelude::DekuContainerRead;

    let ((rest, offset), hello) = HelloRequest::from_bytes((body, 0)).map_err(|error| {
        WireError::new(
            ErrorCode::InvalidArgument,
            false,
            format!("malformed Hello payload: {error}"),
        )
    })?;
    if !rest.is_empty() || offset != 0 {
        return Err(WireError::new(
            ErrorCode::InvalidArgument,
            false,
            "Hello payload has trailing data",
        ));
    }
    Ok(hello)
}

fn hello_response(request: &FrameHeader) -> Result<WireFrame, ServerError> {
    use deku::prelude::DekuContainerWrite;

    let response = HelloResponse {
        protocol_version: PROTOCOL_VERSION,
        server_name_len: u8::try_from(SERVER_NAME.len()).map_err(|_| ServerError::Protocol {
            message: "server name is too long".into(),
        })?,
        server_name: SERVER_NAME.to_vec(),
        capabilities: SERVER_CAPABILITIES,
    };
    let body = response.to_bytes().map_err(ServerError::from)?;
    Ok(make_response(request, Status::Ok, body))
}

struct ActiveContext<'a> {
    db: &'a Db,
    database: &'a DocumentDatabase,
    config: &'a ServerConfig,
    stop: CancelToken,
}

async fn run_active(
    context: ActiveContext<'_>,
    session: &mut Session,
    framed: &mut Transport,
    queue: &mut VecDeque<WireFrame>,
    request: WireFrame,
) -> Result<ActiveExit, ServerError> {
    let request_id = request.header.request_id;
    let timeout_response_header = request.header.clone();
    let dispatch = timeout(
        context.config.request_timeout,
        dispatch(context.db, context.database, session, request),
    )
    .fuse();
    let stopped = context.stop.wait().fuse();
    futures_util::pin_mut!(dispatch, stopped);

    loop {
        let incoming = framed.next().fuse();
        futures_util::pin_mut!(incoming);
        futures_util::select! {
            _ = stopped => return Ok(ActiveExit::Shutdown),
            result = dispatch => return Ok(match result {
                Ok(response) => ActiveExit::Completed(response),
                Err(_) => ActiveExit::TimedOut(error_response(
                    &timeout_response_header,
                    WireError::new(ErrorCode::Timeout, true, "request deadline exceeded"),
                )),
            }),
            incoming = incoming => {
                let next = match incoming {
                    Some(Ok(frame)) => frame,
                    Some(Err(error)) => return Err(error),
                    None => return Ok(ActiveExit::Disconnected),
                };
                if let Err(error) = validate_request_frame(&next) {
                    framed.send(error_response(&next.header, error)).await?;
                    continue;
                }
                match next.header.opcode {
                    Opcode::Cancel => {
                        let target = decode_cancel_target(&next)?;
                        if target != request_id {
                            let error = WireError::new(
                                ErrorCode::InvalidState,
                                false,
                                format!("request {target} is not active"),
                            );
                            framed.send(error_response(&next.header, error)).await?;
                            continue;
                        }
                        framed
                            .send(make_response(&next.header, Status::Ok, Vec::new()))
                            .await?;
                        return Ok(ActiveExit::Cancelled(error_response(
                            &timeout_response_header,
                            WireError::new(ErrorCode::Cancelled, false, "request was cancelled"),
                        )));
                    }
                    Opcode::Close => {
                        let response = make_response(&next.header, Status::Ok, Vec::new());
                        return Ok(ActiveExit::Close(response));
                    }
                    Opcode::Hello => {
                        let error = WireError::new(
                            ErrorCode::InvalidState,
                            false,
                            "the connection handshake is already complete",
                        );
                        framed.send(error_response(&next.header, error)).await?;
                    }
                    _ if queue.len() >= context.config.max_queued_requests => {
                        let error = WireError::new(
                            ErrorCode::ResourceExhausted,
                            false,
                            format!(
                                "request queue limit {} was reached",
                                context.config.max_queued_requests
                            ),
                        );
                        framed.send(error_response(&next.header, error)).await?;
                    }
                    _ => queue.push_back(next),
                }
            },
        }
    }
}

fn decode_cancel_target(frame: &WireFrame) -> Result<u32, ServerError> {
    if frame.body.len() != 4 {
        return Err(ServerError::Protocol {
            message: "validated Cancel payload did not contain four bytes".into(),
        });
    }
    Ok(u32::from_be_bytes([
        frame.body[0],
        frame.body[1],
        frame.body[2],
        frame.body[3],
    ]))
}

async fn dispatch(
    db: &Db,
    database: &DocumentDatabase,
    session: &mut Session,
    frame: WireFrame,
) -> WireFrame {
    if let Err(error) = validate_request_frame(&frame) {
        return error_response(&frame.header, error);
    }
    let result = match frame.header.opcode {
        Opcode::Ping => Ok(Vec::new()),
        Opcode::Get => match db.get(&frame.body).await {
            Ok(Some(value)) => Ok(value),
            Ok(None) => {
                return make_response(&frame.header, Status::NotFound, Vec::new());
            }
            Err(error) => Err(WireError::new(ErrorCode::Io, false, error.to_string())),
        },
        Opcode::Put => {
            let key_length = usize::from(frame.header.key_length);
            match db
                .put(&frame.body[..key_length], &frame.body[key_length..])
                .await
            {
                Ok(()) => Ok(Vec::new()),
                Err(error) => Err(WireError::new(ErrorCode::Io, false, error.to_string())),
            }
        }
        Opcode::Delete => match db.delete(&frame.body).await {
            Ok(()) => Ok(Vec::new()),
            Err(error) => Err(WireError::new(ErrorCode::Io, false, error.to_string())),
        },
        Opcode::DocumentCommand
        | Opcode::TransactionBegin
        | Opcode::TransactionCommit
        | Opcode::TransactionRollback
        | Opcode::CursorOpen
        | Opcode::CursorNext
        | Opcode::CursorClose => dispatch_document(database, session, &frame).await,
        Opcode::WriteBatch
        | Opcode::Scan
        | Opcode::ScanNext
        | Opcode::ScanClose
        | Opcode::SnapshotOpen
        | Opcode::SnapshotClose
        | Opcode::Flush => Err(WireError::new(
            ErrorCode::InvalidState,
            false,
            format!(
                "opcode {:?} is not implemented by protocol v2",
                frame.header.opcode
            ),
        )),
        Opcode::Hello | Opcode::Close | Opcode::Cancel => Err(WireError::new(
            ErrorCode::InvalidState,
            false,
            "control opcode reached request dispatcher",
        )),
    };
    match result {
        Ok(body) => make_response(&frame.header, Status::Ok, body),
        Err(error) => error_response(&frame.header, error),
    }
}

async fn dispatch_document(
    database: &DocumentDatabase,
    session: &mut Session,
    frame: &WireFrame,
) -> Result<Vec<u8>, WireError> {
    let request = DocumentWireCodec::decode_request(frame.header.opcode, &frame.body)?;
    let response = match request {
        DocumentRequest::Execute(command) => {
            let reply = if session.is_active() {
                session.execute(command).await
            } else {
                database.execute(command).await
            }
            .map_err(WireError::from)?;
            DocumentResponse::Reply(reply)
        }
        DocumentRequest::Begin(options) => {
            session.begin(options).await.map_err(WireError::from)?;
            DocumentResponse::Begun
        }
        DocumentRequest::Commit => {
            let commit = session.commit().await.map_err(WireError::from)?;
            DocumentResponse::Committed(commit)
        }
        DocumentRequest::Rollback => {
            session.rollback().map_err(WireError::from)?;
            DocumentResponse::RolledBack
        }
        DocumentRequest::OpenCursor {
            find,
            batch_documents,
        } => {
            let batch = session
                .open_cursor(find, batch_documents)
                .await
                .map_err(WireError::from)?;
            DocumentResponse::CursorBatch(batch)
        }
        DocumentRequest::GetMore {
            cursor_id,
            batch_documents,
        } => {
            let batch = session
                .get_more(cursor_id, batch_documents)
                .map_err(WireError::from)?;
            DocumentResponse::CursorBatch(batch)
        }
        DocumentRequest::CloseCursor { cursor_id } => {
            session.close_cursor(cursor_id).map_err(WireError::from)?;
            DocumentResponse::CursorClosed
        }
    };
    DocumentWireCodec::encode_response(&response)
}

fn rollback(session: &mut Session) {
    if session.is_active() {
        let _ = session.rollback();
    }
}

fn validate_request_frame(frame: &WireFrame) -> Result<(), WireError> {
    if frame.header.magic != Magic::Request {
        return Err(invalid_frame("request frame has response magic"));
    }
    if frame.header.status != Status::Ok {
        return Err(invalid_frame("request status must be zero"));
    }
    if frame.header.reserved != 0 {
        return Err(invalid_frame("request reserved field must be zero"));
    }
    if frame.header.request_id == 0 {
        return Err(invalid_frame("request identifier must be nonzero"));
    }
    if frame.header.flags & !flags::PIPELINE != 0 {
        return Err(invalid_frame(
            "request contains unknown or unsupported flags",
        ));
    }
    if usize::try_from(frame.header.body_length).ok() != Some(frame.body.len()) {
        return Err(invalid_frame(
            "request body length does not match its header",
        ));
    }

    let key_length = usize::from(frame.header.key_length);
    match frame.header.opcode {
        Opcode::Get | Opcode::Delete => {
            if key_length == 0 || key_length != frame.body.len() {
                return Err(invalid_frame(
                    "Get and Delete require a nonempty key that fills the body",
                ));
            }
        }
        Opcode::Put => {
            if key_length == 0 || key_length > frame.body.len() {
                return Err(invalid_frame("Put has an invalid key length"));
            }
        }
        _ if key_length != 0 => {
            return Err(invalid_frame("this opcode forbids a key length"));
        }
        _ => {}
    }

    match frame.header.opcode {
        Opcode::Ping | Opcode::Close if !frame.body.is_empty() => {
            Err(invalid_frame("this opcode requires an empty body"))
        }
        Opcode::Cancel if frame.body.len() != 4 => Err(invalid_frame(
            "Cancel requires one u32 target request identifier",
        )),
        _ => Ok(()),
    }
}

fn invalid_frame(message: impl Into<String>) -> WireError {
    WireError::new(ErrorCode::InvalidArgument, false, message)
}

fn error_response(request: &FrameHeader, error: WireError) -> WireFrame {
    let status = error.status();
    let body = match DocumentWireCodec::encode_error(&error) {
        Ok(body) => body,
        Err(_) => DocumentWireCodec::encode_error(&WireError::new(
            ErrorCode::Internal,
            false,
            "failed to encode structured server error",
        ))
        .unwrap_or_default(),
    };
    make_response(request, status, body)
}

fn make_response(request: &FrameHeader, status: Status, mut body: Vec<u8>) -> WireFrame {
    if body.len() > MAX_BODY_SIZE as usize {
        body.truncate(MAX_BODY_SIZE as usize);
    }
    let body_length = match u32::try_from(body.len()) {
        Ok(length) => length,
        Err(_) => MAX_BODY_SIZE,
    };
    WireFrame {
        header: FrameHeader {
            magic: Magic::Response,
            flags: 0,
            opcode: request.opcode,
            status,
            body_length,
            request_id: request.request_id,
            key_length: 0,
            reserved: 0,
        },
        body,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(opcode: Opcode, body_length: u32) -> FrameHeader {
        FrameHeader {
            magic: Magic::Request,
            flags: 0,
            opcode,
            status: Status::Ok,
            body_length,
            request_id: 7,
            key_length: 0,
            reserved: 0,
        }
    }

    #[test]
    fn config_rejects_zero_limits() {
        let address = SocketAddr::from(([127, 0, 0, 1], 6380));
        assert!(ServerConfig::new(address).with_max_connections(0).is_err());
        assert!(
            ServerConfig::new(address)
                .with_max_queued_requests(0)
                .is_err()
        );
        assert!(
            ServerConfig::new(address)
                .with_request_timeout(Duration::ZERO)
                .is_err()
        );
    }

    #[test]
    fn request_validation_rejects_control_fields() {
        let mut frame = WireFrame {
            header: header(Opcode::Ping, 0),
            body: Vec::new(),
        };
        frame.header.reserved = 1;
        assert_eq!(
            validate_request_frame(&frame)
                .expect_err("reserved field must fail")
                .code(),
            ErrorCode::InvalidArgument
        );
        frame.header.reserved = 0;
        frame.header.flags = flags::SNAPSHOT;
        assert!(validate_request_frame(&frame).is_err());
    }

    #[test]
    fn codec_rejects_header_body_mismatch() {
        let frame = WireFrame {
            header: header(Opcode::Ping, 1),
            body: Vec::new(),
        };
        let mut output = Vec::new();
        assert!(CraveCodec.encode(frame, &mut output).is_err());
    }

    #[test]
    fn capabilities_are_truthful() {
        assert_eq!(SERVER_CAPABILITIES & capability::SNAPSHOT, 0);
        assert_eq!(SERVER_CAPABILITIES & capability::COMPRESS_ZSTD, 0);
        assert_ne!(SERVER_CAPABILITIES & capability::PIPELINE, 0);
        assert_ne!(SERVER_CAPABILITIES & capability::DOCUMENT, 0);
        assert_ne!(SERVER_CAPABILITIES & capability::STRUCTURED_ERRORS, 0);
    }
}
