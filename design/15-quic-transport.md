# QUIC Transport

## Overview / Motivation

Crave's wire protocol is designed to be transport-agnostic (see [14-wire-protocol.md](14-wire-protocol.md)). The current server implementation supports only TCP. Adding QUIC as an alternative transport provides:

- **0-RTT connection establishment** — reduced latency for repeat clients
- **Built-in TLS 1.3** — mandatory encryption without a separate TLS layer
- **Head-of-line blocking avoidance** — via stream-per-request multiplexing; one slow response doesn't block others
- **Connection migration** — clients can switch networks (e.g. Wi-Fi → cellular) without reconnecting

QUIC is enabled by the existing `--quic` CLI flag and requires `--tls-cert` / `--tls-key` for the server certificate (QUIC mandates TLS).

---

## Design

### Crate Selection

`compio-quic` (0.8) is the natural choice:

| Crate | Pros | Cons | Decision |
| - | - | - | - |
| `compio-quic` | Native compio integration, uses `quinn-proto` state machine, already in compio ecosystem, provides `RecvStream`/`SendStream` with compio I/O traits | Younger crate, fewer production deployments | **Selected** |
| `quinn` | Mature, widely deployed | Built on tokio, incompatible with compio runtime | Rejected |
| `quiche` | Transport-agnostic C library | Requires manual UDP socket integration, FFI overhead, no compio trait impls | Rejected |
| `s2n-quic` | AWS-backed, well-tested | Tokio-only runtime, heavy dependency tree | Rejected |

### Module Layout

All QUIC code lives in `src/remote/` alongside the existing TCP server, gated behind `#[cfg(feature = "remote")]`:

```plain
src/remote/
├── mod.rs           # existing: re-exports
├── protocol.rs      # existing: frame types, codec (shared by TCP and QUIC)
├── server.rs        # existing: TCP server + new: unified server with QUIC
├── quic.rs          # new: QUIC endpoint, connection handler, TLS config
└── transport.rs     # new: Connection enum abstracting TCP/QUIC streams
```

### Transport Abstraction

A `Connection` enum wraps either a TCP stream or a QUIC bidirectional stream, providing a uniform interface for the existing `CraveFramer`/`CraveCodec` pipeline:

```rust
/// A transport-agnostic bidirectional byte stream.
pub enum Transport {
    /// Plain TCP connection.
    Tcp(TcpStream),
    /// A single QUIC bidirectional stream.
    Quic(QuicBiStream),
}
```

`compio-quic`'s `SendStream` and `RecvStream` implement compio's `AsyncRead`/`AsyncWrite` traits. We combine them into a `QuicBiStream` wrapper that implements the traits needed by `Framed`:

```rust
/// A QUIC bidirectional stream combining send and receive halves.
pub struct QuicBiStream {
    send: SendStream,
    recv: RecvStream,
}
```

### QUIC Endpoint Configuration

```rust
/// QUIC server configuration.
pub struct QuicConfig {
    /// Address to bind the UDP socket to.
    pub bind_addr: SocketAddr,
    /// Server TLS certificate chain (PEM).
    pub cert_path: PathBuf,
    /// Server TLS private key (PEM).
    pub key_path: PathBuf,
    /// Maximum concurrent bidirectional streams per connection.
    pub max_streams: u32,
    /// Idle timeout before closing a connection.
    pub idle_timeout_ms: u32,
}
```

TLS configuration uses `rustls` (pulled in transitively by `compio-quic`):

```rust
fn build_server_config(cert_path: &Path, key_path: &Path) -> Result<ServerConfig> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;

    let mut config = quinn_proto::ServerConfig::with_crypto(Arc::new(
        QuicServerConfig::try_from(crypto)?,
    ));

    let mut transport = quinn_proto::TransportConfig::default();
    transport.max_concurrent_bidi_streams(VarInt::from_u32(64));
    transport.max_idle_timeout(Some(IdleTimeout::from(VarInt::from_u32(30_000))));
    config.transport_config(Arc::new(transport));

    Ok(config)
}
```

### Stream Multiplexing

As described in [14-wire-protocol.md](14-wire-protocol.md), QUIC supports two modes:

1. **Stream-per-request**: Client opens a new bidirectional stream for each request, half-closes after sending. Server detects the half-close, processes the request, responds, and closes the stream. This is the recommended mode for maximum concurrency.

2. **Shared stream**: A single long-lived bidirectional stream behaving like a TCP connection with pipelining via opaque request IDs.

The server detects the mode per-stream: if the receive half is closed after exactly one frame, it's stream-per-request. Otherwise, it enters shared-stream mode (same logic as TCP handler).

### Accept Loop

```rust
/// Runs the QUIC endpoint, accepting connections and spawning handlers.
async fn run_quic(endpoint: Endpoint, db: Db) -> Result<(), ServerError> {
    while let Some(incoming) = endpoint.wait_incoming().await {
        let conn = incoming.await?;
        let db = db.clone();
        compio::runtime::spawn(async move {
            if let Err(e) = handle_quic_connection(db, conn).await {
                eprintln!("QUIC connection error: {e}");
            }
        }).detach();
    }
    Ok(())
}

/// Handles a single QUIC connection by accepting bidirectional streams.
async fn handle_quic_connection(db: Db, conn: Connection) -> Result<(), ServerError> {
    loop {
        let (send, recv) = conn.accept_bi().await?;
        let db = db.clone();
        compio::runtime::spawn(async move {
            let stream = QuicBiStream { send, recv };
            if let Err(e) = handle_stream(db, Transport::Quic(stream)).await {
                eprintln!("QUIC stream error: {e}");
            }
        }).detach();
    }
}
```

### Unified Server

The existing `Server` struct is extended to optionally run both TCP and QUIC listeners concurrently:

```rust
pub struct Server {
    config: ServerConfig,
    quic_config: Option<QuicConfig>,
    db: Db,
}

impl Server {
    pub async fn run(&self) -> Result<(), ServerError> {
        match &self.quic_config {
            None => self.run_tcp_only().await,
            Some(qc) => {
                // Run TCP and QUIC accept loops concurrently
                let tcp = self.run_tcp();
                let quic = self.run_quic(qc);
                futures_util::future::select(Box::pin(tcp), Box::pin(quic)).await;
                Ok(())
            }
        }
    }
}
```

### Error Handling

New error variants added to `ServerError`:

```rust
/// TLS configuration error (invalid cert/key).
#[snafu(display("TLS configuration error: {source}"))]
Tls { source: rustls::Error },

/// QUIC connection error.
#[snafu(display("QUIC error: {source}"))]
Quic { source: compio_quic::ConnectionError },
```

---

## Integration Points

| Module | Integration |
| - | - |
| `src/remote/server.rs` | Refactor `handle_connection` to accept `Transport` instead of `TcpStream`; add QUIC accept loop |
| `src/remote/protocol.rs` | No changes — codec and frame types are transport-agnostic |
| `src/cli.rs` | Already has `--quic`, `--tls-cert`, `--tls-key` flags; wire them to `QuicConfig` |
| `src/main.rs` | Pass `QuicConfig` to `Server` when `--quic` is set; validate cert/key paths exist |

---

## Configuration

### CLI Arguments (already defined)

| Flag | Type | Description |
| - | - | - |
| `--quic` | bool | Enable QUIC transport alongside TCP |
| `--tls-cert` | PathBuf | Path to PEM certificate chain (required with `--quic`) |
| `--tls-key` | PathBuf | Path to PEM private key (required with `--quic`) |

### Feature Gate

QUIC support is part of the existing `remote` feature. A separate `quic` sub-feature is added to avoid pulling in `compio-quic` + `rustls` for TCP-only users:

```toml
[features]
remote = ["deku", "clap", "compio/net", "futures-util"]
quic = ["remote", "compio-quic"]
```

The `--quic` CLI flag is always parseable (it's just a bool), but actually starting the QUIC endpoint requires the `quic` feature at compile time. If `--quic` is passed without the feature, the binary prints an error and exits.

---

## Alternatives Considered

| Approach | Pros | Cons | Decision |
| - | - | - | - |
| TCP-only with optional TLS (`compio-tls`) | Simpler, fewer deps | No multiplexing, no 0-RTT, no migration | Rejected for QUIC use-case (keep TCP as default) |
| HTTP/3 via `h3` crate on top of `compio-quic` | Standards-based, browser-compatible | Adds HTTP framing overhead, not needed for a binary KV protocol | Rejected |
| Raw UDP with custom reliability | Maximum control | Enormous implementation effort, no TLS | Rejected |
| `quiche` (Cloudflare) | Battle-tested C library | Requires manual UDP socket integration, no compio trait impls, FFI | Rejected |

---

## Dependencies

| Crate | Version | Purpose | Feature gate |
| - | - | - | - |
| `compio-quic` | 0.8 | QUIC endpoint, connection, and stream types built on compio + quinn-proto | `quic` |
| `rustls` | 0.23 (transitive) | TLS 1.3 for QUIC (pulled in by compio-quic) | `quic` |
| `quinn-proto` | 0.11 (transitive) | QUIC state machine (pulled in by compio-quic) | `quic` |
| `rustls-pemfile` | 2 | Parse PEM certificate and key files | `quic` |

Note: `rustls` and `quinn-proto` are transitive dependencies of `compio-quic` and do not need explicit listing in `Cargo.toml` unless we need direct access to their types for configuration.
