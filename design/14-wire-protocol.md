# Wire Protocol

## Prior Art Summary

| System | Encoding | Transport | Key Features |
| - | - | - | - |
| Redis RESP | Text with type-prefix bytes, CRLF terminated | TCP | Simple, human-readable, pipelining, push mode |
| Memcached Binary | Fixed 24-byte header + body (extras, key, value) | TCP | Fast parsing via fixed header, opaque field for correlation, quiet commands |
| etcd v3 | gRPC / Protocol Buffers | HTTP/2 | Typed services (KV, Watch, Lease), streaming, revision-based MVCC |
| CockroachDB | gRPC / Protocol Buffers | TCP (custom RPC) | BatchRequest/BatchResponse, range-addressed routing |
| TiKV | gRPC / Protocol Buffers | TCP | Region-based routing, coprocessor streaming |

**Design choices for Crave:**

- **Binary framed protocol** (like memcached) — fast to parse, no escaping, zero-copy friendly.
- **Fixed 16-byte header** — smaller than memcached's 24 bytes; sufficient for a single-node KV store without CAS/vbucket.
- **Opaque request ID** — enables pipelining and out-of-order responses (especially useful over QUIC).
- **Transport-agnostic framing** — operates over any reliable ordered byte stream (TCP connection or QUIC stream).
- **No protobuf dependency** — keeps the protocol minimal and avoids code generation; hand-rolled encode/decode is trivial for the small message set.

---

## Transport Layer

Crave exposes its wire protocol over two transports, selectable at server startup:

### TCP

A standard TCP listener (`compio::net::TcpListener`). Each accepted connection is a single bidirectional byte stream carrying interleaved request and response frames. Optional TLS via `compio::tls`.

### QUIC

A QUIC endpoint (`compio::quic`). Each client connection may open multiple bidirectional streams. Two multiplexing modes:

1. **Stream-per-request** — client opens a new QUIC stream per request. The server sends the response on the same stream, then closes it. Natural head-of-line blocking avoidance.
2. **Shared stream** — a single long-lived bidirectional stream, behaving identically to TCP mode (pipelining via opaque IDs).

The server auto-detects the mode: if a stream carries exactly one request and the client half-closes, the server responds and closes. Otherwise it enters shared-stream pipelining mode.

QUIC provides built-in TLS 1.3, 0-RTT connection establishment, and connection migration — beneficial for latency-sensitive clients.

### Abstraction

Both transports present the same `AsyncRead + AsyncWrite` byte-stream interface to the codec layer. The protocol implementation is shared:

```rust
/// A transport-agnostic connection.
/// Wraps either a TCP stream or a QUIC bidirectional stream.
pub enum Connection {
    Tcp(TcpStream),
    Tls(TlsStream<TcpStream>),
    Quic(QuicBiStream),
}
```

---

## Frame Format

Every message (request or response) is a **frame** consisting of a fixed-size header followed by a variable-length body.

### Header (16 bytes)

```plain
Byte:  0       1       2       3       4       5       6       7
      +-------+-------+-------+-------+-------+-------+-------+-------+
    0 | Magic | Flags | Opcode|Status | Body Length (u32 BE)          |
      +-------+-------+-------+-------+-------+-------+-------+-------+
    8 | Request ID (u32 BE)           | Key Length (u16 BE) | Rsvd    |
      +-------+-------+-------+-------+-------+-------+-------+-------+
   16 | ... body bytes (Body Length) ...
```

| Offset | Size | Field | Description |
| - | - | - | - |
| 0 | 1 | Magic | `0xC0` for request, `0xC1` for response |
| 1 | 1 | Flags | Bit flags (see below) |
| 2 | 1 | Opcode | Command opcode (request) or echoed opcode (response) |
| 3 | 1 | Status | `0x00` in requests; response status code |
| 4 | 4 | Body Length | Total byte length of the body following the header (big-endian u32). Max 256 MiB enforced. |
| 8 | 4 | Request ID | Client-assigned opaque identifier, echoed verbatim in the response. Enables pipelining. |
| 12 | 2 | Key Length | Byte length of the key within the body (big-endian u16). Max 64 KiB. |
| 14 | 2 | Reserved | Must be zero. Future use. |

### Flags byte

```plain
Bit 7 (MSB): PIPELINE — set when the client expects to send more requests on this stream without waiting for responses.
Bit 6:       COMPRESS — body payload is compressed (zstd).
Bit 5:       SNAPSHOT — operation uses a snapshot (snapshot ID in body prefix).
Bits 4–0:    Reserved, must be zero.
```

### Body layout

The body is divided into segments whose lengths are derived from the header:

```plain
[ key (Key Length bytes) ] [ value (Body Length - Key Length bytes) ]
```

For commands with additional structured data (e.g. WriteBatch, range bounds), the value portion carries a sub-format defined per-opcode below.

---

## Opcodes

### Requests

| Opcode | Name | Key | Value / Payload | Description |
| - | - | - | - | - |
| `0x01` | Get | Required | None | Fetch value for key |
| `0x02` | Put | Required | Required (value bytes) | Insert or update key |
| `0x03` | Delete | Required | None | Tombstone a key |
| `0x04` | WriteBatch | None | Batch payload (see below) | Atomic batch of puts/deletes |
| `0x05` | Scan | None | Scan descriptor (see below) | Open an iterator over a range |
| `0x06` | ScanNext | None | Iterator state (iter_id u32 + count u32) | Fetch next N entries from iterator |
| `0x07` | ScanClose | None | iter_id (u32) | Close server-side iterator |
| `0x08` | SnapshotOpen | None | None | Create a snapshot, returns snapshot_id |
| `0x09` | SnapshotClose | None | snapshot_id (u64) | Release a snapshot |
| `0x0A` | Flush | None | None | Force memtable flush |
| `0x0B` | Ping | None | None | Keepalive / latency probe |
| `0x0C` | Hello | None | Hello payload (see below) | Connection handshake |
| `0x0D` | Close | None | None | Graceful connection shutdown |

### Responses

Responses echo the request's opcode. The **Status** byte indicates outcome:

| Status | Name | Description |
| - | - | - |
| `0x00` | Ok | Success |
| `0x01` | NotFound | Key does not exist (for Get) |
| `0x02` | InvalidArgument | Malformed request |
| `0x03` | Corruption | Database corruption detected |
| `0x04` | IoError | I/O failure |
| `0x05` | Closed | Database is shutting down |
| `0x06` | ServerError | Internal error (body contains UTF-8 message) |

On error (status != 0), the body contains a UTF-8 error description string.

---

## Command Details

### Get (0x01)

**Request:** Header with key. No value body.

**Response (found):** Status `0x00`. Body = value bytes.

**Response (not found):** Status `0x01`. Empty body.

### Put (0x02)

**Request:** Header with key. Value body = the value to store.

**Response:** Status `0x00`. Empty body.

### Delete (0x03)

**Request:** Header with key. No value body.

**Response:** Status `0x00`. Empty body.

### WriteBatch (0x04)

**Request:** Key Length = 0. Body contains the batch payload:

```plain
[ entry_count: u32 BE ]
[ entries... ]

Each entry:
  [ type: u8 ]        — 0x01 = Put, 0x02 = Delete
  [ key_len: u16 BE ]
  [ key: key_len bytes ]
  [ value_len: u32 BE ] — only present for Put
  [ value: value_len bytes ] — only present for Put
```

**Response:** Status `0x00`. Empty body.

### Scan (0x05)

**Request:** Key Length = 0. Body = scan descriptor:

```plain
[ snapshot_id: u64 BE ]   — 0 for current state
[ start_len: u16 BE ]
[ start: start_len bytes ] — inclusive lower bound (empty = beginning)
[ end_len: u16 BE ]
[ end: end_len bytes ]     — exclusive upper bound (empty = unbounded)
[ limit: u32 BE ]          — max entries per ScanNext batch (0 = server default)
```

**Response:** Status `0x00`. Body:

```plain
[ iter_id: u32 BE ]  — server-assigned iterator handle
```

### ScanNext (0x06)

**Request:** Key Length = 0. Body:

```plain
[ iter_id: u32 BE ]
[ count: u32 BE ]    — max entries to return in this batch
```

**Response:** Status `0x00`. Body:

```plain
[ has_more: u8 ]     — 0x01 if more entries remain, 0x00 if exhausted
[ entry_count: u32 BE ]
[ entries... ]

Each entry:
  [ key_len: u16 BE ]
  [ key: key_len bytes ]
  [ value_len: u32 BE ]
  [ value: value_len bytes ]
```

### ScanClose (0x07)

**Request:** Key Length = 0. Body = `[ iter_id: u32 BE ]`.

**Response:** Status `0x00`. Empty body.

### SnapshotOpen (0x08)

**Request:** Empty body.

**Response:** Status `0x00`. Body = `[ snapshot_id: u64 BE ]`.

### SnapshotClose (0x09)

**Request:** Key Length = 0. Body = `[ snapshot_id: u64 BE ]`.

**Response:** Status `0x00`. Empty body.

### Flush (0x0A)

**Request:** Empty body.

**Response:** Status `0x00`. Empty body.

### Ping (0x0B)

**Request:** Empty body.

**Response:** Status `0x00`. Empty body.

### Hello (0x0C)

Sent by the client immediately after connecting. Establishes protocol version and optional capabilities.

**Request:** Key Length = 0. Body:

```plain
[ protocol_version: u8 ]  — currently 0x01
[ client_name_len: u8 ]
[ client_name: UTF-8 ]
```

**Response:** Status `0x00`. Body:

```plain
[ protocol_version: u8 ]  — server's chosen version (<= client's)
[ server_name_len: u8 ]
[ server_name: UTF-8 ]    — e.g. "crave/0.1.0"
[ capabilities: u32 BE ]  — bitmask of supported features
```

Capability bits:

```plain
Bit 0: COMPRESS_ZSTD — server supports zstd body compression
Bit 1: SNAPSHOT      — server supports snapshot operations
Bit 2: PIPELINE      — server supports pipelined requests
```

### Close (0x0D)

**Request:** Empty body.

**Response:** Status `0x00`. Empty body. Server closes connection after sending.

---

## Pipelining

Clients MAY send multiple requests without waiting for responses. The server processes requests in order and sends responses in the same order, correlated by Request ID. This is identical to Redis pipelining.

Over QUIC with stream-per-request mode, pipelining is implicit — each stream is independent and responses may arrive out of order (the Request ID enables reassembly).

---

## Compression

When the `COMPRESS` flag is set in the header, the body (after the header) is a zstd-compressed blob. The receiver decompresses before interpreting the body layout. Compression is negotiated during `Hello` — if both sides support it, either may compress individual frames where beneficial (typically for values > 1 KiB).

---

## Flow Control & Limits

| Parameter | Default | Description |
| - | - | - |
| Max body size | 256 MiB | Reject frames with body > 256 MiB |
| Max key size | 64 KiB | Enforced by u16 Key Length field |
| Max concurrent iterators | 64 per connection | Prevents resource exhaustion |
| Max pipelined requests | 1024 | Backpressure via TCP/QUIC flow control |
| Idle timeout | 300 s | Server closes idle connections |
| Max connections | Configurable | Per-server limit |

---

## Error Handling

- If the server cannot parse a frame header (invalid magic, reserved bits set), it sends a response with status `InvalidArgument` and closes the connection.
- If a request references an unknown iterator or snapshot ID, the server returns `InvalidArgument`.
- On I/O errors during processing, the server returns `IoError` with a descriptive body.
- The client SHOULD implement exponential backoff on connection failures.

---

## Security

- **TLS**: TCP connections SHOULD use TLS 1.3 via `compio::tls`. QUIC provides TLS 1.3 natively.
- **Authentication**: The `Hello` handshake can be extended with an `AUTH` extension (token-based). Not in v1.
- **No plaintext credentials** in the protocol — future auth uses challenge-response or mutual TLS.
- **Resource limits** prevent denial-of-service via oversized frames or iterator exhaustion.

---

## Wire Examples

### Get "hello" → "world"

**Request (29 bytes):**

```plain
Header (16 bytes):
  C0 00 01 00  00 00 00 05  00 00 00 01  00 05 00 00
  │  │  │  │   └─ body=5    └─ reqid=1   └─ keylen=5
  │  │  │  └─ status=0 (req)
  │  │  └─ opcode=Get
  │  └─ flags=0
  └─ magic=request

Body (5 bytes):
  68 65 6C 6C 6F                                     ("hello")
```

**Response (21 bytes):**

```plain
Header (16 bytes):
  C1 00 01 00  00 00 00 05  00 00 00 01  00 00 00 00
  │  │  │  │   └─ body=5    └─ reqid=1   └─ keylen=0
  │  │  │  └─ status=Ok
  │  │  └─ opcode=Get (echo)
  │  └─ flags=0
  └─ magic=response

Body (5 bytes):
  77 6F 72 6C 64                                     ("world")
```

### Put "foo" = "bar"

**Request (22 bytes):**

```plain
Header: C0 00 02 00  00 00 00 06  00 00 00 02  00 03 00 00
Body:   66 6F 6F 62 61 72                            ("foo" + "bar")
```

**Response (16 bytes):**

```plain
Header: C1 00 02 00  00 00 00 00  00 00 00 02  00 00 00 00
```

---

## Comparison with Alternatives Considered

| Approach | Pros | Cons | Decision |
| - | - | - | - |
| gRPC/protobuf | Strongly typed, streaming, ecosystem | Heavy dependency, code generation, HTTP/2 overhead | Rejected — too heavy for embedded KV |
| Redis RESP | Simple, human-readable, wide tooling | Text parsing overhead, no native binary values, no compression | Rejected — text overhead hurts throughput |
| Memcached binary | Proven, fast parsing | 24-byte header, CAS/vbucket fields unused for us | Inspired our design (trimmed header) |
| Custom binary + deku (chosen) | Minimal, zero-copy friendly, compio-native, derive-based symmetric ser/de | Requires bespoke client libraries | Accepted |
| Manual encode/decode | No extra dependency | Redundant code, easy to desync read/write | Rejected in favor of deku |

---

## Serialization with `deku`

Instead of hand-rolling binary encode/decode for the wire types, we use [`deku`](https://docs.rs/deku) — a derive-macro crate for declarative, symmetric binary serialization. This eliminates redundant parsing code and guarantees that read/write are always in sync.

### Frame Header

```rust
use deku::prelude::*;

/// Magic byte distinguishing requests from responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(id_type = "u8")]
pub enum Magic {
    #[deku(id = 0xC0)]
    Request,
    #[deku(id = 0xC1)]
    Response,
}

/// Command opcode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(id_type = "u8")]
#[repr(u8)]
pub enum Opcode {
    #[deku(id = 0x01)] Get = 0x01,
    #[deku(id = 0x02)] Put = 0x02,
    #[deku(id = 0x03)] Delete = 0x03,
    #[deku(id = 0x04)] WriteBatch = 0x04,
    #[deku(id = 0x05)] Scan = 0x05,
    #[deku(id = 0x06)] ScanNext = 0x06,
    #[deku(id = 0x07)] ScanClose = 0x07,
    #[deku(id = 0x08)] SnapshotOpen = 0x08,
    #[deku(id = 0x09)] SnapshotClose = 0x09,
    #[deku(id = 0x0A)] Flush = 0x0A,
    #[deku(id = 0x0B)] Ping = 0x0B,
    #[deku(id = 0x0C)] Hello = 0x0C,
    #[deku(id = 0x0D)] Close = 0x0D,
}

/// Response status code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(id_type = "u8")]
#[repr(u8)]
pub enum Status {
    #[deku(id = 0x00)] Ok = 0x00,
    #[deku(id = 0x01)] NotFound = 0x01,
    #[deku(id = 0x02)] InvalidArgument = 0x02,
    #[deku(id = 0x03)] Corruption = 0x03,
    #[deku(id = 0x04)] IoError = 0x04,
    #[deku(id = 0x05)] Closed = 0x05,
    #[deku(id = 0x06)] ServerError = 0x06,
}

/// Fixed 16-byte frame header.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite, DekuSize)]
#[deku(endian = "big")]
pub struct FrameHeader {
    pub magic: Magic,
    pub flags: u8,
    pub opcode: Opcode,
    pub status: Status,
    pub body_length: u32,
    pub request_id: u32,
    pub key_length: u16,
    pub reserved: u16,
}
```

### Payload Types

```rust
/// A single entry in a WriteBatch payload.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct BatchEntry {
    pub entry_type: u8, // 0x01 = Put, 0x02 = Delete
    #[deku(update = "self.key.len()")]
    pub key_len: u16,
    #[deku(count = "key_len")]
    pub key: Vec<u8>,
    /// Only present when entry_type == 0x01 (Put).
    #[deku(cond = "*entry_type == 0x01", update = "self.value.len()")]
    pub value_len: Option<u32>,
    #[deku(cond = "*entry_type == 0x01", count = "value_len.unwrap_or(0)")]
    pub value: Vec<u8>,
}

/// WriteBatch body payload.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct BatchPayload {
    #[deku(update = "self.entries.len()")]
    pub entry_count: u32,
    #[deku(count = "entry_count")]
    pub entries: Vec<BatchEntry>,
}

/// Scan request descriptor.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct ScanDescriptor {
    pub snapshot_id: u64,
    #[deku(update = "self.start.len()")]
    pub start_len: u16,
    #[deku(count = "start_len")]
    pub start: Vec<u8>,
    #[deku(update = "self.end.len()")]
    pub end_len: u16,
    #[deku(count = "end_len")]
    pub end: Vec<u8>,
    pub limit: u32,
}

/// ScanNext response entry.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct ScanEntry {
    #[deku(update = "self.key.len()")]
    pub key_len: u16,
    #[deku(count = "key_len")]
    pub key: Vec<u8>,
    #[deku(update = "self.value.len()")]
    pub value_len: u32,
    #[deku(count = "value_len")]
    pub value: Vec<u8>,
}

/// Hello request payload.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct HelloRequest {
    pub protocol_version: u8,
    #[deku(update = "self.client_name.len()")]
    pub client_name_len: u8,
    #[deku(count = "client_name_len")]
    pub client_name: Vec<u8>,
}

/// Hello response payload.
#[derive(Debug, Clone, PartialEq, Eq, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct HelloResponse {
    pub protocol_version: u8,
    #[deku(update = "self.server_name.len()")]
    pub server_name_len: u8,
    #[deku(count = "server_name_len")]
    pub server_name: Vec<u8>,
    pub capabilities: u32,
}
```

### Integration with `compio::io::Framed`

The `Framed` adapter from `compio::io` takes a `Codec` + `Framer`. We implement:

1. A custom `Framer` that uses the 16-byte header's `body_length` to determine frame boundaries.
2. A `Codec` (implementing `Encoder`/`Decoder`) that uses `deku`'s `from_bytes` / `to_bytes` on `FrameHeader` + body.

Since `deku` supports `NoSeek` for non-seekable streams (like TCP), we wrap the reader in `deku::noseek::NoSeek` when reading directly from a stream outside of `Framed`.

---

## Dependencies

| Crate | Version | Purpose |
| - | - | - |
| `compio` | 0.19 | TCP listener, async I/O, `Framed` codec/framer |
| `deku` | 0.18 | Derive-based binary struct serialization/deserialization |
| `futures-util` | 0.3 | `Stream`/`Sink` traits for `Framed` |
| `bytes` | 1 | Efficient buffer management, zero-copy slicing |
