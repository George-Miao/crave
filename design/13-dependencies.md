# External Dependencies

## Runtime & I/O

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `compio` | 0.19 | Completion-based async runtime. Provides `io_uring`/IOCP file I/O, buffer pool (`AsyncReadManagedAt`), multishot reads (`AsyncReadMultiAt`), `Dispatcher` for compaction workers, and signal handling. Features: `runtime`, `macros`, `io`, `fs`, `signal`, `dispatcher`, `time`. Under `remote` feature: additionally `net`. | `io`, `engine`, `remote` |

## Error Handling

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `snafu` | 0.8 | Derive-based structured error types with context selectors. Used for all `Result<T, E>` error definitions across the project. | `algo`, `io`, `engine`, `remote` |

## Data & Serialization

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `bytes` | 1 | Efficient reference-counted byte buffers. `Bytes` backs decoded SSTable blocks in the block cache (cheap cloning, `IoBuf` compatible via compio's re-export of `compio-buf`). | `algo`, `io`, `engine` |
| `crc32fast` | 1 | Hardware-accelerated CRC32 checksums for WAL record integrity and SSTable block trailer verification. | `io` |

## Hashing

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `xxhash-rust` | 0.8 | xxh3 hash for bloom filter key hashing. A single 64-bit hash is split via double-hashing to derive `k` probe positions. | `algo` |

## Remote / Standalone Mode (feature = "remote")

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `deku` | 0.18 | Derive-based binary struct serialization/deserialization for the wire protocol. Features: `alloc` only (no `bits` — we only use byte-aligned fields). | `remote` |
| `clap` | 4 | CLI argument parsing with derive macros. Feature: `derive`. | `cli` |
| `futures-util` | 0.3 | `Stream`/`Sink` traits and combinators for the `Framed` API and signal-select in main. | `remote`, `main` |
| `compio` (addl. features) | 0.19 | `net` for `TcpListener`/`TcpStream`. Enabled under the `remote` feature gate. | `remote` |

## QUIC Transport (feature = "quic")

| Crate | Version | Purpose | Modules |
| - | - | - | - |
| `compio-quic` | 0.8 | QUIC endpoint, connection, and bidirectional stream types built on compio's runtime + `quinn-proto` state machine. Feature: `ring` (default, for rustls ring crypto backend). | `remote` |
| `rustls-pemfile` | 2 | Parse PEM-encoded TLS certificates and private keys from disk for QUIC server configuration. | `remote` |
