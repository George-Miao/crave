# External Dependencies

## Runtime & I/O

| Crate | Version | Purpose | Workspace Crates |
| - | - | - | - |
| `compio` | 0.19 | Completion-based async runtime. Provides `io_uring`/IOCP file I/O, buffer pool (`AsyncReadManagedAt`), multishot reads (`AsyncReadMultiAt`), `Dispatcher` for compaction workers, and `CancelToken` for graceful shutdown. Features: `runtime`, `macros`, `io`, `fs`, `signal`, `dispatcher`, `time`. | `cravedb::io`, `cravedb::engine` |
| `compio-buf` | 0.8 | `IoBuf`/`IoBufMut` traits for owned-buffer async I/O. Feature `bytes` enables `Bytes` as an `IoBuf` implementor. | `cravedb::io` |

## Error Handling

| Crate | Version | Purpose | Workspace Crates |
| - | - | - | - |
| `snafu` | 0.8 | Derive-based structured error types with context selectors. Used for all `Result<T, E>` error definitions across the project. | `cravedb::algo`, `cravedb::io`, `cravedb::engine` |

## Data & Serialization

| Crate | Version | Purpose | Workspace Crates |
| - | - | - | - |
| `bytes` | 1 | Efficient reference-counted byte buffers. `Bytes` backs decoded SSTable blocks in the block cache (cheap cloning, `IoBuf` compatible). | `cravedb::algo`, `cravedb::io`, `cravedb::engine` |
| `crc32fast` | 1 | Hardware-accelerated CRC32 checksums for WAL record integrity and SSTable block trailer verification. | `cravedb::io` |

## Hashing

| Crate | Version | Purpose | Workspace Crates |
| - | - | - | - |
| `xxhash-rust` | 0.8 | xxh3 hash for bloom filter key hashing. A single 64-bit hash is split via double-hashing to derive `k` probe positions. Alternative: `twox-hash` or `fnv`. | `cravedb::algo` |
