# Crave: An LSM-Tree KV Database on Compio

## Overview

Crave is an embedded key-value database built on **compio**, the completion-based async runtime. It uses an LSM-tree (Log-Structured Merge-tree) architecture optimized for write-heavy workloads, leveraging compio's efficient filesystem positional I/O.

## High-Level Architecture

```mermaid
graph TD
    subgraph API["Public API"]
        ops["get / put / delete / scan / batch"]
    end

    subgraph Remote["Standalone Server (feature = remote)"]
        proto["Wire Protocol (deku)"]
        srv["TCP Server (compio::net)"]
        cli["CLI (clap)"]
        cli --> srv
        srv --> proto
    end

    subgraph Engine["DB Engine"]
        MT["MemTable (active)"]
        WAL["WAL (append)"]
        CS["Compaction Scheduler"]
        IMM["MemTable (immutable)"]
        SSM["SSTable Manager"]
        MT --> IMM
        CS --> SSM
    end

    subgraph Storage["Storage Layer (compio)"]
        reads["AsyncReadManagedAt / AsyncReadAt"]
        writes["AsyncWriteAt + BufWriter"]
        pool["BufferPool (kernel-managed)"]
    end

    subgraph Dispatch["Dispatcher (multi-core)"]
        workers["Compaction workers on separate threads/runtimes"]
    end

    Remote --> API
    API --> Engine
    IMM --> Storage
    WAL --> Storage
    SSM --> Storage
    CS --> Dispatch
```

## Core Design Decisions

1. **Byte-oriented keys and values**: `&[u8]` API (like RocksDB/LevelDB)
2. **Two means of access**: Embedded library (`crave` crate) or standalone TCP/QUIC server (feature = `remote`, binary `crave`)
3. **Single-writer, multi-reader** within a thread (compio is single-threaded per core)
4. **WAL for durability**: Every write goes to WAL before memtable
5. **Sorted String Tables (SSTables)**: Immutable on-disk sorted files with block-based layout
6. **Bloom filters**: Reduce unnecessary disk reads for point lookups
7. **Block cache**: LRU cache for hot SSTable blocks
8. **Leveled compaction**: L0 → L1 → ... → Lmax with size-ratio multiplier

## Crate Structure

Single crate `crave` with internal modules:

### `algo` — Data Structures & Algorithms (no I/O)

Pure, I/O-free components:

- `memtable` — skip-list based in-memory sorted map
- `skiplist` — arena-based skip list backing the memtable
- `bloom` — bloom filter implementation
- `types` — shared types (InternalKey, ValueType, SequenceNumber, Options, etc.)
- `varint` — variable-length integer encoding/decoding
- `error` — shared error types via `snafu`

### `io` — I/O Layer (compio-based)

Storage layer built on compio:

- `wal` — write-ahead log (block-based writer/reader)
- `sstable` — SSTable format, reader, writer
- `block` — block builder and reader (prefix compression, restart points)
- `manifest` — version tracking and file metadata persistence
- `util` — I/O utilities

### `engine` — Database Engine (top-level)

Integrates `algo` and `io`:

- `db` — top-level Db handle, WriteBatch, Error
- `db_iter` — DbIterator for range scans
- `snapshot` — point-in-time snapshots
- `compaction` — leveled compaction scheduler and executor
- `merge_iter` — merge iterator over multiple sources
- `iter` — AsyncKvIterator trait
- `cache` — LRU block cache
- `table_cache` — bounded LRU cache of open SSTable readers

### `remote` — Standalone Server (feature = "remote")

Network server exposing the embedded DB over a wire protocol:

- `protocol` — wire protocol types (deku-derived frame header, opcodes, payloads)
- `server` — TCP server, framer, codec, connection handler

### `cli` — Command-Line Interface (feature = "remote")

- clap-based CLI with `serve` subcommand

### Binary: `crave` (requires feature "remote")

- `main.rs` — entry point, runtime configuration, signal handling
