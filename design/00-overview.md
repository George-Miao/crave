# CraveDB: An LSM-Tree KV Database on Compio

## Overview

CraveDB is an embedded key-value database built on **compio**, the completion-based async runtime. It uses an LSM-tree (Log-Structured Merge-tree) architecture optimized for write-heavy workloads, leveraging compio's efficient filesystem positional I/O.

## High-Level Architecture

```mermaid
graph TD
    subgraph API["Public API"]
        ops["get / put / delete / scan / batch"]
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

    API --> Engine
    IMM --> Storage
    WAL --> Storage
    SSM --> Storage
    CS --> Dispatch
```

## Core Design Decisions

1. **Byte-oriented keys and values**: `&[u8]` API (like RocksDB/LevelDB)
2. **Single-writer, multi-reader** within a thread (compio is single-threaded per core)
3. **WAL for durability**: Every write goes to WAL before memtable
4. **Sorted String Tables (SSTables)**: Immutable on-disk sorted files with block-based layout
5. **Bloom filters**: Reduce unnecessary disk reads for point lookups
6. **Block cache**: LRU cache for hot SSTable blocks
7. **Leveled compaction**: L0 → L1 → ... → Lmax with size-ratio multiplier

## Crate Structure

Cargo workspace with three crates under `crates/`:

### `cravedb::algo` — Data Structures & Algorithms (no I/O)

Pure, I/O-free components:

- `memtable` — skip-list based in-memory sorted map
- `bloom` — bloom filter implementation
- `cache` — block cache (LRU)
- `compaction` — leveled compaction logic (decision-making, not file I/O)
- `types` — shared types (InternalKey, ValueType, etc.)
- `error` — shared error types via `snafu`

### `cravedb::io` — I/O Layer (compio-based)

Storage layer built on compio:

- `wal` — write-ahead log
- `sstable` — SSTable format, reader, writer
- `manifest` — version tracking and file metadata persistence

### `cravedb::engine` — Database Engine (top-level)

Integrates `cravedb::algo` and `cravedb::io`:

- `db` — top-level DB handle and configuration
- Public API: get / put / delete / scan / batch
