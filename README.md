# Crave

Crave is a single-node document database built on a versioned LSM-tree key-value engine and the [compio](https://github.com/compio-rs/compio) completion-based async runtime. It can run as an embedded Rust library or as a typed TCP service.

Crave is pre-1.0. It is suitable for development and evaluation, but it does not yet provide replication, sharding, authentication, TLS, online backup, or persisted-format migration tools.

## Capabilities

- Persistent logical databases, collections, validators, and canonical BSON-subset documents
- Insert, get, replace, update, delete, upsert, filter, projection, sort, and limit operations
- Implicit `_id` primary indexes and persistent compound, unique, and multikey secondary indexes
- Query planning for primary-key lookup, ready secondary indexes, and collection-scan fallback
- Snapshot-isolated multi-command transactions with conditional conflict detection
- Bounded transaction state and cursor batches
- WAL recovery, checksummed blocks, leveled compaction, bloom filters, and LRU block caching
- Durable offline index build and drop recovery
- Embedded and typed TCP access through the same document command model
- Structured network errors, capability negotiation, request cancellation, and request deadlines

## Scope

| Capability | Status |
| --- | --- |
| Embedded document database | Supported |
| Typed TCP document service and Rust client | Supported with the `remote` feature |
| Raw embedded key-value engine | Supported |
| SQL, tables, joins, foreign keys, or relational constraints | Not supported |
| Aggregation pipelines, text search, or geospatial queries | Not supported |
| MongoDB wire-protocol compatibility | Not supported |
| Replication, sharding, or distributed consensus | Not supported |
| Authentication, authorization, or TLS | Not supported |
| Online backup, point-in-time restore, or format migration | Not supported |

The architecture decision and the primary-source comparison with relational designs are in [`design/16-full-database-architecture.md`](design/16-full-database-architecture.md).

## Data model

Every document has an immutable `_id`. Supported values are null, boolean, signed 64-bit integer, IEEE-754 binary64, UTF-8 string, BSON binary with subtype, millisecond UTC datetime, array, and nested document. Documents use a canonical versioned encoding with a default maximum size of 16 MiB and a default maximum nesting depth of 100.

Collection validators can require fields and constrain their value kinds. Fields not named by a validator remain valid. Query paths and update paths use dotted field names.

Filters support equality, ordered comparisons (`<`, `<=`, `>`, and `>=`), existence checks, conjunction, disjunction, and negation. Updates support set, unset, numeric increment, and set-on-insert. Projections support inclusion or exclusion, and sorts support ordered ascending or descending fields with deterministic `_id` tie-breaking.

Secondary indexes can be compound, unique, and multikey. One multikey field can expand an array into index tuples for one document. Index creation is an offline, collection-scoped operation: Crave persists a `Building` state, backfills bounded batches, marks the index `Ready`, and resumes interrupted work during database open.

## Quick start

Crave uses the nightly Rust toolchain.

```sh
rustup toolchain install nightly
cargo +nightly build --all-features
```

### Embedded document database

```rust
use crave::{
    Db, Options,
    document::{
        CreateCollection, Document, DocumentDatabase, Filter, Find, InsertOne, Reply, Value,
    },
};

#[compio::main]
async fn main() -> crave::document::Result<()> {
    let storage = Db::open("./crave-data", Options::default()).await?;
    let database = DocumentDatabase::open(storage).await?;

    database
        .execute(CreateCollection::new("events")?.into())
        .await?;

    let event = Document::from_fields([
        ("_id".into(), Value::Int(1)),
        ("kind".into(), Value::String("started".into())),
    ])?;
    database
        .execute(InsertOne::new("events", event)?.into())
        .await?;

    let reply = database
        .execute(Find::new("events", Filter::all())?.into())
        .await?;
    if let Reply::Found(events) = reply {
        assert_eq!(events.len(), 1);
    }

    database.close().await?;
    Ok(())
}
```

`DocumentDatabase::execute` runs one command in a durable transaction. Use `DocumentDatabase::session` when several commands must share one snapshot and commit atomically. A session permits one active transaction; commit and rollback clear all session cursors.

### TCP server

The server binds to loopback by default. It has no authentication or TLS, so do not expose it to an untrusted network.

```sh
cargo +nightly run --features remote -- serve \
  --bind 127.0.0.1:6380 \
  --data-dir ./crave-data
```

The `remote::DocumentClient` API uses the same `Command` and `Reply` types as embedded execution:

```rust
use std::net::SocketAddr;

use crave::{
    document::{Get, Value},
    remote::{ClientConfig, DocumentClient},
};

let address = SocketAddr::from(([127, 0, 0, 1], 6380));
let mut client = DocumentClient::connect(ClientConfig::new(address)).await?;
let reply = client
    .execute(Get::new("events", Value::Int(1))?.into())
    .await?;
client.close().await?;
```

Connection setup uses a mandatory versioned Hello exchange. The client requires document commands, transactions, cursors, and structured errors. The server also advertises pipelining, cancellation, and timeout enforcement.

## Transactions and durability

Crave transactions use a pinned storage snapshot. Reads observe that snapshot plus the transaction's staged writes. Commit validates observed record versions under one serialized commit gate, appends the complete batch to the WAL, and then publishes it to the memtable. A conflict commits no part of the write set and must be retried by the caller.

`TxnOptions::durable()` synchronizes the WAL before commit succeeds. `TxnOptions::unsynced()` acknowledges after the WAL append is visible to the process but does not guarantee survival after power loss. One-shot document commands use durable transactions.

An I/O failure during a commit poisons the storage handle. Later operations fail closed instead of continuing with uncertain WAL, manifest, or memtable state. Close and reopen the database after the underlying storage problem is corrected.

## Queries and cursors

A `Find` request first selects an `_id` point lookup, an eligible ready secondary index, or a collection scan. The executor then preserves exact filter, sort, projection, and limit behavior, including a predicate recheck for index candidates.

A one-shot `Find` returns at most 10,000 documents. Transaction sessions provide cursors with bounded result materialization and bounded batches. Default limits are 10,000 documents or 64 MiB per cursor result, 1,000 documents or a 16 MiB target per batch, 64 open cursors, and 10,000 commands per transaction. All limits can be reduced through `SessionOptions`.

## Storage and recovery

The embedded engine stores atomic write batches in a checksummed, fragmented WAL, applies them to an arena-backed skip-list memtable, flushes immutable memtables to SSTables, and performs leveled compaction. Point reads use bloom filters and an LRU table/block cache. Range reads merge pinned memtables with the SSTables visible to one snapshot.

One process or handle owns a database directory at a time. The `FORMAT` marker, internal keys, logical document keys, canonical BSON documents, index tuples, WAL records, SSTables, and manifest records have explicit versions or format checks. Open rejects unsupported or corrupt data instead of silently accepting it.

Recovery replays valid WAL batches, rejects checksummed corruption, ignores only an incomplete final WAL record, removes orphan storage files, and completes interrupted secondary-index builds or drops. Compaction keeps obsolete SSTables until every snapshot that can still read them is released.

Current default storage limits are:

| Resource | Default |
| --- | ---: |
| User key | 1 MiB |
| Value | 64 MiB |
| Atomic write batch | 100,000 entries and 64 MiB encoded |
| Transaction staged writes | 64 MiB |
| Live snapshots | 1,024 |
| Live storage cursors | 1,024 |
| Memtable flush threshold | 64 MiB |
| SSTable block | 4 KiB |
| L0 compaction trigger | 4 files |

## Network limits

The typed protocol uses a 16-byte big-endian frame header. Protocol version 2 carries typed document payload version 1. The payload codec rejects invalid versions, unknown opcodes, trailing data, oversized fields, and malformed nesting before dispatch.

The server defaults to 1,024 live connections, a 30-second request deadline, and 64 queued requests per connection. Each connection owns one document session. Queue exhaustion, session limits, timeouts, conflicts, and validation failures return structured error codes; the client exposes both the code and the server retryability decision.

Cancellation targets an active request by request identifier. Cancellation, timeout, disconnect, and graceful close roll back an active transaction and release its cursors and index-build guards.

## Architecture

```mermaid
flowchart TD
    EC[Embedded caller] --> DDB[DocumentDatabase]
    NC[DocumentClient] --> TCP[Versioned TCP protocol]
    TCP --> SRV[Server connection and Session]
    SRV --> DDB

    DDB --> CAT[Persistent catalog]
    DDB --> QP[Planner and executor]
    QP --> DOC[Document store]
    QP --> IDX[Secondary-index store]
    CAT --> TX[Snapshot transaction]
    DOC --> TX
    IDX --> TX

    TX --> KV[Crave LSM key-value engine]
    KV --> WAL[WAL]
    KV --> MEM[Memtable]
    MEM --> SST[SSTables]
    SST --> CMP[Leveled compaction]
    SST --> CACHE[Bloom filters and block cache]
```

The public document layer owns catalog rules, document encoding, query planning, index maintenance, and transaction sessions. The storage engine owns ordered bytes, snapshots, conditional commits, durability, recovery, and compaction. This seam keeps document behavior independent from LSM internals.

## Development

```sh
cargo +nightly fmt --all -- --check
cargo +nightly build --all-targets --all-features
cargo +nightly clippy --all-targets --all-features -- -D warnings
cargo +nightly nextest run --all-features
cargo +nightly doc --all-features
```

The focused release gates and implementation status are in [`design/11-implementation-phases.md`](design/11-implementation-phases.md).

## License

MIT
