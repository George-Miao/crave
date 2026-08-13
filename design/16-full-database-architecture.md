# Full Database Architecture Research

## Status and decision

**Decision: build a complete single-node document database first, on top of Crave, and keep a relational front end as a later option.** This is an architecture recommendation, not a claim that Crave already implements documents, queries, secondary indexes, sessions, or general transactions.

For this decision, **complete** means a usable single-node database with a persistent catalog and collections; a typed document format; defined create, read, update, and delete semantics; primary, compound, unique, and multikey indexes; declarative filters, projection, sort, and limit; defined multi-document transaction isolation; crash recovery; an embedded interface; a network session and protocol; and documented operational limits. Replication, sharding, MongoDB wire compatibility, and full MongoDB behavior compatibility are later work or non-goals, not missing pieces that can be hidden behind the word “complete.”

The decisive fit is that one document can be one Crave value addressed by a collection-and-identifier key, while a document mutation and all of its index-entry changes can be one atomic write set after Crave gains conditional commit. A relational system can also map rows and indexes onto ordered keys, but a usable relational target additionally needs table and column semantics, SQL parsing and binding, constraints, joins, aggregation, and a broader optimizer and executor before it reaches the comparable completeness definition. SQLite’s first-party architecture makes this extra path visible as tokenizer/parser, code generator, virtual machine, B-tree, pager, and OS interfaces, while PostgreSQL documents parsing, planning, and execution as distinct query-processing stages ([SQLite architecture](https://www.sqlite.org/arch.html), [PostgreSQL query path](https://www.postgresql.org/docs/current/query-path.html)).

This note lives at `design/16-full-database-architecture.md` because this repository keeps numbered architecture notes under `design/`; it treats source as authoritative where older design notes differ from current implementation.

## Research method and evidence rule

The current inventory below follows public interfaces into implementation source. External comparison evidence comes only from official SQLite, PostgreSQL, MongoDB, and BSON sources. A statement labeled **Current** is verified in this checkout; a statement labeled **Proposed** is future architecture; a statement labeled **Gap** is not established by the evidence and must not be treated as a capability.

## Current Crave capability inventory

### Public storage interface and data model

- **Current:** Crave describes itself as an embedded LSM-tree byte key-value database and exports only `Options`, `Db`, `Error`, `WriteBatch`, `DbIterator`, and `Snapshot`; WAL, SSTable, cache, and compaction types remain private ([`src/lib.rs`](../src/lib.rs#L1-L6), [`src/lib.rs`](../src/lib.rs#L34-L45)).
- **Current:** The public mutation model is put or delete over owned byte keys and byte values; `WriteBatch` is a list of those two operations and has no conditions, read set, transaction identifier, begin, commit, rollback, or compare-and-swap operation ([`src/engine/db.rs`](../src/engine/db.rs#L99-L145), [`src/engine/db.rs`](../src/engine/db.rs#L255-L377)).
- **Current:** Internal keys order user-key bytes ascending, then sequence numbers descending, then value type descending; values remain uninterpreted bytes, deletes are tombstones, and the on-disk internal-key trailer allows sequence numbers from 1 through $2^{56}-1$ ([`src/algo/types.rs`](../src/algo/types.rs#L12-L25), [`src/algo/types.rs`](../src/algo/types.rs#L55-L109), [`src/algo/types.rs`](../src/algo/types.rs#L162-L214)).
- **Current:** Configuration controls memtable and block size, Bloom-filter density, level sizing, cache and open-file limits, synchronous writes, and compression; synchronous writes default to true and the only compression variant is `None` ([`src/algo/types.rs`](../src/algo/types.rs#L227-L285)).
- **Gap:** The public byte and batch interfaces do not validate embedded key, value, or entry-count limits before WAL serialization casts lengths and counts to `u32` under comments that assume they are bounded ([`src/engine/db.rs`](../src/engine/db.rs#L112-L145), [`src/io/wal.rs`](../src/io/wal.rs#L419-L444)). A document layer cannot rely on unstated size enforcement.
- **Gap:** There is no current collection, table, schema, catalog, document codec, field type, query expression, secondary-index definition, or migration interface. The dependency list contains storage/runtime, checksum/hash, error, and optional remote-codec/CLI crates, but no SQL parser or document/query/schema/transaction library ([`Cargo.toml`](../Cargo.toml#L1-L18)).

### Writes, atomicity, transactions, and concurrency

- **Current:** `Db::write` assigns consecutive sequence numbers to a batch, appends the entire batch payload to the WAL, optionally calls `fdatasync`, and only then applies its entries to the active memtable; this supports all-or-none visibility of a successfully applied batch inside the current process and records the batch as one logical WAL payload ([`src/engine/db.rs`](../src/engine/db.rs#L279-L377), [`src/io/wal.rs`](../src/io/wal.rs#L15-L24), [`src/io/wal.rs`](../src/io/wal.rs#L160-L187)).
- **Gap:** “Atomic batch” is not a general transaction: callers cannot bind reads and writes to one exposed snapshot, detect write-write or read-write conflicts, enforce a unique-key precondition, or abort a staged write set through the public interface ([`src/engine/db.rs`](../src/engine/db.rs#L99-L145), [`src/engine/db.rs`](../src/engine/db.rs#L279-L377)).
- **Current:** `Db` uses `Rc`, `RefCell`, and `Cell`, and its documentation assumes a single-threaded compio runtime ([`src/engine/db.rs`](../src/engine/db.rs#L147-L191)).
- **Gap and risk:** Safe concurrent async writers are not established. A write removes the only WAL writer from an `Option`, awaits append and sync, then restores it; a second interleaved write reaches `expect("WAL writer missing")`, and an append or sync error returns before restoration ([`src/engine/db.rs`](../src/engine/db.rs#L327-L339)). A complete database therefore needs serialized commits and an explicit poisoned/closed error state instead of relying on panic-free scheduling.

### Snapshots, reads, indexes, and scans

- **Current:** A normal `get` uses the latest sequence and searches active memtable, immutable memtable, then SSTables; L0 is checked newest-first and higher levels use file-range binary search ([`src/engine/db.rs`](../src/engine/db.rs#L217-L253), [`src/engine/db.rs`](../src/engine/db.rs#L765-L829)).
- **Current:** A `Snapshot` pins a sequence and version, supports point `get`, and releases the pin on drop; compaction uses the smallest live snapshot as its retention floor ([`src/engine/snapshot.rs`](../src/engine/snapshot.rs#L70-L116), [`src/engine/snapshot.rs`](../src/engine/snapshot.rs#L140-L203), [`src/engine/db.rs`](../src/engine/db.rs#L515-L521)).
- **Gap:** `Snapshot` has no scan or iterator method, so Crave does not currently expose a point-and-range read view that a multi-statement transaction can share ([`src/engine/snapshot.rs`](../src/engine/snapshot.rs#L93-L198)).
- **Critical gap:** A snapshot pins an `Rc<Version>`, but compaction installs a new version and immediately removes obsolete SSTable paths without checking whether an older version still references them; a later snapshot point read may try to open one of those removed files ([`src/engine/db.rs`](../src/engine/db.rs#L606-L617), [`src/engine/snapshot.rs`](../src/engine/snapshot.rs#L188-L196)). Sequence retention alone therefore does not establish snapshot file lifetime.
- **Current:** Database iterators merge all sources at a captured sequence, return ascending user keys, keep only the newest visible version, and skip tombstones; the iterator enforces only an exclusive upper bound ([`src/engine/db.rs`](../src/engine/db.rs#L846-L921), [`src/engine/db_iter.rs`](../src/engine/db_iter.rs#L83-L145)).
- **Critical gap:** `Db::range(start, end)` promises `[start, end)`, but `range_inner` names the lower bound `_start` and never uses it, while `DbIterator` checks only `end_bound`; the current lower-bound contract is false in implementation ([`src/engine/db.rs`](../src/engine/db.rs#L862-L921), [`src/engine/db_iter.rs`](../src/engine/db_iter.rs#L109-L116)).
- **Current limitation:** Every database iterator clones the full active and immutable memtables into `Vec<Entry>`, then opens an iterator for every SSTable in every level without lower-bound seek or range-based file pruning ([`src/engine/merge_iter.rs`](../src/engine/merge_iter.rs#L27-L55), [`src/engine/db.rs`](../src/engine/db.rs#L887-L921)). An index-backed query layer needs source-level lower-bound seek, range pruning, and bounded cursor memory; filtering only after this full merge is not sufficient.
- **Current:** SSTables have immutable sorted data blocks, a Bloom-filter meta block, an index block, checksummed block trailers, and point lookup by Bloom test plus index binary search ([`src/io/sstable.rs`](../src/io/sstable.rs#L1-L14), [`src/io/sstable.rs`](../src/io/sstable.rs#L122-L131), [`src/io/sstable.rs`](../src/io/sstable.rs#L386-L390)).
- **Correctness evidence gap:** In-memory `InternalKey` ordering compares sequence numbers numerically, while the persisted key appends a little-endian trailer and block seek compares encoded keys bytewise; `BlockBuilder` requires bytewise-sorted encoded keys, but the inspected source contains no proof or enforcement that these orders agree ([`src/algo/types.rs`](../src/algo/types.rs#L87-L173), [`src/io/block.rs`](../src/io/block.rs#L110-L148), [`src/io/block.rs`](../src/io/block.rs#L333-L390)). This must be resolved before secondary-index correctness can rely on physical seeks.
- **Correctness evidence gap:** Compaction splits an output SSTable immediately after any retained entry once its size threshold is reached, while higher-level point lookup assumes non-overlapping files and selects at most one file by range; the source does not show that all versions of one user key remain in one higher-level output file ([`src/engine/compaction.rs`](../src/engine/compaction.rs#L349-L395), [`src/engine/db.rs`](../src/engine/db.rs#L789-L815)).
- **Gap:** These are storage-internal primary-key acceleration structures, not user-defined secondary, compound, unique, expression, or multikey indexes; no public index catalog or maintenance interface exists ([`src/lib.rs`](../src/lib.rs#L30-L45), [`src/io/sstable.rs`](../src/io/sstable.rs#L1-L14)).

### Durability and recovery

- **Current:** WAL physical records carry CRC32 checksums, may fragment across 32 KiB blocks, and encode one logical batch with a base sequence and count; `sync_writes` calls `sync_data` after append and defaults to true ([`src/io/wal.rs`](../src/io/wal.rs#L1-L24), [`src/io/wal.rs`](../src/io/wal.rs#L160-L187), [`src/algo/types.rs`](../src/algo/types.rs#L265-L285)).
- **Current:** Opening an existing database recovers the manifest, replays previous and current WAL files into a memtable, creates a new WAL, persists its manifest edit, and removes orphan files not named by the recovered version ([`src/engine/db.rs`](../src/engine/db.rs#L691-L758), [`src/engine/db.rs`](../src/engine/db.rs#L987-L1014), [`src/engine/db.rs`](../src/engine/db.rs#L1034-L1084)).
- **Current:** A flush freezes the memtable, creates a new WAL, writes an SSTable, syncs the directory, appends and syncs the manifest edit, updates the in-memory version, then removes the old WAL on a best-effort basis ([`src/engine/db.rs`](../src/engine/db.rs#L379-L488)).
- **Critical durability gap:** `SsTableWriter::finish` writes the data, metadata, index, and footer and returns metadata without syncing the SSTable file; the flush path then syncs the directory and publishes the manifest edit ([`src/io/sstable.rs`](../src/io/sstable.rs#L254-L332), [`src/engine/db.rs`](../src/engine/db.rs#L419-L468)). Because the implementation contains no file-content sync before publication, this source sequence does not establish crash durability for the SSTable contents.
- **Critical durability gap:** Fresh database creation creates its first WAL and manifest and returns without an explicit file or database-directory sync in the orchestration path ([`src/engine/db.rs`](../src/engine/db.rs#L649-L689)). Durable creation is not established.
- **Current:** The manifest uses CRC-protected records and recovery finds the last full version snapshot and replays later edits to reconstruct the current SSTable layout ([`src/io/manifest.rs`](../src/io/manifest.rs#L1-L12), [`src/io/manifest.rs`](../src/io/manifest.rs#L653-L699)).
- **Gap and risk:** WAL recovery treats a truncated physical record or an incomplete fragmented record at end of file as corruption rather than documenting a torn-tail recovery rule ([`src/io/wal.rs`](../src/io/wal.rs#L339-L347), [`src/io/wal.rs`](../src/io/wal.rs#L409-L413)). Power-loss and kill-point tests must establish whether every acknowledged batch recovers and whether an unacknowledged torn tail can prevent open.
- **Gap:** The current evidence does not establish backup/checkpoint semantics, format upgrade rules, integrity-check tooling, resource quotas, or a stable durability matrix for `sync_writes = false`; these must remain unknown until specified and tested.
- **Gap:** The current manifest writer opens files but the inspected implementation has no database-directory process lock, so exclusive multi-process access is not established ([`src/io/manifest.rs`](../src/io/manifest.rs#L457-L540)).

### Remote and operational surface

- **Current:** The binary protocol enum defines get, put, delete, batch, scan, snapshot, flush, handshake, and close opcodes, plus 64 KiB wire keys, 256 MiB bodies, and 64 iterators per connection ([`src/remote/protocol.rs`](../src/remote/protocol.rs#L9-L22), [`src/remote/protocol.rs`](../src/remote/protocol.rs#L62-L98)).
- **Critical gap:** The lower server dispatch implements only ping, get, put, delete, and hello; batch, scan/iterator, snapshot, and flush return `ServerError` with `not yet implemented`, while connection close is intercepted and answered before this dispatch ([`src/remote/server.rs`](../src/remote/server.rs#L204-L245)).
- **Critical gap:** Hello advertises pipeline and snapshot capabilities although snapshot dispatch is not implemented, and the connection loop reads one request and writes one response before reading the next ([`src/remote/server.rs`](../src/remote/server.rs#L204-L221), [`src/remote/server.rs`](../src/remote/server.rs#L274-L292)). Remote mode is therefore not a complete or reliable base for a higher-level database protocol.
- **Current limitation:** `close` flushes, joins compaction, drops the WAL, and syncs the manifest, but its documentation states that subsequent writes panic because WAL/manifest state is missing ([`src/engine/db.rs`](../src/engine/db.rs#L924-L966)). A database session interface needs idempotent close and explicit closed errors.

## Primary-source model of a complete database

### Relational database minimum

For this comparison, a complete relational option means persistent databases, schemas, tables and columns; a typed tuple format; DDL and catalog visibility; SQL data manipulation with selection, projection, joins, grouping, ordering, and limit; constraints; primary and secondary indexes; explicit transactions with documented isolation; crash recovery; embedded or network sessions; and operational limits. This is a comparison scope, not a statement that one SQL standard defines product completeness.

SQLite’s official architecture separates the SQL command processor from the storage stack: tokenizer and parser create structures consumed by a code generator; generated virtual-machine bytecode executes over B-trees, which use the pager and OS interface ([SQLite architecture](https://www.sqlite.org/arch.html)). PostgreSQL’s documented query path likewise sends SQL through parser, rewrite system, planner/optimizer, and executor ([PostgreSQL query path](https://www.postgresql.org/docs/current/query-path.html), [PostgreSQL parser stage](https://www.postgresql.org/docs/current/parser-stage.html), [PostgreSQL planner/optimizer](https://www.postgresql.org/docs/current/planner-optimizer.html), [PostgreSQL executor](https://www.postgresql.org/docs/current/executor.html)). These first-party decompositions support requiring parsing/binding, planning, and execution rather than treating SQL as key lookup syntax.

PostgreSQL stores schema metadata in system catalogs that are ordinary tables, and its constraint semantics cover check, not-null, unique, primary-key, exclusion, and foreign-key constraints; its index documentation states that indexes accelerate qualifying rows but add system-wide overhead and must be used sensibly ([PostgreSQL system catalogs](https://www.postgresql.org/docs/current/catalogs-overview.html), [PostgreSQL constraints](https://www.postgresql.org/docs/current/ddl-constraints.html), [PostgreSQL index introduction](https://www.postgresql.org/docs/current/indexes-intro.html)). A relational layer on Crave would therefore need transactional catalog and constraint maintenance in addition to physical row and index keys.

SQLite automatically starts transactions and documents explicit `BEGIN`, `COMMIT`, and `ROLLBACK`; it permits simultaneous read transactions but only one simultaneous write transaction, and separate connections provide serializable isolation except that WAL mode supports snapshot isolation ([SQLite transactions](https://www.sqlite.org/lang_transaction.html), [SQLite isolation](https://www.sqlite.org/isolation.html)). PostgreSQL documents Read Committed, Repeatable Read, and Serializable behavior, including transaction-conflict errors that applications must retry ([PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)). This evidence makes isolation and conflict behavior part of the relational interface, not an implementation detail that an atomic write batch can replace.

SQLite’s query-planner documentation covers multi-column and covering indexes, AND-connected terms, sorting, and plan selection, while PostgreSQL’s planner constructs scan and join plan trees selected from possible paths ([SQLite query planner](https://www.sqlite.org/queryplanner.html), [PostgreSQL planner/optimizer](https://www.postgresql.org/docs/current/planner-optimizer.html)). A comparable relational first release therefore cannot stop at single-row CRUD if its declared scope includes joins and ordering.

### Document database minimum

The BSON 1.1 specification defines a length-prefixed document made of ordered elements with named fields and typed values, including nested documents and arrays; it is a suitable primary specification for a proposed typed on-disk document format, but adopting it does not imply MongoDB compatibility ([BSON 1.1 specification](https://bsonspec.org/spec.html)). MongoDB’s document documentation describes records as BSON field-value documents and requires a unique `_id` field as the primary key within a collection ([MongoDB documents](https://www.mongodb.com/docs/manual/core/document/)).

MongoDB’s first-party query interface uses document-shaped filters, and updates distinguish replacement documents from update-operator expressions; these are evidence that a usable document database needs defined filter and update semantics rather than only deserialize-edit-rewrite helpers ([MongoDB query documents](https://www.mongodb.com/docs/manual/tutorial/query-documents/), [MongoDB update documents](https://www.mongodb.com/docs/manual/tutorial/update-documents/)). This recommendation proposes a deliberately smaller documented subset, not silent fallback for unsupported operators.

MongoDB documents indexes as structures that improve repeated query performance, supports compound indexes over multiple fields, unique indexes that reject duplicate indexed values, and multikey indexes for array fields ([MongoDB indexes](https://www.mongodb.com/docs/manual/indexes/), [compound indexes](https://www.mongodb.com/docs/manual/core/indexes/index-types/index-compound/), [unique indexes](https://www.mongodb.com/docs/manual/core/index-unique/), [multikey indexes](https://www.mongodb.com/docs/manual/core/indexes/index-types/index-multikey/)). These are included in the completeness contract because they exercise Crave’s ordered keys and atomic batch well while providing a practical query path.

MongoDB uses flexible collection schemas by default and supports validation rules for field types, ranges, required fields, and query expressions; by default, an insert or update that produces an invalid document is rejected ([MongoDB schema validation](https://www.mongodb.com/docs/manual/core/schema-validation/)). The proposed database should therefore persist optional validators in its catalog and apply them inside the same transaction as the mutation.

MongoDB guarantees atomicity at the single-document level and checks an update filter again for concurrent updates; its documented multi-document transactions are distributed transactions for replica sets and sharded clusters ([MongoDB atomicity and transactions](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/), [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/)). The proposed complete Crave database instead needs a Crave-owned single-node multi-document isolation contract; it must not infer this behavior from MongoDB standalone operation or mislabel an unconditional `WriteBatch` as a transaction.

MongoDB documents read concern as the consistency and isolation properties of reads and write concern as the requested acknowledgment level, including journal acknowledgment ([MongoDB read concern](https://www.mongodb.com/docs/manual/reference/read-concern/), [MongoDB write concern](https://www.mongodb.com/docs/manual/reference/write-concern/)). A single-node Crave product does not need replica-set settings, but it does need an explicit local durability contract that distinguishes a durable acknowledgment from an unsynced acknowledgment.

## Relational versus document comparison

| Criterion | Relational first | Document first | Crave-specific conclusion |
| - | - | - | - |
| Fit to current primitives | Rows, catalog rows, and indexes can be encoded as ordered keys, but row layout, typed columns, and relational operators are all new. | A collection/id key can address one typed document value; index entries are additional ordered keys. | **Document advantage:** it uses byte values as the aggregate storage unit and needs no join before useful indexed queries. |
| Query semantics | The declared complete scope needs SQL parsing/binding, three-valued predicates, joins, grouping, ordering, expressions, and result typing; official SQLite/PostgreSQL architecture exposes dedicated processor stages. | The declared scope needs typed field paths, filters, projection, updates, sort, limit, missing/null rules, array traversal, and BSON ordering. | **Document advantage, not free:** the first planner can select one collection scan or one index range and recheck a predicate, but semantics still require a written compatibility contract. |
| Schema and catalog | Persistent databases, tables, columns, types, constraints, indexes, and schema versions are mandatory. | Persistent databases, collections, validators, indexes, format versions, and build states are mandatory; fields may otherwise vary. | **Document advantage:** the catalog is smaller, but it cannot be omitted or stored only in process memory. |
| Indexing | Primary, secondary, unique, and compound indexes plus join/order plan use are required. | `_id`, compound, unique, and multikey indexes plus filter/order plan use are required. | **Tie at storage level:** both map to ordered key ranges; document-first reaches a useful no-join executor sooner. |
| Transactions | DDL, constraints, indexes, and multi-row statements need an isolation and conflict model from the start. | Single-document mutation plus its indexes is the first atomic unit; declared completeness still requires multi-document transactions. | **Same blocker:** both need a conditional transaction interface below the model layer; `WriteBatch` alone is insufficient. |
| Planner and executor | Must plan scans, joins, grouping, ordering, and expressions for the declared scope. | Can begin with by-id lookup, one index range, or collection scan, then predicate recheck, projection, sort, and limit. | **Document advantage:** fewer plan shapes in the chosen complete scope. |
| Persistence and recovery | Catalog, rows, and indexes must recover to one transaction state. | Catalog, documents, and indexes must recover to one transaction state. | **Tie:** both depend on verified Crave commit, torn-tail, manifest, and cursor-snapshot behavior. |
| Operational surface | SQL sessions, prepared statements or equivalent, errors, limits, migrations, inspection, and shutdown are needed. | Command sessions, cursors, errors, limits, migrations, inspection, and shutdown are needed. | **Tie:** the current remote server is incomplete and should not set the semantic interface. |
| Migration path | Starting here commits early to SQL-visible semantics and catalog compatibility. | Start with typed documents and stable transactional keyspaces; a later relational module can store typed rows beside document keyspaces or expose selected collections as tables. | **Document advantage:** it validates the storage transaction and scan seams before adding SQL semantics. |

## Proposed architecture

Everything in this section is **Proposed** and does not exist in current Crave.

### Deep modules and seams

| Proposed module | Seam and small interface | Complexity hidden behind the interface |
| - | - | - |
| `DocumentDatabase` | `open`, `execute(Command, &mut Session)`, and `close` | Command validation, catalog lookup, query planning, transaction lifetime, cursor creation, error mapping, and durability selection. Embedded callers and the network module use the same interface, so this is a real seam with two adapters. |
| `TransactionStore` | `begin(TxnOptions) -> Txn`; `Txn` provides logical `get`, ordered `scan`, staged `put/delete`, and `commit` | Snapshot selection, lower-bound key encoding, commit serialization, expected-version/range conditions, sequence allocation, WAL batch creation, sync policy, conflict detection, poison/closed state, and retryable error classification. This must be a deep module, not a thin adapter that mirrors `Db`. |
| `DocumentCore` | `prepare(Command, CatalogView) -> PreparedCommand`; `PreparedCommand::run(&mut Txn)` | BSON decoding and canonical encoding, field-path and update semantics, validation, primary/secondary key layout, index delta generation, unique checks, filter recheck, projection, sort, limit, and result shaping. Catalog and planner details stay internal to preserve locality. |
| `Protocol` | `decode(Frame) -> Command` and `encode(Reply) -> Frame` | Authentication/session framing when added, cursor handles, request limits, version negotiation, cancellation, and wire errors. It depends on `DocumentDatabase` semantics and must not define them. |

The deletion test for `TransactionStore` is decisive: without it, snapshot choice, byte-key layout, conditions, batch construction, error poisoning, and conflict handling would spread through catalog, document, and index code. Its interface is the shared test surface for point reads, scans, unique enforcement, and atomic document-plus-index updates.

### Proposed interface sketch

```rust
// PROPOSED: illustrative interface, not current Crave code.
pub trait DocumentDatabase {
    async fn execute(&self, command: Command, session: &mut Session) -> Result<Reply, DbError>;
    async fn close(&self) -> Result<(), DbError>;
}

// PROPOSED: internal deep storage module.
pub trait TransactionStore {
    async fn begin(&self, options: TxnOptions) -> Result<Transaction, StoreError>;
}

// PROPOSED: a transaction owns one snapshot and one staged write set.
impl Transaction {
    pub async fn get(&mut self, key: LogicalKey) -> Result<Option<Record>, StoreError>;
    pub async fn scan(&mut self, range: LogicalRange) -> Result<Cursor, StoreError>;
    pub fn put(&mut self, key: LogicalKey, value: Record, expected: ExpectedVersion);
    pub fn delete(&mut self, key: LogicalKey, expected: ExpectedVersion);
    pub async fn commit(self) -> Result<Commit, CommitError>;
}
```

`ExpectedVersion` is required for updates and unique-index ownership checks; a transaction commit must validate every expectation and publish all catalog, document, and index writes under one commit sequence. Serializable isolation is not implied by this sketch. The first complete release should specify **snapshot isolation with first-committer-wins on written logical keys**, reject a commit whose expected version changed after its snapshot, and document write-skew as possible unless predicate/range conditions are later added. If the product instead chooses serializable isolation, predicate conflict tracking becomes a release requirement rather than an undocumented property.

### Proposed physical keyspaces

```text
00 | catalog-kind | logical-name                    -> versioned catalog record
10 | collection-id | encoded-_id                    -> canonical BSON document
20 | index-id | encoded-index-tuple | encoded-_id    -> empty
21 | unique-index-id | encoded-index-tuple           -> encoded-_id
```

All prefixes, integer widths, escaping, type tags, collation, null/missing distinctions, array expansion, and format versions are proposed and must be specified before persistence. Ordered index encodings must compare in the same order as documented query comparison semantics; changing that order requires an index-format migration, not a codec substitution.

### Proposed end-to-end flow

1. The embedded adapter or `Protocol` decodes a request into the same typed `Command`; request-size and session limits are checked before work starts.
2. `DocumentDatabase` opens or reuses a session transaction and asks `DocumentCore` to prepare the command against a catalog view from that transaction’s snapshot.
3. For insert or update, `DocumentCore` decodes the current document if needed, rechecks the filter, applies update operators, validates the result, computes old and new index tuples, and stages the document plus index deletes/inserts with expected versions.
4. `TransactionStore::commit` serializes commit validation, confirms expected document and unique-index owners still match, allocates one commit sequence, appends one WAL batch, applies the batch to memory only after the configured durability point, and returns either a durable commit, an explicitly unsynced commit, a retryable conflict, or a poisoned/closed error.
5. For a read query, `DocumentCore` chooses `_id`, one compatible index range, or a collection range; `TransactionStore` seeks each source to the true lower bound at one snapshot; execution fetches documents, rechecks the complete filter, applies projection, sort, and limit, and exposes a bounded cursor tied to the snapshot lifetime.
6. `Protocol` converts the reply or cursor batch to a versioned frame; it never advertises a capability that `DocumentDatabase` cannot execute.

For the first index build implementation, **Proposed** collection writes are excluded while a snapshot scan builds index entries in bounded batches; the catalog moves atomically from `building` to `ready` only after the backfill is durable. Online index build and replication-aware build protocols are later work, but crash recovery must either resume or discard a `building` index deterministically.

## Proposed correctness invariants

1. **One logical snapshot:** every catalog, document, and index read in a transaction observes one sequence; a cursor cannot silently move to a later sequence.
2. **Atomic index maintenance:** a committed mutation makes the primary document and all old/new secondary-index entries visible together, and recovery restores either all of them or none of them.
3. **Unique ownership:** a unique index tuple has at most one live owner, checked under the same serialized conditional commit that installs the document.
4. **Predicate recheck:** every index candidate is fetched and checked against the full filter at the transaction snapshot, so stale, partial, or multikey candidates cannot become false-positive results.
5. **Stable ordering:** persisted key encoding, query comparison, compound prefix order, null/missing rules, array expansion, and collation are versioned and identical across write, scan, sort, and recovery paths.
6. **Validation in transaction:** the committed document, not only the client payload, satisfies the validator version visible to the transaction; validator and catalog changes are transactional.
7. **Conflict visibility:** a conditional update that no longer matches or an expected version that changed returns a defined no-match or retryable-conflict result; it never silently overwrites because the implementation lacks validation.
8. **Durable acknowledgment:** a durable success is returned only after the WAL record containing the full logical commit reaches the documented sync point; an unsynced mode has a different explicit result/option and weaker documented guarantee.
9. **Recovery monotonicity:** open reconstructs a catalog, documents, and indexes from a valid commit prefix, rejects confirmed checksum corruption, and follows a specified rule for an unacknowledged torn WAL tail.
10. **Bounded cursors:** scans honor both bounds, seek at the source, prune irrelevant files, bound memory and open files, and release snapshot pins on close, timeout, disconnect, or exhaustion.
11. **State errors, not panics:** closed, poisoned, conflicted, corrupt, resource-exhausted, invalid-command, and unsupported-operation states are explicit errors across embedded and network adapters.
12. **Catalog activation:** queries use only `ready` indexes; a crashed `building` or dropping index has one deterministic recovery and visibility rule.

## Missing prerequisites and blockers

### Storage-engine blockers before model work can be trusted

1. **Correct and deepen scans:** implement and test inclusive lower-bound seek for memtable and every SSTable iterator, exclusive upper bounds, range-based SSTable pruning, snapshot scans, and bounded memory without cloning full memtables.
2. **Prove physical ordering and file layout:** make the internal comparator and persisted byte encoding provably order-equivalent, split higher-level compaction output only on safe user-key boundaries, and test point/range results across many versions and output files.
3. **Preserve snapshot files:** defer obsolete SSTable deletion until no pinned version or iterator can reference each file, then test reads from snapshots held across flush and compaction.
4. **Add a conditional transaction interface:** expose one snapshot for point and range reads, stage writes, validate expected versions atomically, serialize commits, and return conflicts. Do not expose raw sequence manipulation to model code.
5. **Make lifecycle and failure explicit:** restore or poison WAL/manifest state on every I/O error, make close idempotent, reject calls after close, acquire exclusive database ownership, and eliminate public-path `expect` panics.
6. **Prove crash behavior:** sync SSTable contents before publishing them, make fresh creation durable, specify torn-tail handling, inject failures at WAL fragment/write/sync, SSTable write/sync, manifest append/sync, directory sync, rename/delete, and reopen, then prove acknowledged atomic batches survive without partial visibility.
7. **Define resource and format limits:** maximum embedded key/value/batch sizes, sequence exhaustion, cursor count/lifetime, snapshot retention, open files, disk-full behavior, and persisted format/version compatibility.

### Document-layer prerequisites

1. Choose and test a BSON 1.1 subset and canonical encoder; explicitly define duplicate field names, numeric comparison, NaN, string collation, dates, binary subtypes, missing versus null, nested paths, arrays, and maximum depth/size.
2. Persist catalog identifiers, namespaces, validator versions, index specifications, key-format versions, and index-build states in the same transactional keyspace as data.
3. Specify CRUD and update results, upsert behavior, immutable `_id`, filter truth rules, projection inclusion/exclusion, stable sort ties, limit, error categories, and unsupported operators.
4. Implement primary, compound, unique, and multikey key generation with deterministic duplicate suppression and atomic old/new delta maintenance.
5. Specify snapshot-isolation transaction state, conflict results, retry responsibility, cursor behavior inside a transaction, commit durability options, and transaction size/time limits.
6. Replace the current remote dispatch with a versioned document command/session protocol only after the embedded interface is stable; do not extend the current byte-KV opcode surface as the document semantic seam.

### Evidence gaps that must remain open

- No crash campaign, concurrent-writer stress result, scan-scale measurement, or index-build recovery evidence was found in the inspected source; this note makes no performance or production-readiness claim.
- The current source does not establish whether compio scheduling prevents the observed WAL-`Option` interleaving in every supported use; the interface must serialize commits rather than depend on an unstated scheduler property.
- The current source does not establish a safe policy for truncated WAL tails, disk-full during manifest updates, sequence exhaustion, or reopening after `sync_writes = false`; these require specifications and fault tests.
- The external sources describe mature database semantics, not a drop-in implementation recipe or a compatibility license; every proposed subset still needs a Crave-owned contract.

## Incremental, testable implementation sequence

### Phase 0 — Make Crave a trustworthy transactional storage base

Implement true bounded seek, snapshot range cursors, source/file pruning, order-preserving internal-key encoding, safe compaction output boundaries, deferred snapshot-file deletion, serialized conditional commits, explicit closed/poisoned states, exclusive process ownership, durable creation/SSTable ordering, and a torn-tail recovery policy. Exit only when focused tests cover lower and upper bounds across memtable/SSTable/compaction, point results across split files and many versions, snapshots held across compaction, interleaved writers, conflict rejection, I/O failure after WAL extraction, and kill/reopen at every durability transition.

### Phase 1 — Persist the typed keyspace and catalog

Implement the versioned logical key codec, canonical BSON subset, database/collection catalog, `_id` primary key, validator records, and deterministic format errors. Exit when create/drop/reopen and catalog/document round trips survive recovery, byte-order property tests match documented comparison order, and old format versions fail or migrate explicitly.

### Phase 2 — Deliver usable embedded document CRUD

Implement `DocumentDatabase::execute` for create collection, insert, get by `_id`, replace, field updates, conditional delete, collection scan, filter recheck, projection, sort, and limit. Maintain single-document atomicity through expected-version commit, not a read-followed-by-unconditional batch. Exit with an embedded program that creates a persistent collection, performs conditional CRUD, restarts, and returns the same results and errors.

### Phase 3 — Deliver complete required indexing

Implement persistent index catalog records, primary/compound/unique/multikey key generation, write-time delta maintenance, offline bounded backfill with deterministic crash recovery, index selection, range execution, and predicate recheck. Exit when indexed and forced-collection-scan queries are result-equivalent across inserts, updates, deletes, arrays, null/missing values, duplicate unique keys, restarts, and interrupted builds.

### Phase 4 — Deliver defined multi-document transactions

Implement explicit begin/commit/rollback sessions over one snapshot with snapshot isolation, first-committer-wins on written logical keys, read-your-writes, transaction cursors, limits, durable/unsynced commit options, and retryable conflict errors. Exit when histories verify no dirty reads, no non-repeatable reads within a transaction, atomic multi-document/index recovery, write-conflict rejection, and the documented write-skew allowance.

### Phase 5 — Deliver the network database

Define a versioned command protocol over the stable `DocumentDatabase` interface, with handshake truthfulness, sessions, transactions, cursor batching/cleanup, request cancellation, timeouts, size/resource limits, structured errors, and graceful shutdown. Exit when the same behavior suite runs through embedded and network adapters, disconnects release transactions/cursors, unsupported capabilities are not advertised, and restart preserves committed state.

### Phase 6 — Release and migration gate

Publish the supported BSON subset, query/update operators, isolation and durability matrix, persisted format version, limits, index-build behavior, recovery procedure, and upgrade/migration process. Run fault, corruption, concurrency, long-scan, disk-full, and compatibility-version scenarios as release gates. The result is the complete single-node document database defined at the start of this note; replication, sharding, SQL, and MongoDB compatibility remain separate decisions.

## Migration path toward relational support

After Phases 0–6, a relational module can reuse `TransactionStore` for catalog rows, tuple rows, and index keys and reuse the stable durability, scan, conflict, cursor, and protocol-session foundations. It must still add a relational catalog, SQL parser/binder, expression type system, constraints, relational planner/executor, join and aggregation operators, and SQL-visible transaction behavior; the document implementation must not be renamed “relational” or exposed through lossy automatic table views.

A low-risk experiment is a read-only relational adapter over explicitly declared collection views after transaction and scan semantics are stable. Writable tables should wait until constraints, transactional DDL, index maintenance, null/type semantics, and migration behavior have their own contracts.

## Primary-source reference list

### Crave repository

- [`src/lib.rs`](../src/lib.rs) — public crate scope and exports.
- [`src/algo/types.rs`](../src/algo/types.rs) — internal key ordering, MVCC sequence encoding, values, and options.
- [`src/engine/db.rs`](../src/engine/db.rs) — public reads/writes/scans/lifecycle, WAL ordering, flush, compaction, and recovery orchestration.
- [`src/engine/snapshot.rs`](../src/engine/snapshot.rs) — point snapshot interface and retention.
- [`src/engine/db_iter.rs`](../src/engine/db_iter.rs) — database iterator visibility, deduplication, tombstones, and upper bound.
- [`src/engine/merge_iter.rs`](../src/engine/merge_iter.rs) — memtable materialization and merge sources.
- [`src/io/wal.rs`](../src/io/wal.rs) — WAL record, checksum, sync, and tail-read behavior.
- [`src/io/sstable.rs`](../src/io/sstable.rs) — sorted-table, Bloom, block-index, and checksum layout.
- [`src/io/manifest.rs`](../src/io/manifest.rs) — version metadata and recovery.
- [`src/remote/protocol.rs`](../src/remote/protocol.rs) and [`src/remote/server.rs`](../src/remote/server.rs) — declared wire operations and implemented dispatch.
- [`Cargo.toml`](../Cargo.toml) — current dependency and feature surface.

### Official relational sources

- [SQLite architecture](https://www.sqlite.org/arch.html).
- [SQLite transactions](https://www.sqlite.org/lang_transaction.html).
- [SQLite isolation](https://www.sqlite.org/isolation.html).
- [SQLite query planner](https://www.sqlite.org/queryplanner.html).
- [PostgreSQL query path](https://www.postgresql.org/docs/current/query-path.html), [parser stage](https://www.postgresql.org/docs/current/parser-stage.html), [planner/optimizer](https://www.postgresql.org/docs/current/planner-optimizer.html), and [executor](https://www.postgresql.org/docs/current/executor.html).
- [PostgreSQL system catalogs](https://www.postgresql.org/docs/current/catalogs-overview.html).
- [PostgreSQL constraints](https://www.postgresql.org/docs/current/ddl-constraints.html).
- [PostgreSQL index introduction](https://www.postgresql.org/docs/current/indexes-intro.html).
- [PostgreSQL transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html).
- [PostgreSQL WAL introduction](https://www.postgresql.org/docs/current/wal-intro.html).

### Official document sources and specification

- [BSON 1.1 specification](https://bsonspec.org/spec.html).
- [MongoDB documents](https://www.mongodb.com/docs/manual/core/document/).
- [MongoDB query documents](https://www.mongodb.com/docs/manual/tutorial/query-documents/) and [update documents](https://www.mongodb.com/docs/manual/tutorial/update-documents/).
- [MongoDB indexes](https://www.mongodb.com/docs/manual/indexes/), [compound indexes](https://www.mongodb.com/docs/manual/core/indexes/index-types/index-compound/), [unique indexes](https://www.mongodb.com/docs/manual/core/index-unique/), and [multikey indexes](https://www.mongodb.com/docs/manual/core/indexes/index-types/index-multikey/).
- [MongoDB schema validation](https://www.mongodb.com/docs/manual/core/schema-validation/).
- [MongoDB atomicity and transactions](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/) and [transactions](https://www.mongodb.com/docs/manual/core/transactions/).
- [MongoDB read concern](https://www.mongodb.com/docs/manual/reference/read-concern/) and [write concern](https://www.mongodb.com/docs/manual/reference/write-concern/).
