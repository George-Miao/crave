# Read & Write Paths

## Write Path

```mermaid
flowchart TD
    A["db.put(key, value)"] --> B["1. Assign sequence num\nseq = ++last_seq"]
    B --> C["2. Write to WAL\n(append + fsync)"]
    C --> D["3. Insert into MemTable\nInternalKey(key, seq, Put)"]
    D --> E{"4. memtable size\n>= threshold?"}
    E -- No --> F["Done"]
    E -- Yes --> G["Switch to new memtable + WAL\nSchedule flush of immutable memtable"]
```

### Batch Write Path

Same as above but:

- All entries in the batch share a sequence range `[seq, seq + batch.len())`
- Single WAL record for the entire batch (atomic durability)
- All entries inserted into memtable after WAL write succeeds

**A batch must never straddle a memtable switch.** The size/threshold check
happens only at the *batch boundary* — never mid-batch — so that every entry of
a batch lands in the **same** memtable and the **same** WAL. Splitting a batch
across two memtables would break write atomicity and would also split the batch's
WAL record group across two log files, corrupting replay grouping on recovery.

Procedure: write the whole batch to the WAL, insert all entries into the active
memtable, *then* check `approximate_size >= threshold` and switch if needed. A
batch larger than `memtable_size` is still inserted whole (it simply produces an
oversized memtable that flushes immediately afterward).

## Read Path (Point Lookup)

The read path constructs a lookup key via `InternalKey::lookup_key(user_key, seq)`
which uses `ValueType::Seek` (the maximum type value) as a seek sentinel. Because
the comparator sorts `(user_key ASC, seq DESC, type DESC)`, seeking this key
lands on the first stored entry with the same user_key and sequence <= the target.

```mermaid
flowchart TD
    A["db.get(key)"] --> B["1. Search active MemTable\n(latest seq)"]
    B -- "not found" --> C["2. Search immutable MemTable\n(if any)"]
    C -- "not found" --> D["3. Search L0 SSTables\n(newest first, check all\nsince ranges overlap)"]
    D -- "not found" --> E["4. Search L1..Lmax\n(binary search to find the one file\nwhose range covers the key)"]
```

### SSTable Search (within a single file)

```mermaid
flowchart TD
    A["1. Check bloom filter"] -- negative --> SKIP["Skip file"]
    A -- positive --> B["2. Binary search index block\n→ find data block"]
    B --> C{"3. Block in cache?"}
    C -- hit --> F["Use cached block"]
    C -- miss --> D["4a. (io_uring) read_managed_at → BufferRef\n4b. (fallback) read_at → Vec"]
    D --> E["5. Decompress + verify CRC"]
    E --> G["6. Store in cache as Bytes\n(return BufferRef to pool)"]
    G --> H["7. Binary search within block\n(using restart points)"]
    F --> H
    H --> I["8. Return value or not found"]
```

## Flush Path

```mermaid
flowchart TD
    T["Triggered: active memtable reaches size threshold"] --> A["1. Freeze active memtable (becomes immutable)\n2. Create new active memtable + WAL"]
    A -- "async background" --> B["3. Create SSTable writer\n4. Iterate immutable memtable in sorted order\n5. Write entries to SSTable\n6. Finish SSTable"]
    B --> C["7. Add VersionEdit to manifest (new L0 file)\n8. Sync manifest\n9. Delete old WAL file\n10. Drop immutable memtable"]
```

## Compaction Path

```mermaid
flowchart TD
    T["Triggered: L0 count >= trigger OR level size >= target"] --> A["1. Pick compaction\n(source + target files)"]
    A --> B["2. Open iterators on all input SSTables\n3. Merge-sort entries\n4. Drop older versions only if seq < smallest_snapshot\n5. Drop tombstones only if seq < smallest_snapshot\n   AND is_bottom_level (else keep)\n6. Write output SSTables\n   (split at boundaries, max 2MB/file)"]
    B --> C["7. VersionEdit: add new files, remove old\n8. Sync manifest\n9. Delete obsolete files"]
```

## Concurrency Model

Since compio is thread-per-core (single-threaded runtime):

- No locks needed for memtable access — interior mutability (`RefCell`) suffices
- All public `Db` methods take `&self`; mutable state is behind `RefCell`/`Cell`
- Flush runs as an async task on the main thread
- **Compaction runs on worker threads** via `Dispatcher` (each worker has its own compio runtime)
- Reads can proceed during flush/compaction (they reference the old version)
- Version switch is a simple `Rc` swap (single thread, no atomic needed)
- Iterators and snapshots hold `Rc<Version>`, keeping referenced SSTables alive
- `CancelToken` enables graceful shutdown of background compaction

### File Reference Counting

SSTables must not be deleted while any live iterator or snapshot references them.
This is handled via `Rc<Version>`:

- Each `Version` is wrapped in `Rc<Version>`
- Snapshots and iterators clone the `Rc<Version>` at creation time
- After compaction installs a new `Version`, obsolete SSTable files are placed in
  a pending-deletion set
- Files are actually deleted only when no `Rc<Version>` referencing them remains
  (checked via `Rc::strong_count` or a deferred cleanup list)

### Write Stall / Backpressure

Without backpressure, writes can outrun flush + compaction indefinitely, causing
unbounded L0 growth and memory usage. The write path must stall when:

1. **L0 file count >= soft limit** (e.g., `l0_compaction_trigger`): slow down writes
   (insert a yield/delay per write)
2. **L0 file count >= hard limit** (e.g., `2 * l0_compaction_trigger`): block writes
   entirely until compaction reduces L0
3. **Pending immutable memtable exists** and a new memtable also fills: block writes
   until the flush completes (at most one immutable memtable in flight)

This is enforced in `Db::put` / `Db::write` before acquiring the WAL.

### Flush Concurrency

A background flush mutates the immutable-memtable slot and installs a new version.
Since compio is single-threaded, the flush async task and user `get`/`put` calls
interleave at `.await` points — never truly concurrent.

**Critical invariant: no `RefCell` borrow guard may be held across an `.await`.**

The natural-looking code that borrows a `RefCell`, does a lookup, then awaits I/O
*compiles without error* but panics at runtime (`BorrowMutError`) the moment a
flush or concurrent read interleaves at the yield point. The correct pattern is:

1. Acquire the `RefCell` borrow
2. Clone/copy the needed data out (memtable lookup returns owned `Vec<u8>`,
   block cache returns owned `Block` via cheap `Bytes` clone)
3. Drop the guard (end of synchronous scope)
4. Only then `.await` any async I/O

This applies to:

- `self.inner.memtable.borrow()` — drop before SSTable reads
- `self.inner.imm_memtable.borrow()` — drop before SSTable reads
- `self.inner.cache` get/insert — each is a self-contained synchronous call
- `self.inner.version.borrow()` — clone the `Rc<Version>`, drop the guard

### Multi-Core Architecture

```mermaid
flowchart TD
    subgraph Main["Main Thread (compio runtime)"]
        direction TB
        M1["Serves reads/writes"]
        M2["Manages memtable, WAL"]
        M3["Triggers flush (local async task)"]
        M4["Dispatches compaction to workers"]
        M5["Applies version edits from completed compactions"]
    end

    Main -- "Dispatcher::dispatch()" --> W1
    Main -- "Dispatcher::dispatch()" --> W2
    Main -- "Dispatcher::dispatch()" --> WN

    subgraph W1["Worker 1 (own runtime)"]
        W1A["Compaction\nRead input SSTables\nWrite new SSTables"]
    end
    subgraph W2["Worker 2 (own runtime)"]
        W2A["Compaction"]
    end
    subgraph WN["Worker N (own runtime)"]
        WNA["Compaction"]
    end
```

Each compaction worker:

1. Opens input SSTable files (on its own thread/runtime)
2. Uses `AsyncReadMultiAt` to stream blocks sequentially
3. Merge-sorts and writes output SSTables
4. Returns `Vec<SsTableMeta>` + deleted file list to main thread
5. Main thread atomically applies the `VersionEdit`
