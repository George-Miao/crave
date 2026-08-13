//! Integration tests for CraveDB.
//!
//! These tests exercise the full database lifecycle: open, write, read, flush,
//! close, reopen, and verify durability across restarts.

use std::{
    future::{Future, poll_fn},
    path::PathBuf,
    pin::pin,
    task::Poll,
};

use crave::{
    Commit, CommitError, Db, Error, ExpectedVersion, Options, TxnOptions, WriteBatch,
    document::{
        CODEC_VERSION, CodecError, CollectionId, CreateCollection, CreateIndex, DeleteOne,
        Document, DocumentDatabase, DropIndex, Error as DocumentError, Filter, Find, FindOptions,
        Get, IndexDefinition, IndexField, IndexState, InsertOne, KEY_FORMAT_VERSION, KeyCodecError,
        ListIndexes, LogicalKey, Reply, Session, SessionOptions, Update, UpdateOne, Value,
    },
};

/// Create a unique temp directory for a test.
fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cravedb_integ_{}_{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn cleanup(dir: &PathBuf) {
    let _ = std::fs::remove_dir_all(dir);
}

async fn join<A, B>(a: A, b: B) -> (A::Output, B::Output)
where
    A: Future,
    B: Future,
{
    let mut a = pin!(a);
    let mut b = pin!(b);
    let mut a_output = None;
    let mut b_output = None;

    poll_fn(|cx| {
        if a_output.is_none()
            && let Poll::Ready(output) = a.as_mut().poll(cx)
        {
            a_output = Some(output);
        }
        if b_output.is_none()
            && let Poll::Ready(output) = b.as_mut().poll(cx)
        {
            b_output = Some(output);
        }

        match (a_output.take(), b_output.take()) {
            (Some(a), Some(b)) => Poll::Ready((a, b)),
            (a, b) => {
                a_output = a;
                b_output = b;
                Poll::Pending
            }
        }
    })
    .await
}

async fn join_all<F>(futures: Vec<F>) -> Vec<F::Output>
where
    F: Future,
{
    let mut futures: Vec<_> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = (0..futures.len()).map(|_| None).collect();

    poll_fn(|cx| {
        for (future, output) in futures.iter_mut().zip(&mut outputs) {
            if output.is_none()
                && let Poll::Ready(value) = future.as_mut().poll(cx)
            {
                *output = Some(value);
            }
        }

        if outputs.iter().all(Option::is_some) {
            Poll::Ready(
                outputs
                    .iter_mut()
                    .map(|output| output.take().expect("completed future has output"))
                    .collect(),
            )
        } else {
            Poll::Pending
        }
    })
    .await
}

#[compio::test]
async fn open_put_get_delete() {
    let dir = test_dir("basic_crud");

    let db = Db::open(&dir, Options::default()).await.unwrap();

    // Put and get.
    db.put(b"hello", b"world").await.unwrap();
    let val = db.get(b"hello").await.unwrap();
    assert_eq!(val.as_deref(), Some(b"world" as &[u8]));

    // Overwrite.
    db.put(b"hello", b"rust").await.unwrap();
    let val = db.get(b"hello").await.unwrap();
    assert_eq!(val.as_deref(), Some(b"rust" as &[u8]));

    // Delete.
    db.delete(b"hello").await.unwrap();
    let val = db.get(b"hello").await.unwrap();
    assert_eq!(val, None);

    // Non-existent key.
    let val = db.get(b"nope").await.unwrap();
    assert_eq!(val, None);

    cleanup(&dir);
}

#[compio::test]
async fn write_batch_atomicity() {
    let dir = test_dir("batch");

    let db = Db::open(&dir, Options::default()).await.unwrap();

    let mut batch = WriteBatch::new();
    batch.put(b"k1", b"v1");
    batch.put(b"k2", b"v2");
    batch.put(b"k3", b"v3");
    batch.delete(b"phantom");
    db.write(batch).await.unwrap();

    assert_eq!(
        db.get(b"k1").await.unwrap().as_deref(),
        Some(b"v1" as &[u8])
    );
    assert_eq!(
        db.get(b"k2").await.unwrap().as_deref(),
        Some(b"v2" as &[u8])
    );
    assert_eq!(
        db.get(b"k3").await.unwrap().as_deref(),
        Some(b"v3" as &[u8])
    );
    assert_eq!(db.get(b"phantom").await.unwrap(), None);

    cleanup(&dir);
}

#[compio::test]
async fn flush_persists_to_sstable() {
    let dir = test_dir("flush");

    let db = Db::open(&dir, Options::default()).await.unwrap();

    // Write some data and flush to SSTable.
    for i in 0..10u32 {
        let key = format!("key{:04}", i);
        let val = format!("val{:04}", i);
        db.put(key.as_bytes(), val.as_bytes()).await.unwrap();
    }
    db.flush().await.unwrap();

    // Data should still be readable (now from SSTable).
    for i in 0..10u32 {
        let key = format!("key{:04}", i);
        let expected = format!("val{:04}", i);
        let val = db.get(key.as_bytes()).await.unwrap();
        assert_eq!(val.as_deref(), Some(expected.as_bytes()));
    }

    cleanup(&dir);
}

#[compio::test]
async fn corrupted_sstable_data_is_rejected_on_reopen() {
    let dir = test_dir("corrupt_sstable_data");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"persisted", b"durable-value").await.unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();
    drop(db);

    let mut sstables: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .collect();
    sstables.sort();
    assert_eq!(sstables.len(), 1, "the gate must damage one known SSTable");
    let mut bytes = std::fs::read(&sstables[0]).unwrap();
    assert!(!bytes.is_empty());
    bytes[0] ^= 0x80;
    std::fs::write(&sstables[0], bytes).unwrap();

    let reopened = Db::open(&dir, Options::default()).await.unwrap();
    let error = reopened.get(b"persisted").await.unwrap_err();
    assert!(matches!(error, Error::Corruption { .. } | Error::Io { .. }));
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn durability_across_reopen() {
    let dir = test_dir("reopen");

    // First session: write data.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.put(b"persistent", b"value").await.unwrap();
        db.put(b"another", b"entry").await.unwrap();
        // Drop without explicit flush — WAL should provide durability.
    }

    // Second session: reopen and verify WAL replay recovered the data.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let val = db.get(b"persistent").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"value" as &[u8]));
        let val = db.get(b"another").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"entry" as &[u8]));
    }

    cleanup(&dir);
}

#[compio::test]
async fn flush_then_reopen() {
    let dir = test_dir("flush_reopen");

    // First session: write + flush (data in SSTable).
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        for i in 0..20u32 {
            let key = format!("fkey{:04}", i);
            let val = format!("fval{:04}", i);
            db.put(key.as_bytes(), val.as_bytes()).await.unwrap();
        }
        db.flush().await.unwrap();

        // Write more after flush (still in WAL/memtable).
        db.put(b"after_flush", b"mem_value").await.unwrap();
    }

    // Second session: both SSTable data and WAL-replayed data should be present.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();

        for i in 0..20u32 {
            let key = format!("fkey{:04}", i);
            let expected = format!("fval{:04}", i);
            let val = db.get(key.as_bytes()).await.unwrap();
            assert_eq!(
                val.as_deref(),
                Some(expected.as_bytes()),
                "key {} missing after reopen",
                key
            );
        }

        let val = db.get(b"after_flush").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"mem_value" as &[u8]));
    }

    cleanup(&dir);
}

#[compio::test]
async fn many_writes_trigger_auto_flush() {
    let dir = test_dir("auto_flush");

    // Use a small memtable to trigger automatic flush.
    let opts = Options {
        memtable_size: 1024,        // 1 KiB — will flush quickly.
        l0_compaction_trigger: 100, // Raise to avoid write stall in this test.
        ..Options::default()
    };

    let db = Db::open(&dir, opts).await.unwrap();

    // Write enough data to exceed memtable_size and trigger flush(es).
    for i in 0..100u32 {
        let key = format!("bigkey_{:06}", i);
        let val = format!("bigval_{:06}_{}", i, "x".repeat(32));
        db.put(key.as_bytes(), val.as_bytes()).await.unwrap();
    }

    // All data should be readable regardless of how many flushes occurred.
    for i in 0..100u32 {
        let key = format!("bigkey_{:06}", i);
        let expected = format!("bigval_{:06}_{}", i, "x".repeat(32));
        let val = db.get(key.as_bytes()).await.unwrap();
        assert_eq!(
            val.as_deref(),
            Some(expected.as_bytes()),
            "key {} missing after auto-flush",
            key
        );
    }

    // Verify SSTable files were created.
    let sst_count = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "sst"))
        .count();
    assert!(
        sst_count > 0,
        "expected at least one SSTable after auto-flush"
    );

    cleanup(&dir);
}

#[compio::test]
async fn bounded_long_scan_keeps_exact_order_across_many_sstables() {
    let dir = test_dir("bounded_long_scan");
    let options = Options {
        memtable_size: 1024,
        block_size: 128,
        l0_compaction_trigger: 128,
        ..Options::default()
    };
    let db = Db::open(&dir, options.clone()).await.unwrap();
    let mut expected = Vec::new();

    for i in 0..180u32 {
        let key = format!("key{i:04}").into_bytes();
        let value = format!("value-{i:04}-{}", "x".repeat(32));
        db.put(&key, value.as_bytes()).await.unwrap();
        expected.push(key);
        if i % 45 == 44 {
            db.flush().await.unwrap();
        }
    }

    let sst_count = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "sst")
        })
        .count();
    assert!(sst_count > 1, "the scan must cross multiple SSTables");

    let snapshot = db.begin(TxnOptions::default()).unwrap();
    db.put(b"key9999", b"after-snapshot").await.unwrap();
    let mut after = None;
    let mut seen = Vec::new();
    loop {
        let batch = snapshot
            .range_limited(b"key", b"kez", after.as_deref(), 13)
            .await
            .unwrap();
        if batch.is_empty() {
            break;
        }
        let next = batch
            .last()
            .expect("non-empty range batch has a final key")
            .key()
            .to_vec();
        if let Some(previous) = after.as_deref() {
            assert!(previous < next.as_slice());
        }
        seen.extend(batch.iter().map(|entry| entry.key().to_vec()));
        after = Some(next);
    }
    assert_eq!(seen, expected);
    assert!(snapshot.get(b"key9999").await.unwrap().is_none());
    drop(snapshot);

    db.close().await.unwrap();
    drop(db);
    let reopened = Db::open(&dir, options).await.unwrap();
    let reopened_snapshot = reopened.begin(TxnOptions::default()).unwrap();
    let reopened_entries = reopened_snapshot.range(b"key", b"kez").await.unwrap();
    let mut reopened_expected = expected;
    reopened_expected.push(b"key9999".to_vec());
    assert_eq!(
        reopened_entries
            .iter()
            .map(|entry| entry.key().to_vec())
            .collect::<Vec<_>>(),
        reopened_expected
    );
    drop(reopened_snapshot);
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn compaction_triggered_by_many_flushes() {
    let dir = test_dir("compaction_trigger");

    // Small memtable + low L0 trigger to force compaction.
    let opts = Options {
        memtable_size: 512,
        l0_compaction_trigger: 2,
        ..Options::default()
    };

    let db = Db::open(&dir, opts).await.unwrap();

    // Write enough data to trigger multiple flushes then compaction.
    let n = 50u32;
    for i in 0..n {
        let key = format!("ckey_{:06}", i);
        let val = format!("cval_{:06}_{}", i, "x".repeat(64));
        db.put(key.as_bytes(), val.as_bytes()).await.unwrap();
    }

    // Verify all data still readable after compaction.
    for i in 0..n {
        let key = format!("ckey_{:06}", i);
        let expected = format!("cval_{:06}_{}", i, "x".repeat(64));
        let val = db.get(key.as_bytes()).await.unwrap();
        assert_eq!(
            val.as_deref(),
            Some(expected.as_bytes()),
            "key {} missing after compaction",
            key
        );
    }

    cleanup(&dir);
}

#[compio::test]
async fn close_and_reopen() {
    let dir = test_dir("close_reopen");

    // First session: write data and explicitly close.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.put(b"key", b"value").await.unwrap();
        db.close().await.unwrap();
    }

    // Second session: reopen and verify the data survived.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let val = db.get(b"key").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"value" as &[u8]));
    }

    cleanup(&dir);
}

#[compio::test]
async fn close_empty_db() {
    let dir = test_dir("close_empty");

    // Closing a freshly opened (empty) database should succeed.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.close().await.unwrap();
    }

    // Should be re-openable.
    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let val = db.get(b"nope").await.unwrap();
        assert_eq!(val, None);
    }

    cleanup(&dir);
}

#[compio::test]
async fn transaction_missing_and_exact_conflicts_write_nothing() {
    let dir = test_dir("transaction_conflicts");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"owned", b"first").await.unwrap();
    db.put(b"unchanged", b"original").await.unwrap();

    let mut exact = db.begin(TxnOptions::default()).unwrap();
    let version = exact
        .get(b"owned")
        .await
        .unwrap()
        .and_then(|record| record.version())
        .unwrap();

    let mut winner = db.begin(TxnOptions::default()).unwrap();
    winner.put(b"owned", b"winner", ExpectedVersion::Exact(version));
    assert_eq!(winner.commit().await.unwrap(), Commit::Durable);

    exact.put(b"owned", b"loser", ExpectedVersion::Exact(version));
    exact.put(b"unchanged", b"partial", ExpectedVersion::Any);
    let error = exact.commit().await.unwrap_err();
    assert!(matches!(error, CommitError::Conflict { .. }));
    assert!(error.is_retryable());
    assert_eq!(
        db.get(b"owned").await.unwrap().as_deref(),
        Some(b"winner" as &[u8])
    );
    assert_eq!(
        db.get(b"unchanged").await.unwrap().as_deref(),
        Some(b"original" as &[u8])
    );

    let mut missing = db.begin(TxnOptions::default()).unwrap();
    missing.put(b"owned", b"duplicate", ExpectedVersion::Missing);
    assert!(matches!(
        missing.commit().await,
        Err(CommitError::Conflict { .. })
    ));

    cleanup(&dir);
}

#[compio::test]
async fn transactions_from_one_snapshot_have_one_exact_winner() {
    let dir = test_dir("transaction_writers");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"counter", b"0").await.unwrap();

    let mut first = db.begin(TxnOptions::default()).unwrap();
    let mut second = db.begin(TxnOptions::default()).unwrap();
    let first_version = first
        .get(b"counter")
        .await
        .unwrap()
        .and_then(|record| record.version())
        .unwrap();
    let second_version = second
        .get(b"counter")
        .await
        .unwrap()
        .and_then(|record| record.version())
        .unwrap();
    assert_eq!(first_version, second_version);

    first.put(b"counter", b"1", ExpectedVersion::Exact(first_version));
    second.put(b"counter", b"2", ExpectedVersion::Exact(second_version));
    let (first_result, second_result) = join(first.commit(), second.commit()).await;
    match (first_result, second_result) {
        (Ok(Commit::Durable), Err(error)) | (Err(error), Ok(Commit::Durable)) => {
            assert!(matches!(error, CommitError::Conflict { .. }));
            assert!(error.is_retryable());
        }
        other => panic!("expected one durable commit and one conflict, got {other:?}"),
    }
    let counter = db.get(b"counter").await.unwrap();
    assert!(counter.as_deref() == Some(b"1" as &[u8]) || counter.as_deref() == Some(b"2" as &[u8]));

    cleanup(&dir);
}

#[compio::test]
async fn many_same_key_transactions_have_one_winner_and_no_loser_side_writes() {
    let dir = test_dir("many_transaction_writers");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"shared", b"initial").await.unwrap();
    let mut transactions = Vec::new();

    for i in 0..12u32 {
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let version = transaction
            .get(b"shared")
            .await
            .unwrap()
            .and_then(|record| record.version())
            .unwrap();
        transaction.put(
            b"shared",
            format!("winner-{i:02}").into_bytes(),
            ExpectedVersion::Exact(version),
        );
        transaction.put(
            format!("side-{i:02}").into_bytes(),
            format!("published-by-{i:02}").into_bytes(),
            ExpectedVersion::Missing,
        );
        transactions.push(transaction);
    }

    let results = join_all(
        transactions
            .into_iter()
            .map(|transaction| transaction.commit())
            .collect(),
    )
    .await;
    let mut winner = None;
    for (i, result) in results.into_iter().enumerate() {
        match result {
            Ok(Commit::Durable) => {
                assert!(winner.replace(i).is_none(), "more than one commit won");
            }
            Err(error) => {
                assert!(matches!(error, CommitError::Conflict { .. }));
                assert!(error.is_retryable());
            }
            other => panic!("unexpected transaction result: {other:?}"),
        }
    }
    let winner = winner.expect("one transaction must commit");
    assert_eq!(
        db.get(b"shared").await.unwrap(),
        Some(format!("winner-{winner:02}").into_bytes())
    );
    for i in 0..12usize {
        let expected = (i == winner).then(|| format!("published-by-{i:02}").into_bytes());
        assert_eq!(
            db.get(format!("side-{i:02}").as_bytes()).await.unwrap(),
            expected
        );
    }

    db.close().await.unwrap();
    drop(db);
    let reopened = Db::open(&dir, Options::default()).await.unwrap();
    assert_eq!(
        reopened.get(b"shared").await.unwrap(),
        Some(format!("winner-{winner:02}").into_bytes())
    );
    for i in 0..12usize {
        let expected = (i == winner).then(|| format!("published-by-{i:02}").into_bytes());
        assert_eq!(
            reopened
                .get(format!("side-{i:02}").as_bytes())
                .await
                .unwrap(),
            expected
        );
    }
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn transaction_reads_its_staged_writes_and_range() {
    let dir = test_dir("transaction_read_writes");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"a", b"old-a").await.unwrap();
    db.put(b"b", b"old-b").await.unwrap();

    let mut transaction = db.begin(TxnOptions::unsynced()).unwrap();
    transaction.put(b"a", b"new-a", ExpectedVersion::Any);
    transaction.delete(b"b", ExpectedVersion::Any);
    transaction.put(b"c", b"new-c", ExpectedVersion::Missing);

    assert_eq!(
        transaction
            .get(b"a")
            .await
            .unwrap()
            .as_ref()
            .map(|record| record.value()),
        Some(b"new-a" as &[u8])
    );
    assert!(transaction.get(b"b").await.unwrap().is_none());

    let range = transaction.range(b"a", b"d").await.unwrap();
    let values: Vec<_> = range
        .iter()
        .map(|entry| (entry.key(), entry.record().value()))
        .collect();
    assert_eq!(
        values,
        vec![
            (b"a" as &[u8], b"new-a" as &[u8]),
            (b"c" as &[u8], b"new-c" as &[u8]),
        ]
    );
    assert_eq!(transaction.commit().await.unwrap(), Commit::Unsynced);

    cleanup(&dir);
}

#[compio::test]
async fn transaction_multi_key_commit_recovers_atomically() {
    let dir = test_dir("transaction_recovery");

    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        transaction.put(b"document", b"body", ExpectedVersion::Missing);
        transaction.put(b"index-one", b"document", ExpectedVersion::Missing);
        transaction.put(b"index-two", b"document", ExpectedVersion::Missing);
        assert_eq!(transaction.commit().await.unwrap(), Commit::Durable);
    }

    {
        let db = Db::open(&dir, Options::default()).await.unwrap();
        for (key, value) in [
            (b"document" as &[u8], b"body" as &[u8]),
            (b"index-one", b"document"),
            (b"index-two", b"document"),
        ] {
            assert_eq!(db.get(key).await.unwrap().as_deref(), Some(value));
        }
    }

    cleanup(&dir);
}

#[compio::test]
async fn dropping_transaction_rolls_back_staged_writes() {
    let dir = test_dir("transaction_rollback");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"existing", b"original").await.unwrap();

    {
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        transaction.put(b"existing", b"replacement", ExpectedVersion::Any);
        transaction.put(b"new", b"value", ExpectedVersion::Missing);
    }

    assert_eq!(
        db.get(b"existing").await.unwrap().as_deref(),
        Some(b"original" as &[u8])
    );
    assert_eq!(db.get(b"new").await.unwrap(), None);

    cleanup(&dir);
}

#[compio::test]
async fn close_is_idempotent_and_rejects_later_access() {
    let dir = test_dir("closed_access");
    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(b"key", b"value").await.unwrap();
    let snapshot = db.snapshot().unwrap();
    let mut cursor = db.iter().await.unwrap();
    let transaction = db.begin(TxnOptions::default()).unwrap();
    let commit = db.begin(TxnOptions::default()).unwrap();

    db.close().await.unwrap();
    db.close().await.unwrap();

    assert!(matches!(db.get(b"key").await, Err(Error::Closed)));
    assert!(matches!(
        db.put(b"key", b"replacement").await,
        Err(Error::Closed)
    ));
    assert!(matches!(db.delete(b"key").await, Err(Error::Closed)));
    assert!(matches!(
        db.write(WriteBatch::new()).await,
        Err(Error::Closed)
    ));
    assert!(matches!(db.flush().await, Err(Error::Closed)));
    assert!(matches!(db.iter().await, Err(Error::Closed)));
    assert!(matches!(db.range(b"a", b"z").await, Err(Error::Closed)));
    assert!(matches!(db.snapshot(), Err(Error::Closed)));
    assert!(matches!(
        db.begin(TxnOptions::default()),
        Err(Error::Closed)
    ));
    assert!(matches!(snapshot.get(b"key").await, Err(Error::Closed)));
    assert!(matches!(cursor.next().await, Err(Error::Closed)));
    assert!(matches!(transaction.get(b"key").await, Err(Error::Closed)));
    assert!(matches!(
        commit.commit().await,
        Err(CommitError::Storage {
            source: Error::Closed
        })
    ));

    // Explicit close releases directory ownership even while the handle lives.
    let reopened = Db::open(&dir, Options::default()).await.unwrap();
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn concurrent_open_has_one_directory_owner() {
    let dir = test_dir("already_open");
    let (first, second) = join(
        Db::open(&dir, Options::default()),
        Db::open(&dir, Options::default()),
    )
    .await;
    let owner = match (first, second) {
        (Ok(owner), Err(Error::AlreadyOpen { .. }))
        | (Err(Error::AlreadyOpen { .. }), Ok(owner)) => owner,
        pair => panic!("unexpected concurrent open results: {pair:?}"),
    };

    drop(owner);
    let reopened = Db::open(&dir, Options::default()).await.unwrap();
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn document_bytes_and_logical_key_survive_reopen() {
    let dir = test_dir("document_reopen");
    let collection = CollectionId::new(7).unwrap();
    let key = LogicalKey::CollectionDocument {
        collection,
        document_id: b"user-7".to_vec(),
    };
    let encoded_key = key.encode().unwrap();

    let mut document = Document::new();
    document
        .insert("_id", Value::String("user-7".into()))
        .unwrap();
    document
        .insert("name", Value::String("Ada Lovelace".into()))
        .unwrap();
    document.insert("active", Value::Bool(true)).unwrap();
    let encoded_document = document.encode().unwrap();

    let db = Db::open(&dir, Options::default()).await.unwrap();
    db.put(encoded_key.as_bytes(), &encoded_document)
        .await
        .unwrap();
    db.close().await.unwrap();

    let reopened = Db::open(&dir, Options::default()).await.unwrap();
    let mut entries = reopened.iter().await.unwrap();
    assert!(entries.next().await.unwrap());
    assert_eq!(LogicalKey::decode(entries.key()).unwrap(), key);
    assert_eq!(Document::decode(entries.value()).unwrap(), document);
    assert!(!entries.next().await.unwrap());
    drop(entries);
    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[test]
fn public_document_error_preserves_unsupported_versions() {
    let document = Document::from_fields([
        ("_id".into(), Value::Int(42)),
        ("value".into(), Value::String("persisted".into())),
    ])
    .unwrap();
    let mut encoded_document = document.encode().unwrap();
    encoded_document[0] = CODEC_VERSION + 1;

    let error = DocumentError::from(Document::decode(&encoded_document).unwrap_err());
    assert!(matches!(
        error,
        DocumentError::Codec {
            source: CodecError::UnsupportedVersion { version },
        } if version == CODEC_VERSION + 1
    ));

    let key = LogicalKey::CollectionDocument {
        collection: CollectionId::new(1).unwrap(),
        document_id: b"42".to_vec(),
    };
    let mut encoded_key = key.encode().unwrap().into_bytes();
    encoded_key[1] = KEY_FORMAT_VERSION + 1;

    let error = DocumentError::from(LogicalKey::decode(&encoded_key).unwrap_err());
    assert!(matches!(
        error,
        DocumentError::KeyCodec {
            source: KeyCodecError::UnsupportedVersion {
                found,
                supported: KEY_FORMAT_VERSION,
            },
        } if found == KEY_FORMAT_VERSION + 1
    ));
}

#[compio::test]
async fn persisted_index_tuple_with_unsupported_version_is_rejected() {
    let (dir, database) = open_documents("unsupported_index_tuple_version").await;
    create_collection(&database, "items").await;
    database
        .execute(
            CreateIndex::new(
                "items",
                IndexDefinition::new("by_state", [IndexField::ascending("state").unwrap()])
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    insert(&database, "items", record("one", "ready", 1)).await;
    database.close().await.unwrap();
    drop(database);

    let storage = Db::open(&dir, Options::default()).await.unwrap();
    let mut entries = storage.iter().await.unwrap();
    let mut damaged = None;
    while entries.next().await.unwrap() {
        let Ok(LogicalKey::NonUniqueIndexEntry {
            index,
            index_key,
            mut document_id,
        }) = LogicalKey::decode(entries.key())
        else {
            continue;
        };
        let supported = document_id[0];
        let found = supported
            .checked_add(1)
            .expect("test codec version can advance");
        document_id[0] = found;
        let key = LogicalKey::NonUniqueIndexEntry {
            index,
            index_key,
            document_id,
        }
        .encode()
        .unwrap()
        .into_bytes();
        damaged = Some((entries.key().to_vec(), key, found, supported));
        break;
    }
    drop(entries);
    let (original, damaged, found, supported) =
        damaged.expect("created index has one persisted entry");
    let mut transaction = storage.begin(TxnOptions::default()).unwrap();
    transaction.delete(original, ExpectedVersion::Any);
    transaction.put(damaged, Vec::new(), ExpectedVersion::Missing);
    assert_eq!(transaction.commit().await.unwrap(), Commit::Durable);
    storage.close().await.unwrap();
    drop(storage);

    let storage = Db::open(&dir, Options::default()).await.unwrap();
    let reopened = DocumentDatabase::open(storage).await.unwrap();
    let error = reopened
        .execute(
            Find::new(
                "items",
                Filter::eq("state", Value::String("ready".into())).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        DocumentError::UnsupportedIndexCodecVersion {
            found: actual,
            supported: actual_supported,
        } if actual == found && actual_supported == supported
    ));
    reopened.close().await.unwrap();
    cleanup(&dir);
}

fn record(id: &str, state: &str, count: i64) -> Document {
    Document::from_fields([
        ("_id".into(), Value::String(id.into())),
        ("state".into(), Value::String(state.into())),
        ("count".into(), Value::Int(count)),
    ])
    .expect("test document fields must be valid")
}

fn document_id(document: &Document) -> &str {
    let Some(Value::String(id)) = document.get("_id") else {
        panic!("test document must have a string _id");
    };
    id
}

async fn open_documents(name: &str) -> (PathBuf, DocumentDatabase) {
    let dir = test_dir(name);
    let storage = Db::open(&dir, Options::default())
        .await
        .expect("document storage must open");
    let database = DocumentDatabase::open(storage)
        .await
        .expect("document database must open");
    (dir, database)
}

async fn create_collection(database: &DocumentDatabase, name: &str) {
    let reply = database
        .execute(
            CreateCollection::new(name)
                .expect("test collection name must be valid")
                .into(),
        )
        .await
        .expect("collection creation must succeed");
    assert!(matches!(reply, Reply::CollectionCreated(_)));
}

async fn insert(database: &DocumentDatabase, collection: &str, document: Document) {
    let reply = database
        .execute(
            InsertOne::new(collection, document)
                .expect("test insert must be valid")
                .into(),
        )
        .await
        .expect("test insert must succeed");
    assert!(matches!(reply, Reply::Inserted(_)));
}

async fn session_get(session: &mut Session, collection: &str, id: &str) -> Option<Document> {
    let reply = session
        .execute(
            Get::new(collection, Value::String(id.into()))
                .expect("test get must be valid")
                .into(),
        )
        .await
        .expect("session get must succeed");
    let Reply::Document(document) = reply else {
        panic!("get command returned the wrong reply");
    };
    document
}

async fn session_find(session: &mut Session, collection: &str, filter: Filter) -> Vec<Document> {
    let reply = session
        .execute(
            Find::new(collection, filter)
                .expect("test find must be valid")
                .into(),
        )
        .await
        .expect("session find must succeed");
    let Reply::Found(documents) = reply else {
        panic!("find command returned the wrong reply");
    };
    documents
}

async fn database_get(database: &DocumentDatabase, collection: &str, id: &str) -> Option<Document> {
    let reply = database
        .execute(
            Get::new(collection, Value::String(id.into()))
                .expect("test get must be valid")
                .into(),
        )
        .await
        .expect("database get must succeed");
    let Reply::Document(document) = reply else {
        panic!("get command returned the wrong reply");
    };
    document
}

async fn database_find(
    database: &DocumentDatabase,
    collection: &str,
    filter: Filter,
) -> Vec<Document> {
    let reply = database
        .execute(
            Find::new(collection, filter)
                .expect("test find must be valid")
                .into(),
        )
        .await
        .expect("database find must succeed");
    let Reply::Found(documents) = reply else {
        panic!("find command returned the wrong reply");
    };
    documents
}

#[compio::test]
async fn session_never_exposes_uncommitted_writes() {
    let (dir, database) = open_documents("session_no_dirty_reads").await;
    create_collection(&database, "items").await;

    let mut writer = database.session(SessionOptions::default());
    let mut reader = database.session(SessionOptions::default());
    writer.begin(TxnOptions::durable()).await.unwrap();
    writer
        .execute(
            InsertOne::new("items", record("pending", "new", 1))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();

    reader.begin(TxnOptions::durable()).await.unwrap();
    assert_eq!(session_get(&mut reader, "items", "pending").await, None);
    assert_eq!(writer.commit().await.unwrap(), Commit::Durable);
    assert_eq!(
        session_get(&mut reader, "items", "pending").await,
        None,
        "a transaction must not advance its snapshot when another session commits"
    );
    reader.rollback().unwrap();

    let mut observer = database.session(SessionOptions::default());
    observer.begin(TxnOptions::durable()).await.unwrap();
    assert!(
        session_get(&mut observer, "items", "pending")
            .await
            .is_some()
    );
    observer.rollback().unwrap();

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_point_and_range_reads_are_repeatable() {
    let (dir, database) = open_documents("session_repeatable_reads").await;
    create_collection(&database, "items").await;
    insert(&database, "items", record("a", "open", 1)).await;
    insert(&database, "items", record("b", "open", 2)).await;

    let mut reader = database.session(SessionOptions::default());
    let mut writer = database.session(SessionOptions::default());
    reader.begin(TxnOptions::durable()).await.unwrap();
    let first_point = session_get(&mut reader, "items", "a").await.unwrap();
    let first_range = session_find(&mut reader, "items", Filter::all()).await;

    writer.begin(TxnOptions::durable()).await.unwrap();
    writer
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("a".into())).unwrap(),
                Update::new().set("count", Value::Int(10)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    writer
        .execute(
            InsertOne::new("items", record("c", "open", 3))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(writer.commit().await.unwrap(), Commit::Durable);

    assert_eq!(
        session_get(&mut reader, "items", "a").await.as_ref(),
        Some(&first_point)
    );
    assert_eq!(
        session_find(&mut reader, "items", Filter::all()).await,
        first_range
    );
    reader.rollback().unwrap();

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_reads_its_insert_update_delete_and_index_writes() {
    let (dir, database) = open_documents("session_read_your_writes").await;
    create_collection(&database, "items").await;
    database
        .execute(
            CreateIndex::new(
                "items",
                IndexDefinition::new("by_state", [IndexField::ascending("state").unwrap()])
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    insert(&database, "items", record("updated", "old", 1)).await;
    insert(&database, "items", record("deleted", "ready", 2)).await;

    let mut session = database.session(SessionOptions::default());
    session.begin(TxnOptions::durable()).await.unwrap();
    session
        .execute(
            InsertOne::new("items", record("inserted", "new", 3))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    session
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("inserted".into())).unwrap(),
                Update::new()
                    .set("state", Value::String("ready".into()))
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    session
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("updated".into())).unwrap(),
                Update::new()
                    .set("state", Value::String("ready".into()))
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    session
        .execute(
            DeleteOne::new(
                "items",
                Filter::eq("_id", Value::String("deleted".into())).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();

    let inserted = session_get(&mut session, "items", "inserted")
        .await
        .unwrap();
    assert_eq!(inserted.get("state"), Some(&Value::String("ready".into())));
    assert_eq!(session_get(&mut session, "items", "deleted").await, None);
    let indexed = session_find(
        &mut session,
        "items",
        Filter::eq("state", Value::String("ready".into())).unwrap(),
    )
    .await;
    let mut ids: Vec<_> = indexed.iter().map(document_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, ["inserted", "updated"]);
    assert_eq!(session.commit().await.unwrap(), Commit::Durable);

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_rollback_discards_every_staged_mutation() {
    let (dir, database) = open_documents("session_rollback").await;
    create_collection(&database, "items").await;
    insert(&database, "items", record("kept", "old", 1)).await;
    insert(&database, "items", record("removed", "old", 2)).await;

    let mut session = database.session(SessionOptions::default());
    session.begin(TxnOptions::durable()).await.unwrap();
    session
        .execute(
            InsertOne::new("items", record("inserted", "new", 3))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    session
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("kept".into())).unwrap(),
                Update::new().set("count", Value::Int(99)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    session
        .execute(
            DeleteOne::new(
                "items",
                Filter::eq("_id", Value::String("removed".into())).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    session.rollback().unwrap();

    assert_eq!(database_get(&database, "items", "inserted").await, None);
    assert_eq!(
        database_get(&database, "items", "kept")
            .await
            .unwrap()
            .get("count"),
        Some(&Value::Int(1))
    );
    assert!(database_get(&database, "items", "removed").await.is_some());

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_commit_recovers_documents_and_secondary_index_atomically() {
    let (dir, database) = open_documents("session_atomic_index_recovery").await;
    create_collection(&database, "items").await;
    database
        .execute(
            CreateIndex::new(
                "items",
                IndexDefinition::new("by_state", [IndexField::ascending("state").unwrap()])
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    insert(&database, "items", record("a", "old", 1)).await;
    insert(&database, "items", record("b", "old", 2)).await;

    let mut session = database.session(SessionOptions::default());
    session.begin(TxnOptions::durable()).await.unwrap();
    for id in ["a", "b"] {
        session
            .execute(
                UpdateOne::new(
                    "items",
                    Filter::eq("_id", Value::String(id.into())).unwrap(),
                    Update::new()
                        .set("state", Value::String("new".into()))
                        .unwrap(),
                )
                .unwrap()
                .into(),
            )
            .await
            .unwrap();
    }
    assert_eq!(session.commit().await.unwrap(), Commit::Durable);
    database.close().await.unwrap();

    let storage = Db::open(&dir, Options::default()).await.unwrap();
    let reopened = DocumentDatabase::open(storage).await.unwrap();
    assert!(
        database_find(
            &reopened,
            "items",
            Filter::eq("state", Value::String("old".into())).unwrap(),
        )
        .await
        .is_empty()
    );
    let recovered = database_find(
        &reopened,
        "items",
        Filter::eq("state", Value::String("new".into())).unwrap(),
    )
    .await;
    assert_eq!(recovered.len(), 2);
    let Reply::Indexes(indexes) = reopened
        .execute(ListIndexes::new("items").unwrap().into())
        .await
        .unwrap()
    else {
        panic!("list indexes returned the wrong reply");
    };
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0].state(), IndexState::Ready);

    reopened.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_same_document_first_committer_wins_without_partial_state() {
    let (dir, database) = open_documents("session_first_committer_wins").await;
    create_collection(&database, "items").await;
    insert(&database, "items", record("shared", "base", 0)).await;
    insert(&database, "items", record("side", "base", 0)).await;

    let mut first = database.session(SessionOptions::default());
    let mut second = database.session(SessionOptions::default());
    first.begin(TxnOptions::durable()).await.unwrap();
    second.begin(TxnOptions::durable()).await.unwrap();
    first
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("shared".into())).unwrap(),
                Update::new().set("count", Value::Int(1)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    second
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("side".into())).unwrap(),
                Update::new().set("count", Value::Int(2)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    second
        .execute(
            UpdateOne::new(
                "items",
                Filter::eq("_id", Value::String("shared".into())).unwrap(),
                Update::new().set("count", Value::Int(2)).unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();

    assert_eq!(first.commit().await.unwrap(), Commit::Durable);
    let conflict = second.commit().await.unwrap_err();
    assert!(conflict.is_retryable());
    assert!(!second.is_active());
    assert_eq!(
        database_get(&database, "items", "shared")
            .await
            .unwrap()
            .get("count"),
        Some(&Value::Int(1))
    );
    assert_eq!(
        database_get(&database, "items", "side")
            .await
            .unwrap()
            .get("count"),
        Some(&Value::Int(0)),
        "a conflicting commit must publish none of its staged writes"
    );

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_snapshot_isolation_permits_disjoint_key_write_skew() {
    let (dir, database) = open_documents("session_write_skew").await;
    create_collection(&database, "doctors").await;
    insert(&database, "doctors", record("a", "on_call", 1)).await;
    insert(&database, "doctors", record("b", "on_call", 1)).await;

    let mut first = database.session(SessionOptions::default());
    let mut second = database.session(SessionOptions::default());
    first.begin(TxnOptions::durable()).await.unwrap();
    second.begin(TxnOptions::durable()).await.unwrap();
    assert_eq!(
        session_find(
            &mut first,
            "doctors",
            Filter::eq("state", Value::String("on_call".into())).unwrap(),
        )
        .await
        .len(),
        2
    );
    assert_eq!(
        session_find(
            &mut second,
            "doctors",
            Filter::eq("state", Value::String("on_call".into())).unwrap(),
        )
        .await
        .len(),
        2
    );
    first
        .execute(
            UpdateOne::new(
                "doctors",
                Filter::eq("_id", Value::String("a".into())).unwrap(),
                Update::new()
                    .set("state", Value::String("off_call".into()))
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    second
        .execute(
            UpdateOne::new(
                "doctors",
                Filter::eq("_id", Value::String("b".into())).unwrap(),
                Update::new()
                    .set("state", Value::String("off_call".into()))
                    .unwrap(),
            )
            .unwrap()
            .into(),
        )
        .await
        .unwrap();

    assert_eq!(first.commit().await.unwrap(), Commit::Durable);
    assert_eq!(second.commit().await.unwrap(), Commit::Durable);
    assert_eq!(
        database_find(
            &database,
            "doctors",
            Filter::eq("state", Value::String("on_call".into())).unwrap(),
        )
        .await
        .len(),
        0,
        "snapshot isolation permits write skew when concurrent transactions write disjoint keys"
    );

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_commit_reports_requested_durability() {
    let (dir, database) = open_documents("session_commit_outcomes").await;
    create_collection(&database, "items").await;

    let mut durable = database.session(SessionOptions::default());
    durable.begin(TxnOptions::durable()).await.unwrap();
    durable
        .execute(
            InsertOne::new("items", record("durable", "stored", 1))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(durable.commit().await.unwrap(), Commit::Durable);

    let mut unsynced = database.session(SessionOptions::default());
    unsynced.begin(TxnOptions::unsynced()).await.unwrap();
    unsynced
        .execute(
            InsertOne::new("items", record("unsynced", "stored", 2))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(unsynced.commit().await.unwrap(), Commit::Unsynced);
    assert!(database_get(&database, "items", "durable").await.is_some());
    assert!(database_get(&database, "items", "unsynced").await.is_some());

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_cursor_keeps_its_snapshot_and_closes_on_exhaustion() {
    let (dir, database) = open_documents("session_cursor_snapshot").await;
    create_collection(&database, "items").await;
    for (id, count) in [("a", 1), ("b", 2), ("c", 3)] {
        insert(&database, "items", record(id, "stored", count)).await;
    }

    let mut reader = database.session(SessionOptions::default());
    reader.begin(TxnOptions::durable()).await.unwrap();
    let first = reader
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
        .await
        .unwrap();
    let cursor = first.cursor_id().unwrap();
    assert_ne!(cursor.get(), 0);

    let mut writer = database.session(SessionOptions::default());
    writer.begin(TxnOptions::durable()).await.unwrap();
    writer
        .execute(
            InsertOne::new("items", record("z", "stored", 4))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(writer.commit().await.unwrap(), Commit::Durable);

    let mut ids: Vec<_> = first
        .documents()
        .iter()
        .map(|document| document_id(document).to_owned())
        .collect();
    let second = reader.get_more(cursor, 1).unwrap();
    assert_eq!(second.cursor_id(), Some(cursor));
    ids.extend(
        second
            .documents()
            .iter()
            .map(|document| document_id(document).to_owned()),
    );
    let final_batch = reader.get_more(cursor, 1).unwrap();
    assert_eq!(final_batch.cursor_id(), None);
    ids.extend(
        final_batch
            .documents()
            .iter()
            .map(|document| document_id(document).to_owned()),
    );
    assert_eq!(ids, ["a", "b", "c"]);
    assert!(matches!(
        reader.get_more(cursor, 1),
        Err(DocumentError::CursorNotFound { id }) if id == cursor
    ));

    let open = reader
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
        .await
        .unwrap();
    let closed = open.cursor_id().unwrap();
    assert!(closed.get() > cursor.get());
    reader.close_cursor(closed).unwrap();
    assert!(matches!(
        reader.get_more(closed, 1),
        Err(DocumentError::CursorNotFound { id }) if id == closed
    ));
    reader.rollback().unwrap();
    reader.begin(TxnOptions::durable()).await.unwrap();
    let open = reader
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
        .await
        .unwrap();
    let committed = open.cursor_id().unwrap();
    assert!(
        committed.get() > closed.get(),
        "a reusable session must never reuse a cursor identifier"
    );
    assert_eq!(reader.commit().await.unwrap(), Commit::Durable);
    assert!(matches!(
        reader.get_more(committed, 1),
        Err(DocumentError::NoActiveTransaction)
    ));
    reader.begin(TxnOptions::durable()).await.unwrap();
    assert!(matches!(
        reader.get_more(committed, 1),
        Err(DocumentError::CursorNotFound { id }) if id == committed
    ));
    reader.rollback().unwrap();

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_cursor_enforces_count_byte_batch_and_command_limits() {
    let (dir, database) = open_documents("session_cursor_limits").await;
    create_collection(&database, "items").await;
    for (id, count) in [("a", 1), ("b", 2), ("c", 3)] {
        insert(&database, "items", record(id, "stored", count)).await;
    }

    let options = SessionOptions::new().with_max_open_cursors(1).unwrap();
    let mut open_limited = database.session(options);
    open_limited.begin(TxnOptions::durable()).await.unwrap();
    let first = open_limited
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
        .await
        .unwrap();
    assert!(first.cursor_id().is_some());
    assert!(matches!(
        open_limited
            .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
            .await,
        Err(DocumentError::ResourceLimit {
            resource: "open cursors",
            actual: 2,
            limit: 1,
        })
    ));
    open_limited.rollback().unwrap();

    let options = SessionOptions::new()
        .with_max_cursor_result_documents(2)
        .unwrap();
    let mut result_count_limited = database.session(options);
    result_count_limited
        .begin(TxnOptions::durable())
        .await
        .unwrap();
    let find = Find::new("items", Filter::all())
        .unwrap()
        .with_options(FindOptions::new().with_limit(3).unwrap());
    assert!(matches!(
        result_count_limited.open_cursor(find, 1).await,
        Err(DocumentError::ResourceLimit {
            resource: "cursor result documents",
            actual: 3,
            limit: 2,
        })
    ));
    let capped = result_count_limited
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
        .await
        .unwrap();
    let capped_cursor = capped.cursor_id().unwrap();
    let capped_final = result_count_limited.get_more(capped_cursor, 2).unwrap();
    assert_eq!(capped.documents().len() + capped_final.documents().len(), 2);
    assert_eq!(capped_final.cursor_id(), None);
    result_count_limited.rollback().unwrap();

    let options = SessionOptions::new()
        .with_max_cursor_result_bytes(1)
        .unwrap();
    let mut result_bytes_limited = database.session(options);
    result_bytes_limited
        .begin(TxnOptions::durable())
        .await
        .unwrap();
    assert!(matches!(
        result_bytes_limited
            .open_cursor(Find::new("items", Filter::all()).unwrap(), 1)
            .await,
        Err(DocumentError::ResourceLimit {
            resource: "cursor result bytes",
            limit: 1,
            ..
        })
    ));
    result_bytes_limited.rollback().unwrap();

    let options = SessionOptions::new().with_max_batch_documents(1).unwrap();
    let mut batch_count_limited = database.session(options);
    batch_count_limited
        .begin(TxnOptions::durable())
        .await
        .unwrap();
    assert!(matches!(
        batch_count_limited
            .open_cursor(Find::new("items", Filter::all()).unwrap(), 0)
            .await,
        Err(DocumentError::InvalidCommand { .. })
    ));
    assert!(matches!(
        batch_count_limited
            .open_cursor(Find::new("items", Filter::all()).unwrap(), 2)
            .await,
        Err(DocumentError::InvalidCommand { .. })
    ));
    batch_count_limited.rollback().unwrap();

    let options = SessionOptions::new().with_max_batch_bytes(1).unwrap();
    let mut batch_bytes_limited = database.session(options);
    batch_bytes_limited
        .begin(TxnOptions::durable())
        .await
        .unwrap();
    let first = batch_bytes_limited
        .open_cursor(Find::new("items", Filter::all()).unwrap(), 3)
        .await
        .unwrap();
    assert_eq!(
        first.documents().len(),
        1,
        "one valid document must make progress even when it exceeds the batch-byte target"
    );
    let cursor = first.cursor_id().unwrap();
    let second = batch_bytes_limited.get_more(cursor, 3).unwrap();
    assert_eq!(second.documents().len(), 1);
    batch_bytes_limited.rollback().unwrap();

    let options = SessionOptions::new()
        .with_max_transaction_commands(1)
        .unwrap();
    let mut command_limited = database.session(options);
    command_limited.begin(TxnOptions::durable()).await.unwrap();
    assert!(
        session_get(&mut command_limited, "items", "a")
            .await
            .is_some()
    );
    assert!(matches!(
        command_limited
            .execute(Get::new("items", Value::String("b".into())).unwrap().into(),)
            .await,
        Err(DocumentError::ResourceLimit {
            resource: "transaction commands",
            actual: 2,
            limit: 1,
        })
    ));
    command_limited.rollback().unwrap();

    database.close().await.unwrap();
    cleanup(&dir);
}

#[test]
fn session_options_reject_zero_for_every_hard_limit() {
    assert!(SessionOptions::new().with_max_open_cursors(0).is_err());
    assert!(
        SessionOptions::new()
            .with_max_transaction_commands(0)
            .is_err()
    );
    assert!(
        SessionOptions::new()
            .with_max_cursor_result_documents(0)
            .is_err()
    );
    assert!(
        SessionOptions::new()
            .with_max_cursor_result_bytes(0)
            .is_err()
    );
    assert!(SessionOptions::new().with_max_batch_documents(0).is_err());
    assert!(SessionOptions::new().with_max_batch_bytes(0).is_err());
}

#[compio::test]
async fn session_is_reusable_and_reports_typed_lifecycle_errors() {
    let (dir, database) = open_documents("session_reuse").await;
    create_collection(&database, "items").await;

    let mut session = database.session(SessionOptions::default());
    assert!(!session.is_active());
    assert!(matches!(
        session
            .execute(
                Get::new("items", Value::String("missing".into()))
                    .unwrap()
                    .into(),
            )
            .await,
        Err(DocumentError::NoActiveTransaction)
    ));
    assert!(matches!(
        session.commit().await,
        Err(DocumentError::NoActiveTransaction)
    ));
    assert!(matches!(
        session.rollback(),
        Err(DocumentError::NoActiveTransaction)
    ));

    session.begin(TxnOptions::durable()).await.unwrap();
    assert!(session.is_active());
    assert!(matches!(
        session.begin(TxnOptions::durable()).await,
        Err(DocumentError::AlreadyActive)
    ));
    session
        .execute(
            InsertOne::new("items", record("first", "stored", 1))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(session.commit().await.unwrap(), Commit::Durable);
    assert!(!session.is_active());

    session.begin(TxnOptions::unsynced()).await.unwrap();
    assert!(session_get(&mut session, "items", "first").await.is_some());
    session
        .execute(
            InsertOne::new("items", record("second", "stored", 2))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    assert_eq!(session.commit().await.unwrap(), Commit::Unsynced);
    assert!(!session.is_active());
    assert!(database_get(&database, "items", "second").await.is_some());

    database.close().await.unwrap();
    cleanup(&dir);
}

#[compio::test]
async fn session_rejects_offline_index_commands_and_charges_each_attempt() {
    let (dir, database) = open_documents("session_offline_index_rejection").await;
    create_collection(&database, "items").await;
    let options = SessionOptions::new()
        .with_max_transaction_commands(2)
        .unwrap();
    let mut session = database.session(options);
    session.begin(TxnOptions::durable()).await.unwrap();

    let create = CreateIndex::new(
        "items",
        IndexDefinition::new("by_state", [IndexField::ascending("state").unwrap()]).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        session.execute(create.into()).await,
        Err(DocumentError::UnsupportedOperation { .. })
    ));
    assert!(session.is_active());
    assert!(matches!(
        session
            .execute(DropIndex::new("items", "by_state").unwrap().into())
            .await,
        Err(DocumentError::UnsupportedOperation { .. })
    ));
    assert!(session.is_active());
    assert!(matches!(
        session
            .execute(
                Get::new("items", Value::String("missing".into()))
                    .unwrap()
                    .into(),
            )
            .await,
        Err(DocumentError::ResourceLimit {
            resource: "transaction commands",
            actual: 3,
            limit: 2,
        })
    ));
    assert!(session.is_active());
    session.rollback().unwrap();

    database.close().await.unwrap();
    cleanup(&dir);
}
