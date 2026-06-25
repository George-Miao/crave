//! Integration tests for CompDB.
//!
//! These tests exercise the full database lifecycle: open, write, read, flush,
//! close, reopen, and verify durability across restarts.

use std::path::PathBuf;

use compdb_algo::types::Options;
use compdb_kv::{Db, WriteBatch};

/// Create a unique temp directory for a test.
fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("compdb_integ_{}_{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn cleanup(dir: &PathBuf) {
    let _ = std::fs::remove_dir_all(dir);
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
