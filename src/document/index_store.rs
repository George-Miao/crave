//! Transactional secondary-index maintenance and scans.

use std::collections::BTreeSet;

use super::{
    Catalog, CollectionMetadata, Document, Error, IndexMetadata, IndexState, LogicalKey,
    LogicalKeyRange, Result, Value,
    index_codec::{decode_document_id, encode_document_id, tuples},
};
use crate::{ExpectedVersion, Record, Transaction};

/// Secondary indexes ready for mutations in one transaction snapshot.
#[derive(Clone, Debug)]
pub(crate) struct IndexStore {
    indexes: Vec<IndexMetadata>,
}

impl IndexStore {
    /// Loads every ready index visible for `collection` in `transaction`.
    pub(crate) async fn ready(
        transaction: &Transaction,
        catalog: &Catalog,
        collection: &CollectionMetadata,
    ) -> Result<Self> {
        let indexes = catalog
            .list_indexes(transaction, collection)
            .await?
            .into_iter()
            .filter(|metadata| metadata.state() == IndexState::Ready)
            .collect();
        Ok(Self { indexes })
    }

    /// Creates a store for one index during an offline build.
    pub(crate) fn one(metadata: IndexMetadata) -> Self {
        Self {
            indexes: vec![metadata],
        }
    }

    /// Prepares every entry contributed by `document` without staging writes.
    ///
    /// All tuple generation and unique-owner checks finish before the returned
    /// delta can change the transaction write set.
    pub(crate) async fn prepare_insert(
        &self,
        transaction: &Transaction,
        document: &Document,
    ) -> Result<IndexDelta> {
        let id = document.get("_id").ok_or(Error::MissingId)?;
        let document_id = encode_document_id(id)?;
        let mut writes = Vec::new();
        for metadata in &self.indexes {
            let generated = tuples(metadata.definition(), document)?;
            self.prepare_additions(transaction, metadata, &document_id, generated, &mut writes)
                .await?;
        }
        Ok(IndexDelta { writes })
    }

    /// Prepares only changed old/new tuples without staging writes.
    ///
    /// Tuples present in both documents generate no writes.
    pub(crate) async fn prepare_replace(
        &self,
        transaction: &Transaction,
        old: &Document,
        new: &Document,
    ) -> Result<IndexDelta> {
        let old_id = old.get("_id").ok_or(Error::MissingId)?;
        let new_id = new.get("_id").ok_or(Error::MissingId)?;
        if old_id != new_id {
            return Err(Error::ImmutableId);
        }
        let document_id = encode_document_id(old_id)?;
        let mut writes = Vec::new();
        for metadata in &self.indexes {
            let old_tuples: BTreeSet<_> = tuples(metadata.definition(), old)?.into_iter().collect();
            let new_tuples: BTreeSet<_> = tuples(metadata.definition(), new)?.into_iter().collect();
            self.prepare_removals(
                transaction,
                metadata,
                &document_id,
                old_tuples.difference(&new_tuples).cloned(),
                &mut writes,
            )
            .await?;
            self.prepare_additions(
                transaction,
                metadata,
                &document_id,
                new_tuples.difference(&old_tuples).cloned(),
                &mut writes,
            )
            .await?;
        }
        Ok(IndexDelta { writes })
    }

    /// Prepares removal of every entry contributed by `document`.
    pub(crate) async fn prepare_delete(
        &self,
        transaction: &Transaction,
        document: &Document,
    ) -> Result<IndexDelta> {
        let id = document.get("_id").ok_or(Error::MissingId)?;
        let document_id = encode_document_id(id)?;
        let mut writes = Vec::new();
        for metadata in &self.indexes {
            let generated = tuples(metadata.definition(), document)?;
            self.prepare_removals(transaction, metadata, &document_id, generated, &mut writes)
                .await?;
        }
        Ok(IndexDelta { writes })
    }

    /// Generates, validates, and stages build entries for one document.
    pub(crate) async fn stage_insert(
        &self,
        transaction: &mut Transaction,
        document: &Document,
    ) -> Result<()> {
        let delta = self.prepare_insert(transaction, document).await?;
        delta.stage(transaction);
        Ok(())
    }

    /// Scans candidate identifiers in the raw tuple range `[start, end)`.
    ///
    /// Empty bounds mean the start or end of the complete index keyspace.
    /// Duplicate identifiers produced by multikey entries are removed while
    /// preserving the first index-order occurrence.
    pub(crate) async fn scan_candidates(
        transaction: &Transaction,
        metadata: &IndexMetadata,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<Value>> {
        let range = index_range(metadata);
        let physical_start = if start.is_empty() {
            range.start().to_vec()
        } else {
            scan_bound(metadata, start)?
        };
        let physical_end = if end.is_empty() {
            range.end().to_vec()
        } else {
            scan_bound(metadata, end)?
        };
        if physical_start >= physical_end {
            return Ok(Vec::new());
        }
        let entries = transaction.range(&physical_start, &physical_end).await?;
        let mut seen = BTreeSet::new();
        let mut candidates = Vec::new();
        for entry in entries {
            let id = match LogicalKey::decode(entry.key())? {
                LogicalKey::UniqueIndexOwner { index, .. } if index == metadata.id() => {
                    decode_document_id(entry.record().value())?
                }
                LogicalKey::NonUniqueIndexEntry {
                    index, document_id, ..
                } if index == metadata.id() => decode_document_id(&document_id)?,
                _ => {
                    return Err(Error::CorruptIndex {
                        index: metadata.name().as_str().into(),
                        reason: "index range contained an entry from another keyspace".into(),
                    });
                }
            };
            if seen.insert(id.clone()) {
                candidates.push(id);
            }
        }
        Ok(candidates)
    }

    /// Stages one bounded keyspace-removal batch after an exclusive cursor.
    ///
    /// Call this for `unique = false` and then `unique = true` so recovery also
    /// removes entries left in the wrong physical keyspace. A returned cursor
    /// is passed to the next call for the same keyspace.
    pub(crate) async fn clear_index_range_batch(
        transaction: &mut Transaction,
        metadata: &IndexMetadata,
        unique: bool,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        let range = index_range_kind(metadata, unique);
        let entries = transaction
            .range_limited(range.start(), range.end(), after, limit)
            .await?;
        let cursor = (limit != 0 && entries.len() == limit)
            .then(|| entries.last().map(|entry| entry.key().to_vec()))
            .flatten();
        for entry in entries {
            let (key, record) = entry.into_parts();
            transaction.delete_preserving_expected(key, record_expected(&record));
        }
        Ok(cursor)
    }

    async fn prepare_additions(
        &self,
        transaction: &Transaction,
        metadata: &IndexMetadata,
        document_id: &[u8],
        generated: impl IntoIterator<Item = Vec<u8>>,
        writes: &mut Vec<IndexWrite>,
    ) -> Result<()> {
        for tuple in generated {
            if metadata.definition().unique() {
                let key = unique_key(metadata, &tuple)?;
                match transaction.get(&key).await? {
                    Some(owner) if owner.value() == document_id => {}
                    Some(_) => {
                        return Err(Error::DuplicateIndexKey {
                            index: metadata.name().as_str().into(),
                        });
                    }
                    None => writes.push(IndexWrite::Put {
                        key,
                        value: document_id.to_vec(),
                        expected: ExpectedVersion::Missing,
                    }),
                }
            } else {
                let key = non_unique_key(metadata, &tuple, document_id)?;
                if transaction.get(&key).await?.is_none() {
                    writes.push(IndexWrite::Put {
                        key,
                        value: Vec::new(),
                        expected: ExpectedVersion::Missing,
                    });
                }
            }
        }
        Ok(())
    }

    async fn prepare_removals(
        &self,
        transaction: &Transaction,
        metadata: &IndexMetadata,
        document_id: &[u8],
        generated: impl IntoIterator<Item = Vec<u8>>,
        writes: &mut Vec<IndexWrite>,
    ) -> Result<()> {
        for tuple in generated {
            let key = if metadata.definition().unique() {
                unique_key(metadata, &tuple)?
            } else {
                non_unique_key(metadata, &tuple, document_id)?
            };
            let Some(record) = transaction.get(&key).await? else {
                return Err(corrupt(metadata, "document index entry is missing"));
            };
            if metadata.definition().unique() && record.value() != document_id {
                return Err(corrupt(
                    metadata,
                    "unique owner does not match the indexed document",
                ));
            }
            writes.push(IndexWrite::Delete {
                key,
                expected: record_expected(&record),
            });
        }
        Ok(())
    }
}

/// A fully validated set of index writes that cannot fail while being staged.
pub(crate) struct IndexDelta {
    writes: Vec<IndexWrite>,
}

impl IndexDelta {
    pub(crate) fn stage(self, transaction: &mut Transaction) {
        for write in self.writes {
            match write {
                IndexWrite::Put {
                    key,
                    value,
                    expected,
                } => transaction.put_preserving_expected(key, value, expected),
                IndexWrite::Delete { key, expected } => {
                    transaction.delete_preserving_expected(key, expected);
                }
            }
        }
    }
}

enum IndexWrite {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        expected: ExpectedVersion,
    },
    Delete {
        key: Vec<u8>,
        expected: ExpectedVersion,
    },
}

fn unique_key(metadata: &IndexMetadata, tuple: &[u8]) -> Result<Vec<u8>> {
    Ok(LogicalKey::UniqueIndexOwner {
        index: metadata.id(),
        index_key: tuple.to_vec(),
    }
    .encode()?
    .into_bytes())
}

fn non_unique_key(metadata: &IndexMetadata, tuple: &[u8], document_id: &[u8]) -> Result<Vec<u8>> {
    Ok(LogicalKey::NonUniqueIndexEntry {
        index: metadata.id(),
        index_key: tuple.to_vec(),
        document_id: document_id.to_vec(),
    }
    .encode()?
    .into_bytes())
}

fn scan_bound(metadata: &IndexMetadata, tuple: &[u8]) -> Result<Vec<u8>> {
    if metadata.definition().unique() {
        unique_key(metadata, tuple)
    } else {
        non_unique_key(metadata, tuple, &[])
    }
}

fn index_range(metadata: &IndexMetadata) -> LogicalKeyRange {
    if metadata.definition().unique() {
        LogicalKeyRange::unique_index(metadata.id())
    } else {
        LogicalKeyRange::non_unique_index(metadata.id())
    }
}

fn index_range_kind(metadata: &IndexMetadata, unique: bool) -> LogicalKeyRange {
    if unique {
        LogicalKeyRange::unique_index(metadata.id())
    } else {
        LogicalKeyRange::non_unique_index(metadata.id())
    }
}

fn record_expected(record: &Record) -> ExpectedVersion {
    record
        .version()
        .map_or(ExpectedVersion::Missing, ExpectedVersion::Exact)
}

fn corrupt(metadata: &IndexMetadata, reason: impl Into<String>) -> Error {
    Error::CorruptIndex {
        index: metadata.name().as_str().into(),
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;
    use crate::{
        Db, Options, TxnOptions,
        document::{CollectionName, DatabaseName, IndexDefinition, IndexField},
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_index_store_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn document(id: i64, value: &str) -> Document {
        Document::from_fields([
            ("_id".into(), Value::Int(id)),
            ("value".into(), Value::String(value.into())),
        ])
        .unwrap()
    }

    async fn ready_index(db: &Db, unique: bool) -> (Catalog, CollectionMetadata, IndexMetadata) {
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("items").unwrap(),
                None,
            )
            .await
            .unwrap();
        let definition =
            IndexDefinition::new("by_value", [IndexField::ascending("value").unwrap()])
                .unwrap()
                .with_unique(unique);
        let index = catalog
            .create_index(&mut transaction, &collection, definition)
            .await
            .unwrap();
        let index = catalog
            .set_index_state(&mut transaction, &index, IndexState::Ready)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        (catalog, collection, index)
    }

    #[compio::test]
    async fn unique_duplicate_is_rejected_without_staging_a_document() {
        let dir = test_dir("duplicate");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let (catalog, collection, index) = ready_index(&db, true).await;
        let store = super::super::DocumentStore::new(collection.clone());

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let indexes = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        store
            .insert_indexed(&mut transaction, &indexes, document(1, "same"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let indexes = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        let error = store
            .insert_indexed(&mut transaction, &indexes, document(2, "same"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::DuplicateIndexKey { .. }));
        assert!(
            store
                .get(&transaction, &Value::Int(2))
                .await
                .unwrap()
                .is_none()
        );
        let tuple = tuples(index.definition(), &document(1, "same"))
            .unwrap()
            .pop()
            .unwrap();

        let owner_key = unique_key(&index, &tuple).unwrap();
        let owner_version = transaction
            .get(&owner_key)
            .await
            .unwrap()
            .unwrap()
            .version();
        let current = store
            .get(&transaction, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();
        store
            .replace_observed_indexed(&mut transaction, &indexes, &current, document(1, "same"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let transaction = db.begin(TxnOptions::durable()).unwrap();
        assert_eq!(
            transaction
                .get(&owner_key)
                .await
                .unwrap()
                .unwrap()
                .version(),
            owner_version,
        );

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn replacement_changes_only_affected_ownership_and_delete_removes_it() {
        let dir = test_dir("replace_delete");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        let (catalog, collection, index) = ready_index(&db, true).await;
        let store = super::super::DocumentStore::new(collection.clone());

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let indexes = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        store
            .insert_indexed(&mut transaction, &indexes, document(1, "old"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let old_tuple = tuples(index.definition(), &document(1, "old"))
            .unwrap()
            .pop()
            .unwrap();
        let new_tuple = tuples(index.definition(), &document(1, "new"))
            .unwrap()
            .pop()
            .unwrap();
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let indexes = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        let current = store
            .get(&transaction, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();
        store
            .replace_observed_indexed(&mut transaction, &indexes, &current, document(1, "new"))
            .await
            .unwrap();
        let old_key = unique_key(&index, &old_tuple).unwrap();
        let new_key = unique_key(&index, &new_tuple).unwrap();
        assert!(transaction.get(&old_key).await.unwrap().is_none());
        let owner = transaction.get(&new_key).await.unwrap().unwrap();
        assert_eq!(
            owner.value(),
            encode_document_id(&Value::Int(1)).unwrap().as_slice(),
        );
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let indexes = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        let current = store
            .get(&transaction, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();
        store
            .delete_observed_indexed(&mut transaction, &indexes, &current)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::durable()).unwrap();
        let catalog = Catalog::open_database(&transaction, &DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .open_collection(&transaction, &CollectionName::new("items").unwrap())
            .await
            .unwrap();
        assert!(transaction.get(&new_key).await.unwrap().is_none());
        assert!(
            super::super::DocumentStore::new(collection)
                .get(&transaction, &Value::Int(1))
                .await
                .unwrap()
                .is_none()
        );

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
