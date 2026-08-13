//! Low-level transactional storage for canonical primary documents.

use super::{
    CollectionMetadata, Document, Error, IndexStore, LogicalKey, LogicalKeyRange, Result,
    Validator, Value,
    catalog::{collection_record_key, decode_live_collection},
};
use crate::{ExpectedVersion, RecordEntry, RecordVersion, Transaction};

/// A canonical document and its optional persisted storage version.
///
/// A value read from storage has a version. A value returned immediately after
/// staging a write has no version until that transaction commits and it is read
/// again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDocument {
    document: Document,
    version: Option<RecordVersion>,
}

impl StoredDocument {
    /// Returns the canonical document.
    #[must_use]
    pub const fn document(&self) -> &Document {
        &self.document
    }

    /// Consumes this value and returns the canonical document.
    #[must_use]
    pub fn into_document(self) -> Document {
        self.document
    }

    /// Returns the persisted record version, or `None` for a staged write.
    #[must_use]
    pub const fn version(&self) -> Option<RecordVersion> {
        self.version
    }

    /// Returns the version required for a conditional mutation.
    ///
    /// A document returned immediately after staging an insert or replacement
    /// has no persisted version and cannot be used as an observed mutation
    /// target.
    pub fn persisted_version(&self) -> Result<RecordVersion> {
        self.version.ok_or(Error::UnversionedDocument)
    }
}

/// A typed low-level store for one persistent collection.
///
/// Each operation verifies that the collection identity is still active and
/// loads its validator from the transaction. A stale handle therefore cannot
/// write to a dropped collection or bypass a validator change.
#[derive(Clone, Debug)]
pub struct DocumentStore {
    collection: CollectionMetadata,
}

impl DocumentStore {
    /// Creates a store for opened collection metadata.
    #[must_use]
    pub const fn new(collection: CollectionMetadata) -> Self {
        Self { collection }
    }

    /// Returns the collection metadata used to create this handle.
    #[must_use]
    pub const fn collection(&self) -> &CollectionMetadata {
        &self.collection
    }

    /// Stages insertion of a canonical document under its `_id`.
    ///
    /// The insert uses [`ExpectedVersion::Missing`]. A primary key visible to
    /// the transaction returns [`Error::DuplicatePrimaryKey`] immediately; a
    /// concurrent insert is rejected as [`Error::Conflict`] when committing.
    pub async fn insert(
        &self,
        transaction: &mut Transaction,
        document: Document,
    ) -> Result<StoredDocument> {
        self.insert_inner(transaction, document, None).await
    }

    /// Stages a document and all ready-index entries as one write set.
    pub(crate) async fn insert_indexed(
        &self,
        transaction: &mut Transaction,
        indexes: &IndexStore,
        document: Document,
    ) -> Result<StoredDocument> {
        self.insert_inner(transaction, document, Some(indexes))
            .await
    }

    async fn insert_inner(
        &self,
        transaction: &mut Transaction,
        document: Document,
        indexes: Option<&IndexStore>,
    ) -> Result<StoredDocument> {
        let collection = self.live_collection(transaction).await?;
        let id = document.get("_id").ok_or(Error::MissingId)?;
        validate(collection.validator(), &document)?;
        let key = document_key(collection.id(), id)?;
        if transaction.get(&key).await?.is_some() {
            return Err(Error::DuplicatePrimaryKey {
                collection: collection.name().as_str().into(),
            });
        }
        let encoded = document.encode()?;
        let delta = match indexes {
            Some(indexes) => Some(indexes.prepare_insert(transaction, &document).await?),
            None => None,
        };
        transaction.put_preserving_expected(key, encoded, ExpectedVersion::Missing);
        if let Some(delta) = delta {
            delta.stage(transaction);
        }
        Ok(StoredDocument {
            document,
            version: None,
        })
    }

    /// Gets a document by its exact canonical `_id` value.
    pub async fn get(
        &self,
        transaction: &Transaction,
        id: &Value,
    ) -> Result<Option<StoredDocument>> {
        let collection = self.live_collection(transaction).await?;
        let key = document_key(collection.id(), id)?;
        let Some(record) = transaction.get(&key).await? else {
            return Ok(None);
        };
        let document = Document::decode(record.value())?;
        verify_stored_id(&document, id)?;
        Ok(Some(StoredDocument {
            document,
            version: record.version(),
        }))
    }

    /// Reads all documents visible in this transaction in canonical `_id` key
    /// order.
    pub(crate) async fn scan(&self, transaction: &Transaction) -> Result<Vec<StoredDocument>> {
        let collection = self.live_collection(transaction).await?;
        let range = LogicalKeyRange::collection(collection.id());
        let entries = transaction.range(range.start(), range.end()).await?;
        decode_entries(collection.id(), entries)
    }

    /// Reads at most `limit` documents after an exclusive physical-key cursor.
    ///
    /// The returned cursor is the last physical document key when another
    /// bounded read may be required. Callers can pass it back as `after`.
    pub(crate) async fn scan_batch(
        &self,
        transaction: &Transaction,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<StoredDocument>, Option<Vec<u8>>)> {
        let collection = self.live_collection(transaction).await?;
        let range = LogicalKeyRange::collection(collection.id());
        let entries = transaction
            .range_limited(range.start(), range.end(), after, limit)
            .await?;
        let cursor = (limit != 0 && entries.len() == limit)
            .then(|| entries.last().map(|entry| entry.key().to_vec()))
            .flatten();
        let documents = decode_entries(collection.id(), entries)?;
        Ok((documents, cursor))
    }

    /// Stages replacement of one document selected by `_id`.
    ///
    /// If `replacement` omits `_id`, the selected identifier is copied into it.
    /// A present different `_id` returns [`Error::ImmutableId`]. The supplied
    /// expected version is checked atomically when the transaction commits.
    pub async fn replace(
        &self,
        transaction: &mut Transaction,
        id: &Value,
        replacement: Document,
        expected: ExpectedVersion,
    ) -> Result<StoredDocument> {
        self.replace_inner(transaction, id, replacement, expected, None)
            .await
    }

    /// Stages a replacement and all ready-index deltas as one write set.
    pub(crate) async fn replace_indexed(
        &self,
        transaction: &mut Transaction,
        indexes: &IndexStore,
        id: &Value,
        replacement: Document,
        expected: ExpectedVersion,
    ) -> Result<StoredDocument> {
        self.replace_inner(transaction, id, replacement, expected, Some(indexes))
            .await
    }

    async fn replace_inner(
        &self,
        transaction: &mut Transaction,
        id: &Value,
        mut replacement: Document,
        expected: ExpectedVersion,
        indexes: Option<&IndexStore>,
    ) -> Result<StoredDocument> {
        let collection = self.live_collection(transaction).await?;
        let key = document_key(collection.id(), id)?;
        let Some(current) = transaction.get(&key).await? else {
            return Err(Error::NotFound {
                kind: "document",
                name: format!("_id in {}", collection.name()),
            });
        };
        let current_document = Document::decode(current.value())?;
        verify_stored_id(&current_document, id)?;
        match replacement.get("_id") {
            Some(replacement_id) if replacement_id != id => return Err(Error::ImmutableId),
            Some(_) => {}
            None => {
                replacement.insert("_id", id.clone())?;
            }
        }
        validate(collection.validator(), &replacement)?;
        let encoded = replacement.encode()?;
        let delta = match indexes {
            Some(indexes) => Some(
                indexes
                    .prepare_replace(transaction, &current_document, &replacement)
                    .await?,
            ),
            None => None,
        };
        transaction.put_preserving_expected(key, encoded, expected);
        if let Some(delta) = delta {
            delta.stage(transaction);
        }
        Ok(StoredDocument {
            document: replacement,
            version: None,
        })
    }

    /// Stages replacement using the first condition retained for a document
    /// read earlier in the same transaction.
    #[cfg(test)]
    pub(crate) async fn replace_observed(
        &self,
        transaction: &mut Transaction,
        current: &StoredDocument,
        replacement: Document,
    ) -> Result<StoredDocument> {
        let id = current
            .document()
            .get("_id")
            .ok_or(Error::MissingId)?
            .clone();
        let expected = observed_expected(current);
        self.replace(transaction, &id, replacement, expected).await
    }

    /// Stages an observed replacement and all ready-index deltas together.
    pub(crate) async fn replace_observed_indexed(
        &self,
        transaction: &mut Transaction,
        indexes: &IndexStore,
        current: &StoredDocument,
        replacement: Document,
    ) -> Result<StoredDocument> {
        let id = current
            .document()
            .get("_id")
            .ok_or(Error::MissingId)?
            .clone();
        let expected = observed_expected(current);
        self.replace_indexed(transaction, indexes, &id, replacement, expected)
            .await
    }

    /// Stages deletion of one document selected by `_id`.
    ///
    /// The supplied expected version is checked atomically when the transaction
    /// commits. The deleted document is returned to the caller.
    pub async fn delete(
        &self,
        transaction: &mut Transaction,
        id: &Value,
        expected: ExpectedVersion,
    ) -> Result<StoredDocument> {
        self.delete_inner(transaction, id, expected, None).await
    }

    /// Stages deletion of a document and all ready-index entries together.
    pub(crate) async fn delete_indexed(
        &self,
        transaction: &mut Transaction,
        indexes: &IndexStore,
        id: &Value,
        expected: ExpectedVersion,
    ) -> Result<StoredDocument> {
        self.delete_inner(transaction, id, expected, Some(indexes))
            .await
    }

    async fn delete_inner(
        &self,
        transaction: &mut Transaction,
        id: &Value,
        expected: ExpectedVersion,
        indexes: Option<&IndexStore>,
    ) -> Result<StoredDocument> {
        let collection = self.live_collection(transaction).await?;
        let key = document_key(collection.id(), id)?;
        let Some(record) = transaction.get(&key).await? else {
            return Err(Error::NotFound {
                kind: "document",
                name: format!("_id in {}", collection.name()),
            });
        };
        let document = Document::decode(record.value())?;
        verify_stored_id(&document, id)?;
        let delta = match indexes {
            Some(indexes) => Some(indexes.prepare_delete(transaction, &document).await?),
            None => None,
        };
        let version = record.version();
        transaction.delete_preserving_expected(key, expected);
        if let Some(delta) = delta {
            delta.stage(transaction);
        }
        Ok(StoredDocument { document, version })
    }

    /// Stages an observed deletion and all ready-index entries together.
    pub(crate) async fn delete_observed_indexed(
        &self,
        transaction: &mut Transaction,
        indexes: &IndexStore,
        current: &StoredDocument,
    ) -> Result<StoredDocument> {
        let id = current
            .document()
            .get("_id")
            .ok_or(Error::MissingId)?
            .clone();
        let expected = observed_expected(current);
        self.delete_indexed(transaction, indexes, &id, expected)
            .await
    }

    async fn live_collection(&self, transaction: &Transaction) -> Result<CollectionMetadata> {
        let key = collection_record_key(&self.collection)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "collection",
                name: self.collection.name().as_str().into(),
            })?;
        decode_live_collection(&self.collection, &record)
    }
}

fn observed_expected(document: &StoredDocument) -> ExpectedVersion {
    document
        .version()
        .map_or(ExpectedVersion::Missing, ExpectedVersion::Exact)
}

fn decode_entries(
    collection: super::CollectionId,
    entries: Vec<RecordEntry>,
) -> Result<Vec<StoredDocument>> {
    let mut documents = Vec::with_capacity(entries.len());
    for entry in entries {
        let key = LogicalKey::decode(entry.key())?;
        let LogicalKey::CollectionDocument {
            collection: key_collection,
            document_id,
        } = key
        else {
            return Err(Error::CorruptDocument {
                reason: "collection range contained a non-document key".into(),
            });
        };
        if key_collection != collection {
            return Err(Error::CorruptDocument {
                reason: "collection range contained another collection".into(),
            });
        }
        let id_document = Document::decode(&document_id)?;
        let expected_id = id_document
            .get("_id")
            .ok_or_else(|| Error::CorruptDocument {
                reason: "document key has no _id".into(),
            })?;
        let document = Document::decode(entry.record().value())?;
        verify_stored_id(&document, expected_id)?;
        documents.push(StoredDocument {
            document,
            version: entry.record().version(),
        });
    }
    Ok(documents)
}

fn validate(validator: Option<&Validator>, document: &Document) -> Result<()> {
    if let Some(validator) = validator {
        validator.validate(document)?;
    }
    Ok(())
}

fn document_key(collection: super::CollectionId, id: &Value) -> Result<Vec<u8>> {
    let id_document = Document::from_fields([("_id".into(), id.clone())])?;
    let document_id = id_document.encode()?;
    Ok(LogicalKey::CollectionDocument {
        collection,
        document_id,
    }
    .encode()?
    .into_bytes())
}

fn verify_stored_id(document: &Document, expected: &Value) -> Result<()> {
    let actual = document.get("_id").ok_or(Error::MissingId)?;
    if actual != expected {
        return Err(Error::ImmutableId);
    }
    Ok(())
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
        document::{Catalog, CollectionName, DatabaseName, ValueKind},
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_document_store_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    async fn create_collection(
        db: &Db,
        validator: Option<Validator>,
    ) -> (Catalog, CollectionMetadata) {
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("items").unwrap(),
                validator,
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        (catalog, collection)
    }

    fn document(id: i64, name: &str) -> Document {
        Document::from_fields([
            ("_id".into(), Value::Int(id)),
            ("name".into(), Value::String(name.into())),
        ])
        .unwrap()
    }

    #[compio::test]
    async fn insert_get_and_reopen_preserve_document() {
        let dir = test_dir("reopen");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let (_, collection) = create_collection(&db, None).await;
        let collection_id = collection.id();
        let store = DocumentStore::new(collection);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        store
            .insert(&mut transaction, document(7, "first"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::open_database(&transaction, &DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .open_collection(&transaction, &CollectionName::new("items").unwrap())
            .await
            .unwrap();
        assert_eq!(collection.id(), collection_id);
        let stored = DocumentStore::new(collection)
            .get(&transaction, &Value::Int(7))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.document(), &document(7, "first"));
        assert!(stored.version().is_some());
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn duplicate_primary_key_is_distinct() {
        let dir = test_dir("duplicate");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let (_, collection) = create_collection(&db, None).await;
        let store = DocumentStore::new(collection);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        store
            .insert(&mut transaction, document(1, "first"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let error = store
            .insert(&mut transaction, document(1, "second"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::DuplicatePrimaryKey { .. }));
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn replacement_preserves_and_cannot_change_id() {
        let dir = test_dir("replace");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let (_, collection) = create_collection(&db, None).await;
        let store = DocumentStore::new(collection);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        store
            .insert(&mut transaction, document(3, "old"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let current = store
            .get(&transaction, &Value::Int(3))
            .await
            .unwrap()
            .unwrap();
        let replacement =
            Document::from_fields([("name".into(), Value::String("new".into()))]).unwrap();
        store
            .replace(
                &mut transaction,
                &Value::Int(3),
                replacement,
                ExpectedVersion::Exact(current.version().unwrap()),
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::default()).unwrap();
        let replaced = store
            .get(&transaction, &Value::Int(3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replaced.document().get("_id"), Some(&Value::Int(3)));
        assert_eq!(
            replaced.document().get("name"),
            Some(&Value::String("new".into())),
        );

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let error = store
            .replace(
                &mut transaction,
                &Value::Int(3),
                document(4, "changed"),
                ExpectedVersion::Any,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::ImmutableId));
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn persisted_validator_accepts_and_rejects_documents() {
        let dir = test_dir("validator");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let validator = Validator::new(
            ["_id", "name"],
            [("_id", ValueKind::Int), ("name", ValueKind::String)],
        )
        .unwrap();
        let (_, collection) = create_collection(&db, Some(validator)).await;
        let store = DocumentStore::new(collection);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        store
            .insert(&mut transaction, document(1, "valid"))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let invalid = Document::from_fields([
            ("_id".into(), Value::Int(2)),
            ("name".into(), Value::Bool(true)),
        ])
        .unwrap();
        let error = store.insert(&mut transaction, invalid).await.unwrap_err();
        assert!(matches!(error, Error::Validation { .. }));
        drop(transaction);
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::open_database(&transaction, &DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .open_collection(&transaction, &CollectionName::new("items").unwrap())
            .await
            .unwrap();
        assert!(collection.validator().is_some());
        db.close().await.unwrap();
    }
}
