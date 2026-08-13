//! Execution of validated document commands inside one transaction.

use super::{
    Catalog, DeleteOne, DeleteOneResult, Document, DocumentStore, Error, Filter, Get, IndexStore,
    InsertOne, InsertOneResult, ReplaceOne, ReplaceOneResult, Result, StoredDocument, UpdateOne,
    UpdateOneResult, Value,
};
use crate::Transaction;

/// Stages insertion of one canonical document.
pub(crate) async fn insert_one(
    transaction: &mut Transaction,
    catalog: &Catalog,
    command: &InsertOne,
) -> Result<InsertOneResult> {
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    let indexes = IndexStore::ready(transaction, catalog, &collection).await?;
    let store = DocumentStore::new(collection);
    let inserted = store
        .insert_indexed(transaction, &indexes, command.document().clone())
        .await?
        .into_document();
    let id = inserted.get("_id").ok_or(Error::MissingId)?.clone();
    Ok(InsertOneResult::new(id, inserted))
}

/// Gets one document by its exact `_id`.
pub(crate) async fn get(
    transaction: &Transaction,
    catalog: &Catalog,
    command: &Get,
) -> Result<Option<Document>> {
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    let store = DocumentStore::new(collection);
    Ok(store
        .get(transaction, command.id())
        .await?
        .map(StoredDocument::into_document))
}

/// Stages replacement of the first matching document.
pub(crate) async fn replace_one(
    transaction: &mut Transaction,
    catalog: &Catalog,
    command: &ReplaceOne,
) -> Result<ReplaceOneResult> {
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    let indexes = IndexStore::ready(transaction, catalog, &collection).await?;
    let store = DocumentStore::new(collection);
    let Some(current) = first_match(&store, transaction, command.filter()).await? else {
        return Ok(ReplaceOneResult::new(0, 0, None));
    };
    let replacement = replacement_with_id(current.document(), command.replacement())?;
    if replacement == *current.document() {
        return Ok(ReplaceOneResult::new(1, 0, Some(replacement)));
    }
    let replaced = store
        .replace_observed_indexed(transaction, &indexes, &current, replacement)
        .await?
        .into_document();
    Ok(ReplaceOneResult::new(1, 1, Some(replaced)))
}

/// Stages update or upsert of the first matching document.
///
/// Upsert filters and insert identifiers are validated before matching.
pub(crate) async fn update_one(
    transaction: &mut Transaction,
    catalog: &Catalog,
    command: &UpdateOne,
) -> Result<UpdateOneResult> {
    if command.update().is_empty() {
        return Err(Error::EmptyUpdate);
    }
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    let indexes = IndexStore::ready(transaction, catalog, &collection).await?;
    let store = DocumentStore::new(collection);
    let upsert_base = if command.upsert() {
        let base = upsert_base(command.filter())?;
        if base.get("_id").is_none() && command.update().insert_id().is_none() {
            return Err(Error::MissingId);
        }
        Some(base)
    } else {
        None
    };
    if let Some(current) = first_match(&store, transaction, command.filter()).await? {
        let updated = command.update().apply(current.document(), false)?;
        if updated == *current.document() {
            return Ok(UpdateOneResult::new(
                1,
                0,
                None,
                Some(current.into_document()),
            ));
        }
        let updated = store
            .replace_observed_indexed(transaction, &indexes, &current, updated)
            .await?
            .into_document();
        return Ok(UpdateOneResult::new(1, 1, None, Some(updated)));
    }
    let Some(base) = upsert_base else {
        return Ok(UpdateOneResult::new(0, 0, None, None));
    };

    let inserted = command.update().apply(&base, true)?;
    let id = inserted.get("_id").ok_or(Error::MissingId)?.clone();
    let inserted = store
        .insert_indexed(transaction, &indexes, inserted)
        .await?
        .into_document();
    Ok(UpdateOneResult::new(0, 0, Some(id), Some(inserted)))
}

/// Stages deletion of the first matching document.
pub(crate) async fn delete_one(
    transaction: &mut Transaction,
    catalog: &Catalog,
    command: &DeleteOne,
) -> Result<DeleteOneResult> {
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    let indexes = IndexStore::ready(transaction, catalog, &collection).await?;
    let store = DocumentStore::new(collection);
    let Some(current) = first_match(&store, transaction, command.filter()).await? else {
        return Ok(DeleteOneResult::new(0, None));
    };
    let deleted = store
        .delete_observed_indexed(transaction, &indexes, &current)
        .await?
        .into_document();
    Ok(DeleteOneResult::new(1, Some(deleted)))
}

async fn first_match(
    store: &DocumentStore,
    transaction: &Transaction,
    filter: &Filter,
) -> Result<Option<StoredDocument>> {
    Ok(store
        .scan(transaction)
        .await?
        .into_iter()
        .find(|stored| filter.matches(stored.document())))
}

fn replacement_with_id(current: &Document, replacement: &Document) -> Result<Document> {
    let id = current.get("_id").ok_or_else(|| Error::CorruptDocument {
        reason: "stored document has no _id".into(),
    })?;
    let mut replacement = replacement.clone();
    match replacement.get("_id") {
        Some(replacement_id) if replacement_id != id => return Err(Error::ImmutableId),
        Some(_) => {}
        None => {
            replacement.insert("_id", id.clone())?;
        }
    }
    Ok(replacement)
}

fn upsert_base(filter: &Filter) -> Result<Document> {
    let fields = filter.equality_fields().ok_or(Error::InvalidUpsertFilter {
        reason: "only equality predicates joined by and can seed an upsert",
    })?;
    for (index, (path, value)) in fields.iter().enumerate() {
        for (other_path, other_value) in &fields[..index] {
            if path == other_path {
                if value != other_value {
                    return Err(Error::InvalidUpsertFilter {
                        reason: "the same path has conflicting equality values",
                    });
                }
                continue;
            }
            if path_is_prefix(path, other_path) || path_is_prefix(other_path, path) {
                return Err(Error::InvalidUpsertFilter {
                    reason: "equality paths have an ancestor/descendant conflict",
                });
            }
        }
    }

    let mut document = Document::new();
    for (path, value) in fields {
        insert_upsert_field(&mut document, path, value.clone())?;
    }
    Ok(document)
}

fn path_is_prefix(prefix: &str, path: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.starts_with('.'))
}

fn insert_upsert_field(document: &mut Document, path: &str, value: Value) -> Result<()> {
    let Some((first, rest)) = path.split_once('.') else {
        document.insert(path, value)?;
        return Ok(());
    };
    if document.get(first).is_none() {
        document.insert(first, Value::Document(Document::new()))?;
    }
    let Some(parent) = document.get_mut(first) else {
        return Err(Error::InvalidUpsertFilter {
            reason: "an equality parent field could not be created",
        });
    };
    let Value::Document(child) = parent else {
        return Err(Error::InvalidUpsertFilter {
            reason: "an equality path traverses a non-document value",
        });
    };
    insert_upsert_field(child, rest, value)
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
        document::{
            CollectionName, DatabaseName, Filter, Find, FindOptions, Projection, Sort, SortField,
            Update, Value,
        },
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "crave_document_executor_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ))
    }

    fn document(id: i64, group: &str, score: i64) -> Document {
        Document::from_fields([
            ("_id".into(), Value::Int(id)),
            ("group".into(), Value::String(group.into())),
            ("score".into(), Value::Int(score)),
        ])
        .unwrap()
    }

    #[compio::test]
    async fn find_scans_only_collection_range_and_rechecks_filter() {
        let dir = test_dir("range");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let selected = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("selected").unwrap(),
                None,
            )
            .await
            .unwrap();
        let other = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("other").unwrap(),
                None,
            )
            .await
            .unwrap();
        DocumentStore::new(selected)
            .insert(&mut transaction, document(1, "keep", 3))
            .await
            .unwrap();
        DocumentStore::new(other)
            .insert(&mut transaction, document(2, "keep", 9))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::durable()).unwrap();
        let command = Find::new(
            "selected",
            Filter::eq("group", Value::String("keep".into())).unwrap(),
        )
        .unwrap();
        let found = super::super::planner::find_with_default_limit(
            &transaction,
            &catalog,
            &command,
            false,
            super::super::MAX_FIND_LIMIT,
        )
        .await
        .unwrap();
        assert_eq!(found, [document(1, "keep", 3)]);
        drop(transaction);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn find_sorts_before_projection_and_applies_limit_without_mutation() {
        let dir = test_dir("shape");
        let db = Db::open(&dir, Options::default()).await.unwrap();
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
        let store = DocumentStore::new(collection);
        for item in [
            document(3, "a", 9),
            document(1, "b", 4),
            document(2, "a", 9),
        ] {
            store.insert(&mut transaction, item).await.unwrap();
        }
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::durable()).unwrap();
        let options = FindOptions::new()
            .with_sort(
                Sort::new([
                    SortField::ascending("group").unwrap(),
                    SortField::descending("score").unwrap(),
                ])
                .unwrap(),
            )
            .with_projection(Projection::include(["group"]).unwrap())
            .with_limit(2)
            .unwrap();
        let command = Find::new("items", Filter::all())
            .unwrap()
            .with_options(options);
        let found = super::super::planner::find_with_default_limit(
            &transaction,
            &catalog,
            &command,
            false,
            super::super::MAX_FIND_LIMIT,
        )
        .await
        .unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].get("_id"), Some(&Value::Int(2)));
        assert_eq!(found[1].get("_id"), Some(&Value::Int(3)));
        assert_eq!(found[0].get("score"), None);
        assert_eq!(
            store
                .get(&transaction, &Value::Int(2))
                .await
                .unwrap()
                .unwrap()
                .document(),
            &document(2, "a", 9),
        );
        drop(transaction);

        let transaction = db.begin(TxnOptions::durable()).unwrap();
        let zero = Find::new("items", Filter::all())
            .unwrap()
            .with_options(FindOptions::new().with_limit(0).unwrap());
        assert!(
            super::super::planner::find_with_default_limit(
                &transaction,
                &catalog,
                &zero,
                false,
                super::super::MAX_FIND_LIMIT,
            )
            .await
            .unwrap()
            .is_empty()
        );
        drop(transaction);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn create_items(db: &Db) -> Catalog {
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("items").unwrap(),
                None,
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        catalog
    }

    #[compio::test]
    async fn mutation_executors_report_no_match_replacement_idempotence_and_delete() {
        let dir = test_dir("mutations");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let catalog = create_items(&db).await;

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let insert = InsertOne::new("items", document(1, "old", 4)).unwrap();
        let inserted = insert_one(&mut transaction, &catalog, &insert)
            .await
            .unwrap();
        assert_eq!(inserted.inserted_id(), &Value::Int(1));
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::durable()).unwrap();
        let found = get(
            &transaction,
            &catalog,
            &Get::new("items", Value::Int(1)).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(found, Some(document(1, "old", 4)));
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let no_match = ReplaceOne::new(
            "items",
            Filter::eq("_id", Value::Int(9)).unwrap(),
            document(9, "none", 0),
        )
        .unwrap();
        let result = replace_one(&mut transaction, &catalog, &no_match)
            .await
            .unwrap();
        assert_eq!(result.matched_count(), 0);
        assert_eq!(result.modified_count(), 0);
        assert_eq!(result.document(), None);
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let no_match = UpdateOne::new(
            "items",
            Filter::eq("_id", Value::Int(9)).unwrap(),
            Update::new().set("score", Value::Int(10)).unwrap(),
        )
        .unwrap();
        let result = update_one(&mut transaction, &catalog, &no_match)
            .await
            .unwrap();
        assert_eq!(result.matched_count(), 0);
        assert_eq!(result.modified_count(), 0);
        assert_eq!(result.upserted_id(), None);
        assert_eq!(result.document(), None);
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let changes_id = ReplaceOne::new(
            "items",
            Filter::eq("_id", Value::Int(1)).unwrap(),
            document(2, "invalid", 0),
        )
        .unwrap();
        assert!(matches!(
            replace_one(&mut transaction, &catalog, &changes_id).await,
            Err(Error::ImmutableId)
        ));
        drop(transaction);

        let replacement = Document::from_fields([
            ("group".into(), Value::String("new".into())),
            ("score".into(), Value::Int(8)),
        ])
        .unwrap();
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let command = ReplaceOne::new(
            "items",
            Filter::eq("_id", Value::Int(1)).unwrap(),
            replacement,
        )
        .unwrap();
        let replaced = replace_one(&mut transaction, &catalog, &command)
            .await
            .unwrap();
        assert_eq!(replaced.matched_count(), 1);
        assert_eq!(replaced.modified_count(), 1);
        assert_eq!(replaced.document(), Some(&document(1, "new", 8)));
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let update = Update::new().set("score", Value::Int(8)).unwrap();
        let command =
            UpdateOne::new("items", Filter::eq("_id", Value::Int(1)).unwrap(), update).unwrap();
        let unchanged = update_one(&mut transaction, &catalog, &command)
            .await
            .unwrap();
        assert_eq!(unchanged.matched_count(), 1);
        assert_eq!(unchanged.modified_count(), 0);
        assert_eq!(unchanged.document(), Some(&document(1, "new", 8)));
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let no_match = DeleteOne::new("items", Filter::eq("_id", Value::Int(9)).unwrap()).unwrap();
        assert_eq!(
            delete_one(&mut transaction, &catalog, &no_match)
                .await
                .unwrap()
                .deleted_count(),
            0,
        );
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let delete = DeleteOne::new("items", Filter::eq("_id", Value::Int(1)).unwrap()).unwrap();
        let deleted = delete_one(&mut transaction, &catalog, &delete)
            .await
            .unwrap();
        assert_eq!(deleted.deleted_count(), 1);
        assert_eq!(deleted.document(), Some(&document(1, "new", 8)));
        transaction.commit().await.unwrap();

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn update_upsert_builds_one_document_or_returns_typed_error() {
        let dir = test_dir("upsert");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let catalog = create_items(&db).await;

        let filter = Filter::and([
            Filter::eq("_id", Value::Int(7)).unwrap(),
            Filter::eq("profile.kind", Value::String("seed".into())).unwrap(),
        ]);
        let update = Update::new()
            .set("profile.name", Value::String("Ada".into()))
            .unwrap()
            .set_on_insert("created", Value::Bool(true))
            .unwrap();
        let command = UpdateOne::new("items", filter, update)
            .unwrap()
            .with_upsert(true);
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let result = update_one(&mut transaction, &catalog, &command)
            .await
            .unwrap();
        assert_eq!(result.matched_count(), 0);
        assert_eq!(result.modified_count(), 0);
        assert_eq!(result.upserted_id(), Some(&Value::Int(7)));
        assert_eq!(
            result
                .document()
                .and_then(|document| document.get_path(&["profile", "kind"])),
            Some(&Value::String("seed".into())),
        );
        transaction.commit().await.unwrap();

        let update = Update::new()
            .set("name", Value::String("Grace".into()))
            .unwrap()
            .set_on_insert("_id", Value::String("grace".into()))
            .unwrap();
        let command = UpdateOne::new(
            "items",
            Filter::eq("name", Value::String("missing".into())).unwrap(),
            update,
        )
        .unwrap()
        .with_upsert(true);
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        let result = update_one(&mut transaction, &catalog, &command)
            .await
            .unwrap();
        assert_eq!(result.upserted_id(), Some(&Value::String("grace".into())),);
        transaction.commit().await.unwrap();

        let update = Update::new()
            .set("name", Value::String("bad".into()))
            .unwrap();
        let ambiguous = UpdateOne::new(
            "items",
            Filter::lt("score", Value::Int(10)).unwrap(),
            update.clone(),
        )
        .unwrap()
        .with_upsert(true);
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        assert!(matches!(
            update_one(&mut transaction, &catalog, &ambiguous).await,
            Err(Error::InvalidUpsertFilter { .. })
        ));
        drop(transaction);

        let missing_id = UpdateOne::new("items", Filter::all(), update)
            .unwrap()
            .with_upsert(true);
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        assert!(matches!(
            update_one(&mut transaction, &catalog, &missing_id).await,
            Err(Error::MissingId)
        ));
        drop(transaction);

        let conflict = Filter::and([
            Filter::eq("_id", Value::Int(8)).unwrap(),
            Filter::eq("_id", Value::Int(9)).unwrap(),
        ]);
        let command = UpdateOne::new(
            "items",
            conflict,
            Update::new()
                .set("name", Value::String("bad".into()))
                .unwrap(),
        )
        .unwrap()
        .with_upsert(true);
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        assert!(matches!(
            update_one(&mut transaction, &catalog, &command).await,
            Err(Error::InvalidUpsertFilter { .. })
        ));
        drop(transaction);

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn stale_observed_version_cannot_overwrite_a_newer_document() {
        let dir = test_dir("stale");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let catalog = create_items(&db).await;
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        insert_one(
            &mut transaction,
            &catalog,
            &InsertOne::new("items", document(1, "old", 1)).unwrap(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let mut stale = db.begin(TxnOptions::durable()).unwrap();
        let stale_collection = catalog
            .open_collection(&stale, &CollectionName::new("items").unwrap())
            .await
            .unwrap();
        let stale_store = DocumentStore::new(stale_collection);
        let stale_document = stale_store
            .get(&stale, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();

        let mut concurrent = db.begin(TxnOptions::durable()).unwrap();
        let concurrent_collection = catalog
            .open_collection(&concurrent, &CollectionName::new("items").unwrap())
            .await
            .unwrap();
        let concurrent_store = DocumentStore::new(concurrent_collection);
        let concurrent_document = concurrent_store
            .get(&concurrent, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();
        concurrent_store
            .replace_observed(
                &mut concurrent,
                &concurrent_document,
                document(1, "newer", 2),
            )
            .await
            .unwrap();
        concurrent.commit().await.unwrap();

        stale_store
            .replace_observed(&mut stale, &stale_document, document(1, "stale", 3))
            .await
            .unwrap();
        assert!(matches!(
            stale.commit().await,
            Err(crate::CommitError::Conflict { .. })
        ));

        let transaction = db.begin(TxnOptions::durable()).unwrap();
        assert_eq!(
            stale_store
                .get(&transaction, &Value::Int(1))
                .await
                .unwrap()
                .unwrap()
                .document(),
            &document(1, "newer", 2),
        );
        drop(transaction);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
