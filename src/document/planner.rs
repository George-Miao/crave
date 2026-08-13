//! Selection and execution of primary, secondary, or collection scans.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use super::{
    Catalog, Document, DocumentStore, Filter, Find, IndexField, IndexMetadata, IndexState,
    Predicate, Result, SortDirection, Value, index_codec::encode_tuple, index_store::IndexStore,
};
use crate::Transaction;

#[derive(Clone, Debug)]
enum Plan {
    Id(Value),
    Index {
        metadata: IndexMetadata,
        start: Vec<u8>,
        end: Vec<u8>,
    },
    Collection,
}

#[derive(Clone, Copy, Debug)]
struct Edge<'a> {
    value: &'a Value,
    inclusive: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct Constraint<'a> {
    equality: Option<&'a Value>,
    lower: Option<Edge<'a>>,
    upper: Option<Edge<'a>>,
}

/// Runs a find with a caller-selected limit for commands without an explicit
/// limit.
pub(crate) async fn find_with_default_limit(
    transaction: &Transaction,
    catalog: &Catalog,
    command: &Find,
    force_collection_scan: bool,
    default_limit: usize,
) -> Result<Vec<Document>> {
    let collection = catalog
        .open_collection(transaction, command.collection())
        .await?;
    if command.options().effective_limit(default_limit) == 0 {
        return Ok(Vec::new());
    }

    let store = DocumentStore::new(collection.clone());
    let plan = if force_collection_scan {
        Plan::Collection
    } else {
        choose(transaction, catalog, &collection, command.filter()).await?
    };
    let documents = match plan {
        Plan::Id(id) => store
            .get(transaction, &id)
            .await?
            .into_iter()
            .map(|stored| stored.into_document())
            .collect(),
        Plan::Index {
            metadata,
            start,
            end,
        } => {
            let ids = IndexStore::scan_candidates(transaction, &metadata, &start, &end).await?;
            let mut seen = BTreeSet::new();
            let mut documents = Vec::with_capacity(ids.len());
            for id in ids {
                if !seen.insert(id.clone()) {
                    continue;
                }
                if let Some(stored) = store.get(transaction, &id).await? {
                    documents.push(stored.into_document());
                }
            }
            documents
        }
        Plan::Collection => store
            .scan(transaction)
            .await?
            .into_iter()
            .map(|stored| stored.into_document())
            .collect(),
    };

    finish(documents, command, default_limit)
}

async fn choose(
    transaction: &Transaction,
    catalog: &Catalog,
    collection: &super::CollectionMetadata,
    filter: &Filter,
) -> Result<Plan> {
    let Some(constraints) = constraints(filter) else {
        return Ok(Plan::Collection);
    };
    if let Some(id) = constraints
        .get("_id")
        .and_then(|constraint| constraint.equality)
    {
        return Ok(Plan::Id(id.clone()));
    }

    let indexes = catalog.list_indexes(transaction, collection).await?;
    let mut best: Option<(usize, IndexMetadata)> = None;
    for metadata in indexes {
        if metadata.state() != IndexState::Ready {
            continue;
        }
        let Some(score) = compatibility(&metadata, &constraints) else {
            continue;
        };
        if best
            .as_ref()
            .is_none_or(|(best_score, _)| score > *best_score)
        {
            best = Some((score, metadata));
        }
    }
    let Some((_, metadata)) = best else {
        return Ok(Plan::Collection);
    };
    let (start, end) = bounds(&metadata, &constraints)?;
    Ok(Plan::Index {
        metadata,
        start,
        end,
    })
}

fn compatibility(
    metadata: &IndexMetadata,
    constraints: &BTreeMap<&str, Constraint<'_>>,
) -> Option<usize> {
    let definition = metadata.definition();
    let mut equality_fields = 0;
    let mut range = false;
    for field in definition.fields() {
        let Some(constraint) = constraints.get(field.path()) else {
            break;
        };
        if constraint_contains_array(*constraint) {
            return None;
        }
        if constraint.equality.is_some() {
            if range {
                break;
            }
            equality_fields += 1;
            continue;
        }
        if constraint.lower.is_some() || constraint.upper.is_some() {
            range = true;
        }
        break;
    }
    let score = equality_fields + usize::from(range);
    (score != 0).then_some(score)
}

fn constraint_contains_array(constraint: Constraint<'_>) -> bool {
    constraint
        .equality
        .into_iter()
        .chain(constraint.lower.map(|edge| edge.value))
        .chain(constraint.upper.map(|edge| edge.value))
        .any(|value| matches!(value, Value::Array(_)))
}

fn bounds(
    metadata: &IndexMetadata,
    constraints: &BTreeMap<&str, Constraint<'_>>,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let fields: Vec<&IndexField> = metadata.definition().fields().collect();
    let mut prefix = Vec::new();
    let mut range = None;
    for field in &fields {
        let Some(constraint) = constraints.get(field.path()) else {
            break;
        };
        if let Some(value) = constraint.equality {
            prefix.push(value);
            continue;
        }
        range = Some((*constraint, field.direction()));
        break;
    }

    let prefix_bytes = encode_values(&prefix, &fields)?;
    let prefix_end = successor(&prefix_bytes);
    let Some((range, direction)) = range else {
        return Ok((prefix_bytes, prefix_end));
    };
    let (physical_lower, physical_upper) = match direction {
        SortDirection::Ascending => (range.lower, range.upper),
        SortDirection::Descending => (range.upper, range.lower),
    };
    let start = physical_lower.map_or_else(
        || Ok(prefix_bytes.clone()),
        |edge| edge_start(&prefix, edge, &fields),
    )?;
    let end =
        physical_upper.map_or_else(|| Ok(prefix_end), |edge| edge_end(&prefix, edge, &fields))?;
    Ok((start, end))
}

fn edge_start(prefix: &[&Value], edge: Edge<'_>, fields: &[&IndexField]) -> Result<Vec<u8>> {
    let bytes = encode_edge(prefix, edge.value, fields)?;
    Ok(if edge.inclusive {
        bytes
    } else {
        successor(&bytes)
    })
}

fn edge_end(prefix: &[&Value], edge: Edge<'_>, fields: &[&IndexField]) -> Result<Vec<u8>> {
    let bytes = encode_edge(prefix, edge.value, fields)?;
    Ok(if edge.inclusive {
        successor(&bytes)
    } else {
        bytes
    })
}

fn encode_edge(prefix: &[&Value], value: &Value, fields: &[&IndexField]) -> Result<Vec<u8>> {
    let mut values = Vec::with_capacity(prefix.len() + 1);
    values.extend_from_slice(prefix);
    values.push(value);
    encode_values(&values, fields)
}

fn encode_values(values: &[&Value], fields: &[&IndexField]) -> Result<Vec<u8>> {
    let values: Vec<_> = values.iter().map(|&value| Some(value)).collect();
    encode_tuple(&values, fields)
}

fn successor(prefix: &[u8]) -> Vec<u8> {
    let mut successor = prefix.to_vec();
    while let Some(last) = successor.pop() {
        if last != u8::MAX {
            successor.push(last + 1);
            return successor;
        }
    }
    Vec::new()
}

fn constraints(filter: &Filter) -> Option<BTreeMap<&str, Constraint<'_>>> {
    let mut constraints = BTreeMap::new();
    collect_constraints(filter, &mut constraints).then_some(constraints)
}

fn collect_constraints<'a>(
    filter: &'a Filter,
    constraints: &mut BTreeMap<&'a str, Constraint<'a>>,
) -> bool {
    match filter {
        Filter::All => true,
        Filter::Predicate(predicate) => add_predicate(constraints, predicate),
        Filter::And(filters) => filters
            .iter()
            .all(|filter| collect_constraints(filter, constraints)),
        Filter::Or(_) | Filter::Not(_) => false,
    }
}

fn add_predicate<'a>(
    constraints: &mut BTreeMap<&'a str, Constraint<'a>>,
    predicate: &'a Predicate,
) -> bool {
    let constraint = constraints.entry(predicate.path()).or_default();
    let accepted = match predicate {
        Predicate::Eq { value, .. } => add_equality(constraint, value),
        Predicate::Lt { value, .. } => add_upper(constraint, value, false),
        Predicate::Lte { value, .. } => add_upper(constraint, value, true),
        Predicate::Gt { value, .. } => add_lower(constraint, value, false),
        Predicate::Gte { value, .. } => add_lower(constraint, value, true),
        Predicate::Exists { .. } => false,
    };
    accepted && constraint_is_consistent(*constraint)
}

fn add_equality<'a>(constraint: &mut Constraint<'a>, value: &'a Value) -> bool {
    if constraint
        .equality
        .is_some_and(|equality| equality != value)
    {
        return false;
    }
    constraint.equality = Some(value);
    constraint_is_consistent(*constraint)
}

fn add_lower<'a>(constraint: &mut Constraint<'a>, value: &'a Value, inclusive: bool) -> bool {
    let incoming = Edge { value, inclusive };
    constraint.lower = Some(match constraint.lower {
        None => incoming,
        Some(current) => match value.cmp(current.value) {
            Ordering::Greater => incoming,
            Ordering::Less => current,
            Ordering::Equal => Edge {
                value,
                inclusive: current.inclusive && inclusive,
            },
        },
    });
    constraint_is_consistent(*constraint)
}

fn add_upper<'a>(constraint: &mut Constraint<'a>, value: &'a Value, inclusive: bool) -> bool {
    let incoming = Edge { value, inclusive };
    constraint.upper = Some(match constraint.upper {
        None => incoming,
        Some(current) => match value.cmp(current.value) {
            Ordering::Less => incoming,
            Ordering::Greater => current,
            Ordering::Equal => Edge {
                value,
                inclusive: current.inclusive && inclusive,
            },
        },
    });
    constraint_is_consistent(*constraint)
}

fn constraint_is_consistent(constraint: Constraint<'_>) -> bool {
    if constraint.equality.is_some_and(|equality| {
        constraint
            .lower
            .is_some_and(|edge| equality < edge.value || equality == edge.value && !edge.inclusive)
            || constraint.upper.is_some_and(|edge| {
                equality > edge.value || equality == edge.value && !edge.inclusive
            })
    }) {
        return false;
    }
    match (constraint.lower, constraint.upper) {
        (Some(lower), Some(upper)) => match lower.value.cmp(upper.value) {
            Ordering::Less => true,
            Ordering::Equal => lower.inclusive && upper.inclusive,
            Ordering::Greater => false,
        },
        _ => true,
    }
}

fn finish(
    mut documents: Vec<Document>,
    command: &Find,
    default_limit: usize,
) -> Result<Vec<Document>> {
    documents.retain(|document| command.filter().matches(document));
    if let Some(sort) = command.options().sort() {
        documents.sort_by(|left, right| sort.compare(left, right));
    } else {
        documents.sort_by(|left, right| left.get("_id").cmp(&right.get("_id")));
    }
    documents.truncate(command.options().effective_limit(default_limit));
    if let Some(projection) = command.options().projection() {
        documents = documents
            .into_iter()
            .map(|document| projection.apply(&document))
            .collect::<Result<_>>()?;
    }
    Ok(documents)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_equality_prefix_and_strongest_range() {
        let filter = Filter::and([
            Filter::eq("group", Value::String("a".into())).unwrap(),
            Filter::gte("score", Value::Int(2)).unwrap(),
            Filter::gt("score", Value::Int(3)).unwrap(),
            Filter::lte("score", Value::Int(9)).unwrap(),
        ]);
        let constraints = constraints(&filter).unwrap();
        assert_eq!(
            constraints["group"].equality,
            Some(&Value::String("a".into()))
        );
        assert_eq!(constraints["score"].lower.unwrap().value, &Value::Int(3));
        assert!(!constraints["score"].lower.unwrap().inclusive);
        assert_eq!(constraints["score"].upper.unwrap().value, &Value::Int(9));
        assert!(constraints["score"].upper.unwrap().inclusive);
    }

    #[test]
    fn unsupported_or_exists_and_conflicts_do_not_plan() {
        let disjunction = Filter::or([
            Filter::eq("a", Value::Int(1)).unwrap(),
            Filter::eq("a", Value::Int(2)).unwrap(),
        ]);
        assert!(constraints(&disjunction).is_none());
        assert!(constraints(&Filter::exists("a", true).unwrap()).is_none());

        let conflict = Filter::and([
            Filter::gt("a", Value::Int(4)).unwrap(),
            Filter::lte("a", Value::Int(4)).unwrap(),
        ]);
        assert!(constraints(&conflict).is_none());
    }

    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering as AtomicOrdering},
    };

    use crate::{
        Db, Options, TxnOptions,
        document::{
            CollectionMetadata, CollectionName, DatabaseName, FindOptions, IndexDefinition, Sort,
            SortField,
        },
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, AtomicOrdering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_document_planner_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn document(
        id: i64,
        group: Option<Value>,
        score: Value,
        code: &str,
        labels: Vec<Value>,
    ) -> Document {
        let mut fields = vec![
            ("_id".into(), Value::Int(id)),
            ("score".into(), score),
            ("code".into(), Value::String(code.into())),
            ("labels".into(), Value::Array(labels)),
        ];
        if let Some(group) = group {
            fields.push(("group".into(), group));
        }
        Document::from_fields(fields).unwrap()
    }

    async fn create_collection(db: &Db) -> (Catalog, CollectionMetadata) {
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog =
            Catalog::create_database(&mut transaction, DatabaseName::new("planner").unwrap())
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
        transaction.commit().await.unwrap();
        (catalog, collection)
    }

    async fn build_index(
        db: &Db,
        catalog: &Catalog,
        collection: &CollectionMetadata,
        definition: IndexDefinition,
    ) -> IndexMetadata {
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let building = catalog
            .create_index(&mut transaction, collection, definition)
            .await
            .unwrap();
        let documents = DocumentStore::new(collection.clone())
            .scan(&transaction)
            .await
            .unwrap();
        let index = IndexStore::one(building.clone());
        for document in documents {
            index
                .stage_insert(&mut transaction, document.document())
                .await
                .unwrap();
        }
        let ready = catalog
            .set_index_state(&mut transaction, &building, IndexState::Ready)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        ready
    }

    async fn assert_equivalent(db: &Db, catalog: &Catalog, command: &Find) {
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let planned = find_with_default_limit(
            &transaction,
            catalog,
            command,
            false,
            crate::document::MAX_FIND_LIMIT,
        )
        .await
        .unwrap();
        let scanned = find_with_default_limit(
            &transaction,
            catalog,
            command,
            true,
            crate::document::MAX_FIND_LIMIT,
        )
        .await
        .unwrap();
        assert_eq!(planned, scanned);
    }

    fn sorted_find(filter: Filter) -> Find {
        Find::new("items", filter).unwrap().with_options(
            FindOptions::new()
                .with_sort(Sort::new([SortField::ascending("_id").unwrap()]).unwrap()),
        )
    }

    #[compio::test]
    async fn planned_and_forced_scans_are_equivalent_for_supported_and_fallback_filters() {
        let dir = test_dir("equivalence");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let (catalog, collection) = create_collection(&db).await;
        let documents = [
            document(
                1,
                Some(Value::String("a".into())),
                Value::Int(1),
                "one",
                vec![Value::String("red".into())],
            ),
            document(
                2,
                Some(Value::String("a".into())),
                Value::Array(vec![Value::Int(3), Value::Int(7), Value::Int(7)]),
                "two",
                vec![Value::String("red".into()), Value::String("blue".into())],
            ),
            document(
                3,
                Some(Value::String("b".into())),
                Value::Int(8),
                "three",
                vec![Value::String("green".into())],
            ),
            document(
                4,
                None,
                Value::Int(4),
                "four",
                vec![Value::String("blue".into())],
            ),
            document(
                5,
                Some(Value::Null),
                Value::Int(2),
                "five",
                vec![Value::String("black".into())],
            ),
        ];
        let store = DocumentStore::new(collection.clone());
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let index_store = IndexStore::ready(&transaction, &catalog, &collection)
            .await
            .unwrap();
        for document in documents {
            store
                .insert_indexed(&mut transaction, &index_store, document)
                .await
                .unwrap();
        }
        transaction.commit().await.unwrap();

        build_index(
            &db,
            &catalog,
            &collection,
            IndexDefinition::new(
                "group_score",
                [
                    IndexField::ascending("group").unwrap(),
                    IndexField::descending("score").unwrap(),
                ],
            )
            .unwrap()
            .with_multikey(true),
        )
        .await;
        build_index(
            &db,
            &catalog,
            &collection,
            IndexDefinition::new("code", [IndexField::ascending("code").unwrap()])
                .unwrap()
                .with_unique(true)
                .with_multikey(true),
        )
        .await;
        build_index(
            &db,
            &catalog,
            &collection,
            IndexDefinition::new("labels", [IndexField::ascending("labels").unwrap()]).unwrap(),
        )
        .await;
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let building = catalog
            .create_index(
                &mut transaction,
                &collection,
                IndexDefinition::new("building_score", [IndexField::ascending("score").unwrap()])
                    .unwrap()
                    .with_multikey(true),
            )
            .await
            .unwrap();
        let dropping = catalog
            .create_index(
                &mut transaction,
                &collection,
                IndexDefinition::new("dropping_score", [IndexField::descending("score").unwrap()])
                    .unwrap()
                    .with_multikey(true),
            )
            .await
            .unwrap();
        catalog
            .set_index_state(&mut transaction, &dropping, IndexState::Dropping)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(building.state(), IndexState::Building);

        let filters = [
            Filter::eq("group", Value::String("a".into())).unwrap(),
            Filter::and([
                Filter::eq("group", Value::String("a".into())).unwrap(),
                Filter::gte("score", Value::Int(5)).unwrap(),
                Filter::lte("score", Value::Int(7)).unwrap(),
            ]),
            Filter::and([
                Filter::eq("group", Value::String("a".into())).unwrap(),
                Filter::eq("score", Value::Int(7)).unwrap(),
            ]),
            Filter::eq("group", Value::Null).unwrap(),
            Filter::eq("labels", Value::Array(vec![Value::String("green".into())])).unwrap(),
            Filter::eq("code", Value::String("three".into())).unwrap(),
            Filter::exists("group", false).unwrap(),
            Filter::or([
                Filter::eq("group", Value::String("a".into())).unwrap(),
                Filter::eq("group", Value::Null).unwrap(),
            ]),
            Filter::eq("_id", Value::Int(2)).unwrap(),
        ];
        for filter in filters {
            assert_equivalent(&db, &catalog, &sorted_find(filter)).await;
        }

        let ready_indexes = {
            let transaction = db.begin(TxnOptions::default()).unwrap();
            IndexStore::ready(&transaction, &catalog, &collection)
                .await
                .unwrap()
        };
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let current = store
            .get(&transaction, &Value::Int(3))
            .await
            .unwrap()
            .unwrap();
        let replacement = document(
            3,
            Some(Value::String("a".into())),
            Value::Int(6),
            "three-updated",
            vec![Value::String("blue".into())],
        );
        store
            .replace_observed_indexed(&mut transaction, &ready_indexes, &current, replacement)
            .await
            .unwrap();
        let deleted = store
            .get(&transaction, &Value::Int(1))
            .await
            .unwrap()
            .unwrap();
        store
            .delete_observed_indexed(&mut transaction, &ready_indexes, &deleted)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_equivalent(
            &db,
            &catalog,
            &sorted_find(Filter::eq("group", Value::String("a".into())).unwrap()),
        )
        .await;

        db.close().await.unwrap();
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::open_database(&transaction, &DatabaseName::new("planner").unwrap())
            .await
            .unwrap();
        drop(transaction);
        assert_equivalent(
            &db,
            &catalog,
            &sorted_find(Filter::and([
                Filter::eq("group", Value::String("a".into())).unwrap(),
                Filter::gte("score", Value::Int(5)).unwrap(),
            ])),
        )
        .await;

        db.close().await.unwrap();
    }
}
