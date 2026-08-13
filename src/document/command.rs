//! Typed commands and replies for the embedded document database.

use super::{
    CollectionMetadata, CollectionName, Document, Error, Filter, IndexDefinition, IndexMetadata,
    IndexName, Projection, Result, Sort, Update, Validator, Value,
};

/// The largest number of documents one [`Find`] command can return.
pub const MAX_FIND_LIMIT: usize = 10_000;

/// Options that shape the documents returned by [`Find`].
///
/// A projection and sort are already validated when they are constructed. A
/// limit is checked here before a storage transaction starts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FindOptions {
    projection: Option<Projection>,
    sort: Option<Sort>,
    limit: Option<usize>,
}

impl FindOptions {
    /// Creates options with no projection, sort, or limit.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            projection: None,
            sort: None,
            limit: None,
        }
    }

    /// Applies a validated projection.
    #[must_use]
    pub fn with_projection(mut self, projection: Projection) -> Self {
        self.projection = Some(projection);
        self
    }

    /// Applies a validated, nonempty sort specification.
    #[must_use]
    pub fn with_sort(mut self, sort: Sort) -> Self {
        self.sort = Some(sort);
        self
    }

    /// Limits the number of returned documents.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is negative or exceeds
    /// [`MAX_FIND_LIMIT`].
    pub fn with_limit(mut self, limit: i64) -> Result<Self> {
        let limit = usize::try_from(limit).map_err(|_| Error::InvalidCommand {
            reason: "find limit must be nonnegative".into(),
        })?;
        if limit > MAX_FIND_LIMIT {
            return Err(Error::InvalidCommand {
                reason: format!("find limit cannot exceed {MAX_FIND_LIMIT}"),
            });
        }
        self.limit = Some(limit);
        Ok(self)
    }

    /// Returns the projection, if one was requested.
    #[must_use]
    pub const fn projection(&self) -> Option<&Projection> {
        self.projection.as_ref()
    }

    /// Returns the sort specification, if one was requested.
    #[must_use]
    pub const fn sort(&self) -> Option<&Sort> {
        self.sort.as_ref()
    }

    /// Returns the maximum number of documents to return.
    #[must_use]
    pub const fn limit(&self) -> Option<usize> {
        self.limit
    }

    pub(crate) fn effective_limit(&self, max: usize) -> usize {
        self.limit.unwrap_or(max.min(MAX_FIND_LIMIT))
    }
}

/// Creates one persistent collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateCollection {
    name: CollectionName,
    validator: Option<Validator>,
}

impl CreateCollection {
    /// Creates a collection command after validating its name.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        Ok(Self {
            name: CollectionName::new(name)?,
            validator: None,
        })
    }

    /// Adds a persisted collection validator.
    #[must_use]
    pub fn with_validator(mut self, validator: Validator) -> Self {
        self.validator = Some(validator);
        self
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn name(&self) -> &CollectionName {
        &self.name
    }

    /// Returns the requested validator.
    #[must_use]
    pub const fn validator(&self) -> Option<&Validator> {
        self.validator.as_ref()
    }

    pub(crate) fn into_parts(self) -> (CollectionName, Option<Validator>) {
        (self.name, self.validator)
    }
}

/// Drops one collection and all documents that belong to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropCollection {
    name: CollectionName,
}

impl DropCollection {
    /// Creates a drop command after validating its collection name.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        Ok(Self {
            name: CollectionName::new(name)?,
        })
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn name(&self) -> &CollectionName {
        &self.name
    }
}

/// Inserts one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertOne {
    collection: CollectionName,
    document: Document,
}

impl InsertOne {
    /// Creates an insert command after validating its collection name and
    /// required `_id`.
    pub fn new(collection: impl Into<String>, document: Document) -> Result<Self> {
        let collection = CollectionName::new(collection)?;
        if document.get("_id").is_none() {
            return Err(Error::MissingId);
        }
        Ok(Self {
            collection,
            document,
        })
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the document to insert.
    #[must_use]
    pub const fn document(&self) -> &Document {
        &self.document
    }
}

/// Gets one document by its exact `_id` value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Get {
    collection: CollectionName,
    id: Value,
}

impl Get {
    /// Creates a get command after validating its collection name.
    pub fn new(collection: impl Into<String>, id: Value) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            id,
        })
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the selected `_id`.
    #[must_use]
    pub const fn id(&self) -> &Value {
        &self.id
    }
}

/// Replaces the first document that matches a filter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceOne {
    collection: CollectionName,
    filter: Filter,
    replacement: Document,
}

impl ReplaceOne {
    /// Creates a replacement command after validating its collection name.
    pub fn new(
        collection: impl Into<String>,
        filter: Filter,
        replacement: Document,
    ) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            filter,
            replacement,
        })
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the condition used to select a document.
    #[must_use]
    pub const fn filter(&self) -> &Filter {
        &self.filter
    }

    /// Returns the replacement document.
    #[must_use]
    pub const fn replacement(&self) -> &Document {
        &self.replacement
    }
}

/// Updates the first document that matches a filter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateOne {
    collection: CollectionName,
    filter: Filter,
    update: Update,
    upsert: bool,
}

impl UpdateOne {
    /// Creates an update command after validating its collection name and
    /// requiring at least one update operator.
    pub fn new(collection: impl Into<String>, filter: Filter, update: Update) -> Result<Self> {
        let collection = CollectionName::new(collection)?;
        if update.is_empty() {
            return Err(Error::EmptyUpdate);
        }
        Ok(Self {
            collection,
            filter,
            update,
            upsert: false,
        })
    }

    /// Requests insertion when no document matches.
    #[must_use]
    pub const fn with_upsert(mut self, upsert: bool) -> Self {
        self.upsert = upsert;
        self
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the condition used to select a document.
    #[must_use]
    pub const fn filter(&self) -> &Filter {
        &self.filter
    }

    /// Returns the update operations.
    #[must_use]
    pub const fn update(&self) -> &Update {
        &self.update
    }

    /// Returns whether this command inserts when no document matches.
    #[must_use]
    pub const fn upsert(&self) -> bool {
        self.upsert
    }
}

/// Deletes the first document that matches a filter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteOne {
    collection: CollectionName,
    filter: Filter,
}

impl DeleteOne {
    /// Creates a delete command after validating its collection name.
    pub fn new(collection: impl Into<String>, filter: Filter) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            filter,
        })
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the condition used to select a document.
    #[must_use]
    pub const fn filter(&self) -> &Filter {
        &self.filter
    }
}

/// Finds documents in one collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Find {
    collection: CollectionName,
    filter: Filter,
    options: FindOptions,
}

impl Find {
    /// Creates a find command with default result options.
    pub fn new(collection: impl Into<String>, filter: Filter) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            filter,
            options: FindOptions::new(),
        })
    }

    /// Applies validated result options.
    #[must_use]
    pub fn with_options(mut self, options: FindOptions) -> Self {
        self.options = options;
        self
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the filter.
    #[must_use]
    pub const fn filter(&self) -> &Filter {
        &self.filter
    }

    /// Returns the result options.
    #[must_use]
    pub const fn options(&self) -> &FindOptions {
        &self.options
    }
}

/// Creates and builds one persistent secondary index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateIndex {
    collection: CollectionName,
    definition: IndexDefinition,
}

impl CreateIndex {
    /// Creates an index command after validating its collection name.
    ///
    /// The supplied [`IndexDefinition`] is already fully validated.
    pub fn new(collection: impl Into<String>, definition: IndexDefinition) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            definition,
        })
    }

    /// Returns the owning collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the validated index definition.
    #[must_use]
    pub const fn definition(&self) -> &IndexDefinition {
        &self.definition
    }

    pub(crate) fn into_parts(self) -> (CollectionName, IndexDefinition) {
        (self.collection, self.definition)
    }
}

/// Drops one named secondary index and its complete keyspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropIndex {
    collection: CollectionName,
    name: IndexName,
}

impl DropIndex {
    /// Creates a drop-index command after validating both names.
    pub fn new(collection: impl Into<String>, name: impl Into<String>) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
            name: IndexName::new(name)?,
        })
    }

    /// Returns the owning collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Returns the index name.
    #[must_use]
    pub const fn name(&self) -> &IndexName {
        &self.name
    }

    /// Consumes the command and returns the owning collection and index names.
    #[must_use]
    pub fn into_parts(self) -> (CollectionName, IndexName) {
        (self.collection, self.name)
    }
}

/// Lists every persistent secondary index for one collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListIndexes {
    collection: CollectionName,
}

impl ListIndexes {
    /// Creates a list-indexes command after validating its collection name.
    pub fn new(collection: impl Into<String>) -> Result<Self> {
        Ok(Self {
            collection: CollectionName::new(collection)?,
        })
    }

    /// Returns the owning collection name.
    #[must_use]
    pub const fn collection(&self) -> &CollectionName {
        &self.collection
    }

    /// Consumes the command and returns the owning collection name.
    #[must_use]
    pub fn into_collection(self) -> CollectionName {
        self.collection
    }
}

/// One validated operation accepted by
/// [`DocumentDatabase`](super::DocumentDatabase).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Command {
    /// Creates a collection.
    CreateCollection(CreateCollection),
    /// Drops a collection and its documents.
    DropCollection(DropCollection),
    /// Lists collections in name order.
    ListCollections,
    /// Creates and builds a secondary index.
    CreateIndex(CreateIndex),
    /// Drops a secondary index and its keyspace.
    DropIndex(DropIndex),
    /// Lists all secondary indexes for one collection.
    ListIndexes(ListIndexes),
    /// Inserts one document.
    InsertOne(InsertOne),
    /// Gets one document by `_id`.
    Get(Get),
    /// Replaces one matching document.
    ReplaceOne(ReplaceOne),
    /// Updates one matching document.
    UpdateOne(UpdateOne),
    /// Deletes one matching document.
    DeleteOne(DeleteOne),
    /// Finds matching documents.
    Find(Find),
}

macro_rules! command_from {
    ($type:ty, $variant:ident) => {
        impl From<$type> for Command {
            fn from(command: $type) -> Self {
                Self::$variant(command)
            }
        }
    };
}

command_from!(CreateCollection, CreateCollection);
command_from!(DropCollection, DropCollection);
command_from!(CreateIndex, CreateIndex);
command_from!(DropIndex, DropIndex);
command_from!(ListIndexes, ListIndexes);
command_from!(InsertOne, InsertOne);
command_from!(Get, Get);
command_from!(ReplaceOne, ReplaceOne);
command_from!(UpdateOne, UpdateOne);
command_from!(DeleteOne, DeleteOne);
command_from!(Find, Find);

/// Result of inserting one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertOneResult {
    inserted_id: Value,
    document: Document,
}

impl InsertOneResult {
    pub(crate) fn new(inserted_id: Value, document: Document) -> Self {
        Self {
            inserted_id,
            document,
        }
    }

    /// Returns the inserted document's `_id`.
    #[must_use]
    pub const fn inserted_id(&self) -> &Value {
        &self.inserted_id
    }

    /// Returns the inserted document.
    #[must_use]
    pub const fn document(&self) -> &Document {
        &self.document
    }
}

/// Result of replacing one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceOneResult {
    matched_count: u64,
    modified_count: u64,
    document: Option<Document>,
}

impl ReplaceOneResult {
    pub(crate) const fn new(
        matched_count: u64,
        modified_count: u64,
        document: Option<Document>,
    ) -> Self {
        Self {
            matched_count,
            modified_count,
            document,
        }
    }

    /// Returns the number of matched documents.
    #[must_use]
    pub const fn matched_count(&self) -> u64 {
        self.matched_count
    }

    /// Returns the number of changed documents.
    #[must_use]
    pub const fn modified_count(&self) -> u64 {
        self.modified_count
    }

    /// Returns the replacement document, when one matched.
    #[must_use]
    pub const fn document(&self) -> Option<&Document> {
        self.document.as_ref()
    }
}

/// Result of updating or upserting one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateOneResult {
    matched_count: u64,
    modified_count: u64,
    upserted_id: Option<Value>,
    document: Option<Document>,
}

impl UpdateOneResult {
    pub(crate) const fn new(
        matched_count: u64,
        modified_count: u64,
        upserted_id: Option<Value>,
        document: Option<Document>,
    ) -> Self {
        Self {
            matched_count,
            modified_count,
            upserted_id,
            document,
        }
    }

    /// Returns the number of matched documents.
    #[must_use]
    pub const fn matched_count(&self) -> u64 {
        self.matched_count
    }

    /// Returns the number of changed documents.
    #[must_use]
    pub const fn modified_count(&self) -> u64 {
        self.modified_count
    }

    /// Returns the inserted `_id` when this operation upserted.
    #[must_use]
    pub const fn upserted_id(&self) -> Option<&Value> {
        self.upserted_id.as_ref()
    }

    /// Returns the resulting document, when one matched or was inserted.
    #[must_use]
    pub const fn document(&self) -> Option<&Document> {
        self.document.as_ref()
    }
}

/// Result of deleting at most one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteOneResult {
    deleted_count: u64,
    document: Option<Document>,
}

impl DeleteOneResult {
    pub(crate) const fn new(deleted_count: u64, document: Option<Document>) -> Self {
        Self {
            deleted_count,
            document,
        }
    }

    /// Returns the number of deleted documents.
    #[must_use]
    pub const fn deleted_count(&self) -> u64 {
        self.deleted_count
    }

    /// Returns the deleted document, when one matched.
    #[must_use]
    pub const fn document(&self) -> Option<&Document> {
        self.document.as_ref()
    }
}

/// A typed reply returned by
/// [`DocumentDatabase::execute`](super::DocumentDatabase::execute).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reply {
    /// The created collection metadata.
    CollectionCreated(CollectionMetadata),
    /// The dropped collection metadata.
    CollectionDropped(CollectionMetadata),
    /// All collections in name order.
    Collections(Vec<CollectionMetadata>),
    /// The created and ready index metadata.
    IndexCreated(IndexMetadata),
    /// The dropped index metadata.
    IndexDropped(IndexMetadata),
    /// All indexes for one collection in name order.
    Indexes(Vec<IndexMetadata>),
    /// The inserted document and identifier.
    Inserted(InsertOneResult),
    /// A document selected by `_id`, or `None` when absent.
    Document(Option<Document>),
    /// The replacement outcome.
    Replaced(ReplaceOneResult),
    /// The update or upsert outcome.
    Updated(UpdateOneResult),
    /// The deletion outcome.
    Deleted(DeleteOneResult),
    /// Matching documents after projection, sorting, and limiting.
    Found(Vec<Document>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_names_before_a_command_exists() {
        let error = CreateCollection::new("").expect_err("empty name must fail");
        assert!(matches!(
            error,
            Error::InvalidName {
                kind: "collection",
                ..
            }
        ));
    }

    #[test]
    fn rejects_missing_insert_id_and_empty_update_at_construction() {
        assert!(matches!(
            InsertOne::new("events", Document::new()),
            Err(Error::MissingId)
        ));
        assert!(matches!(
            UpdateOne::new("events", Filter::all(), Update::new()),
            Err(Error::EmptyUpdate)
        ));
    }

    #[test]
    fn validates_find_limits_at_construction() {
        assert!(matches!(
            FindOptions::new().with_limit(-1),
            Err(Error::InvalidCommand { .. })
        ));
        assert!(matches!(
            FindOptions::new().with_limit(
                i64::try_from(MAX_FIND_LIMIT)
                    .expect("maximum find limit must fit in i64 for boundary testing")
                    + 1,
            ),
            Err(Error::InvalidCommand { .. })
        ));
        assert_eq!(
            FindOptions::new()
                .with_limit(
                    i64::try_from(MAX_FIND_LIMIT)
                        .expect("maximum find limit must fit in i64 for boundary testing"),
                )
                .expect("maximum must be valid")
                .limit(),
            Some(MAX_FIND_LIMIT)
        );
        assert_eq!(
            FindOptions::new().effective_limit(MAX_FIND_LIMIT + 1),
            MAX_FIND_LIMIT
        );
        assert_eq!(FindOptions::new().effective_limit(7), 7);
        assert_eq!(
            FindOptions::new()
                .with_limit(9)
                .expect("explicit limit is valid")
                .effective_limit(7),
            9
        );
    }

    #[test]
    fn converts_typed_commands_without_losing_fields() {
        let command = Command::from(DropCollection::new("events").expect("valid name"));
        let Command::DropCollection(drop) = command else {
            panic!("wrong command variant");
        };
        assert_eq!(drop.name().as_str(), "events");
    }

    #[test]
    fn index_commands_exist_only_for_validated_names_and_definitions() {
        assert!(matches!(
            IndexDefinition::new("empty", []),
            Err(Error::InvalidIndexDefinition { .. })
        ));
        assert!(matches!(
            DropIndex::new("events", ""),
            Err(Error::InvalidName { kind: "index", .. })
        ));

        let definition = IndexDefinition::new(
            "by_time",
            [super::super::IndexField::descending("created_at").expect("valid path")],
        )
        .expect("valid definition");
        let create = CreateIndex::new("events", definition.clone()).expect("valid command");
        assert_eq!(create.collection().as_str(), "events");
        assert_eq!(create.definition(), &definition);
        assert!(matches!(Command::from(create), Command::CreateIndex(_)));

        let list = ListIndexes::new("events").expect("valid command");
        assert_eq!(list.collection().as_str(), "events");
        assert!(matches!(Command::from(list), Command::ListIndexes(_)));
    }
}
