//! Persistent database, collection, and validator catalog records.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use super::{
    CollectionId, DatabaseId, Document, Error, IndexDefinition, IndexField, IndexId, IndexMetadata,
    IndexName, IndexState, LogicalKey, LogicalKeyRange, Result, SortDirection, Value,
};
use crate::{ExpectedVersion, Record, Transaction};

const RECORD_VERSION: i64 = 1;
const FIRST_DATABASE_ID: u64 = 2;
const FIRST_COLLECTION_ID: u64 = 1;
const DATABASE_COUNTER: &[u8] = b"counter/database";
const FIRST_INDEX_ID: u64 = 1;
const COLLECTION_COUNTER: &[u8] = b"counter/collection";
const INDEX_COUNTER: &[u8] = b"counter/index";
const DATABASE_PREFIX: &[u8] = b"database/";
const COLLECTION_PREFIX: &[u8] = b"collection/";
const INDEX_PREFIX: &[u8] = b"index/";
const ALLOCATED_DATABASE_PREFIX: &[u8] = b"allocated/database/";
const ALLOCATED_COLLECTION_PREFIX: &[u8] = b"allocated/collection/";
const ALLOCATED_INDEX_PREFIX: &[u8] = b"allocated/index/";

/// A validated UTF-8 database name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseName(String);

/// A validated UTF-8 collection name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionName(String);

macro_rules! impl_name {
    ($name:ident, $kind:literal) => {
        impl $name {
            /// Creates a nonempty name.
            ///
            /// # Errors
            ///
            /// Returns [`Error::InvalidName`] when `name` is empty.
            pub fn new(name: impl Into<String>) -> Result<Self> {
                let name = name.into();
                if name.is_empty() {
                    return Err(Error::InvalidName {
                        kind: $kind,
                        name,
                        reason: "names must not be empty",
                    });
                }
                Ok(Self(name))
            }

            /// Returns the name as UTF-8 text.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consumes the name and returns its UTF-8 text.
            #[must_use]
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl TryFrom<String> for $name {
            type Error = Error;

            fn try_from(name: String) -> Result<Self> {
                Self::new(name)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = Error;

            fn try_from(name: &str) -> Result<Self> {
                Self::new(name)
            }
        }
    };
}

impl_name!(DatabaseName, "database");
impl_name!(CollectionName, "collection");

/// A BSON value category supported by persisted collection validators.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueKind {
    /// BSON null.
    Null,
    /// A boolean.
    Bool,
    /// A signed 64-bit integer.
    Int,
    /// An IEEE-754 binary64 value.
    Double,
    /// A UTF-8 string.
    String,
    /// Binary data.
    Binary,
    /// A millisecond UTC instant.
    DateTime,
    /// An array.
    Array,
    /// A nested document.
    Document,
}

impl ValueKind {
    /// Returns the stable catalog spelling for this value category.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool => "bool",
            Self::Int => "int",
            Self::Double => "double",
            Self::String => "string",
            Self::Binary => "binary",
            Self::DateTime => "date_time",
            Self::Array => "array",
            Self::Document => "document",
        }
    }

    fn of(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Bool,
            Value::Int(_) => Self::Int,
            Value::Double(_) => Self::Double,
            Value::String(_) => Self::String,
            Value::Binary(_) => Self::Binary,
            Value::DateTime(_) => Self::DateTime,
            Value::Array(_) => Self::Array,
            Value::Document(_) => Self::Document,
        }
    }

    fn parse(value: &str, record: &str) -> Result<Self> {
        match value {
            "null" => Ok(Self::Null),
            "bool" => Ok(Self::Bool),
            "int" => Ok(Self::Int),
            "double" => Ok(Self::Double),
            "string" => Ok(Self::String),
            "binary" => Ok(Self::Binary),
            "date_time" => Ok(Self::DateTime),
            "array" => Ok(Self::Array),
            "document" => Ok(Self::Document),
            other => Err(corrupt(
                record,
                format!("unknown validator value kind {other:?}"),
            )),
        }
    }
}

impl fmt::Display for ValueKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A persisted top-level document validator.
///
/// Required fields must exist. Fields with an expected kind are checked when
/// present. Fields not named by the validator remain allowed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Validator {
    required: BTreeSet<String>,
    expected: BTreeMap<String, ValueKind>,
}

impl Validator {
    /// Creates a validator from required fields and expected value kinds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Validation`] for a field name containing a zero byte or
    /// for a duplicate expected-field rule.
    pub fn new<R, RF, F, EF>(required: R, expected: F) -> Result<Self>
    where
        R: IntoIterator<Item = RF>,
        RF: Into<String>,
        F: IntoIterator<Item = (EF, ValueKind)>,
        EF: Into<String>,
    {
        let mut validator = Self::default();
        for field in required {
            let field = field.into();
            check_rule_field(&field)?;
            validator.required.insert(field);
        }
        for (field, kind) in expected {
            let field = field.into();
            check_rule_field(&field)?;
            if validator.expected.insert(field.clone(), kind).is_some() {
                return Err(Error::Validation {
                    field,
                    reason: "validator contains more than one expected-kind rule".into(),
                });
            }
        }
        Ok(validator)
    }

    /// Returns the required top-level fields in canonical UTF-8 byte order.
    pub fn required(&self) -> impl ExactSizeIterator<Item = &str> {
        self.required.iter().map(String::as_str)
    }

    /// Returns expected top-level field kinds in canonical UTF-8 byte order.
    pub fn expected(&self) -> impl ExactSizeIterator<Item = (&str, ValueKind)> {
        self.expected
            .iter()
            .map(|(field, kind)| (field.as_str(), *kind))
    }

    /// Checks one document against this validator.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Validation`] when a required field is absent or a
    /// present field has the wrong value kind.
    pub fn validate(&self, document: &Document) -> Result<()> {
        for field in &self.required {
            if document.get(field).is_none() {
                return Err(Error::Validation {
                    field: field.clone(),
                    reason: "required field is missing".into(),
                });
            }
        }
        for (field, expected) in &self.expected {
            let Some(value) = document.get(field) else {
                continue;
            };
            let actual = ValueKind::of(value);
            if actual != *expected {
                return Err(Error::Validation {
                    field: field.clone(),
                    reason: format!("expected {expected}, found {actual}"),
                });
            }
        }
        Ok(())
    }

    fn to_document(&self) -> Result<Document> {
        let mut expected = Document::new();
        for (field, kind) in &self.expected {
            expected.insert(field, Value::String(kind.as_str().into()))?;
        }
        Document::from_fields([
            ("expected".into(), Value::Document(expected)),
            (
                "required".into(),
                Value::Array(self.required.iter().cloned().map(Value::String).collect()),
            ),
        ])
        .map_err(Error::from)
    }

    fn from_document(document: &Document, record: &str) -> Result<Self> {
        require_fields(document, record, &["expected", "required"])?;
        let Value::Array(required) = field(document, record, "required")? else {
            return Err(corrupt(record, "validator required field is not an array"));
        };
        let Value::Document(expected) = field(document, record, "expected")? else {
            return Err(corrupt(
                record,
                "validator expected field is not a document",
            ));
        };

        let mut required_fields = Vec::with_capacity(required.len());
        for value in required {
            let Value::String(field) = value else {
                return Err(corrupt(record, "validator required entry is not a string"));
            };
            required_fields.push(field.clone());
        }
        let mut expected_fields = Vec::with_capacity(expected.len());
        for (field, value) in expected {
            let Value::String(kind) = value else {
                return Err(corrupt(record, "validator expected kind is not a string"));
            };
            expected_fields.push((field.clone(), ValueKind::parse(kind, record)?));
        }
        Self::new(required_fields, expected_fields)
    }
}

/// Persistent metadata for one collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectionMetadata {
    database_id: DatabaseId,
    id: CollectionId,
    name: CollectionName,
    validator: Option<Validator>,
}

impl CollectionMetadata {
    pub(crate) fn from_wire(
        database_id: DatabaseId,
        id: CollectionId,
        name: CollectionName,
        validator: Option<Validator>,
    ) -> Self {
        Self {
            database_id,
            id,
            name,
            validator,
        }
    }

    /// Returns the owning database identifier.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// Returns the stable collection identifier.
    #[must_use]
    pub const fn id(&self) -> CollectionId {
        self.id
    }

    /// Returns the collection name.
    #[must_use]
    pub const fn name(&self) -> &CollectionName {
        &self.name
    }

    /// Returns the persisted validator, if any.
    #[must_use]
    pub const fn validator(&self) -> Option<&Validator> {
        self.validator.as_ref()
    }
}

/// A typed handle to one persistent database catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Catalog {
    id: DatabaseId,
    name: DatabaseName,
}

impl Catalog {
    /// Returns the stable database identifier.
    #[must_use]
    pub const fn id(&self) -> DatabaseId {
        self.id
    }

    /// Returns the database name.
    #[must_use]
    pub const fn name(&self) -> &DatabaseName {
        &self.name
    }

    /// Stages creation of a database and its monotonic identifier allocation.
    ///
    /// The returned catalog becomes durable only when `transaction` commits.
    pub async fn create_database(
        transaction: &mut Transaction,
        name: DatabaseName,
    ) -> Result<Self> {
        let system = system_database_id()?;
        let record_name = named_record(DATABASE_PREFIX, name.as_str());
        let key = catalog_key(system, &record_name)?;
        if transaction.get(&key).await?.is_some() {
            return Err(Error::AlreadyExists {
                kind: "database",
                name: name.as_str().into(),
            });
        }
        let allocation = prepare_id_allocation(
            transaction,
            system,
            DATABASE_COUNTER,
            ALLOCATED_DATABASE_PREFIX,
            FIRST_DATABASE_ID,
            "database",
        )
        .await?;
        let id = DatabaseId::new(allocation.id)?;
        let record = database_document(id, &name)?.encode()?;
        allocation.stage(transaction);
        transaction.put(key, record, ExpectedVersion::Missing);
        Ok(Self { id, name })
    }

    /// Opens a database visible to the transaction snapshot.
    pub async fn open_database(transaction: &Transaction, name: &DatabaseName) -> Result<Self> {
        let record_name = named_record(DATABASE_PREFIX, name.as_str());
        let key = catalog_key(system_database_id()?, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "database",
                name: name.as_str().into(),
            })?;
        decode_database(&record_name, record.value(), Some(name))
    }

    /// Lists databases visible to the transaction snapshot.
    pub async fn list_databases(transaction: &Transaction) -> Result<Vec<Self>> {
        let system = system_database_id()?;
        let range = LogicalKeyRange::database(system);
        let entries = transaction.range(range.start(), range.end()).await?;
        let mut databases = Vec::new();
        for entry in entries {
            let (database, record_name) = catalog_record_name(entry.key())?;
            if database == system && record_name.starts_with(DATABASE_PREFIX) {
                databases.push(decode_database(&record_name, entry.record().value(), None)?);
            }
        }
        Ok(databases)
    }

    /// Stages removal of a database, its collection records, and its documents.
    ///
    /// Identifier allocation records remain, so dropped identifiers are never
    /// reused. All removals become visible atomically when the transaction
    /// commits.
    pub async fn drop_database(transaction: &mut Transaction, name: &DatabaseName) -> Result<Self> {
        let catalog = Self::open_database(transaction, name).await?;
        for collection in catalog.list_collections(transaction).await? {
            for index in catalog.list_indexes(transaction, &collection).await? {
                delete_index_entries(transaction, &index).await?;
            }
            delete_collection_documents(transaction, collection.id()).await?;
        }
        let range = LogicalKeyRange::database(catalog.id);
        for entry in transaction.range(range.start(), range.end()).await? {
            let (key, record) = entry.into_parts();
            transaction.delete(key, record_expected(&record));
        }
        let record_name = named_record(DATABASE_PREFIX, name.as_str());
        let key = catalog_key(system_database_id()?, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "database",
                name: name.as_str().into(),
            })?;
        transaction.delete(key, record_expected(&record));
        Ok(catalog)
    }

    /// Stages creation of a collection with an optional persisted validator.
    pub async fn create_collection(
        &self,
        transaction: &mut Transaction,
        name: CollectionName,
        validator: Option<Validator>,
    ) -> Result<CollectionMetadata> {
        self.ensure_active(transaction).await?;
        let record_name = named_record(COLLECTION_PREFIX, name.as_str());
        let key = catalog_key(self.id, &record_name)?;
        if transaction.get(&key).await?.is_some() {
            return Err(Error::AlreadyExists {
                kind: "collection",
                name: name.as_str().into(),
            });
        }
        let allocation = prepare_id_allocation(
            transaction,
            system_database_id()?,
            COLLECTION_COUNTER,
            ALLOCATED_COLLECTION_PREFIX,
            FIRST_COLLECTION_ID,
            "collection",
        )
        .await?;
        let metadata = CollectionMetadata {
            database_id: self.id,
            id: CollectionId::new(allocation.id)?,
            name,
            validator,
        };
        let record = collection_document(&metadata)?.encode()?;
        allocation.stage(transaction);
        transaction.put(key, record, ExpectedVersion::Missing);
        Ok(metadata)
    }

    /// Opens collection metadata visible to the transaction snapshot.
    pub async fn open_collection(
        &self,
        transaction: &Transaction,
        name: &CollectionName,
    ) -> Result<CollectionMetadata> {
        self.ensure_active(transaction).await?;
        let record_name = named_record(COLLECTION_PREFIX, name.as_str());
        let key = catalog_key(self.id, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "collection",
                name: name.as_str().into(),
            })?;
        decode_collection(self.id, &record_name, record.value(), Some(name))
    }

    /// Lists collection metadata visible to the transaction snapshot.
    pub async fn list_collections(
        &self,
        transaction: &Transaction,
    ) -> Result<Vec<CollectionMetadata>> {
        self.ensure_active(transaction).await?;
        let range = LogicalKeyRange::database(self.id);
        let entries = transaction.range(range.start(), range.end()).await?;
        let mut collections = Vec::new();
        for entry in entries {
            let (database, record_name) = catalog_record_name(entry.key())?;
            if database == self.id && record_name.starts_with(COLLECTION_PREFIX) {
                collections.push(decode_collection(
                    self.id,
                    &record_name,
                    entry.record().value(),
                    None,
                )?);
            }
        }
        collections.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(collections)
    }

    /// Stages a replacement for one collection's persisted validator.
    ///
    /// The metadata update uses the exact version read by this transaction, so
    /// a concurrent catalog change causes a commit conflict.
    pub async fn set_validator(
        &self,
        transaction: &mut Transaction,
        name: &CollectionName,
        validator: Option<Validator>,
    ) -> Result<CollectionMetadata> {
        let mut metadata = self.open_collection(transaction, name).await?;
        let record_name = named_record(COLLECTION_PREFIX, name.as_str());
        let key = catalog_key(self.id, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "collection",
                name: name.as_str().into(),
            })?;
        let expected = record_expected(&record);
        metadata.validator = validator;
        transaction.put(key, collection_document(&metadata)?.encode()?, expected);
        Ok(metadata)
    }

    /// Stages a new index in [`IndexState::Building`] with a never-reused ID.
    ///
    /// The name record, allocation marker, and monotonic collection-scoped
    /// counter use conditional writes in the same transaction.
    pub async fn create_index(
        &self,
        transaction: &mut Transaction,
        collection: &CollectionMetadata,
        definition: IndexDefinition,
    ) -> Result<IndexMetadata> {
        self.ensure_collection_active(transaction, collection)
            .await?;
        let record_name = index_record_name(collection.id, definition.name());
        let key = catalog_key(self.id, &record_name)?;
        if transaction.get(&key).await?.is_some() {
            return Err(Error::AlreadyExists {
                kind: "index",
                name: definition.name().as_str().into(),
            });
        }
        let allocation = prepare_id_allocation(
            transaction,
            system_database_id()?,
            INDEX_COUNTER,
            ALLOCATED_INDEX_PREFIX,
            FIRST_INDEX_ID,
            "index",
        )
        .await?;
        let metadata = IndexMetadata {
            collection_id: collection.id,
            id: IndexId::new(allocation.id)?,
            definition,
            state: IndexState::Building,
        };
        allocation.stage(transaction);
        transaction.put(
            key,
            index_document(&metadata)?.encode()?,
            ExpectedVersion::Missing,
        );
        Ok(metadata)
    }

    /// Opens one index visible to the transaction snapshot.
    pub async fn open_index(
        &self,
        transaction: &Transaction,
        collection: &CollectionMetadata,
        name: &IndexName,
    ) -> Result<IndexMetadata> {
        self.ensure_collection_active(transaction, collection)
            .await?;
        let record_name = index_record_name(collection.id, name);
        let key = catalog_key(self.id, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "index",
                name: name.as_str().into(),
            })?;
        decode_index(collection.id, &record_name, record.value(), Some(name))
    }

    /// Lists every durable index state for one collection in name order.
    pub async fn list_indexes(
        &self,
        transaction: &Transaction,
        collection: &CollectionMetadata,
    ) -> Result<Vec<IndexMetadata>> {
        self.ensure_collection_active(transaction, collection)
            .await?;
        let prefix = collection_scoped_record(INDEX_PREFIX, collection.id);
        let range = LogicalKeyRange::database(self.id);
        let entries = transaction.range(range.start(), range.end()).await?;
        let mut indexes = Vec::new();
        for entry in entries {
            let (database, record_name) = catalog_record_name(entry.key())?;
            if database == self.id && record_name.starts_with(&prefix) {
                indexes.push(decode_index(
                    collection.id,
                    &record_name,
                    entry.record().value(),
                    None,
                )?);
            }
        }
        indexes.sort_by(|left, right| left.name().cmp(right.name()));
        Ok(indexes)
    }

    /// Stages an exact-version lifecycle transition for one live index record.
    pub async fn set_index_state(
        &self,
        transaction: &mut Transaction,
        metadata: &IndexMetadata,
        state: IndexState,
    ) -> Result<IndexMetadata> {
        self.ensure_active(transaction).await?;
        if !valid_index_transition(metadata.state, state) {
            return Err(Error::InvalidIndexStateTransition {
                from: metadata.state.as_str(),
                to: state.as_str(),
            });
        }
        let key = index_record_key(self.id, metadata)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "index",
                name: metadata.name().as_str().into(),
            })?;
        let mut current = decode_live_index(metadata, &record)?;
        if !valid_index_transition(current.state, state) {
            return Err(Error::InvalidIndexStateTransition {
                from: current.state.as_str(),
                to: state.as_str(),
            });
        }
        if current.state == state {
            return Ok(current);
        }
        current.state = state;
        transaction.put(
            key,
            index_document(&current)?.encode()?,
            record_expected(&record),
        );
        Ok(current)
    }

    /// Stages exact-version removal of one live index catalog record.
    ///
    /// Its allocation marker and monotonic counter remain durable so the
    /// identifier can never be reused.
    pub async fn remove_index(
        &self,
        transaction: &mut Transaction,
        metadata: &IndexMetadata,
    ) -> Result<IndexMetadata> {
        self.ensure_active(transaction).await?;
        let key = index_record_key(self.id, metadata)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "index",
                name: metadata.name().as_str().into(),
            })?;
        let current = decode_live_index(metadata, &record)?;
        transaction.delete(key, record_expected(&record));
        Ok(current)
    }

    /// Stages removal of a collection record and every primary document it
    /// owns.
    pub async fn drop_collection(
        &self,
        transaction: &mut Transaction,
        name: &CollectionName,
    ) -> Result<CollectionMetadata> {
        let metadata = self.open_collection(transaction, name).await?;
        for index in self.list_indexes(transaction, &metadata).await? {
            delete_index_entries(transaction, &index).await?;
            self.remove_index(transaction, &index).await?;
        }
        delete_collection_documents(transaction, metadata.id).await?;
        let record_name = named_record(COLLECTION_PREFIX, name.as_str());
        let key = catalog_key(self.id, &record_name)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "collection",
                name: name.as_str().into(),
            })?;
        transaction.delete(key, record_expected(&record));
        Ok(metadata)
    }

    async fn ensure_collection_active(
        &self,
        transaction: &Transaction,
        metadata: &CollectionMetadata,
    ) -> Result<()> {
        self.ensure_active(transaction).await?;
        if metadata.database_id != self.id {
            return Err(Error::NotFound {
                kind: "collection",
                name: metadata.name.as_str().into(),
            });
        }
        let key = collection_record_key(metadata)?;
        let record = transaction
            .get(&key)
            .await?
            .ok_or_else(|| Error::NotFound {
                kind: "collection",
                name: metadata.name.as_str().into(),
            })?;
        decode_live_collection(metadata, &record)?;
        Ok(())
    }

    async fn ensure_active(&self, transaction: &Transaction) -> Result<()> {
        let active = Self::open_database(transaction, &self.name).await?;
        if active.id != self.id {
            return Err(Error::NotFound {
                kind: "database",
                name: self.name.as_str().into(),
            });
        }
        Ok(())
    }
}

pub(crate) fn collection_record_key(metadata: &CollectionMetadata) -> Result<Vec<u8>> {
    catalog_key(
        metadata.database_id,
        &named_record(COLLECTION_PREFIX, metadata.name.as_str()),
    )
}

pub(crate) fn decode_live_collection(
    metadata: &CollectionMetadata,
    record: &Record,
) -> Result<CollectionMetadata> {
    let record_name = named_record(COLLECTION_PREFIX, metadata.name.as_str());
    let current = decode_collection(
        metadata.database_id,
        &record_name,
        record.value(),
        Some(&metadata.name),
    )?;
    if current.id != metadata.id {
        return Err(Error::NotFound {
            kind: "collection",
            name: metadata.name.as_str().into(),
        });
    }
    Ok(current)
}

pub(crate) fn index_record_key(database: DatabaseId, metadata: &IndexMetadata) -> Result<Vec<u8>> {
    catalog_key(
        database,
        &index_record_name(metadata.collection_id, metadata.name()),
    )
}

pub(crate) fn decode_live_index(
    metadata: &IndexMetadata,
    record: &Record,
) -> Result<IndexMetadata> {
    let record_name = index_record_name(metadata.collection_id, metadata.name());
    let current = decode_index(
        metadata.collection_id,
        &record_name,
        record.value(),
        Some(metadata.name()),
    )?;
    if current.id != metadata.id {
        return Err(Error::NotFound {
            kind: "index",
            name: metadata.name().as_str().into(),
        });
    }
    if current.definition != metadata.definition {
        return Err(corrupt(
            record_label(&record_name),
            "index definition changed for a stable identifier",
        ));
    }
    Ok(current)
}

fn valid_index_transition(from: IndexState, to: IndexState) -> bool {
    from == to
        || matches!(
            (from, to),
            (
                IndexState::Building,
                IndexState::Ready | IndexState::Dropping
            ) | (IndexState::Ready, IndexState::Dropping)
        )
}

fn check_rule_field(field: &str) -> Result<()> {
    if field.as_bytes().contains(&0) {
        return Err(Error::Validation {
            field: field.into(),
            reason: "validator field names must not contain a zero byte".into(),
        });
    }
    Ok(())
}

fn system_database_id() -> Result<DatabaseId> {
    DatabaseId::new(1).map_err(Error::from)
}

fn named_record(prefix: &[u8], name: &str) -> Vec<u8> {
    let mut record = Vec::with_capacity(prefix.len() + name.len());
    record.extend_from_slice(prefix);
    record.extend_from_slice(name.as_bytes());
    record
}

fn collection_scoped_record(prefix: &[u8], collection: CollectionId) -> Vec<u8> {
    let id = collection.get().to_string();
    let mut record = Vec::with_capacity(prefix.len() + id.len() + 1);
    record.extend_from_slice(prefix);
    record.extend_from_slice(id.as_bytes());
    record.push(b'/');
    record
}

fn index_record_name(collection: CollectionId, name: &IndexName) -> Vec<u8> {
    let mut record = collection_scoped_record(INDEX_PREFIX, collection);
    record.extend_from_slice(name.as_str().as_bytes());
    record
}

fn allocated_record(prefix: &[u8], id: u64) -> Vec<u8> {
    let mut record = Vec::with_capacity(prefix.len() + 8);
    record.extend_from_slice(prefix);
    record.extend_from_slice(&id.to_be_bytes());
    record
}

fn catalog_key(database: DatabaseId, record: &[u8]) -> Result<Vec<u8>> {
    Ok(LogicalKey::CatalogRecord {
        database,
        record: record.to_vec(),
    }
    .encode()?
    .into_bytes())
}

fn catalog_record_name(key: &[u8]) -> Result<(DatabaseId, Vec<u8>)> {
    match LogicalKey::decode(key)? {
        LogicalKey::CatalogRecord { database, record } => Ok((database, record)),
        _ => Err(corrupt(
            "<key>",
            "non-catalog key appeared in catalog range",
        )),
    }
}

struct IdAllocation {
    id: u64,
    allocation_key: Vec<u8>,
    allocation_value: Vec<u8>,
    counter_key: Vec<u8>,
    counter_value: Vec<u8>,
    counter_expected: ExpectedVersion,
}

impl IdAllocation {
    fn stage(self, transaction: &mut Transaction) {
        transaction.put(
            self.allocation_key,
            self.allocation_value,
            ExpectedVersion::Missing,
        );
        transaction.put(self.counter_key, self.counter_value, self.counter_expected);
    }
}

async fn prepare_id_allocation(
    transaction: &Transaction,
    database: DatabaseId,
    counter_name: &[u8],
    allocated_prefix: &[u8],
    first: u64,
    kind: &'static str,
) -> Result<IdAllocation> {
    let counter_key = catalog_key(database, counter_name)?;
    let current = transaction.get(&counter_key).await?;
    let (id, counter_expected) = match current.as_ref() {
        Some(record) => (
            decode_counter(counter_name, record.value())?,
            record_expected(record),
        ),
        None => (first, ExpectedVersion::Missing),
    };
    let next = id.checked_add(1).ok_or(Error::IdExhausted { kind })?;
    Ok(IdAllocation {
        id,
        allocation_key: catalog_key(database, &allocated_record(allocated_prefix, id))?,
        allocation_value: allocation_document(kind, id)?.encode()?,
        counter_key,
        counter_value: counter_document(next)?.encode()?,
        counter_expected,
    })
}

pub(crate) fn record_expected(record: &Record) -> ExpectedVersion {
    record
        .version()
        .map_or(ExpectedVersion::Any, ExpectedVersion::Exact)
}

async fn delete_collection_documents(
    transaction: &mut Transaction,
    collection: CollectionId,
) -> Result<()> {
    let range = LogicalKeyRange::collection(collection);
    for entry in transaction.range(range.start(), range.end()).await? {
        let (key, record) = entry.into_parts();
        transaction.delete(key, record_expected(&record));
    }
    Ok(())
}

async fn delete_index_entries(
    transaction: &mut Transaction,
    metadata: &IndexMetadata,
) -> Result<()> {
    for range in [
        LogicalKeyRange::non_unique_index(metadata.id),
        LogicalKeyRange::unique_index(metadata.id),
    ] {
        for entry in transaction.range(range.start(), range.end()).await? {
            let (key, record) = entry.into_parts();
            transaction.delete(key, record_expected(&record));
        }
    }
    Ok(())
}

fn base_document(kind: &str) -> Result<Document> {
    Document::from_fields([
        ("kind".into(), Value::String(kind.into())),
        ("version".into(), Value::Int(RECORD_VERSION)),
    ])
    .map_err(Error::from)
}

fn counter_document(next: u64) -> Result<Document> {
    let next = i64::try_from(next).map_err(|_| Error::IdExhausted { kind: "catalog" })?;
    let mut document = base_document("counter")?;
    document.insert("next_id", Value::Int(next))?;
    Ok(document)
}

fn allocation_document(kind: &'static str, id: u64) -> Result<Document> {
    let id = i64::try_from(id).map_err(|_| Error::IdExhausted { kind })?;
    let mut document = base_document("allocation")?;
    document.insert("id", Value::Int(id))?;
    document.insert("id_kind", Value::String(kind.into()))?;
    Ok(document)
}

fn database_document(id: DatabaseId, name: &DatabaseName) -> Result<Document> {
    let id = i64::try_from(id.get()).map_err(|_| Error::IdExhausted { kind: "database" })?;
    let mut document = base_document("database")?;
    document.insert("id", Value::Int(id))?;
    document.insert("name", Value::String(name.as_str().into()))?;
    Ok(document)
}

fn collection_document(metadata: &CollectionMetadata) -> Result<Document> {
    let id =
        i64::try_from(metadata.id.get()).map_err(|_| Error::IdExhausted { kind: "collection" })?;
    let mut document = base_document("collection")?;
    document.insert("id", Value::Int(id))?;
    document.insert("name", Value::String(metadata.name.as_str().into()))?;
    document.insert(
        "validator",
        match &metadata.validator {
            Some(validator) => Value::Document(validator.to_document()?),
            None => Value::Null,
        },
    )?;
    Ok(document)
}

fn index_document(metadata: &IndexMetadata) -> Result<Document> {
    let id = i64::try_from(metadata.id.get()).map_err(|_| Error::IdExhausted { kind: "index" })?;
    let collection_id = i64::try_from(metadata.collection_id.get())
        .map_err(|_| Error::IdExhausted { kind: "collection" })?;
    let fields = metadata
        .definition
        .fields()
        .map(|field| {
            let mut document = Document::new();
            document.insert("path", Value::String(field.path().into()))?;
            let direction = match field.direction() {
                SortDirection::Ascending => "ascending",
                SortDirection::Descending => "descending",
            };
            document.insert("direction", Value::String(direction.into()))?;
            Ok(Value::Document(document))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut document = base_document("index")?;
    document.insert("id", Value::Int(id))?;
    document.insert("collection_id", Value::Int(collection_id))?;
    document.insert(
        "name",
        Value::String(metadata.definition.name().as_str().into()),
    )?;
    document.insert("fields", Value::Array(fields))?;
    document.insert("unique", Value::Bool(metadata.definition.unique()))?;
    document.insert("multikey", Value::Bool(metadata.definition.multikey()))?;
    document.insert("state", Value::String(metadata.state.as_str().into()))?;
    Ok(document)
}

fn decode_counter(record_name: &[u8], bytes: &[u8]) -> Result<u64> {
    let record = record_label(record_name);
    let document = Document::decode(bytes)?;
    require_record(
        &document,
        &record,
        "counter",
        &["kind", "next_id", "version"],
    )?;
    positive_int(&document, &record, "next_id")
}

fn decode_database(
    record_name: &[u8],
    bytes: &[u8],
    expected_name: Option<&DatabaseName>,
) -> Result<Catalog> {
    let record = record_label(record_name);
    let document = Document::decode(bytes)?;
    require_record(
        &document,
        &record,
        "database",
        &["id", "kind", "name", "version"],
    )?;
    let id = DatabaseId::new(positive_int(&document, &record, "id")?)?;
    let name = DatabaseName::new(string_field(&document, &record, "name")?.to_owned())?;
    if expected_name.is_some_and(|expected| expected != &name) {
        return Err(corrupt(
            &record,
            "database record name does not match its key",
        ));
    }
    Ok(Catalog { id, name })
}

fn decode_collection(
    database_id: DatabaseId,
    record_name: &[u8],
    bytes: &[u8],
    expected_name: Option<&CollectionName>,
) -> Result<CollectionMetadata> {
    let record = record_label(record_name);
    let document = Document::decode(bytes)?;
    require_record(
        &document,
        &record,
        "collection",
        &["id", "kind", "name", "validator", "version"],
    )?;
    let id = CollectionId::new(positive_int(&document, &record, "id")?)?;
    let name = CollectionName::new(string_field(&document, &record, "name")?.to_owned())?;
    if expected_name.is_some_and(|expected| expected != &name) {
        return Err(corrupt(
            &record,
            "collection record name does not match its key",
        ));
    }
    let validator = match field(&document, &record, "validator")? {
        Value::Null => None,
        Value::Document(validator) => Some(Validator::from_document(validator, &record)?),
        _ => {
            return Err(corrupt(
                &record,
                "collection validator is neither null nor a document",
            ));
        }
    };
    Ok(CollectionMetadata {
        database_id,
        id,
        name,
        validator,
    })
}

fn decode_index(
    collection_id: CollectionId,
    record_name: &[u8],
    bytes: &[u8],
    expected_name: Option<&IndexName>,
) -> Result<IndexMetadata> {
    let record = record_label(record_name);
    let document = Document::decode(bytes).map_err(|error| corrupt(&record, error.to_string()))?;
    require_record(
        &document,
        &record,
        "index",
        &[
            "collection_id",
            "fields",
            "id",
            "kind",
            "multikey",
            "name",
            "state",
            "unique",
            "version",
        ],
    )?;
    let stored_collection = CollectionId::new(positive_int(&document, &record, "collection_id")?)?;
    if stored_collection != collection_id {
        return Err(corrupt(
            &record,
            "index collection identifier does not match its key scope",
        ));
    }
    let id = IndexId::new(positive_int(&document, &record, "id")?)?;
    let name_text = string_field(&document, &record, "name")?;
    let name = IndexName::new(name_text.to_owned())
        .map_err(|error| corrupt(&record, error.to_string()))?;
    let prefix = collection_scoped_record(INDEX_PREFIX, collection_id);
    let key_name = record_name
        .strip_prefix(prefix.as_slice())
        .ok_or_else(|| corrupt(&record, "index record key has the wrong collection prefix"))?;
    let key_name = std::str::from_utf8(key_name)
        .map_err(|_| corrupt(&record, "index record key name is not UTF-8"))?;
    if key_name != name.as_str() || expected_name.is_some_and(|expected| expected != &name) {
        return Err(corrupt(&record, "index record name does not match its key"));
    }
    let Value::Array(stored_fields) = field(&document, &record, "fields")? else {
        return Err(corrupt(&record, "index fields are not an array"));
    };
    let mut fields = Vec::with_capacity(stored_fields.len());
    for (offset, stored_field) in stored_fields.iter().enumerate() {
        let Value::Document(stored_field) = stored_field else {
            return Err(corrupt(
                &record,
                format!("index field {offset} is not a document"),
            ));
        };
        require_fields(stored_field, &record, &["direction", "path"])?;
        let path = string_field(stored_field, &record, "path")?.to_owned();
        let direction = match string_field(stored_field, &record, "direction")? {
            "ascending" => SortDirection::Ascending,
            "descending" => SortDirection::Descending,
            direction => {
                return Err(corrupt(
                    &record,
                    format!("unsupported index direction {direction:?}"),
                ));
            }
        };
        fields.push(
            IndexField::new(path, direction)
                .map_err(|error| corrupt(&record, error.to_string()))?,
        );
    }
    let unique = bool_field(&document, &record, "unique")?;
    let multikey = bool_field(&document, &record, "multikey")?;
    let definition = IndexDefinition::new(name.as_str(), fields)
        .map_err(|error| corrupt(&record, error.to_string()))?
        .with_unique(unique)
        .with_multikey(multikey);
    let state = IndexState::parse(string_field(&document, &record, "state")?, &record)?;
    Ok(IndexMetadata {
        collection_id,
        id,
        definition,
        state,
    })
}

fn require_record(document: &Document, record: &str, kind: &str, fields: &[&str]) -> Result<()> {
    require_fields(document, record, fields)?;
    let Value::Int(version) = field(document, record, "version")? else {
        return Err(corrupt(record, "record version is not an integer"));
    };
    if *version != RECORD_VERSION {
        return Err(corrupt(
            record,
            format!("unsupported record version {version}"),
        ));
    }
    let Value::String(actual_kind) = field(document, record, "kind")? else {
        return Err(corrupt(record, "record kind is not a string"));
    };
    if actual_kind != kind {
        return Err(corrupt(
            record,
            format!("expected record kind {kind:?}, found {actual_kind:?}"),
        ));
    }
    Ok(())
}

fn require_fields(document: &Document, record: &str, fields: &[&str]) -> Result<()> {
    if document.len() != fields.len() || fields.iter().any(|field| document.get(field).is_none()) {
        return Err(corrupt(
            record,
            "record fields do not match the supported schema",
        ));
    }
    Ok(())
}

fn field<'a>(document: &'a Document, record: &str, name: &str) -> Result<&'a Value> {
    document
        .get(name)
        .ok_or_else(|| corrupt(record, format!("missing field {name:?}")))
}

fn string_field<'a>(document: &'a Document, record: &str, name: &str) -> Result<&'a str> {
    let Value::String(value) = field(document, record, name)? else {
        return Err(corrupt(record, format!("field {name:?} is not a string")));
    };
    Ok(value)
}

fn bool_field(document: &Document, record: &str, name: &str) -> Result<bool> {
    let Value::Bool(value) = field(document, record, name)? else {
        return Err(corrupt(record, format!("field {name:?} is not a boolean")));
    };
    Ok(*value)
}

fn positive_int(document: &Document, record: &str, name: &str) -> Result<u64> {
    let Value::Int(value) = field(document, record, name)? else {
        return Err(corrupt(record, format!("field {name:?} is not an integer")));
    };
    u64::try_from(*value)
        .ok()
        .filter(|value| *value != 0)
        .ok_or_else(|| corrupt(record, format!("field {name:?} is not a positive integer")))
}

fn record_label(record: &[u8]) -> String {
    String::from_utf8_lossy(record).into_owned()
}

fn corrupt(record: impl Into<String>, reason: impl Into<String>) -> Error {
    Error::CorruptCatalog {
        record: record.into(),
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
    use crate::{CommitError, Db, Options, TxnOptions};

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_catalog_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[compio::test]
    async fn create_drop_reopen_and_never_reuse_ids() {
        let dir = test_dir("lifecycle");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let database_name = DatabaseName::new("app").unwrap();
        let collection_name = CollectionName::new("events").unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, database_name.clone())
            .await
            .unwrap();
        let database_id = catalog.id();
        let first = catalog
            .create_collection(&mut transaction, collection_name.clone(), None)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let reopened = Catalog::open_database(&transaction, &database_name)
            .await
            .unwrap();
        assert_eq!(reopened.id(), database_id);
        assert_eq!(
            reopened
                .open_collection(&transaction, &collection_name)
                .await
                .unwrap()
                .id(),
            first.id(),
        );
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        reopened
            .drop_collection(&mut transaction, &collection_name)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let second = reopened
            .create_collection(&mut transaction, collection_name.clone(), None)
            .await
            .unwrap();
        assert!(second.id().get() > first.id().get());
        transaction.commit().await.unwrap();
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let reopened = Catalog::open_database(&transaction, &database_name)
            .await
            .unwrap();
        assert_eq!(
            reopened
                .open_collection(&transaction, &collection_name)
                .await
                .unwrap()
                .id(),
            second.id(),
        );
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        Catalog::drop_database(&mut transaction, &database_name)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let replacement = Catalog::create_database(&mut transaction, database_name)
            .await
            .unwrap();
        assert!(replacement.id().get() > database_id.get());
        transaction.commit().await.unwrap();
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn concurrent_same_name_creation_conflicts_atomically() {
        let dir = test_dir("concurrent");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let name = DatabaseName::new("same").unwrap();
        let mut left = db.begin(TxnOptions::default()).unwrap();
        let mut right = db.begin(TxnOptions::default()).unwrap();

        Catalog::create_database(&mut left, name.clone())
            .await
            .unwrap();
        Catalog::create_database(&mut right, name).await.unwrap();
        left.commit().await.unwrap();
        let error = right.commit().await.unwrap_err();
        assert!(matches!(error, CommitError::Conflict { .. }));

        let transaction = db.begin(TxnOptions::default()).unwrap();
        assert_eq!(
            Catalog::list_databases(&transaction).await.unwrap().len(),
            1
        );
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn old_and_unknown_catalog_record_versions_are_rejected() {
        let dir = test_dir("record_versions");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let system = system_database_id().unwrap();
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        for (name, version) in [("old", 0), ("future", RECORD_VERSION + 1)] {
            let record_name = named_record(DATABASE_PREFIX, name);
            let record = Document::from_fields([
                ("id".into(), Value::Int(10 + version)),
                ("kind".into(), Value::String("database".into())),
                ("name".into(), Value::String(name.into())),
                ("version".into(), Value::Int(version)),
            ])
            .unwrap()
            .encode()
            .unwrap();
            transaction.put(
                catalog_key(system, &record_name).unwrap(),
                record,
                ExpectedVersion::Missing,
            );
        }
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::default()).unwrap();
        for name in ["old", "future"] {
            let error = Catalog::open_database(&transaction, &DatabaseName::new(name).unwrap())
                .await
                .unwrap_err();
            assert!(matches!(error, Error::CorruptCatalog { .. }));
        }
        db.close().await.unwrap();
    }

    fn index_definition(name: &str) -> IndexDefinition {
        IndexDefinition::new(
            name,
            [
                IndexField::ascending("tenant").unwrap(),
                IndexField::descending("created_at").unwrap(),
            ],
        )
        .unwrap()
        .with_unique(true)
    }

    #[compio::test]
    async fn index_create_list_transition_drop_reopen_and_non_reuse() {
        let dir = test_dir("index_lifecycle");
        let database_name = DatabaseName::new("app").unwrap();
        let collection_name = CollectionName::new("events").unwrap();
        let index_name = IndexName::new("by_tenant_time").unwrap();
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::create_database(&mut transaction, database_name.clone())
            .await
            .unwrap();
        let collection = catalog
            .create_collection(&mut transaction, collection_name.clone(), None)
            .await
            .unwrap();
        let first = catalog
            .create_index(
                &mut transaction,
                &collection,
                index_definition(index_name.as_str()),
            )
            .await
            .unwrap();
        assert_eq!(first.state(), IndexState::Building);
        transaction.commit().await.unwrap();
        db.close().await.unwrap();

        let db = Db::open(&dir, Options::default()).await.unwrap();
        let transaction = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::open_database(&transaction, &database_name)
            .await
            .unwrap();
        let collection = catalog
            .open_collection(&transaction, &collection_name)
            .await
            .unwrap();
        let listed = catalog
            .list_indexes(&transaction, &collection)
            .await
            .unwrap();
        assert_eq!(listed, vec![first.clone()]);
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let ready = catalog
            .set_index_state(&mut transaction, &first, IndexState::Ready)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(ready.state(), IndexState::Ready);

        let transaction = db.begin(TxnOptions::default()).unwrap();
        let reopened = catalog
            .open_index(&transaction, &collection, &index_name)
            .await
            .unwrap();
        assert_eq!(reopened, ready);
        drop(transaction);

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let dropping = catalog
            .set_index_state(&mut transaction, &reopened, IndexState::Dropping)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        catalog
            .remove_index(&mut transaction, &dropping)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        let second = catalog
            .create_index(
                &mut transaction,
                &collection,
                index_definition(index_name.as_str()),
            )
            .await
            .unwrap();
        assert!(second.id().get() > first.id().get());
        transaction.commit().await.unwrap();
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn concurrent_same_index_name_creation_conflicts_atomically() {
        let dir = test_dir("concurrent_index");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut setup = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::create_database(&mut setup, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .create_collection(&mut setup, CollectionName::new("events").unwrap(), None)
            .await
            .unwrap();
        setup.commit().await.unwrap();

        let mut left = db.begin(TxnOptions::default()).unwrap();
        let mut right = db.begin(TxnOptions::default()).unwrap();
        catalog
            .create_index(&mut left, &collection, index_definition("same"))
            .await
            .unwrap();
        catalog
            .create_index(&mut right, &collection, index_definition("same"))
            .await
            .unwrap();
        left.commit().await.unwrap();
        assert!(matches!(
            right.commit().await.unwrap_err(),
            CommitError::Conflict { .. }
        ));
        let transaction = db.begin(TxnOptions::default()).unwrap();
        assert_eq!(
            catalog
                .list_indexes(&transaction, &collection)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(transaction);
        db.close().await.unwrap();
    }

    #[compio::test]
    async fn unknown_index_record_version_and_state_are_catalog_corruption() {
        let dir = test_dir("corrupt_index");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut setup = db.begin(TxnOptions::default()).unwrap();
        let catalog = Catalog::create_database(&mut setup, DatabaseName::new("app").unwrap())
            .await
            .unwrap();
        let collection = catalog
            .create_collection(&mut setup, CollectionName::new("events").unwrap(), None)
            .await
            .unwrap();
        setup.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::default()).unwrap();
        for (offset, name) in ["future", "bad_state"].into_iter().enumerate() {
            let metadata = IndexMetadata {
                collection_id: collection.id(),
                id: IndexId::new(100 + u64::try_from(offset).unwrap()).unwrap(),
                definition: index_definition(name),
                state: IndexState::Building,
            };
            let mut document = index_document(&metadata).unwrap();
            if name == "future" {
                document
                    .insert("version", Value::Int(RECORD_VERSION + 1))
                    .unwrap();
            } else {
                document
                    .insert("state", Value::String("unknown".into()))
                    .unwrap();
            }
            transaction.put(
                index_record_key(catalog.id(), &metadata).unwrap(),
                document.encode().unwrap(),
                ExpectedVersion::Missing,
            );
        }
        transaction.commit().await.unwrap();

        let transaction = db.begin(TxnOptions::default()).unwrap();
        for name in ["future", "bad_state"] {
            let error = catalog
                .open_index(&transaction, &collection, &IndexName::new(name).unwrap())
                .await
                .unwrap_err();
            assert!(matches!(error, Error::CorruptCatalog { .. }));
        }
        drop(transaction);
        db.close().await.unwrap();
    }
}
