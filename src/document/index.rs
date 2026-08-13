//! Validated secondary-index definitions and persistent metadata.

use std::fmt;

use super::{CollectionId, Error, IndexId, MAX_KEY_COMPONENT_BYTES, Result, SortDirection};

const MAX_INDEX_NAME_BYTES: usize = MAX_KEY_COMPONENT_BYTES - 27;

/// A validated secondary-index name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexName(String);

impl IndexName {
    /// Creates a nonempty index name that is safe to persist in the catalog.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidName`] when `name` is empty, contains a zero
    /// byte, or cannot fit in a catalog key.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let reason = if name.is_empty() {
            Some("names must not be empty")
        } else if name.as_bytes().contains(&0) {
            Some("names must not contain a zero byte")
        } else if name.len() > MAX_INDEX_NAME_BYTES {
            Some("name exceeds the catalog key limit")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(Error::InvalidName {
                kind: "index",
                name,
                reason,
            });
        }
        Ok(Self(name))
    }

    /// Returns the index name as UTF-8 text.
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

impl AsRef<str> for IndexName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for IndexName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl TryFrom<String> for IndexName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self> {
        Self::new(name)
    }
}

impl TryFrom<&str> for IndexName {
    type Error = Error;

    fn try_from(name: &str) -> Result<Self> {
        Self::new(name)
    }
}

/// One ordered dotted path in a compound secondary index.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IndexField {
    path: String,
    direction: SortDirection,
}

impl IndexField {
    /// Creates an ascending index field.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidIndexDefinition`] for an invalid index path.
    pub fn ascending(path: impl Into<String>) -> Result<Self> {
        Self::new(path, SortDirection::Ascending)
    }

    /// Creates a descending index field.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidIndexDefinition`] for an invalid index path.
    pub fn descending(path: impl Into<String>) -> Result<Self> {
        Self::new(path, SortDirection::Descending)
    }

    /// Creates an index field with an explicit direction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidIndexDefinition`] for a malformed dotted path or
    /// for the implicit primary-key path `_id`.
    pub fn new(path: impl Into<String>, direction: SortDirection) -> Result<Self> {
        let path = path.into();
        let reason = if path.is_empty() {
            Some("index path is empty")
        } else if path.as_bytes().contains(&0) {
            Some("index path contains a zero byte")
        } else if path.split('.').any(str::is_empty) {
            Some("index path contains an empty segment")
        } else if path == "_id" {
            Some("_id already has an implicit primary index")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(Error::InvalidIndexDefinition {
                reason: reason.into(),
            });
        }
        Ok(Self { path, direction })
    }

    /// Returns the dotted document path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the value ordering for this field.
    #[must_use]
    pub const fn direction(&self) -> SortDirection {
        self.direction
    }
}

/// A validated persistent secondary-index definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDefinition {
    name: IndexName,
    fields: Vec<IndexField>,
    unique: bool,
    multikey: bool,
}

impl IndexDefinition {
    /// Creates a named, nonempty compound index in field precedence order.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidName`] for an invalid index name. Returns
    /// [`Error::InvalidIndexDefinition`] when fields are empty, duplicated, or
    /// overlap through an ancestor path.
    pub fn new(
        name: impl Into<String>,
        fields: impl IntoIterator<Item = IndexField>,
    ) -> Result<Self> {
        let name = IndexName::new(name)?;
        let fields: Vec<_> = fields.into_iter().collect();
        if fields.is_empty() {
            return Err(Error::InvalidIndexDefinition {
                reason: "index field list is empty".into(),
            });
        }
        for (offset, field) in fields.iter().enumerate() {
            for prior in &fields[..offset] {
                if paths_overlap(prior.path(), field.path()) {
                    return Err(Error::InvalidIndexDefinition {
                        reason: format!(
                            "index paths {:?} and {:?} overlap",
                            prior.path(),
                            field.path(),
                        ),
                    });
                }
            }
        }
        Ok(Self {
            name,
            fields,
            unique: false,
            multikey: false,
        })
    }

    /// Marks whether distinct documents must have distinct generated tuples.
    #[must_use]
    pub fn with_unique(mut self, unique: bool) -> Self {
        self.unique = unique;
        self
    }

    /// Marks whether one array-valued field expands into one tuple per element.
    #[must_use]
    pub fn with_multikey(mut self, multikey: bool) -> Self {
        self.multikey = multikey;
        self
    }

    /// Returns the persisted index name.
    #[must_use]
    pub const fn name(&self) -> &IndexName {
        &self.name
    }

    /// Returns fields in compound-key precedence order.
    #[must_use]
    pub fn fields(&self) -> impl ExactSizeIterator<Item = &IndexField> {
        self.fields.iter()
    }

    /// Returns whether generated tuples must be unique across documents.
    #[must_use]
    pub const fn unique(&self) -> bool {
        self.unique
    }

    /// Returns whether one array-valued field expands into multiple tuples.
    #[must_use]
    pub const fn multikey(&self) -> bool {
        self.multikey
    }
}

/// The durable lifecycle state of a secondary index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IndexState {
    /// The index catalog record exists and its keyspace is being populated.
    Building,
    /// The complete index is available for query planning and maintenance.
    Ready,
    /// The index is unavailable while its keyspace and record are removed.
    Dropping,
}

impl IndexState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Building => "building",
            Self::Ready => "ready",
            Self::Dropping => "dropping",
        }
    }

    pub(crate) fn parse(state: &str, record: &str) -> Result<Self> {
        match state {
            "building" => Ok(Self::Building),
            "ready" => Ok(Self::Ready),
            "dropping" => Ok(Self::Dropping),
            _ => Err(Error::CorruptCatalog {
                record: record.into(),
                reason: format!("unsupported index state {state:?}"),
            }),
        }
    }
}

impl fmt::Display for IndexState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Persistent metadata for one secondary index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexMetadata {
    pub(crate) collection_id: CollectionId,
    pub(crate) id: IndexId,
    pub(crate) definition: IndexDefinition,
    pub(crate) state: IndexState,
}

impl IndexMetadata {
    /// Returns the owning collection identifier.
    #[must_use]
    pub const fn collection_id(&self) -> CollectionId {
        self.collection_id
    }

    /// Returns the stable, never-reused index identifier.
    #[must_use]
    pub const fn id(&self) -> IndexId {
        self.id
    }

    /// Returns the index name.
    #[must_use]
    pub const fn name(&self) -> &IndexName {
        self.definition.name()
    }

    /// Returns the complete persisted definition.
    #[must_use]
    pub const fn definition(&self) -> &IndexDefinition {
        &self.definition
    }

    /// Returns the durable lifecycle state.
    #[must_use]
    pub const fn state(&self) -> IndexState {
        self.state
    }
}

fn paths_overlap(left: &str, right: &str) -> bool {
    left == right
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('.'))
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_names_fields_and_overlaps() {
        assert!(matches!(
            IndexDefinition::new("", [IndexField::ascending("name").expect("valid path")]),
            Err(Error::InvalidName { kind: "index", .. })
        ));
        assert!(matches!(
            IndexDefinition::new("empty", []),
            Err(Error::InvalidIndexDefinition { .. })
        ));
        assert!(matches!(
            IndexField::ascending("_id"),
            Err(Error::InvalidIndexDefinition { .. })
        ));
        assert!(matches!(
            IndexDefinition::new(
                "overlap",
                [
                    IndexField::ascending("account").expect("valid path"),
                    IndexField::descending("account.name").expect("valid path"),
                ],
            ),
            Err(Error::InvalidIndexDefinition { .. })
        ));
    }

    #[test]
    fn preserves_compound_order_and_options() {
        let definition = IndexDefinition::new(
            "by_tenant_time",
            [
                IndexField::ascending("tenant").expect("valid path"),
                IndexField::descending("created_at").expect("valid path"),
            ],
        )
        .expect("valid definition")
        .with_unique(true)
        .with_multikey(true);

        assert_eq!(definition.name().as_str(), "by_tenant_time");
        assert_eq!(
            definition
                .fields()
                .map(|field| (field.path(), field.direction()))
                .collect::<Vec<_>>(),
            vec![
                ("tenant", SortDirection::Ascending),
                ("created_at", SortDirection::Descending),
            ]
        );
        assert!(definition.unique());
        assert!(definition.multikey());
    }
}
