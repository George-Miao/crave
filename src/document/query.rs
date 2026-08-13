//! Typed document filters, projection, and sorting.

use std::{cmp::Ordering, collections::BTreeMap};

use super::{Document, Error, Result, Value};

/// A logical document filter.
///
/// Empty conjunctions match every document. Empty disjunctions match no
/// document. Field predicates treat a missing path as distinct from BSON null.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Filter {
    /// Matches every document.
    All,
    /// Tests one document path.
    Predicate(Predicate),
    /// Matches when every child filter matches.
    And(Vec<Filter>),
    /// Matches when at least one child filter matches.
    Or(Vec<Filter>),
    /// Negates a child filter.
    Not(Box<Filter>),
}

impl Filter {
    /// Creates a filter that matches every document.
    #[must_use]
    pub const fn all() -> Self {
        Self::All
    }

    /// Creates an equality predicate.
    pub fn eq(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Predicate(Predicate::eq(path, value)?))
    }

    /// Creates a less-than predicate.
    pub fn lt(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Predicate(Predicate::lt(path, value)?))
    }

    /// Creates a less-than-or-equal predicate.
    pub fn lte(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Predicate(Predicate::lte(path, value)?))
    }

    /// Creates a greater-than predicate.
    pub fn gt(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Predicate(Predicate::gt(path, value)?))
    }

    /// Creates a greater-than-or-equal predicate.
    pub fn gte(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Predicate(Predicate::gte(path, value)?))
    }

    /// Creates a path-existence predicate.
    pub fn exists(path: impl Into<String>, exists: bool) -> Result<Self> {
        Ok(Self::Predicate(Predicate::exists(path, exists)?))
    }

    /// Creates a conjunction in the supplied evaluation order.
    #[must_use]
    pub fn and(filters: impl IntoIterator<Item = Filter>) -> Self {
        Self::And(filters.into_iter().collect())
    }

    /// Creates a disjunction in the supplied evaluation order.
    #[must_use]
    pub fn or(filters: impl IntoIterator<Item = Filter>) -> Self {
        Self::Or(filters.into_iter().collect())
    }

    /// Negates this filter.
    #[must_use]
    pub fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }

    /// Returns whether the complete filter matches `document`.
    #[must_use]
    pub fn matches(&self, document: &Document) -> bool {
        match self {
            Self::All => true,
            Self::Predicate(predicate) => predicate.matches(document),
            Self::And(filters) => filters.iter().all(|filter| filter.matches(document)),
            Self::Or(filters) => filters.iter().any(|filter| filter.matches(document)),
            Self::Not(filter) => !filter.matches(document),
        }
    }

    /// Returns equality fields when this filter can unambiguously seed an
    /// upsert document. Other predicate and logical forms return `None`.
    pub(crate) fn equality_fields(&self) -> Option<Vec<(&str, &Value)>> {
        let mut fields = Vec::new();
        self.collect_equality_fields(&mut fields).then_some(fields)
    }

    fn collect_equality_fields<'a>(&'a self, fields: &mut Vec<(&'a str, &'a Value)>) -> bool {
        match self {
            Self::All => true,
            Self::Predicate(Predicate::Eq { path, value }) => {
                fields.push((path, value));
                true
            }
            Self::And(filters) => filters
                .iter()
                .all(|filter| filter.collect_equality_fields(fields)),
            Self::Predicate(_) | Self::Or(_) | Self::Not(_) => false,
        }
    }
}

impl std::ops::Not for Filter {
    type Output = Self;

    fn not(self) -> Self::Output {
        self.negate()
    }
}

/// One typed predicate over a dotted document path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Predicate {
    /// Equal to a value.
    Eq { path: String, value: Value },
    /// Less than a value.
    Lt { path: String, value: Value },
    /// Less than or equal to a value.
    Lte { path: String, value: Value },
    /// Greater than a value.
    Gt { path: String, value: Value },
    /// Greater than or equal to a value.
    Gte { path: String, value: Value },
    /// Tests whether a path is present. A present null value exists.
    Exists { path: String, exists: bool },
}

impl Predicate {
    /// Creates an equality predicate.
    pub fn eq(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Eq {
            path: checked_path(path)?,
            value,
        })
    }

    /// Creates a less-than predicate.
    pub fn lt(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Lt {
            path: checked_path(path)?,
            value,
        })
    }

    /// Creates a less-than-or-equal predicate.
    pub fn lte(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Lte {
            path: checked_path(path)?,
            value,
        })
    }

    /// Creates a greater-than predicate.
    pub fn gt(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Gt {
            path: checked_path(path)?,
            value,
        })
    }

    /// Creates a greater-than-or-equal predicate.
    pub fn gte(path: impl Into<String>, value: Value) -> Result<Self> {
        Ok(Self::Gte {
            path: checked_path(path)?,
            value,
        })
    }

    /// Creates a path-existence predicate.
    pub fn exists(path: impl Into<String>, exists: bool) -> Result<Self> {
        Ok(Self::Exists {
            path: checked_path(path)?,
            exists,
        })
    }

    /// Returns the dotted path tested by this predicate.
    #[must_use]
    pub fn path(&self) -> &str {
        match self {
            Self::Eq { path, .. }
            | Self::Lt { path, .. }
            | Self::Lte { path, .. }
            | Self::Gt { path, .. }
            | Self::Gte { path, .. }
            | Self::Exists { path, .. } => path,
        }
    }

    /// Returns whether this predicate matches `document`.
    #[must_use]
    pub fn matches(&self, document: &Document) -> bool {
        let found = value_at(document, self.path());
        match self {
            Self::Exists { exists, .. } => found.is_some() == *exists,
            Self::Eq { value, .. } => found.is_some_and(|found| {
                values_match(found, value, |ordering| ordering == Ordering::Equal)
            }),
            Self::Lt { value, .. } => found.is_some_and(|found| {
                values_match(found, value, |ordering| ordering == Ordering::Less)
            }),
            Self::Lte { value, .. } => found.is_some_and(|found| {
                values_match(found, value, |ordering| ordering != Ordering::Greater)
            }),
            Self::Gt { value, .. } => found.is_some_and(|found| {
                values_match(found, value, |ordering| ordering == Ordering::Greater)
            }),
            Self::Gte { value, .. } => found.is_some_and(|found| {
                values_match(found, value, |ordering| ordering != Ordering::Less)
            }),
        }
    }
}

fn values_match(found: &Value, expected: &Value, matches: impl Fn(Ordering) -> bool) -> bool {
    if !matches!(expected, Value::Array(_))
        && let Value::Array(elements) = found
    {
        return elements
            .iter()
            .any(|element| matches(element.cmp(expected)));
    }
    matches(found.cmp(expected))
}

/// Projection mode and its selected dotted paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    mode: ProjectionMode,
    paths: Vec<String>,
    include_id: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProjectionMode {
    Include,
    Exclude,
}

impl Projection {
    /// Creates a projection from `(path, include)` specifications.
    ///
    /// Inclusion and exclusion cannot be mixed, except that `_id` may be
    /// excluded from an inclusion projection.
    pub fn new(specs: impl IntoIterator<Item = (impl Into<String>, bool)>) -> Result<Self> {
        let mut fields: BTreeMap<String, bool> = BTreeMap::new();
        for (path, include) in specs {
            let path: String = path.into();
            validate_path(&path)?;
            if fields.insert(path.clone(), include).is_some() {
                return Err(Error::InvalidProjection {
                    reason: "projection contains a duplicate path",
                });
            }
        }
        if fields.is_empty() {
            return Err(Error::InvalidProjection {
                reason: "projection is empty",
            });
        }

        let non_id_mode = fields
            .iter()
            .find_map(|(path, include)| (path != "_id").then_some(*include));
        if let Some(mode) = non_id_mode {
            if fields
                .iter()
                .any(|(path, include)| path != "_id" && *include != mode)
            {
                return Err(Error::InvalidProjection {
                    reason: "projection mixes inclusion and exclusion",
                });
            }
            if !mode && fields.get("_id") == Some(&true) {
                return Err(Error::InvalidProjection {
                    reason: "only _id exclusion may differ from the projection mode",
                });
            }
        }

        let mode = if non_id_mode.unwrap_or_else(|| fields["_id"]) {
            ProjectionMode::Include
        } else {
            ProjectionMode::Exclude
        };
        let include_id = fields.get("_id").copied().unwrap_or(true);
        let paths = fields
            .into_iter()
            .filter_map(|(path, include)| {
                (path != "_id" && include == (mode == ProjectionMode::Include)).then_some(path)
            })
            .collect();
        Ok(Self {
            mode,
            paths,
            include_id,
        })
    }

    /// Creates an inclusion projection. `_id` remains included by default.
    pub fn include(paths: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        Self::new(paths.into_iter().map(|path| (path, true)))
    }

    /// Creates an exclusion projection. `_id` remains included unless selected.
    pub fn exclude(paths: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        Self::new(paths.into_iter().map(|path| (path, false)))
    }

    pub(crate) const fn is_inclusion(&self) -> bool {
        matches!(self.mode, ProjectionMode::Include)
    }

    pub(crate) fn paths(&self) -> &[String] {
        &self.paths
    }

    pub(crate) const fn includes_id(&self) -> bool {
        self.include_id
    }

    /// Applies this projection to a clone, leaving the source unchanged.
    pub(crate) fn apply(&self, source: &Document) -> Result<Document> {
        match self.mode {
            ProjectionMode::Include => self.apply_inclusion(source),
            ProjectionMode::Exclude => self.apply_exclusion(source),
        }
    }

    fn apply_inclusion(&self, source: &Document) -> Result<Document> {
        let mut projected = Document::new();
        if self.include_id
            && let Some(id) = source.get("_id")
        {
            projected.insert("_id", id.clone())?;
        }
        for path in &self.paths {
            if let Some(value) = source.get_dotted(path) {
                insert_projected(&mut projected, path, value.clone())?;
            }
        }
        Ok(projected)
    }

    fn apply_exclusion(&self, source: &Document) -> Result<Document> {
        let mut projected = source.clone();
        if !self.include_id {
            projected.remove("_id");
        }
        for path in &self.paths {
            remove_projected(&mut projected, path);
        }
        Ok(projected)
    }
}

/// Direction of one sort field.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SortDirection {
    /// Lowest values first.
    #[default]
    Ascending,
    /// Highest values first.
    Descending,
}

/// One dotted path in a multi-field sort.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SortField {
    path: String,
    direction: SortDirection,
}

impl SortField {
    /// Creates an ascending sort field.
    pub fn ascending(path: impl Into<String>) -> Result<Self> {
        Self::new(path, SortDirection::Ascending)
    }

    /// Creates a descending sort field.
    pub fn descending(path: impl Into<String>) -> Result<Self> {
        Self::new(path, SortDirection::Descending)
    }

    /// Creates a sort field with an explicit direction.
    pub fn new(path: impl Into<String>, direction: SortDirection) -> Result<Self> {
        Ok(Self {
            path: checked_path(path)?,
            direction,
        })
    }

    /// Returns the dotted path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the sort direction.
    #[must_use]
    pub const fn direction(&self) -> SortDirection {
        self.direction
    }
}

/// A validated, nonempty stable multi-field sort.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Sort {
    fields: Vec<SortField>,
}

impl Sort {
    /// Creates a nonempty sort specification.
    pub fn new(fields: impl IntoIterator<Item = SortField>) -> Result<Self> {
        let fields: Vec<_> = fields.into_iter().collect();
        if fields.is_empty() {
            return Err(Error::InvalidSort {
                reason: "sort is empty",
            });
        }
        let mut seen = BTreeMap::new();
        for field in &fields {
            if seen.insert(field.path(), ()).is_some() {
                return Err(Error::InvalidSort {
                    reason: "sort contains a duplicate path",
                });
            }
            if field.path() == "_id" && field.path() != fields.last().map_or("", SortField::path) {
                return Err(Error::InvalidSort {
                    reason: "_id must be the final sort field",
                });
            }
        }
        Ok(Self { fields })
    }

    /// Returns sort fields in precedence order.
    pub fn fields(&self) -> impl ExactSizeIterator<Item = &SortField> {
        self.fields.iter()
    }

    pub(crate) fn compare(&self, left: &Document, right: &Document) -> Ordering {
        for field in &self.fields {
            let ordering = compare_path(left, right, field.path());
            let ordering = match field.direction() {
                SortDirection::Ascending => ordering,
                SortDirection::Descending => ordering.reverse(),
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        if self.fields.iter().any(|field| field.path() == "_id") {
            Ordering::Equal
        } else {
            compare_path(left, right, "_id")
        }
    }
}

fn compare_path(left: &Document, right: &Document, path: &str) -> Ordering {
    match (value_at(left, path), value_at(right, path)) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left), Some(right)) => left.cmp(right),
    }
}

fn checked_path(path: impl Into<String>) -> Result<String> {
    let path = path.into();
    validate_path(&path)?;
    Ok(path)
}

fn validate_path(path: &str) -> Result<()> {
    let reason = if path.is_empty() {
        Some("path is empty")
    } else if path.as_bytes().contains(&0) {
        Some("path contains a zero byte")
    } else if path.split('.').any(str::is_empty) {
        Some("path contains an empty segment")
    } else {
        None
    };
    if let Some(reason) = reason {
        return Err(Error::InvalidQueryPath {
            path: path.into(),
            reason,
        });
    }
    Ok(())
}

fn value_at<'a>(document: &'a Document, path: &str) -> Option<&'a Value> {
    document.get_dotted(path)
}

fn insert_projected(document: &mut Document, path: &str, value: Value) -> Result<()> {
    let Some((first, rest)) = path.split_once('.') else {
        document.insert(path, value)?;
        return Ok(());
    };
    if document.get(first).is_none() {
        document.insert(first, Value::Document(Document::new()))?;
    }
    let Some(Value::Document(child)) = document.get_mut(first) else {
        // An included ancestor already represents the complete source subtree.
        return Ok(());
    };
    insert_projected(child, rest, value)
}

fn remove_projected(document: &mut Document, path: &str) {
    let Some((first, rest)) = path.split_once('.') else {
        document.remove(path);
        return;
    };
    if let Some(Value::Document(child)) = document.get_mut(first) {
        remove_projected(child, rest);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document() -> Document {
        let nested = Document::from_fields([
            ("null".into(), Value::Null),
            ("score".into(), Value::Int(4)),
        ])
        .unwrap();
        Document::from_fields([
            ("_id".into(), Value::Int(2)),
            (
                "array".into(),
                Value::Array(vec![Value::Int(1), Value::Int(5)]),
            ),
            ("nested".into(), Value::Document(nested)),
            ("name".into(), Value::String("Ada".into())),
        ])
        .unwrap()
    }

    #[test]
    fn predicates_distinguish_missing_null_and_follow_dotted_paths() {
        let document = document();
        assert!(
            Filter::eq("nested.null", Value::Null)
                .unwrap()
                .matches(&document)
        );
        assert!(
            !Filter::eq("missing", Value::Null)
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::exists("nested.null", true)
                .unwrap()
                .matches(&document)
        );
        assert!(Filter::exists("missing", false).unwrap().matches(&document));
        assert!(
            Filter::gte("nested.score", Value::Int(4))
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::lt("nested.score", Value::Int(5))
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::lte("nested.score", Value::Int(4))
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::gt("nested.score", Value::Int(3))
                .unwrap()
                .matches(&document)
        );
    }

    #[test]
    fn scalar_predicates_match_array_elements_but_array_equality_is_exact() {
        let document = document();
        assert!(
            Filter::eq("array", Value::Int(5))
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::gt("array", Value::Int(4))
                .unwrap()
                .matches(&document)
        );
        assert!(
            Filter::eq("array", Value::Array(vec![Value::Int(1), Value::Int(5)]),)
                .unwrap()
                .matches(&document)
        );
        assert!(
            !Filter::eq("array", Value::Array(vec![Value::Int(5), Value::Int(1)]),)
                .unwrap()
                .matches(&document)
        );
    }

    #[test]
    fn logical_filters_compose_with_defined_empty_truth() {
        let document = document();
        let score = Filter::eq("nested.score", Value::Int(4)).unwrap();
        let name = Filter::eq("name", Value::String("Ada".into())).unwrap();
        assert!(Filter::and([score.clone(), name.clone()]).matches(&document));
        assert!(Filter::or([Filter::eq("x", Value::Int(1)).unwrap(), name]).matches(&document));
        assert!((!Filter::eq("x", Value::Int(1)).unwrap()).matches(&document));
        assert!(Filter::and([]).matches(&document));
        assert!(!Filter::or([]).matches(&document));
    }

    #[test]
    fn inclusion_projection_builds_nested_copy_and_preserves_id() {
        let source = document();
        let projection = Projection::include(["nested.score"]).unwrap();
        let projected = projection.apply(&source).unwrap();
        assert_eq!(projected.get("_id"), Some(&Value::Int(2)));
        assert_eq!(
            projected.get_path(&["nested", "score"]),
            Some(&Value::Int(4))
        );
        assert_eq!(projected.get_path(&["nested", "null"]), None);
        assert_eq!(source, document());
    }

    #[test]
    fn projection_allows_only_id_exception_and_exclusion_does_not_mutate() {
        let source = document();
        let projection = Projection::new([("nested.null", true), ("_id", false)]).unwrap();
        let projected = projection.apply(&source).unwrap();
        assert_eq!(projected.get("_id"), None);
        assert_eq!(projected.get_path(&["nested", "null"]), Some(&Value::Null));
        assert!(Projection::new([("name", true), ("nested", false)]).is_err());

        let projection = Projection::exclude(["nested.score"]).unwrap();
        let projected = projection.apply(&source).unwrap();
        assert_eq!(projected.get_path(&["nested", "score"]), None);
        assert_eq!(projected.get_path(&["nested", "null"]), Some(&Value::Null));
        assert_eq!(source, document());
    }

    #[test]
    fn sort_uses_mixed_directions_missing_and_id_ties() {
        let sort = Sort::new([
            SortField::ascending("group").unwrap(),
            SortField::descending("score").unwrap(),
        ])
        .unwrap();
        let make = |id, group: Option<&str>, score| {
            let mut document = Document::from_fields([
                ("_id".into(), Value::Int(id)),
                ("score".into(), Value::Int(score)),
            ])
            .unwrap();
            if let Some(group) = group {
                document
                    .insert("group", Value::String(group.into()))
                    .unwrap();
            }
            document
        };
        let mut documents = [
            make(3, Some("a"), 9),
            make(2, Some("a"), 9),
            make(4, Some("a"), 1),
            make(1, None, 2),
        ];
        documents.sort_by(|left, right| sort.compare(left, right));
        let ids: Vec<_> = documents
            .iter()
            .map(|document| document.get("_id").unwrap().clone())
            .collect();
        assert_eq!(
            ids,
            [Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)]
        );
        assert!(
            Sort::new([
                SortField::ascending("_id").unwrap(),
                SortField::ascending("score").unwrap(),
            ])
            .is_err(),
        );
    }
}
