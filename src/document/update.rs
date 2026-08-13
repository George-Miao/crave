//! Typed single-document update operators.

use std::collections::BTreeSet;

use super::{Document, Error, Result, Value};

/// One field update in an [`Update`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateOperator {
    /// Replaces or creates a field value.
    Set {
        /// The dotted document path.
        path: String,
        /// The value to store.
        value: Value,
    },
    /// Removes a field if it exists.
    Unset {
        /// The dotted document path.
        path: String,
    },
    /// Adds a numeric operand to a numeric field, or creates a missing field.
    Increment {
        /// The dotted document path.
        path: String,
        /// The numeric operand.
        operand: Value,
    },
    /// Sets a field only when the update creates an upsert document.
    SetOnInsert {
        /// The dotted document path.
        path: String,
        /// The value to store on insertion.
        value: Value,
    },
}

impl UpdateOperator {
    fn path(&self) -> &str {
        match self {
            Self::Set { path, .. }
            | Self::Unset { path }
            | Self::Increment { path, .. }
            | Self::SetOnInsert { path, .. } => path,
        }
    }

    fn can_provide_id(&self) -> bool {
        matches!(self, Self::SetOnInsert { path, .. } if path == "_id")
    }
}

/// A validated set of nonconflicting field updates.
///
/// Dotted paths traverse documents only. An update rejects duplicate paths and
/// ancestor/descendant pairs because their result would otherwise depend on
/// operator order. `_id` is immutable; only `set_on_insert("_id", value)` may
/// provide an identifier for a new upsert document.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Update {
    operators: Vec<UpdateOperator>,
    paths: BTreeSet<String>,
}

impl Update {
    /// Creates an empty update.
    ///
    /// Executing or applying an empty update returns [`Error::EmptyUpdate`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            operators: Vec::new(),
            paths: BTreeSet::new(),
        }
    }

    /// Builds and validates an update from typed operators.
    pub fn from_operators(operators: impl IntoIterator<Item = UpdateOperator>) -> Result<Self> {
        let mut update = Self::new();
        for operator in operators {
            update.push(operator)?;
        }
        update.require_nonempty()?;
        Ok(update)
    }

    /// Adds a set operation.
    pub fn set(mut self, path: impl Into<String>, value: Value) -> Result<Self> {
        self.push(UpdateOperator::Set {
            path: path.into(),
            value,
        })?;
        Ok(self)
    }

    /// Adds an unset operation.
    pub fn unset(mut self, path: impl Into<String>) -> Result<Self> {
        self.push(UpdateOperator::Unset { path: path.into() })?;
        Ok(self)
    }

    /// Adds a numeric increment operation.
    pub fn increment(mut self, path: impl Into<String>, operand: Value) -> Result<Self> {
        self.push(UpdateOperator::Increment {
            path: path.into(),
            operand,
        })?;
        Ok(self)
    }

    /// Adds a value that is written only when an upsert inserts a document.
    pub fn set_on_insert(mut self, path: impl Into<String>, value: Value) -> Result<Self> {
        self.push(UpdateOperator::SetOnInsert {
            path: path.into(),
            value,
        })?;
        Ok(self)
    }

    /// Returns the update operators in construction order.
    pub fn operators(&self) -> impl ExactSizeIterator<Item = &UpdateOperator> {
        self.operators.iter()
    }

    /// Returns whether this update has no operators.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.operators.is_empty()
    }

    pub(crate) fn apply(&self, document: &Document, inserting: bool) -> Result<Document> {
        self.require_nonempty()?;
        let mut result = document.clone();
        for operator in &self.operators {
            match operator {
                UpdateOperator::Set { path, value } => {
                    set_path(&mut result, path, value.clone())?;
                }
                UpdateOperator::Unset { path } => {
                    unset_path(&mut result, path)?;
                }
                UpdateOperator::Increment { path, operand } => {
                    increment_path(&mut result, path, operand)?;
                }
                UpdateOperator::SetOnInsert { path, value } if inserting => {
                    if path == "_id" {
                        set_insert_id(&mut result, value)?;
                    } else {
                        set_path(&mut result, path, value.clone())?;
                    }
                }
                UpdateOperator::SetOnInsert { .. } => {}
            }
        }
        Ok(result)
    }

    pub(crate) fn insert_id(&self) -> Option<&Value> {
        self.operators.iter().find_map(|operator| match operator {
            UpdateOperator::SetOnInsert { path, value } if path == "_id" => Some(value),
            _ => None,
        })
    }

    fn push(&mut self, operator: UpdateOperator) -> Result<()> {
        let path = operator.path();
        validate_path(path)?;
        if (path == "_id" || path.starts_with("_id.")) && !operator.can_provide_id() {
            return Err(Error::ImmutableId);
        }
        if let UpdateOperator::Increment { operand, .. } = &operator
            && !matches!(operand, Value::Int(_) | Value::Double(_))
        {
            return Err(Error::NonNumericIncrement { path: path.into() });
        }
        if let Some(conflict) = self.paths.iter().find(|other| paths_conflict(other, path)) {
            return Err(Error::ConflictingUpdatePaths {
                first: conflict.clone(),
                second: path.into(),
            });
        }
        self.paths.insert(path.into());
        self.operators.push(operator);
        Ok(())
    }

    fn require_nonempty(&self) -> Result<()> {
        if self.is_empty() {
            return Err(Error::EmptyUpdate);
        }
        Ok(())
    }
}

fn validate_path(path: &str) -> Result<()> {
    if path.is_empty() {
        return Err(Error::InvalidUpdatePath {
            path: path.into(),
            reason: "path is empty",
        });
    }
    if path.as_bytes().contains(&0) {
        return Err(Error::InvalidUpdatePath {
            path: path.into(),
            reason: "path contains a zero byte",
        });
    }
    if path.split('.').any(str::is_empty) {
        return Err(Error::InvalidUpdatePath {
            path: path.into(),
            reason: "path contains an empty segment",
        });
    }
    Ok(())
}

fn paths_conflict(left: &str, right: &str) -> bool {
    let mut left = left.split('.');
    let mut right = right.split('.');
    loop {
        match (left.next(), right.next()) {
            (Some(left), Some(right)) if left == right => {}
            (None, _) | (_, None) => return true,
            _ => return false,
        }
    }
}

fn set_path(document: &mut Document, path: &str, value: Value) -> Result<()> {
    set_nested(document, path, value, path)
}

fn set_nested(
    document: &mut Document,
    path: &str,
    leaf_value: Value,
    full_path: &str,
) -> Result<()> {
    let Some((first, rest)) = path.split_once('.') else {
        document.insert(path, leaf_value)?;
        return Ok(());
    };
    if document.get(first).is_none() {
        document.insert(first, Value::Document(Document::new()))?;
    }
    let Some(parent) = document.get_mut(first) else {
        return Err(Error::InvalidUpdatePath {
            path: full_path.into(),
            reason: "created parent field is missing",
        });
    };
    let Value::Document(child) = parent else {
        return Err(Error::InvalidUpdatePath {
            path: full_path.into(),
            reason: "path traverses a non-document value",
        });
    };
    set_nested(child, rest, leaf_value, full_path)
}

fn unset_path(document: &mut Document, path: &str) -> Result<()> {
    unset_nested(document, path, path)
}

fn unset_nested(document: &mut Document, path: &str, full_path: &str) -> Result<()> {
    let Some((first, rest)) = path.split_once('.') else {
        document.remove(path);
        return Ok(());
    };
    let Some(value) = document.get_mut(first) else {
        return Ok(());
    };
    let Value::Document(child) = value else {
        return Err(Error::InvalidUpdatePath {
            path: full_path.into(),
            reason: "path traverses a non-document value",
        });
    };
    unset_nested(child, rest, full_path)
}

fn increment_path(document: &mut Document, path: &str, operand: &Value) -> Result<()> {
    increment_nested(document, path, operand, path)
}

fn increment_nested(
    document: &mut Document,
    path: &str,
    operand: &Value,
    full_path: &str,
) -> Result<()> {
    let Some((first, rest)) = path.split_once('.') else {
        let next = match document.get(path) {
            None => operand.clone(),
            Some(Value::Int(current)) => match operand {
                Value::Int(operand) => {
                    Value::Int(current.checked_add(*operand).ok_or_else(|| {
                        Error::IncrementOverflow {
                            path: full_path.into(),
                        }
                    })?)
                }
                Value::Double(operand) => Value::Double((*current as f64) + *operand),
                _ => {
                    return Err(Error::NonNumericIncrement {
                        path: full_path.into(),
                    });
                }
            },
            Some(Value::Double(current)) => match operand {
                Value::Int(operand) => Value::Double(*current + (*operand as f64)),
                Value::Double(operand) => Value::Double(*current + *operand),
                _ => {
                    return Err(Error::NonNumericIncrement {
                        path: full_path.into(),
                    });
                }
            },
            Some(_) => {
                return Err(Error::NonNumericIncrement {
                    path: full_path.into(),
                });
            }
        };
        document.insert(path, next)?;
        return Ok(());
    };
    if document.get(first).is_none() {
        document.insert(first, Value::Document(Document::new()))?;
    }
    let Some(value) = document.get_mut(first) else {
        return Err(Error::InvalidUpdatePath {
            path: full_path.into(),
            reason: "created parent field is missing",
        });
    };
    let Value::Document(child) = value else {
        return Err(Error::InvalidUpdatePath {
            path: full_path.into(),
            reason: "path traverses a non-document value",
        });
    };
    increment_nested(child, rest, operand, full_path)
}

fn set_insert_id(document: &mut Document, id: &Value) -> Result<()> {
    match document.get("_id") {
        Some(current) if current != id => Err(Error::ImmutableId),
        Some(_) => Ok(()),
        None => {
            document.insert("_id", id.clone())?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Document {
        Document::from_fields(fields.into_iter().map(|(name, value)| (name.into(), value))).unwrap()
    }

    #[test]
    fn applies_every_operator_and_nested_paths() {
        let source = document([
            ("_id", Value::Int(1)),
            (
                "profile",
                Value::Document(document([
                    ("name", Value::String("old".into())),
                    ("visits", Value::Int(2)),
                ])),
            ),
            ("obsolete", Value::Bool(true)),
        ]);
        let update = Update::new()
            .set("profile.name", Value::String("new".into()))
            .unwrap()
            .unset("obsolete")
            .unwrap()
            .increment("profile.visits", Value::Int(3))
            .unwrap()
            .set_on_insert("created", Value::Bool(true))
            .unwrap();

        let updated = update.apply(&source, false).unwrap();
        assert_eq!(
            updated.get_path(&["profile", "name"]),
            Some(&Value::String("new".into()))
        );
        assert_eq!(
            updated.get_path(&["profile", "visits"]),
            Some(&Value::Int(5))
        );
        assert_eq!(updated.get("obsolete"), None);
        assert_eq!(updated.get("created"), None);

        let inserted = update.apply(&source, true).unwrap();
        assert_eq!(inserted.get("created"), Some(&Value::Bool(true)));
    }

    #[test]
    fn creates_missing_nested_documents_and_increment_fields() {
        let source = document([("_id", Value::Int(1))]);
        let update = Update::new()
            .set("profile.name", Value::String("Ada".into()))
            .unwrap()
            .increment("profile.visits", Value::Int(1))
            .unwrap();

        let result = update.apply(&source, false).unwrap();
        assert_eq!(
            result.get_path(&["profile", "name"]),
            Some(&Value::String("Ada".into()))
        );
        assert_eq!(
            result.get_path(&["profile", "visits"]),
            Some(&Value::Int(1))
        );
    }

    #[test]
    fn rejects_empty_conflicting_invalid_and_id_updates() {
        assert!(matches!(
            Update::new().apply(&Document::new(), false),
            Err(Error::EmptyUpdate)
        ));
        let conflict = Update::new()
            .set("profile", Value::Document(Document::new()))
            .unwrap()
            .unset("profile.name")
            .unwrap_err();
        assert!(matches!(conflict, Error::ConflictingUpdatePaths { .. }));
        assert!(matches!(
            Update::new().unset("profile..name"),
            Err(Error::InvalidUpdatePath { .. })
        ));
        assert!(matches!(
            Update::new().set("_id", Value::Int(2)),
            Err(Error::ImmutableId)
        ));
    }

    #[test]
    fn rejects_increment_type_and_overflow() {
        assert!(matches!(
            Update::new().increment("count", Value::String("one".into())),
            Err(Error::NonNumericIncrement { .. })
        ));
        let source = document([("_id", Value::Int(1)), ("count", Value::Int(i64::MAX))]);
        let update = Update::new().increment("count", Value::Int(1)).unwrap();
        assert!(matches!(
            update.apply(&source, false),
            Err(Error::IncrementOverflow { .. })
        ));
        let nonnumeric = document([
            ("_id", Value::Int(1)),
            ("count", Value::String("one".into())),
        ]);
        assert!(matches!(
            update.apply(&nonnumeric, false),
            Err(Error::NonNumericIncrement { .. })
        ));
    }

    #[test]
    fn idempotent_set_keeps_document_equal() {
        let source = document([("_id", Value::Int(1)), ("active", Value::Bool(true))]);
        let update = Update::new().set("active", Value::Bool(true)).unwrap();
        assert_eq!(update.apply(&source, false).unwrap(), source);
    }

    #[test]
    fn set_on_insert_can_supply_but_not_change_id() {
        let update = Update::new()
            .set_on_insert("_id", Value::String("created".into()))
            .unwrap();
        let inserted = update.apply(&Document::new(), true).unwrap();
        assert_eq!(inserted.get("_id"), Some(&Value::String("created".into())));
        let existing = document([("_id", Value::String("other".into()))]);
        assert!(matches!(
            update.apply(&existing, true),
            Err(Error::ImmutableId)
        ));
    }
}
