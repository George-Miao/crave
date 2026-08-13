//! Session-scoped document cursors and result batches.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    num::NonZeroU64,
};

use super::{Document, Error, Result, SessionOptions};

/// Identifies one open cursor within a session.
///
/// Cursor identifiers are nonzero and are never reused by the session that
/// allocated them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CursorId(NonZeroU64);

impl CursorId {
    pub(crate) fn from_wire(value: u64) -> Result<Self> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or(Error::InvalidCommand {
                reason: "cursor identifier must be nonzero".into(),
            })
    }

    /// Returns the nonzero integer representation of this identifier.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for CursorId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.get().fmt(formatter)
    }
}

/// One ordered batch of documents returned by a session cursor.
///
/// A continuation identifier is present only when more documents remain. The
/// cursor is closed automatically when the final batch is returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorBatch {
    cursor_id: Option<CursorId>,
    documents: Vec<Document>,
}

impl CursorBatch {
    pub(crate) fn from_wire(cursor_id: Option<CursorId>, documents: Vec<Document>) -> Self {
        Self {
            cursor_id,
            documents,
        }
    }

    fn new(cursor_id: Option<CursorId>, documents: Vec<Document>) -> Self {
        Self::from_wire(cursor_id, documents)
    }

    /// Returns the cursor to use for the next batch, when more documents
    /// remain.
    #[must_use]
    pub const fn cursor_id(&self) -> Option<CursorId> {
        self.cursor_id
    }

    /// Returns this batch's documents in query-result order.
    #[must_use]
    pub fn documents(&self) -> &[Document] {
        &self.documents
    }

    /// Consumes the batch and returns its documents in query-result order.
    #[must_use]
    pub fn into_documents(self) -> Vec<Document> {
        self.documents
    }
}

#[derive(Debug)]
struct Entry {
    document: Document,
    encoded_bytes: usize,
}

#[derive(Debug)]
struct Cursor {
    entries: VecDeque<Entry>,
}

/// Owns every cursor installed for one reusable session.
#[derive(Debug)]
pub(crate) struct Cursors {
    next_id: Option<NonZeroU64>,
    open: BTreeMap<CursorId, Cursor>,
}

impl Cursors {
    pub(crate) fn new() -> Self {
        Self {
            next_id: NonZeroU64::new(1),
            open: BTreeMap::new(),
        }
    }

    pub(crate) fn open(
        &mut self,
        documents: Vec<Document>,
        batch_size: usize,
        options: SessionOptions,
    ) -> Result<CursorBatch> {
        validate_batch_size(batch_size, options.max_batch_documents())?;
        if documents.len() > options.max_cursor_result_documents() {
            return Err(Error::ResourceLimit {
                resource: "cursor result documents",
                actual: documents.len(),
                limit: options.max_cursor_result_documents(),
            });
        }

        let mut total_bytes = 0usize;
        let mut entries = VecDeque::with_capacity(documents.len());
        for document in documents {
            let encoded_bytes = document
                .encode()
                .map_err(|source| Error::Codec { source })?
                .len();
            let Some(actual) = total_bytes.checked_add(encoded_bytes) else {
                return Err(Error::ResourceLimit {
                    resource: "cursor result bytes",
                    actual: usize::MAX,
                    limit: options.max_cursor_result_bytes(),
                });
            };
            if actual > options.max_cursor_result_bytes() {
                return Err(Error::ResourceLimit {
                    resource: "cursor result bytes",
                    actual,
                    limit: options.max_cursor_result_bytes(),
                });
            }
            total_bytes = actual;
            entries.push_back(Entry {
                document,
                encoded_bytes,
            });
        }

        let documents = take_batch(&mut entries, batch_size, options.max_batch_bytes());
        if entries.is_empty() {
            return Ok(CursorBatch::new(None, documents));
        }
        if self.open.len() >= options.max_open_cursors() {
            return Err(Error::ResourceLimit {
                resource: "open cursors",
                actual: self.open.len().saturating_add(1),
                limit: options.max_open_cursors(),
            });
        }

        let id = self.allocate_id()?;
        self.open.insert(id, Cursor { entries });
        Ok(CursorBatch::new(Some(id), documents))
    }

    pub(crate) fn get_more(
        &mut self,
        id: CursorId,
        batch_size: usize,
        options: SessionOptions,
    ) -> Result<CursorBatch> {
        validate_batch_size(batch_size, options.max_batch_documents())?;
        let (documents, exhausted) = {
            let cursor = self.open.get_mut(&id).ok_or(Error::CursorNotFound { id })?;
            let documents = take_batch(&mut cursor.entries, batch_size, options.max_batch_bytes());
            (documents, cursor.entries.is_empty())
        };
        if exhausted {
            self.open.remove(&id);
            return Ok(CursorBatch::new(None, documents));
        }
        Ok(CursorBatch::new(Some(id), documents))
    }

    pub(crate) fn close(&mut self, id: CursorId) -> Result<()> {
        self.open
            .remove(&id)
            .map(|_| ())
            .ok_or(Error::CursorNotFound { id })
    }

    pub(crate) fn clear(&mut self) {
        self.open.clear();
    }

    fn allocate_id(&mut self) -> Result<CursorId> {
        let id = self.next_id.ok_or(Error::IdExhausted { kind: "cursor" })?;
        self.next_id = id.get().checked_add(1).and_then(NonZeroU64::new);
        Ok(CursorId(id))
    }
}

impl Default for Cursors {
    fn default() -> Self {
        Self::new()
    }
}

fn validate_batch_size(batch_size: usize, max_batch_documents: usize) -> Result<()> {
    if batch_size == 0 {
        return Err(Error::InvalidCommand {
            reason: "cursor batch size must be positive".into(),
        });
    }
    if batch_size > max_batch_documents {
        return Err(Error::InvalidCommand {
            reason: format!("cursor batch size cannot exceed session limit {max_batch_documents}"),
        });
    }
    Ok(())
}

fn take_batch(
    entries: &mut VecDeque<Entry>,
    max_documents: usize,
    max_bytes: usize,
) -> Vec<Document> {
    let mut documents = Vec::with_capacity(max_documents.min(entries.len()));
    let mut bytes = 0usize;
    while documents.len() < max_documents {
        let Some(front) = entries.front() else {
            break;
        };
        if !documents.is_empty() && bytes.saturating_add(front.encoded_bytes) > max_bytes {
            break;
        }
        let Some(entry) = entries.pop_front() else {
            break;
        };
        bytes = bytes.saturating_add(entry.encoded_bytes);
        documents.push(entry.document);
        if bytes > max_bytes {
            break;
        }
    }
    documents
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::document::Value;

    fn document(id: i64, payload: &str) -> Document {
        let mut document = Document::new();
        document
            .insert("_id", Value::Int(id))
            .expect("test field name is valid");
        document
            .insert("payload", Value::String(payload.into()))
            .expect("test field name is valid");
        document
    }

    fn options(
        max_result_documents: usize,
        max_result_bytes: usize,
        max_batch_documents: usize,
        max_batch_bytes: usize,
    ) -> SessionOptions {
        SessionOptions::new()
            .with_max_cursor_result_documents(max_result_documents)
            .expect("test result document limit is valid")
            .with_max_cursor_result_bytes(max_result_bytes)
            .expect("test result byte limit is valid")
            .with_max_batch_documents(max_batch_documents)
            .expect("test batch document limit is valid")
            .with_max_batch_bytes(max_batch_bytes)
            .expect("test batch byte limit is valid")
    }

    fn standard_options() -> SessionOptions {
        options(8, 1024 * 1024, 4, 1024 * 1024)
    }

    fn open(
        cursors: &mut Cursors,
        documents: Vec<Document>,
        batch_size: usize,
    ) -> Result<CursorBatch> {
        cursors.open(documents, batch_size, standard_options())
    }

    #[test]
    fn preserves_order_and_closes_on_exhaustion() {
        let expected = vec![document(1, "a"), document(2, "b"), document(3, "c")];
        let mut cursors = Cursors::new();
        let first = open(&mut cursors, expected.clone(), 1).expect("cursor opens");
        let id = first.cursor_id().expect("more results remain");
        assert_eq!(first.documents(), &expected[..1]);

        let second = cursors
            .get_more(id, 1, standard_options())
            .expect("second batch exists");
        assert_eq!(second.cursor_id(), Some(id));
        assert_eq!(second.documents(), &expected[1..2]);

        let last = cursors
            .get_more(id, 4, standard_options())
            .expect("last batch exists");
        assert_eq!(last.cursor_id(), None);
        assert_eq!(last.documents(), &expected[2..]);
        assert!(matches!(
            cursors.get_more(id, 1, standard_options()),
            Err(Error::CursorNotFound { .. })
        ));
    }

    #[test]
    fn rejects_invalid_batch_sizes_without_changing_cursor() {
        let mut cursors = Cursors::new();
        let first =
            open(&mut cursors, vec![document(1, "a"), document(2, "b")], 1).expect("cursor opens");
        let id = first.cursor_id().expect("more results remain");

        assert!(matches!(
            cursors.get_more(id, 0, standard_options()),
            Err(Error::InvalidCommand { .. })
        ));
        assert!(matches!(
            cursors.get_more(id, 5, standard_options()),
            Err(Error::InvalidCommand { .. })
        ));
        let last = cursors
            .get_more(id, 1, standard_options())
            .expect("invalid requests do not consume results");
        assert_eq!(last.documents(), &[document(2, "b")]);
    }

    #[test]
    fn applies_strict_byte_boundary_and_allows_one_oversized_document() {
        let first = document(1, "a");
        let second = document(2, "bb");
        let first_bytes = first.encode().expect("document encodes").len();
        let mut cursors = Cursors::new();
        let batch = cursors
            .open(
                vec![first.clone(), second.clone()],
                4,
                options(4, 1024 * 1024, 4, first_bytes),
            )
            .expect("cursor opens");
        assert_eq!(batch.documents(), &[first]);
        let id = batch.cursor_id().expect("second document remains");
        let last = cursors
            .get_more(id, 4, options(4, 1024 * 1024, 4, 1))
            .expect("one document may exceed the batch byte target");
        assert_eq!(last.documents(), &[second]);
        assert_eq!(last.cursor_id(), None);
    }

    #[test]
    fn rejects_result_limits_before_installing_a_cursor() {
        let documents = vec![document(1, "a"), document(2, "b")];
        let mut cursors = Cursors::new();
        assert!(matches!(
            cursors.open(
                documents.clone(),
                1,
                options(1, 1024 * 1024, 4, 1024 * 1024)
            ),
            Err(Error::ResourceLimit {
                resource: "cursor result documents",
                ..
            })
        ));
        assert!(matches!(
            cursors.open(documents, 1, options(4, 1, 4, 1024 * 1024)),
            Err(Error::ResourceLimit {
                resource: "cursor result bytes",
                ..
            })
        ));
    }

    #[test]
    fn rejects_an_open_cursor_over_the_limit_without_evicting_existing_state() {
        let options = standard_options()
            .with_max_open_cursors(1)
            .expect("test open cursor limit is valid");
        let mut cursors = Cursors::new();
        let first = cursors
            .open(vec![document(1, "a"), document(2, "b")], 1, options)
            .expect("first cursor opens");
        let id = first.cursor_id().expect("first cursor has more results");

        assert!(matches!(
            cursors.open(vec![document(3, "c"), document(4, "d")], 1, options,),
            Err(Error::ResourceLimit {
                resource: "open cursors",
                ..
            })
        ));
        let last = cursors
            .get_more(id, 1, options)
            .expect("existing cursor remains installed");
        assert_eq!(last.documents(), &[document(2, "b")]);
        assert_eq!(last.cursor_id(), None);
    }

    #[test]
    fn clearing_cursors_does_not_reuse_identifiers() {
        let mut cursors = Cursors::new();
        let first =
            open(&mut cursors, vec![document(1, "a"), document(2, "b")], 1).expect("cursor opens");
        let first_id = first.cursor_id().expect("more results remain");
        cursors.clear();
        let second =
            open(&mut cursors, vec![document(3, "c"), document(4, "d")], 1).expect("cursor opens");
        let second_id = second.cursor_id().expect("more results remain");
        assert!(second_id > first_id);
        assert!(matches!(
            cursors.close(first_id),
            Err(Error::CursorNotFound { .. })
        ));
    }
}
