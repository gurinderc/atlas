//! Transactional document repository backed by SQLite.

use std::str::FromStr;

use atlas_core::{CollectionId, DeletionState, Document, DocumentId, DocumentVersion, NodeId};
use chrono::{DateTime, Utc};
use rusqlite::{params, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde_json::Value;

use crate::error::{Result, StorageError};
use crate::schema::SqliteStore;

/// Repository for durable local document CRUD and collection queries.
pub struct DocumentRepository<'a> {
    store: &'a mut SqliteStore,
}

impl<'a> DocumentRepository<'a> {
    /// Creates a repository handle borrowing the given `SqliteStore`.
    pub fn new(store: &'a mut SqliteStore) -> Self {
        Self { store }
    }

    /// Inserts a new document transactionally (creating its collection if absent).
    pub fn insert(&mut self, doc: &Document) -> Result<()> {
        let tx = self
            .store
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_in_tx(&tx, doc)?;
        tx.commit()?;
        Ok(())
    }

    /// Retrieves a document by `(collection, id)`, returning `None` if absent.
    pub fn get(&self, collection: &CollectionId, id: &DocumentId) -> Result<Option<Document>> {
        get_in_conn(self.store.connection(), collection, id)
    }

    /// Updates an existing document transactionally.
    pub fn update(&mut self, doc: &Document) -> Result<()> {
        let tx = self
            .store
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        update_in_tx(&tx, doc)?;
        tx.commit()?;
        Ok(())
    }

    /// Marks a document as deleted and records a tombstone transactionally.
    pub fn delete(
        &mut self,
        collection: &CollectionId,
        id: &DocumentId,
        deleted_by: NodeId,
        deleted_at: DateTime<Utc>,
        logical_timestamp: u64,
        op_id: &str,
    ) -> Result<()> {
        let tx = self
            .store
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        delete_in_tx(
            &tx,
            collection,
            id,
            deleted_by,
            deleted_at,
            logical_timestamp,
            op_id,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Lists documents, optionally filtered by collection and inclusion of deleted docs.
    pub fn list(
        &self,
        collection: Option<&CollectionId>,
        include_deleted: bool,
    ) -> Result<Vec<Document>> {
        let conn = self.store.connection();
        match (collection, include_deleted) {
            (Some(col), true) => {
                let mut stmt = conn.prepare(
                    "SELECT collection_id, document_id, payload_json, created_at, created_by,
                            updated_at, updated_by, is_deleted, deleted_at, deleted_by,
                            revision, logical_timestamp, version_updated_by
                     FROM documents
                     WHERE collection_id = ?1
                     ORDER BY updated_at DESC, document_id ASC",
                )?;
                let rows = stmt.query_map(params![col.as_str()], row_to_document)?;
                collect_rows(rows)
            }
            (Some(col), false) => {
                let mut stmt = conn.prepare(
                    "SELECT collection_id, document_id, payload_json, created_at, created_by,
                            updated_at, updated_by, is_deleted, deleted_at, deleted_by,
                            revision, logical_timestamp, version_updated_by
                     FROM documents
                     WHERE collection_id = ?1 AND is_deleted = 0
                     ORDER BY updated_at DESC, document_id ASC",
                )?;
                let rows = stmt.query_map(params![col.as_str()], row_to_document)?;
                collect_rows(rows)
            }
            (None, true) => {
                let mut stmt = conn.prepare(
                    "SELECT collection_id, document_id, payload_json, created_at, created_by,
                            updated_at, updated_by, is_deleted, deleted_at, deleted_by,
                            revision, logical_timestamp, version_updated_by
                     FROM documents
                     ORDER BY collection_id ASC, updated_at DESC, document_id ASC",
                )?;
                let rows = stmt.query_map([], row_to_document)?;
                collect_rows(rows)
            }
            (None, false) => {
                let mut stmt = conn.prepare(
                    "SELECT collection_id, document_id, payload_json, created_at, created_by,
                            updated_at, updated_by, is_deleted, deleted_at, deleted_by,
                            revision, logical_timestamp, version_updated_by
                     FROM documents
                     WHERE is_deleted = 0
                     ORDER BY collection_id ASC, updated_at DESC, document_id ASC",
                )?;
                let rows = stmt.query_map([], row_to_document)?;
                collect_rows(rows)
            }
        }
    }

    /// Lists all known collection identifiers.
    pub fn list_collections(&self) -> Result<Vec<CollectionId>> {
        let mut stmt = self
            .store
            .connection()
            .prepare("SELECT collection_id FROM collections ORDER BY collection_id ASC")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut collections = Vec::new();
        for row in rows {
            collections.push(CollectionId::parse(row?)?);
        }
        Ok(collections)
    }
}

/// Inserts a document within an active SQLite transaction.
pub(crate) fn insert_in_tx(tx: &Transaction<'_>, doc: &Document) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO collections (collection_id, created_at) VALUES (?1, ?2)",
        params![doc.collection.as_str(), doc.created_at.to_rfc3339()],
    )?;
    let payload_json = serde_json::to_string(&doc.payload)?;
    tx.execute(
        "INSERT INTO documents (
            collection_id, document_id, payload_json,
            created_at, created_by, updated_at, updated_by,
            is_deleted, deleted_at, deleted_by,
            revision, logical_timestamp, version_updated_by
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            doc.collection.as_str(),
            doc.id.as_str(),
            payload_json,
            doc.created_at.to_rfc3339(),
            doc.created_by.to_string(),
            doc.updated_at.to_rfc3339(),
            doc.updated_by.to_string(),
            i32::from(doc.deletion.is_deleted),
            doc.deletion.deleted_at.map(|t| t.to_rfc3339()),
            doc.deletion.deleted_by.map(|n| n.to_string()),
            doc.version.revision as i64,
            doc.version.logical_timestamp as i64,
            doc.version.updated_by.to_string(),
        ],
    )?;
    Ok(())
}

/// Updates an existing document within an active SQLite transaction.
pub(crate) fn update_in_tx(tx: &Transaction<'_>, doc: &Document) -> Result<()> {
    let payload_json = serde_json::to_string(&doc.payload)?;
    let affected = tx.execute(
        "UPDATE documents SET
            payload_json = ?3,
            updated_at = ?4,
            updated_by = ?5,
            is_deleted = ?6,
            deleted_at = ?7,
            deleted_by = ?8,
            revision = ?9,
            logical_timestamp = ?10,
            version_updated_by = ?11
         WHERE collection_id = ?1 AND document_id = ?2",
        params![
            doc.collection.as_str(),
            doc.id.as_str(),
            payload_json,
            doc.updated_at.to_rfc3339(),
            doc.updated_by.to_string(),
            i32::from(doc.deletion.is_deleted),
            doc.deletion.deleted_at.map(|t| t.to_rfc3339()),
            doc.deletion.deleted_by.map(|n| n.to_string()),
            doc.version.revision as i64,
            doc.version.logical_timestamp as i64,
            doc.version.updated_by.to_string(),
        ],
    )?;
    if affected == 0 {
        return Err(StorageError::DocumentNotFound {
            collection: doc.collection.to_string(),
            document_id: doc.id.to_string(),
        });
    }
    Ok(())
}

/// Soft-deletes a document and upserts its tombstone within an active SQLite transaction.
pub(crate) fn delete_in_tx(
    tx: &Transaction<'_>,
    collection: &CollectionId,
    id: &DocumentId,
    deleted_by: NodeId,
    deleted_at: DateTime<Utc>,
    logical_timestamp: u64,
    op_id: &str,
) -> Result<()> {
    let deleted_at_str = deleted_at.to_rfc3339();
    let deleted_by_str = deleted_by.to_string();
    let affected = tx.execute(
        "UPDATE documents SET
            is_deleted = 1,
            deleted_at = ?3,
            deleted_by = ?4,
            updated_at = ?3,
            updated_by = ?4,
            revision = revision + 1,
            logical_timestamp = ?5,
            version_updated_by = ?4
         WHERE collection_id = ?1 AND document_id = ?2",
        params![
            collection.as_str(),
            id.as_str(),
            deleted_at_str,
            deleted_by_str,
            logical_timestamp as i64,
        ],
    )?;
    if affected == 0 {
        return Err(StorageError::DocumentNotFound {
            collection: collection.to_string(),
            document_id: id.to_string(),
        });
    }

    tx.execute(
        "INSERT INTO tombstones (collection_id, document_id, deleted_by, deleted_at, logical_timestamp, op_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(collection_id, document_id) DO UPDATE SET
            deleted_by = excluded.deleted_by,
            deleted_at = excluded.deleted_at,
            logical_timestamp = excluded.logical_timestamp,
            op_id = excluded.op_id",
        params![
            collection.as_str(),
            id.as_str(),
            deleted_by_str,
            deleted_at_str,
            logical_timestamp as i64,
            op_id,
        ],
    )?;
    Ok(())
}

pub(crate) fn get_in_conn(
    conn: &rusqlite::Connection,
    collection: &CollectionId,
    id: &DocumentId,
) -> Result<Option<Document>> {
    conn.query_row(
        "SELECT collection_id, document_id, payload_json, created_at, created_by,
                updated_at, updated_by, is_deleted, deleted_at, deleted_by,
                revision, logical_timestamp, version_updated_by
         FROM documents
         WHERE collection_id = ?1 AND document_id = ?2",
        params![collection.as_str(), id.as_str()],
        row_to_document,
    )
    .optional()
    .map_err(StorageError::from)
}

fn collect_rows<I>(rows: I) -> Result<Vec<Document>>
where
    I: Iterator<Item = rusqlite::Result<Document>>,
{
    let mut docs = Vec::new();
    for row in rows {
        docs.push(row?);
    }
    Ok(docs)
}

fn parse_dt(raw: String) -> rusqlite::Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(&raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(err))
        })
}

fn parse_node(raw: String) -> rusqlite::Result<NodeId> {
    NodeId::from_str(&raw).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(err))
    })
}

fn row_to_document(row: &Row<'_>) -> rusqlite::Result<Document> {
    let collection_str: String = row.get(0)?;
    let doc_id_str: String = row.get(1)?;
    let payload_str: String = row.get(2)?;
    let created_at_str: String = row.get(3)?;
    let created_by_str: String = row.get(4)?;
    let updated_at_str: String = row.get(5)?;
    let updated_by_str: String = row.get(6)?;
    let is_deleted_int: i32 = row.get(7)?;
    let deleted_at_str: Option<String> = row.get(8)?;
    let deleted_by_str: Option<String> = row.get(9)?;
    let revision: i64 = row.get(10)?;
    let logical_timestamp: i64 = row.get(11)?;
    let version_updated_by_str: String = row.get(12)?;

    let collection = CollectionId::parse(collection_str).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(err))
    })?;
    let id = DocumentId::parse(doc_id_str).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(err))
    })?;
    let payload: Value = serde_json::from_str(&payload_str).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, Box::new(err))
    })?;

    let deleted_at = deleted_at_str.map(parse_dt).transpose()?;
    let deleted_by = deleted_by_str.map(parse_node).transpose()?;

    Ok(Document {
        id,
        collection,
        payload,
        created_at: parse_dt(created_at_str)?,
        created_by: parse_node(created_by_str)?,
        updated_at: parse_dt(updated_at_str)?,
        updated_by: parse_node(updated_by_str)?,
        deletion: DeletionState {
            is_deleted: is_deleted_int != 0,
            deleted_at,
            deleted_by,
        },
        version: DocumentVersion {
            revision: revision as u64,
            logical_timestamp: logical_timestamp as u64,
            updated_by: parse_node(version_updated_by_str)?,
        },
    })
}
