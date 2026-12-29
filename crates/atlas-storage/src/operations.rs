//! Append-only durable operation log backed by SQLite.

use std::collections::BTreeMap;
use std::str::FromStr;

use atlas_core::{
    CollectionId, DocumentId, NodeId, Operation, OperationId, OperationKind, VersionVector,
};
use chrono::{DateTime, Utc};
use rusqlite::{params, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde_json::Value;

use crate::error::{Result, StorageError};
use crate::schema::SqliteStore;

/// Append-only log of immutable mutation operations.
pub struct OperationLog<'a> {
    store: &'a mut SqliteStore,
}

impl<'a> OperationLog<'a> {
    /// Creates an operation log handle borrowing the given `SqliteStore`.
    pub fn new(store: &'a mut SqliteStore) -> Self {
        Self { store }
    }

    /// Appends an operation durably within an immediate transaction.
    /// Returns `StorageError::DuplicateOperation` if the operation ID or `(origin_node, sequence)` already exists.
    pub fn append(&mut self, op: &Operation) -> Result<()> {
        let tx = self
            .store
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        append_in_tx(&tx, op)?;
        tx.commit()?;
        Ok(())
    }

    /// Returns whether an operation with `op_id` has already been persisted.
    pub fn exists(&self, op_id: OperationId) -> Result<bool> {
        exists_in_conn(self.store.connection(), op_id)
    }

    /// Retrieves a single operation by ID.
    pub fn get(&self, op_id: OperationId) -> Result<Option<Operation>> {
        self.store
            .connection()
            .query_row(
                "SELECT op_id, origin_node, sequence, logical_timestamp,
                        collection_id, document_id, op_kind, payload_json,
                        dependencies_json, created_at
                 FROM operations
                 WHERE op_id = ?1",
                params![op_id.to_string()],
                row_to_operation,
            )
            .optional()
            .map_err(StorageError::from)
    }

    /// Lists operations originating from `origin_node` with `sequence > after_sequence`,
    /// ordered by ascending `sequence`.
    pub fn list_by_origin_after(
        &self,
        origin_node: NodeId,
        after_sequence: u64,
        limit: Option<usize>,
    ) -> Result<Vec<Operation>> {
        let limit_val = limit.map(|l| l as i64).unwrap_or(-1);
        let mut stmt = self.store.connection().prepare(
            "SELECT op_id, origin_node, sequence, logical_timestamp,
                    collection_id, document_id, op_kind, payload_json,
                    dependencies_json, created_at
             FROM operations
             WHERE origin_node = ?1 AND sequence > ?2
             ORDER BY sequence ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![origin_node.to_string(), after_sequence as i64, limit_val],
            row_to_operation,
        )?;
        collect_ops(rows)
    }

    /// Lists all operations in causal/logical order, optionally filtered by origin node or collection.
    pub fn list(
        &self,
        origin_node: Option<NodeId>,
        collection: Option<&CollectionId>,
        limit: Option<usize>,
    ) -> Result<Vec<Operation>> {
        let limit_val = limit.map(|l| l as i64).unwrap_or(-1);
        let conn = self.store.connection();
        match (origin_node, collection) {
            (Some(node), Some(col)) => {
                let mut stmt = conn.prepare(
                    "SELECT op_id, origin_node, sequence, logical_timestamp,
                            collection_id, document_id, op_kind, payload_json,
                            dependencies_json, created_at
                     FROM operations
                     WHERE origin_node = ?1 AND collection_id = ?2
                     ORDER BY logical_timestamp ASC, origin_node ASC, sequence ASC
                     LIMIT ?3",
                )?;
                let rows = stmt.query_map(
                    params![node.to_string(), col.as_str(), limit_val],
                    row_to_operation,
                )?;
                collect_ops(rows)
            }
            (Some(node), None) => {
                let mut stmt = conn.prepare(
                    "SELECT op_id, origin_node, sequence, logical_timestamp,
                            collection_id, document_id, op_kind, payload_json,
                            dependencies_json, created_at
                     FROM operations
                     WHERE origin_node = ?1
                     ORDER BY sequence ASC
                     LIMIT ?2",
                )?;
                let rows =
                    stmt.query_map(params![node.to_string(), limit_val], row_to_operation)?;
                collect_ops(rows)
            }
            (None, Some(col)) => {
                let mut stmt = conn.prepare(
                    "SELECT op_id, origin_node, sequence, logical_timestamp,
                            collection_id, document_id, op_kind, payload_json,
                            dependencies_json, created_at
                     FROM operations
                     WHERE collection_id = ?1
                     ORDER BY logical_timestamp ASC, origin_node ASC, sequence ASC
                     LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![col.as_str(), limit_val], row_to_operation)?;
                collect_ops(rows)
            }
            (None, None) => {
                let mut stmt = conn.prepare(
                    "SELECT op_id, origin_node, sequence, logical_timestamp,
                            collection_id, document_id, op_kind, payload_json,
                            dependencies_json, created_at
                     FROM operations
                     ORDER BY logical_timestamp ASC, origin_node ASC, sequence ASC
                     LIMIT ?1",
                )?;
                let rows = stmt.query_map(params![limit_val], row_to_operation)?;
                collect_ops(rows)
            }
        }
    }

    /// Lists operations for a specific document in causal/logical order.
    pub fn list_for_document(
        &self,
        collection: &CollectionId,
        document_id: &DocumentId,
    ) -> Result<Vec<Operation>> {
        let mut stmt = self.store.connection().prepare(
            "SELECT op_id, origin_node, sequence, logical_timestamp,
                    collection_id, document_id, op_kind, payload_json,
                    dependencies_json, created_at
             FROM operations
             WHERE collection_id = ?1 AND document_id = ?2
             ORDER BY logical_timestamp ASC, origin_node ASC, sequence ASC",
        )?;
        let rows = stmt.query_map(
            params![collection.as_str(), document_id.as_str()],
            row_to_operation,
        )?;
        collect_ops(rows)
    }

    /// Computes the current version vector across all persisted operations.
    pub fn version_vector(&self) -> Result<VersionVector> {
        let mut stmt = self
            .store
            .connection()
            .prepare("SELECT origin_node, MAX(sequence) FROM operations GROUP BY origin_node")?;
        let rows = stmt.query_map([], |row| {
            let node_str: String = row.get(0)?;
            let max_seq: i64 = row.get(1)?;
            Ok((node_str, max_seq as u64))
        })?;
        let mut vv = VersionVector::new();
        for row in rows {
            let (node_str, seq) = row?;
            let node_id = NodeId::from_str(&node_str)?;
            vv.observe(node_id, seq);
        }
        Ok(vv)
    }

    /// Returns the highest logical timestamp observed in the operation log (0 if empty).
    pub fn max_logical_timestamp(&self) -> Result<u64> {
        let ts: Option<i64> = self.store.connection().query_row(
            "SELECT MAX(logical_timestamp) FROM operations",
            [],
            |row| row.get(0),
        )?;
        Ok(ts.unwrap_or(0) as u64)
    }
}

pub(crate) fn exists_in_conn(conn: &rusqlite::Connection, op_id: OperationId) -> Result<bool> {
    let found: Option<i32> = conn
        .query_row(
            "SELECT 1 FROM operations WHERE op_id = ?1 LIMIT 1",
            params![op_id.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

pub(crate) fn append_in_tx(tx: &Transaction<'_>, op: &Operation) -> Result<()> {
    let op_id_str = op.id().to_string();
    let origin_str = op.origin_node().to_string();
    let existing: Option<i32> = tx
        .query_row(
            "SELECT 1 FROM operations WHERE op_id = ?1 OR (origin_node = ?2 AND sequence = ?3) LIMIT 1",
            params![op_id_str, origin_str, op.sequence() as i64],
            |row| row.get(0),
        )
        .optional()?;

    if existing.is_some() {
        return Err(StorageError::DuplicateOperation(op_id_str));
    }

    let payload_json = match op.kind() {
        OperationKind::Create { payload } | OperationKind::Update { payload } => {
            Some(serde_json::to_string(payload)?)
        }
        OperationKind::Delete => None,
    };
    let deps_json = serde_json::to_string(op.dependencies())?;
    let received_at = Utc::now().to_rfc3339();

    tx.execute(
        "INSERT INTO operations (
            op_id, origin_node, sequence, logical_timestamp,
            collection_id, document_id, op_kind, payload_json,
            dependencies_json, created_at, received_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            op_id_str,
            origin_str,
            op.sequence() as i64,
            op.logical_timestamp() as i64,
            op.collection().as_str(),
            op.document_id().as_str(),
            op.kind().kind_name(),
            payload_json,
            deps_json,
            op.created_at().to_rfc3339(),
            received_at,
        ],
    )?;
    Ok(())
}

fn collect_ops<I>(rows: I) -> Result<Vec<Operation>>
where
    I: Iterator<Item = rusqlite::Result<Operation>>,
{
    let mut ops = Vec::new();
    for row in rows {
        ops.push(row?);
    }
    Ok(ops)
}

fn row_to_operation(row: &Row<'_>) -> rusqlite::Result<Operation> {
    let op_id_str: String = row.get(0)?;
    let origin_str: String = row.get(1)?;
    let sequence: i64 = row.get(2)?;
    let logical_timestamp: i64 = row.get(3)?;
    let collection_str: String = row.get(4)?;
    let document_id_str: String = row.get(5)?;
    let op_kind_str: String = row.get(6)?;
    let payload_json: Option<String> = row.get(7)?;
    let deps_json: String = row.get(8)?;
    let created_at_str: String = row.get(9)?;

    let op_id = OperationId::from_str(&op_id_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let origin_node = NodeId::from_str(&origin_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let collection = CollectionId::parse(collection_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let document_id = DocumentId::parse(document_id_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(e))
    })?;

    let kind = match op_kind_str.as_str() {
        "create" => {
            let raw = payload_json.ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    7,
                    rusqlite::types::Type::Null,
                    Box::new(StorageError::CorruptedRecord(
                        "create op missing payload".into(),
                    )),
                )
            })?;
            let payload: Value = serde_json::from_str(&raw).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    7,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            OperationKind::Create { payload }
        }
        "update" => {
            let raw = payload_json.ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    7,
                    rusqlite::types::Type::Null,
                    Box::new(StorageError::CorruptedRecord(
                        "update op missing payload".into(),
                    )),
                )
            })?;
            let payload: Value = serde_json::from_str(&raw).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    7,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            OperationKind::Update { payload }
        }
        "delete" => OperationKind::Delete,
        other => {
            return Err(rusqlite::Error::FromSqlConversionFailure(
                6,
                rusqlite::types::Type::Text,
                Box::new(StorageError::CorruptedRecord(format!(
                    "unknown op_kind: {other}"
                ))),
            ));
        }
    };

    let dependencies: BTreeMap<NodeId, u64> = serde_json::from_str(&deps_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(8, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let created_at = DateTime::parse_from_rfc3339(&created_at_str)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(9, rusqlite::types::Type::Text, Box::new(e))
        })?;

    Operation::from_persisted(
        op_id,
        origin_node,
        sequence as u64,
        logical_timestamp as u64,
        collection,
        document_id,
        kind,
        dependencies,
        created_at,
    )
    .map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}
