//! Atomic document/operation persistence and node state recovery.

use std::collections::BTreeMap;
use std::str::FromStr;

use atlas_core::{
    CollectionId, Document, DocumentId, NodeId, NodeIdentity, NodeMetadata, NodeState, Operation,
    VersionVector,
};
use chrono::{DateTime, Utc};
use rusqlite::{params, OptionalExtension, TransactionBehavior};

use crate::documents::{delete_in_tx, insert_in_tx, update_in_tx};
use crate::error::{Result, StorageError};
use crate::operations::append_in_tx;
use crate::schema::SqliteStore;

/// Recovered node state loaded when reopening a local SQLite database.
#[derive(Debug, Clone)]
pub struct RecoveredState {
    pub identity: NodeIdentity,
    pub latest_local_sequence: u64,
    pub logical_clock: u64,
    pub version_vector: VersionVector,
}

/// Atomic mutation to apply to both document state and the operation log.
pub enum AtomicMutation<'a> {
    Insert {
        document: &'a Document,
        operation: &'a Operation,
    },
    Update {
        document: &'a Document,
        operation: &'a Operation,
    },
    Delete {
        collection: &'a CollectionId,
        document_id: &'a DocumentId,
        deleted_by: NodeId,
        deleted_at: DateTime<Utc>,
        logical_timestamp: u64,
        operation: &'a Operation,
    },
}

impl SqliteStore {
    /// Persists or updates the local node's identity metadata transactionally.
    pub fn save_node_identity(&mut self, identity: &NodeIdentity) -> Result<()> {
        let tx = self
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let labels_json = serde_json::to_string(&identity.metadata.labels)?;
        tx.execute(
            "INSERT INTO node_metadata (
                node_id, name, listen_addr, labels_json, state, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(node_id) DO UPDATE SET
                name = excluded.name,
                listen_addr = excluded.listen_addr,
                labels_json = excluded.labels_json,
                state = excluded.state,
                updated_at = excluded.updated_at",
            params![
                identity.id.to_string(),
                identity.metadata.name,
                identity.metadata.listen_addr,
                labels_json,
                identity.state.to_string(),
                identity.metadata.created_at.to_rfc3339(),
                identity.updated_at.to_rfc3339(),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Loads the persisted node identity, returning `None` on a fresh database.
    pub fn load_node_identity(&self) -> Result<Option<NodeIdentity>> {
        let row = self
            .connection()
            .query_row(
                "SELECT node_id, name, listen_addr, labels_json, state, created_at, updated_at
                 FROM node_metadata
                 LIMIT 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                },
            )
            .optional()?;

        let Some((
            node_id_str,
            name,
            listen_addr,
            labels_json,
            state_str,
            created_at_str,
            updated_at_str,
        )) = row
        else {
            return Ok(None);
        };

        let id = NodeId::from_str(&node_id_str)?;
        let labels: BTreeMap<String, String> = serde_json::from_str(&labels_json)?;
        let state = NodeState::from_str(&state_str)?;
        let created_at = DateTime::parse_from_rfc3339(&created_at_str)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|e| StorageError::CorruptedRecord(format!("invalid created_at: {e}")))?;
        let updated_at = DateTime::parse_from_rfc3339(&updated_at_str)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|e| StorageError::CorruptedRecord(format!("invalid updated_at: {e}")))?;

        let metadata = NodeMetadata {
            name,
            listen_addr,
            labels,
            created_at,
        };
        Ok(Some(NodeIdentity::from_persisted(
            id, metadata, state, updated_at,
        )))
    }

    /// Executes a document mutation and appends its immutable operation in a single
    /// atomic SQLite transaction. Any failure rolls back both changes.
    pub fn commit_atomic_mutation(&mut self, mutation: AtomicMutation<'_>) -> Result<()> {
        let tx = self
            .connection_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match mutation {
            AtomicMutation::Insert {
                document,
                operation,
            } => {
                append_in_tx(&tx, operation)?;
                insert_in_tx(&tx, document)?;
            }
            AtomicMutation::Update {
                document,
                operation,
            } => {
                append_in_tx(&tx, operation)?;
                update_in_tx(&tx, document)?;
            }
            AtomicMutation::Delete {
                collection,
                document_id,
                deleted_by,
                deleted_at,
                logical_timestamp,
                operation,
            } => {
                append_in_tx(&tx, operation)?;
                let op_id_str = operation.id().to_string();
                delete_in_tx(
                    &tx,
                    collection,
                    document_id,
                    deleted_by,
                    deleted_at,
                    logical_timestamp,
                    &op_id_str,
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Recovers node identity, latest local sequence number, logical clock, and
    /// full version vector from durable storage.
    pub fn recover_state(&self) -> Result<RecoveredState> {
        let identity = self
            .load_node_identity()?
            .ok_or(StorageError::NodeNotInitialized)?;
        let version_vector = self.recover_version_vector()?;
        let latest_local_sequence = version_vector.get(&identity.id);
        let logical_clock = self.recover_max_logical_timestamp()?;

        Ok(RecoveredState {
            identity,
            latest_local_sequence,
            logical_clock,
            version_vector,
        })
    }

    /// Recovers the version vector from persisted operations.
    pub fn recover_version_vector(&self) -> Result<VersionVector> {
        let mut stmt = self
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

    /// Recovers the highest logical timestamp persisted in the operation log.
    pub fn recover_max_logical_timestamp(&self) -> Result<u64> {
        let ts: Option<i64> = self.connection().query_row(
            "SELECT MAX(logical_timestamp) FROM operations",
            [],
            |row| row.get(0),
        )?;
        Ok(ts.unwrap_or(0) as u64)
    }
}
