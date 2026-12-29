//! Tombstone lifecycle, resurrection guards, and acknowledgement-safe garbage collection.

use std::collections::BTreeMap;
use std::str::FromStr;

use atlas_core::{CollectionId, DocumentId, NodeId, Operation, OperationId, VersionVector};
use atlas_storage::{OperationLog, SqliteStore};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::resolution::OpOrderKey;

/// Persisted tombstone record for a deleted document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tombstone {
    pub collection: CollectionId,
    pub document_id: DocumentId,
    pub deleted_by: NodeId,
    pub deleted_at: DateTime<Utc>,
    pub logical_timestamp: u64,
    pub op_id: OperationId,
}

/// Checks whether a tombstone blocks an incoming operation from resurrecting a deleted document.
pub fn is_blocked_by_tombstone(tombstone: &Tombstone, incoming: &Operation) -> bool {
    let tomb_ts = tombstone.logical_timestamp;
    let inc_key = OpOrderKey::from(incoming);
    if inc_key.logical_timestamp < tomb_ts {
        return true;
    }
    if inc_key.logical_timestamp == tomb_ts && incoming.origin_node() <= tombstone.deleted_by {
        return true;
    }
    false
}

/// Lists all active tombstones stored locally.
pub fn list_tombstones(store: &SqliteStore) -> Result<Vec<Tombstone>> {
    let mut stmt = store.connection().prepare(
        "SELECT collection_id, document_id, deleted_by, deleted_at, logical_timestamp, op_id
         FROM tombstones
         ORDER BY deleted_at ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;

    let mut tombstones = Vec::new();
    for row in rows {
        let (col, doc_id, by_str, at_str, ts, op_str) = row?;
        let deleted_at = DateTime::parse_from_rfc3339(&at_str)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|e| {
                atlas_storage::StorageError::CorruptedRecord(format!(
                    "invalid tombstone deleted_at: {e}"
                ))
            })?;
        tombstones.push(Tombstone {
            collection: CollectionId::parse(col)?,
            document_id: DocumentId::parse(doc_id)?,
            deleted_by: NodeId::from_str(&by_str)?,
            deleted_at,
            logical_timestamp: ts as u64,
            op_id: OperationId::from_str(&op_str)?,
        });
    }
    Ok(tombstones)
}

/// Safely garbage-collects tombstones that:
/// 1. Have exceeded `retention` age (`deleted_at <= now - retention`), AND
/// 2. Have been acknowledged by every participating peer in `peer_acks`
///    (verified via the delete operation's `(origin_node, sequence)`).
///
/// If `peer_acks` is empty, no tombstones are removed to prevent premature
/// collection before peers have observed the deletion.
pub fn collect_acknowledged_tombstones(
    store: &mut SqliteStore,
    peer_acks: &BTreeMap<NodeId, VersionVector>,
    retention: Duration,
) -> Result<usize> {
    if peer_acks.is_empty() {
        return Ok(0);
    }

    let cutoff = Utc::now() - retention;
    let tombstones = list_tombstones(store)?;
    let mut eligible = Vec::new();

    for tomb in tombstones {
        if tomb.deleted_at > cutoff {
            continue;
        }
        let Some(delete_op) = OperationLog::new(store).get(tomb.op_id)? else {
            continue;
        };
        let all_peers_acked = peer_acks
            .values()
            .all(|vv| vv.contains(&delete_op.origin_node(), delete_op.sequence()));

        if all_peers_acked {
            eligible.push((tomb.collection, tomb.document_id));
        }
    }

    if eligible.is_empty() {
        return Ok(0);
    }

    let tx = store
        .connection_mut()
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut removed = 0usize;
    for (col, doc_id) in eligible {
        removed += tx.execute(
            "DELETE FROM tombstones WHERE collection_id = ?1 AND document_id = ?2",
            params![col.as_str(), doc_id.as_str()],
        )?;
    }
    tx.commit()?;
    Ok(removed)
}
