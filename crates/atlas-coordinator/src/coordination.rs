//! Synchronisation session tracking, peer relationships, and acknowledgement persistence.

use atlas_core::{NodeId, VersionVector};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::error::{CoordinatorError, Result};

/// Directed peer relationship recorded by the coordinator.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerRelationship {
    pub node_id: NodeId,
    pub peer_node_id: NodeId,
    pub peer_addr: String,
    pub relationship_state: String,
    pub last_sync_at: Option<DateTime<Utc>>,
}

/// Recorded synchronisation session between two nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncSessionRecord {
    pub session_id: Uuid,
    pub initiator_node_id: NodeId,
    pub responder_node_id: NodeId,
    pub status: String,
    pub operations_transferred: i64,
    pub error_message: Option<String>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// Repository for sync sessions, peer relationships, and acknowledgements.
#[derive(Debug, Clone)]
pub struct SyncCoordinator {
    pool: PgPool,
}

impl SyncCoordinator {
    /// Creates a `SyncCoordinator` backed by `pool`.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Upserts a directed peer relationship for discovery.
    pub async fn upsert_peer_relationship(
        &self,
        node_id: NodeId,
        peer_node_id: NodeId,
        peer_addr: &str,
        relationship_state: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO peer_relationships (node_id, peer_node_id, peer_addr, relationship_state, updated_at)
             VALUES ($1, $2, $3, $4, NOW())
             ON CONFLICT (node_id, peer_node_id) DO UPDATE SET
                peer_addr = EXCLUDED.peer_addr,
                relationship_state = EXCLUDED.relationship_state,
                updated_at = NOW()",
        )
        .bind(node_id.as_uuid())
        .bind(peer_node_id.as_uuid())
        .bind(peer_addr)
        .bind(relationship_state)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Lists known peer relationships for `node_id` (or all if `None`).
    pub async fn list_peer_relationships(
        &self,
        node_id: Option<NodeId>,
    ) -> Result<Vec<PeerRelationship>> {
        let rows = match node_id {
            Some(id) => {
                sqlx::query(
                    "SELECT node_id, peer_node_id, peer_addr, relationship_state, last_sync_at
                     FROM peer_relationships
                     WHERE node_id = $1
                     ORDER BY updated_at DESC",
                )
                .bind(id.as_uuid())
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT node_id, peer_node_id, peer_addr, relationship_state, last_sync_at
                     FROM peer_relationships
                     ORDER BY updated_at DESC",
                )
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.into_iter()
            .map(|r| {
                let nid: Uuid = r.try_get("node_id")?;
                let pid: Uuid = r.try_get("peer_node_id")?;
                Ok(PeerRelationship {
                    node_id: NodeId::from_uuid(nid),
                    peer_node_id: NodeId::from_uuid(pid),
                    peer_addr: r.try_get("peer_addr")?,
                    relationship_state: r.try_get("relationship_state")?,
                    last_sync_at: r.try_get("last_sync_at")?,
                })
            })
            .collect()
    }

    /// Creates a new synchronisation session in `in_progress` state.
    pub async fn create_session(
        &self,
        session_id: Uuid,
        initiator_node_id: NodeId,
        responder_node_id: NodeId,
    ) -> Result<SyncSessionRecord> {
        sqlx::query(
            "INSERT INTO sync_sessions (session_id, initiator_node_id, responder_node_id, status)
             VALUES ($1, $2, $3, 'in_progress')
             ON CONFLICT (session_id) DO UPDATE SET
                status = 'in_progress',
                updated_at = NOW()",
        )
        .bind(session_id)
        .bind(initiator_node_id.as_uuid())
        .bind(responder_node_id.as_uuid())
        .execute(&self.pool)
        .await?;

        self.get_session(session_id)
            .await?
            .ok_or_else(|| CoordinatorError::SessionNotFound(session_id.to_string()))
    }

    /// Updates a synchronisation session's status and transferred operation count.
    pub async fn update_session_status(
        &self,
        session_id: Uuid,
        status: &str,
        operations_transferred: i64,
        error_message: Option<&str>,
    ) -> Result<()> {
        let completed_at = if status == "completed" || status == "failed" {
            Some(Utc::now())
        } else {
            None
        };

        let res = sqlx::query(
            "UPDATE sync_sessions
             SET status = $2,
                 operations_transferred = $3,
                 error_message = $4,
                 updated_at = NOW(),
                 completed_at = COALESCE($5, completed_at)
             WHERE session_id = $1",
        )
        .bind(session_id)
        .bind(status)
        .bind(operations_transferred)
        .bind(error_message)
        .bind(completed_at)
        .execute(&self.pool)
        .await?;

        if res.rows_affected() == 0 {
            return Err(CoordinatorError::SessionNotFound(session_id.to_string()));
        }
        Ok(())
    }

    /// Retrieves a synchronisation session by ID.
    pub async fn get_session(&self, session_id: Uuid) -> Result<Option<SyncSessionRecord>> {
        let row = sqlx::query(
            "SELECT session_id, initiator_node_id, responder_node_id, status,
                    operations_transferred, error_message, started_at, updated_at, completed_at
             FROM sync_sessions
             WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_optional(&self.pool)
        .await?;

        row.map(row_to_session).transpose()
    }

    /// Lists recent synchronisation sessions.
    pub async fn list_sessions(&self, limit: i64) -> Result<Vec<SyncSessionRecord>> {
        let rows = sqlx::query(
            "SELECT session_id, initiator_node_id, responder_node_id, status,
                    operations_transferred, error_message, started_at, updated_at, completed_at
             FROM sync_sessions
             ORDER BY started_at DESC
             LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(row_to_session).collect()
    }

    /// Records version-vector acknowledgements for a session.
    pub async fn record_acknowledgements(
        &self,
        session_id: Uuid,
        acking_node_id: NodeId,
        acked_vv: &VersionVector,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for (&origin_node, &seq) in acked_vv.entries() {
            sqlx::query(
                "INSERT INTO sync_acknowledgements
                    (session_id, acking_node_id, origin_node_id, acked_sequence, acknowledged_at)
                 VALUES ($1, $2, $3, $4, NOW())
                 ON CONFLICT (session_id, acking_node_id, origin_node_id) DO UPDATE SET
                    acked_sequence = GREATEST(sync_acknowledgements.acked_sequence, EXCLUDED.acked_sequence),
                    acknowledged_at = NOW()",
            )
            .bind(session_id)
            .bind(acking_node_id.as_uuid())
            .bind(origin_node.as_uuid())
            .bind(seq as i64)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Lists sessions left in `in_progress` or `interrupted` state for recovery.
    pub async fn list_interrupted_sessions(
        &self,
        node_id: Option<NodeId>,
    ) -> Result<Vec<SyncSessionRecord>> {
        let rows = match node_id {
            Some(id) => {
                sqlx::query(
                    "SELECT session_id, initiator_node_id, responder_node_id, status,
                            operations_transferred, error_message, started_at, updated_at, completed_at
                     FROM sync_sessions
                     WHERE status IN ('in_progress', 'interrupted')
                       AND (initiator_node_id = $1 OR responder_node_id = $1)
                     ORDER BY updated_at DESC",
                )
                .bind(id.as_uuid())
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT session_id, initiator_node_id, responder_node_id, status,
                            operations_transferred, error_message, started_at, updated_at, completed_at
                     FROM sync_sessions
                     WHERE status IN ('in_progress', 'interrupted')
                     ORDER BY updated_at DESC",
                )
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.into_iter().map(row_to_session).collect()
    }
}

fn row_to_session(row: sqlx::postgres::PgRow) -> Result<SyncSessionRecord> {
    let initiator: Uuid = row.try_get("initiator_node_id")?;
    let responder: Uuid = row.try_get("responder_node_id")?;
    Ok(SyncSessionRecord {
        session_id: row.try_get("session_id")?,
        initiator_node_id: NodeId::from_uuid(initiator),
        responder_node_id: NodeId::from_uuid(responder),
        status: row.try_get("status")?,
        operations_transferred: row.try_get("operations_transferred")?,
        error_message: row.try_get("error_message")?,
        started_at: row.try_get("started_at")?,
        updated_at: row.try_get("updated_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}
