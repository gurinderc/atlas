//! PostgreSQL-backed node registry for registration, discovery, and heartbeats.

use std::collections::BTreeMap;

use atlas_core::{NodeId, NodeIdentity, NodeMetadata, NodeState};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::error::{CoordinatorError, Result};

/// Registered node record stored in the coordinator.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisteredNode {
    pub node_id: NodeId,
    pub name: String,
    pub listen_addr: Option<String>,
    pub status: String,
    pub labels: BTreeMap<String, String>,
    pub last_seen_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl RegisteredNode {
    /// Converts to a core `NodeIdentity` representation.
    pub fn to_identity(&self) -> NodeIdentity {
        let state = self
            .status
            .parse::<NodeState>()
            .unwrap_or(NodeState::Offline);
        NodeIdentity::from_persisted(
            self.node_id,
            NodeMetadata {
                name: self.name.clone(),
                listen_addr: self.listen_addr.clone(),
                labels: self.labels.clone(),
                created_at: self.created_at,
            },
            state,
            self.updated_at,
        )
    }
}

/// Repository managing registered nodes in PostgreSQL.
#[derive(Debug, Clone)]
pub struct NodeRegistry {
    pool: PgPool,
}

impl NodeRegistry {
    /// Creates a `NodeRegistry` backed by `pool`.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Registers or updates a node and its metadata labels.
    pub async fn register(&self, identity: &NodeIdentity) -> Result<RegisteredNode> {
        let node_uuid = identity.id.as_uuid();
        let status = identity.state.to_string();
        let labels_json = serde_json::to_value(&identity.metadata.labels)?;

        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO nodes (node_id, name, listen_addr, status, last_seen_at, created_at, updated_at)
             VALUES ($1, $2, $3, $4, NOW(), $5, NOW())
             ON CONFLICT (node_id) DO UPDATE SET
                name = EXCLUDED.name,
                listen_addr = EXCLUDED.listen_addr,
                status = EXCLUDED.status,
                last_seen_at = NOW(),
                updated_at = NOW()",
        )
        .bind(node_uuid)
        .bind(&identity.metadata.name)
        .bind(&identity.metadata.listen_addr)
        .bind(&status)
        .bind(identity.metadata.created_at)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO node_metadata (node_id, labels, updated_at)
             VALUES ($1, $2, NOW())
             ON CONFLICT (node_id) DO UPDATE SET
                labels = EXCLUDED.labels,
                updated_at = NOW()",
        )
        .bind(node_uuid)
        .bind(labels_json)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        self.get(identity.id)
            .await?
            .ok_or_else(|| CoordinatorError::NodeNotFound(identity.id.to_string()))
    }

    /// Retrieves a registered node by ID.
    pub async fn get(&self, node_id: NodeId) -> Result<Option<RegisteredNode>> {
        let row = sqlx::query(
            "SELECT n.node_id, n.name, n.listen_addr, n.status, n.last_seen_at,
                    n.created_at, n.updated_at, COALESCE(m.labels, '{}'::jsonb) AS labels
             FROM nodes n
             LEFT JOIN node_metadata m ON m.node_id = n.node_id
             WHERE n.node_id = $1",
        )
        .bind(node_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?;

        row.map(row_to_registered_node).transpose()
    }

    /// Lists all registered nodes, optionally excluding `requesting_node`.
    pub async fn list(&self, exclude_node: Option<NodeId>) -> Result<Vec<RegisteredNode>> {
        let rows = match exclude_node {
            Some(excluded) => {
                sqlx::query(
                    "SELECT n.node_id, n.name, n.listen_addr, n.status, n.last_seen_at,
                            n.created_at, n.updated_at, COALESCE(m.labels, '{}'::jsonb) AS labels
                     FROM nodes n
                     LEFT JOIN node_metadata m ON m.node_id = n.node_id
                     WHERE n.node_id <> $1
                     ORDER BY n.name ASC",
                )
                .bind(excluded.as_uuid())
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT n.node_id, n.name, n.listen_addr, n.status, n.last_seen_at,
                            n.created_at, n.updated_at, COALESCE(m.labels, '{}'::jsonb) AS labels
                     FROM nodes n
                     LEFT JOIN node_metadata m ON m.node_id = n.node_id
                     ORDER BY n.name ASC",
                )
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.into_iter().map(row_to_registered_node).collect()
    }

    /// Updates a node's status and `last_seen_at` timestamp.
    pub async fn heartbeat(&self, node_id: NodeId, status: &str) -> Result<()> {
        let res = sqlx::query(
            "UPDATE nodes
             SET status = $2, last_seen_at = NOW(), updated_at = NOW()
             WHERE node_id = $1",
        )
        .bind(node_id.as_uuid())
        .bind(status)
        .execute(&self.pool)
        .await?;

        if res.rows_affected() == 0 {
            return Err(CoordinatorError::NodeNotFound(node_id.to_string()));
        }
        Ok(())
    }

    /// Removes a node from the registry.
    pub async fn remove(&self, node_id: NodeId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM nodes WHERE node_id = $1")
            .bind(node_id.as_uuid())
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }
}

fn row_to_registered_node(row: sqlx::postgres::PgRow) -> Result<RegisteredNode> {
    let uuid: Uuid = row.try_get("node_id")?;
    let labels_val: Value = row.try_get("labels")?;
    let labels: BTreeMap<String, String> = serde_json::from_value(labels_val)?;

    Ok(RegisteredNode {
        node_id: NodeId::from_uuid(uuid),
        name: row.try_get("name")?,
        listen_addr: row.try_get("listen_addr")?,
        status: row.try_get("status")?,
        labels,
        last_seen_at: row.try_get("last_seen_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
