//! Document-oriented data model and version metadata.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{CoreError, Result};
use crate::node::NodeId;

/// Unique identifier for a document within a collection.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DocumentId(String);

impl DocumentId {
    /// Generates a new UUID-backed document identifier.
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    /// Creates a `DocumentId` from a non-empty string.
    pub fn parse(id: impl Into<String>) -> Result<Self> {
        let id = id.into();
        if id.trim().is_empty() {
            return Err(CoreError::InvalidIdentifier(
                id,
                "document id cannot be empty".to_owned(),
            ));
        }
        Ok(Self(id))
    }

    /// Returns the string representation.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for DocumentId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for DocumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for DocumentId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Identifier for a logical collection of documents.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CollectionId(String);

impl CollectionId {
    /// Creates a `CollectionId` from a non-empty string.
    pub fn parse(id: impl Into<String>) -> Result<Self> {
        let id = id.into();
        if id.trim().is_empty() {
            return Err(CoreError::InvalidIdentifier(
                id,
                "collection id cannot be empty".to_owned(),
            ));
        }
        Ok(Self(id))
    }

    /// Returns the string representation.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CollectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for CollectionId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Version metadata associated with a document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentVersion {
    /// Monotonic local revision counter for this document.
    pub revision: u64,
    /// Logical (Lamport) timestamp of the last applied mutation.
    pub logical_timestamp: u64,
    /// Node that produced the last applied mutation.
    pub updated_by: NodeId,
}

/// Deletion state of a document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionState {
    pub is_deleted: bool,
    pub deleted_at: Option<DateTime<Utc>>,
    pub deleted_by: Option<NodeId>,
}

impl DeletionState {
    /// Active (non-deleted) state.
    pub fn active() -> Self {
        Self {
            is_deleted: false,
            deleted_at: None,
            deleted_by: None,
        }
    }

    /// Deleted state stamped with node and timestamp.
    pub fn deleted(by: NodeId, at: DateTime<Utc>) -> Self {
        Self {
            is_deleted: true,
            deleted_at: Some(at),
            deleted_by: Some(by),
        }
    }
}

/// A JSON document stored and synchronised by Atlas.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Document {
    pub id: DocumentId,
    pub collection: CollectionId,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
    pub created_by: NodeId,
    pub updated_at: DateTime<Utc>,
    pub updated_by: NodeId,
    pub deletion: DeletionState,
    pub version: DocumentVersion,
}

impl Document {
    /// Creates a new active document with an initial JSON payload.
    pub fn new(
        id: DocumentId,
        collection: CollectionId,
        payload: Value,
        origin_node: NodeId,
        logical_timestamp: u64,
    ) -> Self {
        let now = Utc::now();
        Self {
            id,
            collection,
            payload,
            created_at: now,
            created_by: origin_node,
            updated_at: now,
            updated_by: origin_node,
            deletion: DeletionState::active(),
            version: DocumentVersion {
                revision: 1,
                logical_timestamp,
                updated_by: origin_node,
            },
        }
    }

    /// Returns whether this document is marked as deleted.
    pub fn is_deleted(&self) -> bool {
        self.deletion.is_deleted
    }
}
