//! Persistent node identity, metadata, and lifecycle state.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{CoreError, Result};

/// Globally unique identifier for an Atlas node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeId(Uuid);

impl NodeId {
    /// Generates a new random v4 node identifier.
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Wraps an existing UUID as a `NodeId`.
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for NodeId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for NodeId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        let uuid = Uuid::parse_str(s)
            .map_err(|err| CoreError::InvalidNodeId(s.to_owned(), err.to_string()))?;
        Ok(Self(uuid))
    }
}

/// Lifecycle states of an Atlas node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Initializing,
    Active,
    Offline,
    ShuttingDown,
    Stopped,
}

impl NodeState {
    /// Returns whether transitioning from `self` to `next` is valid.
    pub fn can_transition_to(self, next: Self) -> bool {
        if self == next {
            return true;
        }
        matches!(
            (self, next),
            (
                Self::Initializing,
                Self::Active | Self::Offline | Self::Stopped
            ) | (
                Self::Active,
                Self::Offline | Self::ShuttingDown | Self::Stopped
            ) | (
                Self::Offline,
                Self::Active | Self::ShuttingDown | Self::Stopped
            ) | (Self::ShuttingDown, Self::Stopped)
                | (Self::Stopped, Self::Initializing)
        )
    }
}

impl fmt::Display for NodeState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Initializing => "initializing",
            Self::Active => "active",
            Self::Offline => "offline",
            Self::ShuttingDown => "shutting_down",
            Self::Stopped => "stopped",
        };
        write!(f, "{label}")
    }
}

impl FromStr for NodeState {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "initializing" => Ok(Self::Initializing),
            "active" => Ok(Self::Active),
            "offline" => Ok(Self::Offline),
            "shutting_down" => Ok(Self::ShuttingDown),
            "stopped" => Ok(Self::Stopped),
            other => Err(CoreError::InvalidIdentifier(
                other.to_owned(),
                "unknown node state".to_owned(),
            )),
        }
    }
}

/// Descriptive metadata associated with a node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeMetadata {
    pub name: String,
    pub listen_addr: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub created_at: DateTime<Utc>,
}

impl NodeMetadata {
    /// Creates metadata for a newly provisioned node.
    pub fn new(name: impl Into<String>, listen_addr: Option<String>) -> Self {
        Self {
            name: name.into(),
            listen_addr,
            labels: BTreeMap::new(),
            created_at: Utc::now(),
        }
    }
}

/// Persistent identity record for an Atlas node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentity {
    pub id: NodeId,
    pub metadata: NodeMetadata,
    pub state: NodeState,
    pub updated_at: DateTime<Utc>,
}

impl NodeIdentity {
    /// Creates a new persistent node identity in the `Initializing` state.
    pub fn new(name: impl Into<String>, listen_addr: Option<String>) -> Self {
        let metadata = NodeMetadata::new(name, listen_addr);
        let now = metadata.created_at;
        Self {
            id: NodeId::new(),
            metadata,
            state: NodeState::Initializing,
            updated_at: now,
        }
    }

    /// Reconstructs a `NodeIdentity` from persisted fields.
    pub fn from_persisted(
        id: NodeId,
        metadata: NodeMetadata,
        state: NodeState,
        updated_at: DateTime<Utc>,
    ) -> Self {
        Self {
            id,
            metadata,
            state,
            updated_at,
        }
    }

    /// Transitions the node to a new lifecycle state if permitted.
    pub fn transition_to(&mut self, next: NodeState) -> Result<()> {
        if !self.state.can_transition_to(next) {
            return Err(CoreError::InvalidStateTransition {
                from: self.state.to_string(),
                to: next.to_string(),
            });
        }
        self.state = next;
        self.updated_at = Utc::now();
        Ok(())
    }
}
