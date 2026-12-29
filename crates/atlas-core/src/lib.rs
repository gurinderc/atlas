//! Core data models and causal metadata for Atlas.

pub mod error;
pub mod node;

pub use error::{CoreError, Result};
pub use node::{NodeId, NodeIdentity, NodeMetadata, NodeState};
