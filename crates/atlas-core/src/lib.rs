//! Core data models and causal metadata for Atlas.

pub mod document;
pub mod error;
pub mod node;

pub use document::{CollectionId, DeletionState, Document, DocumentId, DocumentVersion};
pub use error::{CoreError, Result};
pub use node::{NodeId, NodeIdentity, NodeMetadata, NodeState};
