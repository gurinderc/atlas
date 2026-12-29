//! Core data models and causal metadata for Atlas.

pub mod document;
pub mod error;
pub mod node;
pub mod operation;
pub mod version_vector;

pub use document::{CollectionId, DeletionState, Document, DocumentId, DocumentVersion};
pub use error::{CoreError, Result};
pub use node::{NodeId, NodeIdentity, NodeMetadata, NodeState};
pub use operation::{Operation, OperationId, OperationKind};
pub use version_vector::{CausalOrder, VersionVector};
