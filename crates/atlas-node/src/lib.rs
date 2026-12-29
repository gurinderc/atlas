//! Standalone local-first Atlas node engine.

pub mod documents;
pub mod error;
pub mod node;
pub mod processor;

pub use error::{NodeError, Result};
pub use node::{AtlasNode, NodeConfig};
pub use processor::ApplyOutcome;
