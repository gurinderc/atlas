//! Standalone local-first Atlas node engine.

pub mod error;
pub mod node;

pub use error::{NodeError, Result};
pub use node::{AtlasNode, NodeConfig};
