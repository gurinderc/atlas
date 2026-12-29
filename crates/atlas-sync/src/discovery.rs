//! Incremental change discovery using version vectors.

use atlas_core::{NodeId, Operation, VersionVector};
use atlas_storage::{OperationLog, SqliteStore};

use crate::error::Result;

/// Result of incremental change discovery for a remote peer.
#[derive(Debug, Clone)]
pub struct DiscoveredChanges {
    /// Operations that the remote peer has not yet observed.
    pub operations: Vec<Operation>,
    /// True if more unseen operations remain beyond `limit`.
    pub has_more: bool,
    /// Local version vector at the time of discovery.
    pub local_version_vector: VersionVector,
}

/// Computes the per-origin sequence delta `(origin_node, remote_seq)` where
/// the local node has operations newer than `remote_vv`.
pub fn compute_missing_ranges(
    local_vv: &VersionVector,
    remote_vv: &VersionVector,
) -> Vec<(NodeId, u64)> {
    let mut missing = Vec::new();
    for (&node_id, &local_seq) in local_vv.entries() {
        let remote_seq = remote_vv.get(&node_id);
        if local_seq > remote_seq {
            missing.push((node_id, remote_seq));
        }
    }
    missing
}

/// Discovers operations in `store` that a peer with `remote_vv` is missing,
/// bounded by `limit` (if `Some`), ordered by `(logical_timestamp, origin_node, sequence)`.
pub fn discover_missing_operations(
    store: &mut SqliteStore,
    remote_vv: &VersionVector,
    limit: Option<usize>,
) -> Result<DiscoveredChanges> {
    let op_log = OperationLog::new(store);
    let local_vv = op_log.version_vector()?;
    let missing_ranges = compute_missing_ranges(&local_vv, remote_vv);

    if missing_ranges.is_empty() {
        return Ok(DiscoveredChanges {
            operations: Vec::new(),
            has_more: false,
            local_version_vector: local_vv,
        });
    }

    let mut collected = Vec::new();
    for (origin_node, after_seq) in missing_ranges {
        let mut ops = op_log.list_by_origin_after(origin_node, after_seq, None)?;
        collected.append(&mut ops);
    }

    collected.sort_by(|a, b| {
        a.logical_timestamp()
            .cmp(&b.logical_timestamp())
            .then_with(|| a.origin_node().cmp(&b.origin_node()))
            .then_with(|| a.sequence().cmp(&b.sequence()))
    });

    let has_more = if let Some(max) = limit {
        if collected.len() > max {
            collected.truncate(max);
            true
        } else {
            false
        }
    } else {
        false
    };

    Ok(DiscoveredChanges {
        operations: collected,
        has_more,
        local_version_vector: local_vv,
    })
}
