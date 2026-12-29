//! Causal metadata and version vectors for distributed ordering.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::node::NodeId;

/// Causal relationship between two version vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CausalOrder {
    /// Both vectors contain identical sequence numbers for all nodes.
    Equal,
    /// `self` causally precedes `other` (`self < other`).
    Before,
    /// `self` causally follows `other` (`self > other`).
    After,
    /// Neither vector dominates the other; updates occurred concurrently.
    Concurrent,
}

/// Version vector tracking the highest observed sequence number per node.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VersionVector {
    entries: BTreeMap<NodeId, u64>,
}

impl VersionVector {
    /// Creates an empty version vector.
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Creates a version vector from an existing node-to-sequence map, ignoring zero entries.
    pub fn from_map(map: BTreeMap<NodeId, u64>) -> Self {
        let entries = map.into_iter().filter(|(_, seq)| *seq > 0).collect();
        Self { entries }
    }

    /// Returns the observed sequence number for `node` (0 if unseen).
    pub fn get(&self, node: &NodeId) -> u64 {
        self.entries.get(node).copied().unwrap_or(0)
    }

    /// Records an observed sequence number for `node`, keeping the maximum.
    pub fn observe(&mut self, node: NodeId, sequence: u64) {
        if sequence == 0 {
            return;
        }
        self.entries
            .entry(node)
            .and_modify(|current| {
                if sequence > *current {
                    *current = sequence;
                }
            })
            .or_insert(sequence);
    }

    /// Returns a read-only view of all non-zero entries.
    pub fn entries(&self) -> &BTreeMap<NodeId, u64> {
        &self.entries
    }

    /// Merges `other` into `self` by taking the component-wise maximum.
    pub fn merge(&mut self, other: &Self) {
        for (&node, &seq) in &other.entries {
            self.observe(node, seq);
        }
    }

    /// Returns a new version vector equal to the component-wise maximum of `self` and `other`.
    pub fn merged(&self, other: &Self) -> Self {
        let mut combined = self.clone();
        combined.merge(other);
        combined
    }

    /// Compares `self` against `other` to determine causal ordering or concurrency.
    pub fn compare(&self, other: &Self) -> CausalOrder {
        let mut self_less = false;
        let mut other_less = false;

        let all_nodes: BTreeSet<NodeId> = self
            .entries
            .keys()
            .chain(other.entries.keys())
            .copied()
            .collect();

        for node in all_nodes {
            let a = self.get(&node);
            let b = other.get(&node);
            if a < b {
                self_less = true;
            } else if a > b {
                other_less = true;
            }
            if self_less && other_less {
                return CausalOrder::Concurrent;
            }
        }

        match (self_less, other_less) {
            (false, false) => CausalOrder::Equal,
            (true, false) => CausalOrder::Before,
            (false, true) => CausalOrder::After,
            (true, true) => CausalOrder::Concurrent,
        }
    }

    /// Returns `true` if `self` causally precedes `other` (`self < other`).
    pub fn happens_before(&self, other: &Self) -> bool {
        self.compare(other) == CausalOrder::Before
    }

    /// Returns `true` if `self` is causally equal to or ahead of `other`.
    pub fn dominates(&self, other: &Self) -> bool {
        matches!(self.compare(other), CausalOrder::Equal | CausalOrder::After)
    }

    /// Returns `true` if `self` and `other` are concurrent.
    pub fn is_concurrent_with(&self, other: &Self) -> bool {
        self.compare(other) == CausalOrder::Concurrent
    }

    /// Returns `true` if `self` has observed `(node, sequence)`.
    pub fn contains(&self, node: &NodeId, sequence: u64) -> bool {
        self.get(node) >= sequence
    }
}

impl From<BTreeMap<NodeId, u64>> for VersionVector {
    fn from(map: BTreeMap<NodeId, u64>) -> Self {
        Self::from_map(map)
    }
}

impl From<VersionVector> for BTreeMap<NodeId, u64> {
    fn from(vv: VersionVector) -> Self {
        vv.entries
    }
}
