use crate::Node;
use serde::Deserialize;

/// Initial state for one replica. New initialization parameters go here,
/// and get applied in `build`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSetup {
    pub id: u32,
    pub election_timeout: u32,
    pub heartbeat_timeout: u32,
}

impl NodeSetup {
    /// `cluster` is every node id in the scenario, including this one.
    pub fn build(&self, cluster: &[u32]) -> Node {
        let peers = cluster
            .iter()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        Node::new(
            self.id,
            peers,
            self.election_timeout,
            self.heartbeat_timeout,
        )
    }
}
