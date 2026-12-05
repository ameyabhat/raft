use raft::ReplicaState;

use crate::Node;
use serde::Deserialize;

use crate::Driver;

/// Expected state of one replica after the run. Every field except `id` is
/// optional, and only the ones present are checked.
///
/// To add an assertion: add an `Option` field here, write a `check_*`
/// function below, and add it to the list in `check`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeAssertion {
    pub id: u32,
    pub state: Option<String>,
    // (term, voted_for)
    pub vote_history: Option<Vec<(u32, u32)>>,
}

impl NodeAssertion {
    /// Returns one message per failed check.
    pub fn check(&self, driver: &Driver) -> Vec<String> {
        let Some(node) = driver.nodes.get(&self.id) else {
            return vec![format!("node {}: no such node", self.id)];
        };

        let results = [
            self.state.as_ref().and_then(|e| check_state(node, e)),
            self.vote_history
                .as_ref()
                .and_then(|e| check_vote_history(node, e)),
        ];

        results
            .into_iter()
            .flatten()
            .map(|failure| format!("node {}: {failure}", self.id))
            .collect()
    }
}

fn check_state(node: &Node, expected: &str) -> Option<String> {
    let actual = state_name(&node.state);
    (actual != expected).then(|| format!("state: expected {expected}, got {actual}"))
}

fn check_vote_history(_node: &Node, _expected: &[(u32, u32)]) -> Option<String> {
    Some("vote_history: Node has no vote_history field yet".to_string())
}

fn state_name(state: &ReplicaState) -> &'static str {
    match state {
        ReplicaState::Leader(_) => "leader",
        ReplicaState::Follower(_) => "follower",
        ReplicaState::Candidate(_) => "candidate",
    }
}
