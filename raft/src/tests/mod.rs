//! Unit tests for a single node: build it, feed it events through `next`,
//! and check the returned events plus the resulting state.

use crate::messages::{ClientIn, Destination, EventIn, EventOut, LogEntry, ServerMessage};
use crate::raft::Node;
use crate::state::ReplicaState;

type N = Node<String, u32>;

mod append_entries;
mod candidate;
mod follower;
mod leader;
mod put;

// ---------- helpers ----------

/// Node `id` in a cluster of `ids`. `timeouts` is the scripted election
/// timeout sequence; `Node::new` consumes the first one.
fn node(id: u32, ids: &[u32], timeouts: &[u32], heartbeat: u32) -> N {
    let peers = ids.iter().copied().filter(|&p| p != id).collect();
    Node::new(id, peers, timeouts.to_vec().into_iter(), heartbeat)
}

fn from(src: u32, msg: ServerMessage<String, u32>) -> EventIn<String, u32> {
    EventIn::ServerMessage(src, msg)
}

fn send(msg: ServerMessage<String, u32>, dst: Destination) -> EventOut<String, u32> {
    EventOut::SendServerMessage(msg, dst)
}

fn request_vote(
    term: u32,
    candidate_id: u32,
    last_log_index: u32,
    last_log_term: u32,
) -> ServerMessage<String, u32> {
    ServerMessage::RequestVote {
        term,
        candidate_id,
        last_log_index,
        last_log_term,
    }
}

fn vote_reply(term: u32, vote_granted: bool) -> ServerMessage<String, u32> {
    ServerMessage::RequestVoteReply { term, vote_granted }
}

fn put(id: u128, key: &str, value: u32) -> EventIn<String, u32> {
    EventIn::ClientIn(id, ClientIn::Put(key.to_string(), value))
}

fn heartbeat(term: u32, leader_id: u32) -> ServerMessage<String, u32> {
    ServerMessage::AppendEntries {
        term,
        leader_id,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit: 0,
    }
}

/// Appends entries with the given terms to the node's log.
fn set_log(n: &mut N, terms: &[u32]) {
    for &t in terms {
        n.core.log.log.push((t, LogEntry::NoOp));
    }
}

/// Makes `n` a leader the way winning an election would: next_index set past
/// its last entry, match_index at 0.
fn make_leader(n: &mut N, heartbeat: u32) {
    let (last_log_index, _) = n.core.log.last_log_info();
    n.state = ReplicaState::leader(heartbeat, last_log_index, &n.core.peers);
}

fn follower_timer(n: &N) -> u32 {
    match &n.state {
        ReplicaState::Follower(f) => f.election_timeout_remaining,
        other => panic!("expected follower, got {other:?}"),
    }
}

fn follower_leader(n: &N) -> Option<u32> {
    match &n.state {
        ReplicaState::Follower(f) => f.leader_id,
        other => panic!("expected follower, got {other:?}"),
    }
}

fn candidate_timer(n: &N) -> u32 {
    match &n.state {
        ReplicaState::Candidate(c) => c.election_timeout_remaining,
        other => panic!("expected candidate, got {other:?}"),
    }
}

/// The leader state, for tests that set up or inspect leader fields.
fn leader_mut(n: &mut N) -> &mut crate::state::Leader {
    match &mut n.state {
        ReplicaState::Leader(l) => l,
        other => panic!("expected leader, got {other:?}"),
    }
}

fn leader_timer(n: &N) -> u32 {
    match &n.state {
        ReplicaState::Leader(l) => l.heartbeat_timeout_remaining,
        other => panic!("expected leader, got {other:?}"),
    }
}
