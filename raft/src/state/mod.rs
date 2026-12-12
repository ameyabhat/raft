mod candidate;
mod follower;
mod leader;

use std::collections::BTreeMap;

pub use candidate::Candidate;
pub use follower::Follower;
pub use leader::Leader;

use crate::messages::EventOut;
use crate::raft::Core;
use crate::LogEntry;

pub(crate) type Transition<K, V> = (Option<ReplicaState>, Vec<EventOut<K, V>>);
pub(crate) trait RaftState<K, V> {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V>;
    fn handle_request_vote(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        candidate_id: u32,
        last_log_index: u32,
        last_log_term: u32,
    ) -> Transition<K, V>;
    fn handle_request_vote_reply(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        vote_granted: bool,
    ) -> Transition<K, V>;
    fn handle_append_entries(
        &mut self,
        core: &mut Core<K, V>,
        term: u32,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, LogEntry<K, V>)>,
        leader_commit: u32,
    ) -> Transition<K, V>;
    fn handle_append_entries_reply(
        &mut self,
        core: &mut Core<K, V>,
        term: u32,
        success: bool,
    ) -> Transition<K, V>;
}

#[derive(Debug, Clone)]
pub enum ReplicaState {
    Leader(Leader),
    Follower(Follower),
    Candidate(Candidate),
}

impl ReplicaState {
    pub fn follower(election_timeout: u32) -> Self {
        ReplicaState::Follower(Follower {
            election_timeout_remaining: election_timeout,
            leader_id: None,
        })
    }

    pub fn follower_with_leader(election_timeout: u32, leader: Option<u32>) -> Self {
        ReplicaState::Follower(Follower {
            election_timeout_remaining: election_timeout,
            leader_id: leader,
        })
    }

    pub fn candidate(election_timeout: u32) -> Self {
        ReplicaState::Candidate(Candidate {
            election_timeout_remaining: election_timeout,
        })
    }

    pub fn leader(heartbeat_timeout: u32) -> Self {
        ReplicaState::Leader(Leader {
            heartbeat_timeout_remaining: heartbeat_timeout,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
        })
    }

    pub(crate) fn role<K, V>(&mut self) -> &mut dyn RaftState<K, V> {
        match self {
            ReplicaState::Leader(leader) => leader,
            ReplicaState::Follower(follower) => follower,
            ReplicaState::Candidate(candidate) => candidate,
        }
    }
}
