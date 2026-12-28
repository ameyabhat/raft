use crate::messages::{Key, Value};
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
        from: u32,
        term: u32,
        success: bool,
        index: u32,
    ) -> Transition<K, V>;

    fn put(
        &mut self,
        core: &mut Core<K, V>,
        key: K,
        value: V,
        message_id: u128,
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

    pub fn leader(heartbeat_timeout: u32, last_log_index: u32, peers: &[u32]) -> Self {
        // TODO: this needs to take in a core and then also initialize the next and match index correctly
        ReplicaState::Leader(Leader {
            heartbeat_timeout_remaining: heartbeat_timeout,
            // What should i init next index and match index at?
            // My guess is that next index should get initialized by assuming that every replica has all the entries that I have
            // The reason that I think this makes sense is b/c I can recover by just backing off on the next index
            // So i init to last log index + 1
            next_index: peers.iter().map(|p| (*p, last_log_index + 1)).collect(),
            // Conversely, I think this makes sense to initialize w/ all peers at 0
            match_index: peers.iter().map(|p| (*p, 0)).collect(),
            pending_puts: BTreeMap::new(),
            /*
            paper agrees w/ me
            nextIndex[] for each server, index of the next log entry to send to that server (initialized to leader  last log index + 1)
            matchIndex[] for each server, index of highest log entry
            known to be replicated on server
            (initialized to 0, increases monotonically)
             */
        })
    }

    pub(crate) fn role<K: Key, V: Value>(&mut self) -> &mut dyn RaftState<K, V> {
        match self {
            ReplicaState::Leader(leader) => leader,
            ReplicaState::Follower(follower) => follower,
            ReplicaState::Candidate(candidate) => candidate,
        }
    }
}
