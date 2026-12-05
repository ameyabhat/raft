mod candidate;
mod follower;
mod leader;

pub use candidate::Candidate;
pub use follower::Follower;
pub use leader::Leader;

use crate::messages::EventOut;
use crate::raft::Core;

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
        })
    }

    pub fn candidate(election_timeout: u32) -> Self {
        ReplicaState::Candidate(Candidate {
            election_timeout_remaining: election_timeout,
        })
    }

    pub fn leader() -> Self {
        todo!()
    }

    pub(crate) fn role<K, V>(&mut self) -> &mut dyn RaftState<K, V> {
        match self {
            ReplicaState::Leader(leader) => leader,
            ReplicaState::Follower(follower) => follower,
            ReplicaState::Candidate(candidate) => candidate,
        }
    }
}
