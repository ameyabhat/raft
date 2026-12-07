use super::{RaftState, Transition};
use crate::raft::Core;

#[allow(dead_code)] // not wired up yet
#[derive(Debug, Clone)]
pub struct Candidate {
    pub(crate) election_timeout_remaining: u32,
}

impl<K, V> RaftState<K, V> for Candidate {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        // tick in candidate state is just seeing if it should start another election or not
        todo!()
    }

    fn handle_request_vote(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        candidate_id: u32,
        last_log_index: u32,
        last_log_term: u32,
    ) -> Transition<K, V> {
        // If the canddiate receeievs a request vote that has a higher log index and a later term,
        todo!()
    }

    fn handle_request_vote_reply(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        vote_granted: bool,
    ) -> Transition<K, V> {
        todo!()
    }
}
