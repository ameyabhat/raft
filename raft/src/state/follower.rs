use super::{RaftState, ReplicaState, Transition};
use crate::messages::{Destination, EventOut, ServerMessage};
use crate::raft::Core;

#[derive(Debug, Clone)]
pub struct Follower {
    pub(crate) election_timeout_remaining: u32,
}

impl<K, V> RaftState<K, V> for Follower {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        self.election_timeout_remaining -= 1;

        if self.election_timeout_remaining == 0 {
            core.current_term += 1;
            core.voting_history.insert(core.current_term, core.id);

            core.voted_for_history
                .entry(core.current_term)
                .or_default()
                .insert(core.id);

            let (last_log_index, last_log_term) = core.log.last_log_info();

            (
                Some(ReplicaState::candidate(core.election_timeout)),
                vec![EventOut::SendMessage(
                    ServerMessage::RequestVote {
                        term: core.current_term,
                        candidate_id: core.id,
                        last_log_index,
                        last_log_term,
                    },
                    Destination::All,
                )],
            )
        } else {
            (None, vec![])
        }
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
