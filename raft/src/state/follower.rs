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
            (
                Some(ReplicaState::candidate(core.election_timeout)),
                vec![EventOut::SendMessage(
                    ServerMessage::RequestVote(core.current_term, core.id, 0, 0),
                    Destination::All,
                )],
            )
        } else {
            (None, vec![])
        }
    }
}
