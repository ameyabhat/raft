use super::{RaftState, Transition};
use crate::{
    raft::Core,
    Destination,
    EventOut::{self, SendMessage},
    ReplicaState, ServerMessage,
};

#[allow(dead_code)] // not wired up yet
#[derive(Debug, Clone)]
pub struct Candidate {
    pub(crate) election_timeout_remaining: u32,
}

impl<K, V> RaftState<K, V> for Candidate {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        // All i need to do here is restart the election if the timer runs out
        self.election_timeout_remaining -= 1;

        if self.election_timeout_remaining == 0 {
            core.start_election()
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
        core.construct_vote(false, source_id)
    }

    fn handle_request_vote_reply(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        vote_granted: bool,
    ) -> Transition<K, V> {
        // Lets implement this one now
        // what happens here - i just accept votes and count them.
        // if i have n/2 + 1 votes, then i call myself a leader and distribute empty append entries to all replicas

        // what does that mean concretely? Look at the message that just came in. if it is vote granted false, do nothing

        // if the current term is higher than what I expected, at this point I've alreday returned to follower. we assume that we're safe here

        if !vote_granted {
            return (None, vec![]);
        }

        core.vote_from(term, source_id);

        if core.sufficient_votes(term) {
            let (last_log_index, last_log_term) = core.log.last_log_info();
            (
                Some(ReplicaState::leader(core.heartbeat_timeout)),
                vec![SendMessage(
                    ServerMessage::AppendEntries {
                        term: core.current_term,
                        leader_id: core.id,
                        prev_log_index: last_log_index,
                        prev_log_term: last_log_term,
                        // TODO: leaving this as an empty vec for now,
                        // but i need to replace this with a no-op message before we implement reads
                        entries: vec![],
                        leader_commit: core.log.commit_index,
                    },
                    Destination::All,
                )],
            )
        } else {
            (None, vec![])
        }
    }

    fn handle_append_entries(
        &mut self,
        term: u32,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, crate::LogEntry<K, V>)>,
        leader_commit: u32,
    ) -> Transition<K, V> {
        todo!()
    }
}
