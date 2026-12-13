use super::{RaftState, Transition};
use crate::messages::ClientOut::Redirect;
use crate::messages::{Destination, ServerMessage};
use crate::messages::{Key, Value};
use crate::raft::Core;
use crate::EventIn::ClientIn;
use crate::EventOut::{ClientOut, SendServerMessage};
use crate::ReplicaState;

#[derive(Debug, Clone)]
pub struct Follower {
    pub(crate) election_timeout_remaining: u32,
    pub(crate) leader_id: Option<u32>,
}

impl<K: Key, V: Value> RaftState<K, V> for Follower {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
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
        candidate_last_log_index: u32,
        candidate_last_log_term: u32,
    ) -> Transition<K, V> {
        if source_id != candidate_id {
            panic!("source id isn't equal to candidate id, something's fucked up")
        }
        // if follower hasn't already voted for someone,
        //  and if the last log index and last log term is at least as long as the request we've received

        if term < core.current_term {
            return core.construct_vote(false, source_id);
        }

        match core.voted_for(term) {
            Some(voted_for) => {
                // I've already voted for someone in this term, so i don't need to reset my election timeout
                core.construct_vote(candidate_id == voted_for, source_id)
            }
            // We haven't voted for anyone in this term, so we're going to check to see if our log is at l

            /*
                 Raft determines which of two logs is more up-to-date
            by comparing the index and term of the last entries in the
            logs. If the logs have last entries with different terms, then
            the log with the later term is more up-to-date. If the logs
            end with the same term, then whichever log is longer is
            more up-to-date.
                 */
            None => {
                let (voter_last_log_index, voter_last_log_term) = core.log.last_log_info();

                // so "at least as update to date" means that the term must be greate, or if the terms are the same then the log index should be later
                let should_vote = candidate_last_log_term > voter_last_log_term
                    || (candidate_last_log_term == voter_last_log_term
                        && candidate_last_log_index >= voter_last_log_index);

                // If you should vote
                if should_vote {
                    // Record that you've cast your vote
                    core.vote_for(term, candidate_id);

                    // Reset your election timer so you don't cast a competing vote
                    self.election_timeout_remaining = core.next_election_timeout();
                }

                // Cast your vote
                core.construct_vote(should_vote, source_id)
            }
        }
    }

    fn handle_request_vote_reply(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        vote_granted: bool,
    ) -> Transition<K, V> {
        // I can certainly get a request vote reply but have alreday transitioned to being a follower of another leader
        // Gotta figure out what im doing in
        (None, vec![])
    }

    fn handle_append_entries_reply(
        &mut self,
        core: &mut Core<K, V>,
        term: u32,
        success: bool,
    ) -> Transition<K, V> {
        // This can get an append entries reply from an old term, so its going to be a no-op
        (None, vec![])
    }

    fn handle_append_entries(
        &mut self,
        core: &mut Core<K, V>,
        term: u32,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, crate::LogEntry<K, V>)>,
        leader_commit: u32,
    ) -> Transition<K, V> {
        if term < core.current_term {
            (
                None,
                vec![SendServerMessage(
                    ServerMessage::AppendEntriesReply {
                        term: core.current_term,
                        success: false,
                        match_index: None,
                    },
                    Destination::To(leader_id),
                )],
            )
        } else {
            // I think for heartbeats this is sufficient?
            (
                Some(ReplicaState::follower_with_leader(
                    core.next_election_timeout(),
                    Some(leader_id),
                )),
                vec![SendServerMessage(
                    ServerMessage::AppendEntriesReply {
                        term: core.current_term,
                        success: true,
                        match_index: Some(0),
                    },
                    Destination::To(leader_id),
                )],
            )
        }
    }

    fn put(
        &mut self,
        core: &mut Core<K, V>,
        key: K,
        value: V,
        message_id: u128,
    ) -> Transition<K, V> {
        (None, vec![ClientOut(Redirect(self.leader_id))])
    }
}
