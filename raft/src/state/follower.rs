use super::{RaftState, ReplicaState, Transition};
use crate::messages::{Destination, EventOut, ServerMessage};
use crate::raft::Core;
use crate::EventOut::SendMessage;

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

            core.votes_from_history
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
        candidate_last_log_index: u32,
        candidate_last_log_term: u32,
    ) -> Transition<K, V> {
        if source_id != candidate_id {
            panic!("source id isn't equal to candidate id, something's fucked up")
        }
        // if follower hasn't already voted for someone,
        //  and if the last log index and last log term is at least as long as the request we've received
        let current_term = core.current_term;
        let construct_vote = |should_vote: bool| {
            (
                // No state change required b/c I'm in follower mode anyway
                None,
                vec![SendMessage(
                    ServerMessage::RequestVoteReply {
                        term: current_term,
                        vote_granted: should_vote,
                    },
                    Destination::To(source_id),
                )],
            )
        };

        if term < core.current_term {
            return construct_vote(false);
        }

        match core.voted_for(term) {
            Some(voted_for) => {
                self.election_timeout_remaining = core.election_timeout;
                construct_vote(candidate_id == *voted_for)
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

                // so "at least as update to date" means that the term must be greater (which i know from the above that it is )
                let should_vote = candidate_last_log_term > voter_last_log_term
                    || (candidate_last_log_term == voter_last_log_term
                        && candidate_last_log_index >= voter_last_log_index);

                // If you should vote
                if should_vote {
                    // Record that you've cast your vote
                    core.vote_for(term, candidate_id);

                    // Reset your election timer so you don't cast a competing vote
                    self.election_timeout_remaining = core.election_timeout;
                }

                // Cast your vote
                construct_vote(should_vote)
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
        todo!()
    }
}
