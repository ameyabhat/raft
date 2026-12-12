use std::collections::BTreeMap;

use super::{RaftState, Transition};
use crate::{raft::Core, Destination, EventOut::SendMessage, ServerMessage};

#[allow(dead_code)] // not wired up yet
#[derive(Debug, Clone)]
pub struct Leader {
    // map from replica id to next log entry to send
    pub(crate) next_index: BTreeMap<u32, u32>,
    // for each server, index of highest log entry known to be replicated on server (initialized to 0, increases monotonically)
    pub(crate) match_index: BTreeMap<u32, u32>,
    pub(crate) heartbeat_timeout_remaining: u32,
}

impl<K, V> RaftState<K, V> for Leader {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        self.heartbeat_timeout_remaining -= 1;

        // If its heartbeat time, send one
        if self.heartbeat_timeout_remaining == 0 {
            self.heartbeat_timeout_remaining = core.heartbeat_timeout;
            (
                None,
                vec![SendMessage(
                    ServerMessage::AppendEntries {
                        term: core.current_term,
                        leader_id: core.id,
                        prev_log_index: 0,
                        prev_log_term: 0,
                        entries: vec![],
                        leader_commit: 0,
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
        core.construct_vote(false, source_id)
    }

    fn handle_request_vote_reply(
        &mut self,
        core: &mut Core<K, V>,
        source_id: u32,
        term: u32,
        vote_granted: bool,
    ) -> Transition<K, V> {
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
        // stale message
        if term < core.current_term {
            (
                None,
                vec![SendMessage(
                    ServerMessage::AppendEntriesReply {
                        term: core.current_term,
                        success: false,
                        match_index: None,
                    },
                    Destination::To(leader_id),
                )],
            )
        } else if term == core.current_term {
            panic!("AAHHHH only one leader property violated!!!")
        } else {
            panic!("Hmm we really shouldn't be in this state - switching to a follower upon seeing a higher term should be handled at the top of next()")
        }
    }

    fn handle_append_entries_reply(
        &mut self,
        core: &mut Core<K, V>,
        term: u32,
        success: bool,
    ) -> Transition<K, V> {
        // Hmmmmm what to do what to do
        // I don't think there's anything i need to do here right?
        (None, vec![])
    }
}
