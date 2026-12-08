use std::collections::BTreeMap;

use super::{RaftState, Transition};
use crate::raft::Core;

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
