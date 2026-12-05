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
}
