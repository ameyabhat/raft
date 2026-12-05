use super::{RaftState, Transition};
use crate::raft::Core;

#[allow(dead_code)] // not wired up yet
#[derive(Debug, Clone)]
pub struct Candidate {
    pub(crate) election_timeout_remaining: u32,
}

impl<K, V> RaftState<K, V> for Candidate {
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        todo!()
    }
}
