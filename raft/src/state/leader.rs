use crate::messages::{Key, Value};
use std::collections::BTreeMap;

use super::{RaftState, Transition};
use crate::{raft::Core, Destination, EventOut::SendServerMessage, LogEntry::Put, ServerMessage};

#[allow(dead_code)] // not wired up yet
#[derive(Debug, Clone)]
pub struct Leader {
    // map from replica id to next log entry to send
    pub(crate) next_index: BTreeMap<u32, u32>,
    // for each server, index of highest log entry known to be replicated on server (initialized to 0, increases monotonically)
    pub(crate) match_index: BTreeMap<u32, u32>,
    pub(crate) heartbeat_timeout_remaining: u32,
    // from log index to requestID - it kinda sucks that I'm tightly coupling things on the interface with the items but thats ok for now
    // I think the right thing to do is to do what etcd does and generate the ids internally, especially if i don't have an idempotency key.
    // Hmmm but then how do i know who to respond to? Maybe i just maek the routing the responsibility of the harness.
    //  I assume that the harness is mapping request ids to ppl to respond to
    pub(crate) pending_puts: BTreeMap<u32, u128>,
}

impl Leader {
    fn construct_append_entry<K: Key, V: Value>(
        &self,
        core: &Core<K, V>,
        p: u32,
    ) -> ServerMessage<K, V> {
        // wooo time to construct an append entry
        // for a single peer, I want to send them all the messages from their next index to the end
        // worth being slightly careful about indexing here - inclusive index?
        // Next index is the next index TO send! so through the end

        let next_index = self
            .next_index
            .get(&p)
            .expect("There needs to be a peer entry in the next index");

        let (prev_log_index, prev_log_term) = core.log.prev_log_info(*next_index);

        // Ok now i need to actually get the entries
        let entries = &core.log.log[(next_index - 1) as usize..];

        ServerMessage::AppendEntries {
            term: core.current_term,
            leader_id: core.id,
            prev_log_index,
            prev_log_term,
            entries: entries.to_vec(),
            leader_commit: core.log.commit_index,
        }
    }
}

impl<K: Key, V: Value> RaftState<K, V> for Leader {
    // This tick really should do a lot more than just send a heartbeat. TODO: come back to this
    // It should just be replicating messages to the followers. If there are followers behind on the next index, it should send
    // later ameya: I don't know if this is true or not ^ I think this whole thing can be event driven, its not clear to me that there are gaps that need to be filled by the tick
    fn tick(&mut self, core: &mut Core<K, V>) -> Transition<K, V> {
        self.heartbeat_timeout_remaining -= 1;

        // If its heartbeat time, send one
        if self.heartbeat_timeout_remaining == 0 {
            self.heartbeat_timeout_remaining = core.heartbeat_timeout;
            (
                None,
                vec![SendServerMessage(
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
                vec![SendServerMessage(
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

    fn put(
        &mut self,
        core: &mut Core<K, V>,
        key: K,
        value: V,
        message_id: u128,
    ) -> Transition<K, V> {
        // If i receive a put, i should add it to my log!
        let (last_log_index, _) = core.log.append(&mut vec![(
            core.current_term,
            Put(message_id, (key, value)),
        )]);

        // The last log index is the 1 indexed location of what i just wrote. I'm adding it to pending puts so that when commits happen, i know who to respond to
        self.pending_puts.insert(last_log_index, message_id);

        // Now i need to tell all my friends about it! I need to send them append entries based on how far behind i think they are
        let append_entries = core
            .peers
            .iter()
            // This is a function that constructs the apprporiate append entries from
            .map(|p| SendServerMessage(self.construct_append_entry(core, *p), Destination::To(*p)))
            .collect();

        // All of my next indexes should now be the last log index + 1 b/c i just sent them everything i have
        self.next_index = core
            .peers
            .iter()
            .map(|p| (*p, last_log_index + 1))
            .collect();

        // Now i need to implement append entry handling and backoff in the case that we don't match
        // I also need t implement overriding
        // And i think that's basically all the edge cases?

        (None, append_entries)
    }
}
