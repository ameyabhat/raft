use crate::messages::{Key, Value};
/*
Ok what am I doing here

I want to write a sans-io implementation of raft

https://www.firezone.dev/blog/sans-io
- This is what im looking at
- Dependency inversion ... the modeling here is tricky


There are things that happen to the server, and there are messages that they receive
They aren't different!
The passage of time is the exact same thing from the perspective of a sans io servier as a message

Ok so the events in are
- time
- append entries(heartbeat is just an empty append entries)
- request vote
- InstallSnapshot

What are the events out?
- Send a message (to who?)
    - Where the messages are one of AppendEntries, RequestVote, and eventually InstallSnapshot
- Append something to its own storage? some notion of committing a message - although I guess i should decouple committing something to storage from committing it to the log
    - I don't know what this is about
*/

use std::{
    collections::{BTreeMap, HashSet},
    todo,
};

use crate::{
    messages::{EventIn, EventOut, LogEntry, ServerMessage},
    state::Transition,
};
use crate::{state::ReplicaState, Destination};

#[derive(Debug)]
pub struct Log<K, V> {
    // Term, log entry
    pub log: Vec<(u32, LogEntry<K, V>)>,
    pub commit_index: u32,
    pub applied_index: u32,
}

impl<K, V> Log<K, V> {
    // log is 1 indexed, so that an empty log has index position 0
    // | x | y | z |
    // ^ That's position 0
    // | x | y | z |
    //     ^ That's position 1
    // |
    // ^ That's position 0
    // last log index, last log term
    pub fn last_log_info(&self) -> (u32, u32) {
        match self.log.last() {
            Some((term, _)) => (self.log.len() as u32, *term),
            None => (0, 0),
        }
    }

    // last log index, last log term
    pub fn append(&mut self, entries: Vec<(u32, LogEntry<K, V>)>) -> (u32, u32) {
        self.log.extend(entries);
        self.last_log_info()
    }

    // This is the next index im planning on sending to someone
    // log index, log term
    pub fn prev_log_info(&self, next_index: u32) -> (u32, u32) {
        // first index in the log is 1, so if the next index is 1, then you're talking about an empty log
        if next_index == 1 {
            (0, 0)
        } else {
            // -2 b/c the log is 1 indexed, but I'm indexing as if im 0 indexed
            let (prev_term, _) = self.log[(next_index - 2) as usize];
            (next_index - 1, prev_term)
        }
    }

    // This only sends back the term
    pub fn term_at(&self, index: u32) -> Option<u32> {
        if index == 0 {
            Some(0)
        } else {
            self.log.get((index - 1) as usize).map(|(term, _)| *term)
        }
    }

    pub fn overwrite_inclusive(
        &mut self,
        entries: Vec<(u32, LogEntry<K, V>)>,
        index: u32,
    ) -> (u32, u32) {
        // This is a 1 indexed index
        self.log.truncate((index - 1) as usize);
        self.append(entries)
    }
}

/// Source of election timeouts. Injected so the core stays deterministic:
/// tests pass a scripted sequence, a simulator can wrap a seeded RNG.
/// Panics when exhausted.
pub struct ElectionTimeouts(Box<dyn Iterator<Item = u32>>);

impl ElectionTimeouts {
    pub fn new(it: impl Iterator<Item = u32> + 'static) -> Self {
        ElectionTimeouts(Box::new(it))
    }

    pub fn next(&mut self) -> u32 {
        self.0.next().expect("election timeout iterator exhausted")
    }
}

impl std::fmt::Debug for ElectionTimeouts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ElectionTimeouts(..)")
    }
}

#[derive(Debug)]
// Ok what am I thinking about
// 1. puts need to get responded to by the leader - puts get responded to when they're committed. Which means that until they're committed, i need to hold on to client responses.
//    How do i tell what's committed? Obviously by the commit index. which means i need the leader to store something that maps client requests to log indices.
//    More accurately - I should easily be able to find all client requests that have been recorded below a certain client index. What's a data structure that does this?
//    A binary tree? tbh could also just use a btree map - actually an excellent data structure for this.  ok nice, decided. I need a btree map of entries
//   What happens if a leader doesn't respond? A new leader will get elected, and then that leader will try to commit. Storage is handled separately, and that's where the idempotency component is built.
//   basically then my commit to storage also carries the idempotency key of the request. requests that have already been applied will not be applied again
//    Is it possible for something that's been applied to be applied again?  Hmm let me think
//      - i mean i guess if the client sends me the same request twice idk - the log will just append it. I don't think there are other casess though
//  Ok im not worrying about idempotency anymore, but im still doing the btreemap thing
pub struct Core<K, V> {
    pub id: u32,
    pub current_term: u32,
    pub peers: Vec<u32>,
    pub heartbeat_timeout: u32,
    pub election_timeouts: ElectionTimeouts,
    // Map from term to machine that this replica voted for
    pub voting_history: BTreeMap<u32, u32>,
    // Map from term to machines that have voted for this machine in that term
    // This could probably go inside the candidate state, and be just a hashset, but I minorly like having the history to inspect here
    pub votes_from_history: BTreeMap<u32, HashSet<u32>>,
    pub log: Log<K, V>,
}

impl<K: Key, V: Value> Core<K, V> {
    pub fn next_election_timeout(&mut self) -> u32 {
        self.election_timeouts.next()
    }

    // Who has this candidate voted for in the given term? If any
    pub fn voted_for(&self, term: u32) -> Option<u32> {
        self.voting_history.get(&term).copied()
    }

    pub fn vote_for(&mut self, term: u32, replica_id: u32) -> Option<u32> {
        self.voting_history.insert(term, replica_id)
    }

    pub fn vote_from(&mut self, term: u32, replica_id: u32) {
        self.votes_from_history
            .entry(term)
            .or_default()
            .insert(replica_id);
    }

    pub fn sufficient_votes_in_current_term(&mut self) -> bool {
        let ballot_box = self
            .votes_from_history
            .entry(self.current_term)
            .or_default();

        let votes_in_term = ballot_box.len();
        let required_for_quorum = self.peers.len().div_ceil(2) + 1;

        votes_in_term >= required_for_quorum
    }

    pub fn construct_vote(&mut self, should_vote: bool, to: u32) -> Transition<K, V> {
        (
            // No state change required b/c I'm in follower mode anyway
            None,
            vec![EventOut::SendServerMessage(
                ServerMessage::RequestVoteReply {
                    term: self.current_term,
                    vote_granted: should_vote,
                },
                Destination::To(to),
            )],
        )
    }

    pub fn start_election(&mut self) -> Transition<K, V> {
        self.current_term += 1;
        // I've voted in this term
        self.voting_history.insert(self.current_term, self.id);

        // I've voted for myself
        self.vote_from(self.current_term, self.id);

        let (last_log_index, last_log_term) = self.log.last_log_info();

        (
            Some(ReplicaState::candidate(self.next_election_timeout())),
            vec![EventOut::SendServerMessage(
                ServerMessage::RequestVote {
                    term: self.current_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
                Destination::All,
            )],
        )
    }

    pub fn extend_log(
        &mut self,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, LogEntry<K, V>)>,
        leader_commit: u32,
    ) -> Vec<EventOut<K, V>> {
        /*
                1. Reply false if term < currentTerm (§5.1) (done above)
        2. Reply false if log doesn’t contain an entry at prevLogIndex
        whose term matches prevLogTerm (§5.3)
        3. If an existing entry conflicts with a new one (same index
        but different terms), delete the existing entry and all that
        follow it (§5.3)
        4. Append any new entries not already in the log
        5. If leaderCommit > commitIndex, set commitIndex =
        min(leaderCommit, index of last new entry)
                 */
        match self.log.term_at(prev_log_index) {
            Some(term) if term == prev_log_term => {
                let len = entries.len();
                for (i, (sender_entry_term, _)) in entries.iter().enumerate() {
                    let relative_log_index = prev_log_index + 1 + i as u32;
                    match self.log.term_at(relative_log_index) {
                        Some(receiver_entry_term) if *sender_entry_term == receiver_entry_term => {
                            continue
                        }
                        Some(_) | None => {
                            self.log
                                .overwrite_inclusive(entries[i..].to_vec(), relative_log_index);
                            break;
                        }
                    }
                }

                if leader_commit > self.log.commit_index {
                    self.log.commit_index =
                    	// index of the last NEW entry! not last entry in the log!
                        std::cmp::min(leader_commit, prev_log_index + len as u32);
                }

                vec![EventOut::SendServerMessage(
                    ServerMessage::AppendEntriesReply {
                        term: self.current_term,
                        success: true,
                        index: prev_log_index + len as u32,
                    },
                    Destination::To(leader_id),
                )]
            }
            Some(_) | None => vec![EventOut::SendServerMessage(
                ServerMessage::AppendEntriesReply {
                    term: self.current_term,
                    success: false,
                    index: prev_log_index,
                },
                Destination::To(leader_id),
            )],
        }
    }

    pub fn append_entries(
        &mut self,
        term: u32,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, LogEntry<K, V>)>,
        leader_commit: u32,
    ) -> Transition<K, V> {
        if term < self.current_term {
            return (
                None,
                vec![EventOut::SendServerMessage(
                    ServerMessage::AppendEntriesReply {
                        term: self.current_term,
                        success: false,
                        index: prev_log_index,
                    },
                    Destination::To(leader_id),
                )],
            );
        }

        (
            // I'm doing this b/c a follower might adopt a new leader. also randomizing election timeouts on each emssages is fine
            Some(ReplicaState::follower_with_leader(
                self.next_election_timeout(),
                Some(leader_id),
            )),
            self.extend_log(
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            ),
        )
    }
}

#[derive(Debug)]
pub struct Node<K, V> {
    pub state: ReplicaState,
    pub core: Core<K, V>,
    // These only exist if we're in a leader state - I might move them into the replica state.

    /*
    What does a node have?
    - Leader election
        - state
    - log replication.

    Thats it

    What properties do i want?
    - no IO at this layer!
    - all functions accept a message, operate over the existing state of the node, then emit a set of events for the replica to follow
    - These events are "commit", "send message	". Idk exactly what these messages are yet. probably have something to do with persisting to disk
        - storage is a separately attachment which I would love to build later

    - It should be really easy to test this
    - Here are the guarantees I get:
      Election Safety: at most one leader can be elected in a given term. §5.2
      Leader Append-Only: a leader never overwrites or deletes entries in its log; it only appends new entries. §5.3
      Log Matching: if two logs contain an entry with the same index and term, then the logs are identical in all entries up through the given index. §5.3
      Leader Completeness: if a log entry is committed in a given term, then that entry will be present in the logs of the leaders for all higher-numbered terms. §5.4
      State Machine Safety: if a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index. §5.4.3


    Message types:
    - AppendEntries
    - RequestVote
    - InstallSnapshot
    */
}

impl<K: Key, V: Value> Node<K, V> {
    pub fn new(
        id: u32,
        peers: Vec<u32>,
        election_timeouts: impl Iterator<Item = u32> + 'static,
        heartbeat_timeout: u32,
    ) -> Self {
        let mut core: Core<K, V> = Core {
            id,
            current_term: 0,
            peers,
            election_timeouts: ElectionTimeouts::new(election_timeouts),
            heartbeat_timeout,
            voting_history: BTreeMap::new(),
            votes_from_history: BTreeMap::new(),
            log: Log {
                log: Vec::new(),
                commit_index: 0,
                applied_index: 0,
            },
        };

        Node {
            state: ReplicaState::follower(core.next_election_timeout()),
            core,
        }
    }

    pub fn next(&mut self, e: EventIn<K, V>) -> Vec<EventOut<K, V>> {
        let (next_state, actions) = match e {
            EventIn::Tick => self.state.role().tick(&mut self.core),
            EventIn::ServerMessage(source, message) => self.handle_server_message(source, message),
            EventIn::ClientIn(id, message) => match message {
                crate::ClientIn::Put(key, value) => {
                    self.state.role().put(&mut self.core, key, value, id)
                }
                crate::ClientIn::Read(key) => todo!(),
            },
        };

        if let Some(state) = next_state {
            self.state = state
        }

        actions
    }

    fn handle_server_message(
        &mut self,
        source_id: u32,
        server_message: ServerMessage<K, V>,
    ) -> Transition<K, V> {
        if server_message.term() > self.core.current_term {
            // we need to convert to follower state in this case
            self.core.current_term = server_message.term();

            match &self.state {
                ReplicaState::Leader(_) | ReplicaState::Candidate(_) => {
                    self.state = ReplicaState::follower_with_leader(
                        self.core.next_election_timeout(),
                        server_message.leader(),
                    );
                }
                ReplicaState::Follower(follower) => {
                    self.state = ReplicaState::follower_with_leader(
                        follower.election_timeout_remaining,
                        server_message.leader(),
                    );
                }
            }
        }

        match server_message {
            ServerMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.state.role().handle_request_vote(
                &mut self.core,
                source_id,
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            ),
            ServerMessage::RequestVoteReply { term, vote_granted } => self
                .state
                .role()
                .handle_request_vote_reply(&mut self.core, source_id, term, vote_granted),

            ServerMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.state.role().handle_append_entries(
                &mut self.core,
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            ),
            ServerMessage::AppendEntriesReply {
                term,
                success,
                index: match_index,
            } => self.state.role().handle_append_entries_reply(
                &mut self.core,
                source_id,
                term,
                success,
                match_index,
            ),
        }
    }
}
