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

pub type Data<K, V> = (K, V);

#[derive(Debug, Clone)]
pub struct Leader {
    // map from replica id to next log entry to send
    next_index: BTreeMap<u32, u32>,
    // for each server, index of highest log entry known to be replicated on server (initialized to 0, increases monotonically)
    match_index: BTreeMap<u32, u32>,
    heartbeat_timeout_remaining: u32,
}

#[derive(Debug, Clone)]
pub struct Follower {
    election_timeout_remaining: u32,
}

#[derive(Debug, Clone)]
pub struct Candidate {
    election_timeout_remaining: u32,
}

#[derive(Debug, Clone)]
pub enum ReplicaState {
    Leader(Leader),
    Follower(Follower),
    Candidate(Candidate),
}

impl ReplicaState {
    pub fn follower(election_timeout: u32) -> Self {
        ReplicaState::Follower(Follower {
            election_timeout_remaining: election_timeout,
        })
    }

    pub fn candidate(election_timeout: u32) -> Self {
        ReplicaState::Candidate(Candidate {
            election_timeout_remaining: election_timeout,
        })
    }

    pub fn leader() -> Self {
        todo!()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Destination {
    All,
    To(u32),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ServerMessage<K, V> {
    // term, candidateId, lastLogIndex, lastLogTerm
    RequestVote(u32, u32, u32, u32),
    /*
     term leader’s term
     leaderId so follower can redirect clients
     prevLogIndex index of log entry immediately preceding new ones
     prevLogTerm term of prevLogIndex entry
     entries[] log entries to store (empty for heartbeat;
     may send more than one for efficiency)
     leaderCommit leader’s commitIndex
    */
    AppendEntries(u32, u32, u32, u32, Vec<Data<K, V>>, u32),
}

#[derive(Debug)]
pub enum ClientMessage<K, V> {
    Put(K, V),
    Read(K),
}

//  enum CommitResponse {
//      Ok,
//      Fail,
//  }

#[derive(Debug)]
pub enum EventIn<K, V> {
    Tick,
    // Source server, message
    ServerMessage(u32, ServerMessage<K, V>),
    ClientMessage(ClientMessage<K, V>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum EventOut<K, V> {
    SendMessage(ServerMessage<K, V>, Destination),
    // CommitData,
    // CommitResponse(CommitResponse),
    // // Unclear about this one ^ Basically the way I expect this to work is that
    // // when you're ready to commit an value, you'll commit to your own disk and get an ack before you add it to the log
    // We're going to deal with this later ^
}

#[derive(Debug)]
pub enum LogEntry<K, V> {
    Data(Option<Data<K, V>>),
    ConfChange,
}

#[derive(Debug)]
pub struct Log<K, V> {
    // Term, log entry
    pub log: Vec<(u32, LogEntry<K, V>)>,
    pub commit_index: u32,
    pub applied_index: u32,
}

#[derive(Debug)]
pub struct Node<K, V> {
    pub id: u32,
    pub state: ReplicaState,
    pub current_term: u32,
    pub peers: Vec<u32>,

    pub heartbeat_timeout: u32,
    pub election_timeout: u32,

    // Map from term to machine that this replica voted for
    pub voting_history: BTreeMap<u32, u32>,
    // Map from term to machine that this replica voted for
    pub voted_for_history: BTreeMap<u32, HashSet<u32>>,

    pub log: Log<K, V>,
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

impl<K, V> Node<K, V> {
    pub fn new(id: u32, peers: Vec<u32>, election_timeout: u32, heartbeat_timeout: u32) -> Self {
        Node {
            id,
            state: ReplicaState::follower(election_timeout),
            current_term: 0,
            peers,
            election_timeout,
            heartbeat_timeout,
            voting_history: BTreeMap::new(),
            voted_for_history: BTreeMap::new(),
            log: Log {
                log: Vec::new(),
                commit_index: 0,
                applied_index: 0,
            },
        }
    }

    pub fn next(&mut self, e: EventIn<K, V>) -> Vec<EventOut<K, V>> {
        match (&mut self.state, e) {
            (ReplicaState::Follower(state), EventIn::Tick) => self.follower_tick(),
            (ReplicaState::Leader(state), EventIn::Tick) => todo!(),
            (ReplicaState::Candidate(state), EventIn::Tick) => todo!(),
            (ReplicaState::Leader(state), EventIn::ServerMessage(sender_id, server_message)) => {
                todo!()
            }
            (ReplicaState::Follower(state), EventIn::ServerMessage(sender_id, server_message)) => {
                todo!()
            }
            (ReplicaState::Candidate(state), EventIn::ServerMessage(sender_id, server_message)) => {
                todo!()
            }
            (ReplicaState::Leader(state), EventIn::ClientMessage(client_message)) => todo!(),
            (ReplicaState::Follower(state), EventIn::ClientMessage(client_message)) => todo!(),
            (ReplicaState::Candidate(state), EventIn::ClientMessage(client_message)) => todo!(),
        }
    }

    fn follower_tick(&mut self, f: &mut Follower) -> Vec<EventOut<K, V>> {
        // This will eventually trigger a leader election!
        // Good design gets you things for free
        f.election_timeout_remaining -= 1;

        if f.election_timeout_remaining == 0 {
            self.current_term += 1;
            self.voting_history.insert(self.current_term, self.id);
            self.state = ReplicaState::candidate(self.election_timeout);
            vec![EventOut::SendMessage(
                ServerMessage::RequestVote(self.current_term, self.id, 0, 0),
                Destination::All,
            )]
        } else {
            vec![]
        }
    }

    fn server_message_follower(
        &mut self,
        server_message: ServerMessage<K, V>,
    ) -> Vec<EventOut<K, V>> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::vec;

    #[test]
    fn test_tick() {
        let mut n: Node<String, u32> = Node {
            id: 0,
            state: ReplicaState::Follower,
            current_term: 0,
            peers: vec![],
            election_timeout: 15,
            timeout_remaining: 10,
            voting_history: BTreeMap::new(),
            log: Log {
                log: Vec::new(),
                commit_index: 0,
                applied_index: 0,
            },
        };

        assert!(n.timeout_remaining == 10);
        n.next(EventIn::Tick);
        assert!(n.timeout_remaining == 9);
    }
}
