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

use std::{matches, panic, todo, vec};

pub type Key = String;
pub type Value = u32;
pub type Entry = (Key, Value);

#[derive(Debug)]
pub enum ReplicaState {
    Leader,
    Follower,
    Candidate,
}

#[derive(Debug)]
pub enum Destination {
    All,
    To(u32),
}

#[derive(Debug)]
pub enum ServerMessage {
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
    AppendEntries(u32, u32, u32, u32, Vec<Entry>, u32),
}

#[derive(Debug)]
pub enum ClientMessage {
    Put(Key, Value),
    Read(Key),
}

// enum CommitResponse {
//     Ok,
//     Fail,
// }

#[derive(Debug)]
pub enum EventIn {
    Tick,
    ServerMessage(ServerMessage),
    ClientMessage(ClientMessage),
}

#[derive(Debug)]
pub enum EventOut {
    SendMessage(ServerMessage, Destination),
    // CommitData,
    // CommitResponse(CommitResponse),
    // // Unclear about this one ^ Basically the way I expect this to work is that
    // // when you're ready to commit an value, you'll commit to your own disk and get an ack before you add it to the log
    // We're going to deal with this later ^
}

#[derive(Debug)]
pub struct Node {
    pub id: u32,
    pub state: ReplicaState,
    pub current_term: u32,
    pub peers: Vec<u32>,
    pub election_timeout: u32,
    pub timeout_remaining: u32,
    // idk what this type is supposed to be
    // Does the node need to have a notion of replica IDs? Like does this node need to know who the leader is?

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

impl Node {
    pub fn next(&mut self, e: EventIn) -> Vec<EventOut> {
        match e {
            EventIn::Tick => self.tick(e),
            EventIn::ServerMessage(server_message) => todo!(),
            EventIn::ClientMessage(client_message) => todo!(),
        }

        vec![]
    }

    fn tick(&mut self, t: EventIn) {
        // This will eventually trigger a leader election!
        // Good design gets you things for free
        if !matches!(t, EventIn::Tick) {
            panic!("Expected a Tick, but received a {:?}", t)
        }

        self.timeout_remaining -= 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::ReplicaState::Leader;
    use std::vec;

    #[test]
    fn test_tick() {
        let mut n: Node = Node {
            id: 0,
            state: Leader,
            current_term: 0,
            peers: vec![],
            election_timeout: 15,
            timeout_remaining: 10,
        };

        assert!(n.timeout_remaining == 10);
        n.next(EventIn::Tick);
        assert!(n.timeout_remaining == 9);
    }
}
