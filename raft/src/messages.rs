pub type Data<K, V> = (K, V);

/// Bounds every key type must satisfy. Add requirements here, not at each use site.
pub trait Key: Clone {}
impl<T: Clone> Key for T {}

/// Bounds every value type must satisfy. Add requirements here, not at each use site.
pub trait Value: Clone {}
impl<T: Clone> Value for T {}

#[derive(Debug, Clone, PartialEq)]
pub enum Destination {
    All,
    To(u32),
}

#[derive(Debug, Clone, PartialEq)]
pub enum LogEntry<K, V> {
    //  raft includes a notion of a  No-op entry on reads, and when a leader is elected
    // TODO: when you implement reads, make sure to come back to this and send a no-op in candidate recv vote (When a replica has been elected a leader)
    NoOp,
    Put(u128, Data<K, V>),
    ConfChange,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ServerMessage<K, V> {
    // term, candidateId, lastLogIndex, lastLogTerm
    RequestVote {
        term: u32,
        candidate_id: u32,
        last_log_index: u32,
        last_log_term: u32,
    },

    // term, vote granted
    RequestVoteReply {
        term: u32,
        vote_granted: bool,
    },
    /*
     term leader’s term
     leaderId so follower can redirect clients
     prevLogIndex index of log entry immediately preceding new ones
     prevLogTerm term of prevLogIndex entry
     entries[] log entries to store (empty for heartbeat;
     may send more than one for efficiency)
     leaderCommit leader’s commitIndex
    */
    AppendEntries {
        term: u32,
        leader_id: u32,
        prev_log_index: u32,
        prev_log_term: u32,
        entries: Vec<(u32, LogEntry<K, V>)>,
        leader_commit: u32,
    },
    AppendEntriesReply {
        term: u32,
        success: bool,
        match_index: Option<u32>,
    },
}

impl<K, V> ServerMessage<K, V> {
    pub fn term(&self) -> u32 {
        match self {
            ServerMessage::RequestVote { term, .. } => *term,
            ServerMessage::RequestVoteReply { term, .. } => *term,
            ServerMessage::AppendEntries { term, .. } => *term,
            ServerMessage::AppendEntriesReply { term, .. } => *term,
        }
    }

    pub fn leader(&self) -> Option<u32> {
        match self {
            ServerMessage::RequestVote { .. }
            | ServerMessage::RequestVoteReply { .. }
            | ServerMessage::AppendEntriesReply { .. } => None,
            ServerMessage::AppendEntries { leader_id, .. } => Some(*leader_id),
        }
    }
}

#[derive(Debug)]
pub enum ClientIn<K, V> {
    Put(K, V),
    Read(K),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ClientOut<V> {
    PutResponse(Option<V>),
    ReadResponse(V),
    // None in cnadidate state b/c we don't know who the leader is
    Redirect(Option<u32>),
}

#[derive(Debug)]
pub enum EventIn<K, V> {
    Tick,
    // Source server, message
    ServerMessage(u32, ServerMessage<K, V>),
    ClientIn(u128, ClientIn<K, V>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum EventOut<K, V> {
    SendServerMessage(ServerMessage<K, V>, Destination),
    // first element is who you're responding to
    ClientOut(u128, ClientOut<V>),
    // CommitData,
    // CommitResponse(CommitResponse),
    // // Unclear about this one ^ Basically the way I expect this to work is that
    // // when you're ready to commit an value, you'll commit to your own disk and get an ack before you add it to the log
    // Commit is the wrong word here - it should be "Apply". Commit is overloaded
    // We're going to deal with this later ^
}
