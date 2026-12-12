pub type Data<K, V> = (K, V);

#[derive(Debug, Clone, PartialEq)]
pub enum Destination {
    All,
    To(u32),
}

#[derive(Debug, Clone, PartialEq)]
pub enum LogEntry<K, V> {
    // There's an option here b/c raft includes a notion of a
    // No-op entry on reads.
    // TODO: when you implement reads, make sure to come back to this and send a no-op in candidate recv vote
    Data(Option<Data<K, V>>),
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
pub enum ClientMessage<K, V> {
    Put(K, V),
    Read(K),
}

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
