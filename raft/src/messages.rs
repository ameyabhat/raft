pub type Data<K, V> = (K, V);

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
