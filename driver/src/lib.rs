mod driver;
pub mod scenario;

pub use driver::Driver;

// The driver runs a concrete cluster, so it pins raft's K/V here.
pub type Key = String;
pub type Value = u32;
pub type Node = raft::Node<Key, Value>;
pub type EventIn = raft::EventIn<Key, Value>;
pub type EventOut = raft::EventOut<Key, Value>;
pub type ServerMessage = raft::ServerMessage<Key, Value>;
