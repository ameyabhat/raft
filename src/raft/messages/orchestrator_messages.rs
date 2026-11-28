use crate::raft::raft_simulator::{Key, ReplicaId, Value};

pub enum InterruptEvent {
    Kill(ReplicaId),
    EndSimulation,
}

// This should probably feel "synchronous" - we shouldn't need to select over this
pub enum ClientRequest {
    Put(Key, Value),
    Get(Key),
}

pub enum RaftOrchestratorClientResponse {
    Fail,
    ReadOk(Key, String),
    WriteOk(Key, Value),
}
