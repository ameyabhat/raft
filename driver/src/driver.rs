use std::collections::BTreeMap;

use raft::Destination;

use crate::{EventIn, EventOut, Node, ServerMessage};

/// In-memory test harness. Owns every node and auto-delivers messages.
///
/// One `step()`:
///   1. deliver everything queued during the previous step
///   2. tick every node
///
/// Outputs from both phases are queued for the next step, so a message
/// takes exactly one step to arrive. Nodes are visited in id order.
pub struct Driver {
    pub nodes: BTreeMap<u32, Node>,
    // (sender, message, destination)
    in_flight: Vec<(u32, ServerMessage, Destination)>,
}

// what am i doing here? How do I actually want to test this?
// I actually think this might be the right driver

impl Driver {
    pub fn new(nodes: Vec<Node>) -> Self {
        Driver {
            nodes: nodes.into_iter().map(|n| (n.core.id, n)).collect(),
            in_flight: Vec::new(),
        }
    }

    pub fn node(&self, id: u32) -> &Node {
        &self.nodes[&id]
    }
    /// Runs one step and returns every output produced, tagged with the
    /// id of the node that produced it.
    pub fn step(&mut self) -> Vec<(u32, EventOut)> {
        let mut produced = Vec::new();

        for (from, msg, dst) in std::mem::take(&mut self.in_flight) {
            for to in self.recipients(from, &dst) {
                let node = self.nodes.get_mut(&to).expect("unknown destination");
                let out = node.next(EventIn::ServerMessage(from, msg.clone()));
                produced.extend(out.into_iter().map(|e| (to, e)));
            }
        }

        for (&id, node) in self.nodes.iter_mut() {
            let out = node.next(EventIn::Tick);
            produced.extend(out.into_iter().map(|e| (id, e)));
        }

        for (from, event) in &produced {
            match event {
                EventOut::SendServerMessage(msg, dst) => {
                    self.in_flight.push((*from, msg.clone(), dst.clone()))
                }
                // Responses to clients aren't routed between nodes; they're
                // still in what `step()` returns for callers to inspect.
                EventOut::ClientOut(..) => {}
            }
        }

        produced
    }

    pub fn run(&mut self, steps: usize) {
        for _ in 0..steps {
            self.step();
        }
    }

    fn recipients(&self, from: u32, dst: &Destination) -> Vec<u32> {
        match dst {
            Destination::All => self
                .nodes
                .keys()
                .copied()
                .filter(|&id| id != from)
                .collect(),
            Destination::To(id) => vec![*id],
        }
    }
}
