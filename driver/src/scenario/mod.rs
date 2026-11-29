mod assertions;
mod setup;

use std::{fs, path::Path};

use serde::Deserialize;

use crate::{Driver, Node};

pub use assertions::NodeAssertion;
pub use setup::NodeSetup;

/// One test case, loaded from a JSON file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    pub nodes: Vec<NodeSetup>,
    pub step: usize,
    pub state_assertions: Vec<NodeAssertion>,
}

impl Scenario {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = fs::read_to_string(path).map_err(|e| e.to_string())?;
        serde_json::from_str(&text).map_err(|e| e.to_string())
    }

    /// Builds the cluster, runs it, and returns every failed assertion.
    pub fn run(&self) -> Vec<String> {
        let mut driver = Driver::new(self.build_nodes());
        driver.run(self.step);

        self.state_assertions
            .iter()
            .flat_map(|a| a.check(&driver))
            .collect()
    }

    fn build_nodes(&self) -> Vec<Node> {
        let cluster: Vec<u32> = self.nodes.iter().map(|n| n.id).collect();
        self.nodes.iter().map(|n| n.build(&cluster)).collect()
    }
}
