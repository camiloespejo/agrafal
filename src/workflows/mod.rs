pub mod billing;

use crate::graph::Graph;
use std::collections::HashMap;

#[derive(Default)]
pub struct WorkflowRegistry {
    workflows: HashMap<String, Graph>,
}

impl WorkflowRegistry {
    pub fn new() -> Self {
        let mut registry = HashMap::new();

        registry.insert("billing_process".into(), billing::build_billing_workflow());
        Self {
            workflows: registry,
        }
    }

    pub fn list_workflows(&self) -> Vec<String> {
        self.workflows.keys().cloned().collect()
    }

    pub fn get_workflow(&self, name: &str) -> Option<&Graph> {
        self.workflows.get(name)
    }
}
