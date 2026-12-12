pub mod ci_release_pipeline;
pub mod customer_onboarding;
pub mod feature_showcase;
pub mod fraud_screening;
pub mod report_generation;
pub mod webhook_fanout;

pub use agrafal_engine::{
    Context, ExecutionError, ExecutionOptions, ExecutionReport, Graph, Node, TaskError, TaskFn,
    TaskFuture, ValidationError,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default, Debug)]
pub struct WorkflowRegistry {
    workflows: BTreeMap<String, Graph>,
    default_inputs: BTreeMap<String, Value>,
    default_schedules: BTreeMap<String, String>,
}

impl WorkflowRegistry {
    pub fn new() -> Self {
        let mut registry = Self::default();

        registry
            .register_with_default_input(
                "ci_release_pipeline",
                ci_release_pipeline::build_ci_release_pipeline_workflow(),
                json!({
                    "git_sha": "a1b2c3d",
                    "deploy_prod": false,
                    "simulate_test_failure": false
                }),
            )
            .expect("built-in ci_release_pipeline workflow must be a valid DAG");

        registry
            .register_with_default_input(
                "customer_onboarding",
                customer_onboarding::build_customer_onboarding_workflow(),
                json!({
                    "email": "founder@acme.io",
                    "company": "Acme Labs",
                    "plan": "pro"
                }),
            )
            .expect("built-in customer_onboarding workflow must be a valid DAG");

        registry
            .register_with_default_input(
                "feature_showcase",
                feature_showcase::build_feature_showcase_workflow(),
                json!({
                    "email": "alice@agrafal.io",
                    "risk_score": 35,
                    "simulate_kyc_flaky": true,
                    "simulate_crm_outage": false
                }),
            )
            .expect("built-in feature_showcase workflow must be a valid DAG");
        registry
            .set_default_schedule("feature_showcase", "@daily")
            .expect("feature_showcase is registered");

        registry
            .register_with_default_input(
                "fraud_screening",
                fraud_screening::build_fraud_screening_workflow(),
                json!({
                    "amount": 120.0,
                    "simulate_gateway_error": false
                }),
            )
            .expect("built-in fraud_screening workflow must be a valid DAG");

        registry
            .register_with_default_input(
                "report_generation",
                report_generation::build_report_generation_workflow(),
                json!({
                    "period": "2026-Q4",
                    "sample_orders": 2500
                }),
            )
            .expect("built-in report_generation workflow must be a valid DAG");

        registry
            .register_with_default_input(
                "webhook_fanout",
                webhook_fanout::build_webhook_fanout_workflow(),
                json!({
                    "event_type": "invoice.paid",
                    "simulate_slack_down": false,
                    "simulate_analytics_down": false
                }),
            )
            .expect("built-in webhook_fanout workflow must be a valid DAG");

        registry
    }

    /// Validates and registers a workflow graph under `name` with an empty default input object.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        graph: Graph,
    ) -> Result<(), ValidationError> {
        self.register_with_default_input(name, graph, json!({}))
    }

    /// Validates and registers a workflow graph along with a default sample JSON payload
    /// (automatically shown in the web UI's Trigger Run modal).
    pub fn register_with_default_input(
        &mut self,
        name: impl Into<String>,
        graph: Graph,
        default_input: Value,
    ) -> Result<(), ValidationError> {
        graph.validate()?;
        let name = name.into();
        self.workflows.insert(name.clone(), graph);
        self.default_inputs.insert(name, default_input);
        Ok(())
    }

    /// Returns all registered workflow names in deterministic sorted order.
    pub fn list_workflows(&self) -> Vec<String> {
        self.workflows.keys().cloned().collect()
    }

    pub fn get_workflow(&self, name: &str) -> Option<&Graph> {
        self.workflows.get(name)
    }

    pub fn get_default_input(&self, name: &str) -> Option<&Value> {
        self.default_inputs.get(name)
    }

    /// Attaches a default UTC cron schedule (e.g. `"@daily"`, `"0 6 * * *"`, `"*/15 * * * *"`)
    /// to an already-registered workflow so `agrafal-server` auto-loads it on startup.
    pub fn set_default_schedule(
        &mut self,
        name: &str,
        cron_expr: impl Into<String>,
    ) -> Result<(), ValidationError> {
        if !self.workflows.contains_key(name) {
            return Err(ValidationError::NodeNotFound {
                id: name.to_string(),
            });
        }
        self.default_schedules
            .insert(name.to_string(), cron_expr.into());
        Ok(())
    }

    pub fn get_default_schedule(&self, name: &str) -> Option<&str> {
        self.default_schedules.get(name).map(String::as_str)
    }

    /// Returns all `(workflow_name, cron_expr, default_input)` entries configured in this registry.
    pub fn default_schedules(&self) -> Vec<(String, String, Value)> {
        self.default_schedules
            .iter()
            .map(|(name, cron)| {
                let input = self
                    .default_inputs
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                (name.clone(), cron.clone(), input)
            })
            .collect()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.workflows.contains_key(name)
    }

    pub fn len(&self) -> usize {
        self.workflows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.workflows.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_registry_lists_workflows_in_sorted_order() {
        let registry = WorkflowRegistry::new();
        let list = registry.list_workflows();

        let mut sorted = list.clone();
        sorted.sort();
        assert_eq!(list, sorted);
        assert_eq!(list.len(), registry.len());
        assert!(registry.contains("ci_release_pipeline"));
        assert!(registry.contains("customer_onboarding"));
        assert!(registry.contains("feature_showcase"));
        assert!(registry.contains("fraud_screening"));
        assert!(registry.contains("report_generation"));
        assert!(registry.contains("webhook_fanout"));
        assert!(registry.get_default_input("customer_onboarding").is_some());
        assert_eq!(
            registry.get_default_schedule("feature_showcase"),
            Some("@daily")
        );
    }

    #[test]
    fn test_registry_rejects_cyclic_graph() {
        let mut registry = WorkflowRegistry::default();
        let mut cyclic = Graph::new("bad");
        let a = cyclic.node("a").run(|_| async { Ok(()) }).unwrap();
        let b = cyclic.node("b").run(|_| async { Ok(()) }).unwrap();
        cyclic.try_add_edge(a, b).unwrap();
        cyclic.try_add_edge(b, a).unwrap();

        let err = registry.register("bad", cyclic).unwrap_err();
        assert!(matches!(err, ValidationError::CycleDetected { .. }));
        assert!(!registry.contains("bad"));
    }
}
