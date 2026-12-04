//! One node on its own, for `heddle test --node`.

use std::sync::Arc;

use serde_json::{Map, Value};

use super::recovery::Seed;
use super::{start_planned, Coordinator, CoordinatorError, Plan, RunRequest};
use crate::definitions::model::{NodeWork, TriggerRule, WorkflowDef};
use crate::store::DagRunId;

impl Coordinator {
    /// Run only node `node` of `workflow`, as a run of its own: its
    /// dependencies are dropped and `inputs` stand in for their outputs
    /// (`nodes.<id>.<key>`), as a map of node id to an object of outputs.
    ///
    /// A Rust step that reads typed values from other nodes cannot be run
    /// this way, because nothing produced those values; that is an error.
    pub async fn trigger_node(
        &self,
        workflow: &str,
        node: &str,
        request: RunRequest,
        inputs: Map<String, Value>,
    ) -> Result<DagRunId, CoordinatorError> {
        let plan = Plan::resolve(&self.inner, workflow)?;
        let Some(target) = plan.def.node(node).cloned() else {
            return Err(CoordinatorError::Config(format!(
                "workflow {workflow} has no node `{node}`"
            )));
        };
        if let NodeWork::Step(step) = &target.work {
            let from_others: Vec<&String> = step
                .reads
                .iter()
                .chain(&step.modifies)
                .filter(|t| t.as_str() != "Run")
                .collect();
            if !from_others.is_empty() {
                return Err(CoordinatorError::Config(format!(
                    "node {node} reads values that other nodes write ({}); \
                     run the whole workflow instead",
                    from_others
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
        }
        let mut one = target;
        one.needs.clear();
        one.trigger_rule = TriggerRule::AllSuccess;
        let def = WorkflowDef {
            nodes: vec![one],
            edges: Vec::new(),
            ..(*plan.def).clone()
        };
        let plan = Plan {
            def: Arc::new(def),
            ..plan
        };
        let seed = Seed::outputs_only(inputs);
        start_planned(&self.inner, plan, request, Some(seed))
            .await
            .map(|(id, _)| id)
    }
}
