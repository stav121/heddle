//! The one internal node type both front ends compile to (ADR-015, ADR-016).
//!
//! A node's work is either a registered operator (file workflows, and
//! `Node::op` in code) or a tasklet [`Step`] written in Rust (code-first
//! workflows). [`NodeStep`] turns either into a single tasklet step, which is
//! all the kernel glue, the coordinator, the store and the UI ever see.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use heddle_sdk::{
    CancelSignal, CancelSource, DynOperator, NodeRun, OperatorError, Outcome, RunIds,
};
use tasklet::step::StepSignature;
use tasklet::task::{StepFuture, TaskStepStatusErr, TaskStepStatusOk};
use tasklet::{Step, TaskContext};

/// What a node runs.
pub enum Executor {
    /// A registered operator, already built from its params.
    Operator(Arc<dyn DynOperator>),
    /// A tasklet step written in Rust.
    Step(Box<dyn Step>),
}

impl std::fmt::Debug for Executor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Executor::Operator(op) => write!(f, "Operator({})", op.spec().kind),
            Executor::Step(step) => write!(f, "Step({})", step.name()),
        }
    }
}

/// A node: its id within the workflow, and what it runs.
#[derive(Debug)]
pub struct Node {
    /// Unique within the workflow.
    pub id: String,
    /// The work.
    pub executor: Executor,
}

impl Node {
    /// A node that runs a built operator.
    pub fn operator(id: impl Into<String>, op: Arc<dyn DynOperator>) -> Self {
        Node {
            id: id.into(),
            executor: Executor::Operator(op),
        }
    }

    /// A node that runs a tasklet step. Its id is the step's name.
    pub fn step(step: impl Step) -> Self {
        Node {
            id: step.name().into_owned(),
            executor: Executor::Step(Box::new(step)),
        }
    }

    /// The tasklet step that runs this node inside workflow `workflow`.
    pub fn into_step(self, workflow: &str) -> NodeStep {
        self.into_step_with(workflow, Arc::default())
    }

    /// As [`Node::into_step`], reporting what the node produced into `sink`.
    pub fn into_step_with(self, workflow: &str, sink: Arc<NodeSink>) -> NodeStep {
        match self.executor {
            Executor::Operator(op) => NodeStep::Operator {
                workflow: workflow.into(),
                node: self.id,
                op,
                sink,
            },
            Executor::Step(step) => NodeStep::Rust {
                node: self.id,
                step,
            },
        }
    }
}

/// What a node produced, beyond its status: kept for the coordinator, which
/// reads it when the node finishes. The last attempt's values win.
#[derive(Debug)]
pub struct NodeSink {
    /// The nodes a branch operator selected.
    pub selected: std::sync::Mutex<Option<Vec<String>>>,
    /// The outputs the node published.
    pub outputs: std::sync::Mutex<std::collections::BTreeMap<String, serde_json::Value>>,
    /// The most the outputs may take, serialized as JSON.
    pub output_limit: usize,
}

impl Default for NodeSink {
    fn default() -> Self {
        NodeSink::with_limit(heddle_sdk::DEFAULT_OUTPUT_LIMIT)
    }
}

impl NodeSink {
    /// An empty sink whose outputs may take `output_limit` bytes.
    pub fn with_limit(output_limit: usize) -> Self {
        NodeSink {
            selected: Default::default(),
            outputs: Default::default(),
            output_limit,
        }
    }

    /// Publish output `key` from a Rust step, masked like an operator's
    /// outputs and held to the same limit.
    pub fn set_output(&self, key: &str, value: serde_json::Value) -> Result<(), String> {
        let value = heddle_sdk::redact::redact_json(value);
        let mut outputs = self.outputs.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = outputs.clone();
        next.insert(key.to_string(), value);
        let size = serde_json::to_vec(&next)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if size > self.output_limit {
            return Err(format!(
                "outputs would be {size} bytes, over the {} byte limit (key '{key}')",
                self.output_limit
            ));
        }
        *outputs = next;
        Ok(())
    }
}

/// A node as a tasklet step.
pub enum NodeStep {
    /// Runs an operator against a [`NodeRun`] built from the task context.
    Operator {
        /// The workflow id, for the node's log and identity.
        workflow: String,
        /// The node id; also the step's name.
        node: String,
        /// The operator.
        op: Arc<dyn DynOperator>,
        /// Where the branch selection and the outputs go.
        sink: Arc<NodeSink>,
    },
    /// Runs the user's step as it is. Value transfer between node tasks wraps
    /// this in H7c.
    Rust {
        /// The node id; the step's name unless overridden.
        node: String,
        /// The step.
        step: Box<dyn Step>,
    },
}

impl Step for NodeStep {
    fn name(&self) -> Cow<'static, str> {
        match self {
            NodeStep::Operator { node, .. } | NodeStep::Rust { node, .. } => {
                Cow::Owned(node.clone())
            }
        }
    }

    fn call(&mut self, ctx: TaskContext) -> StepFuture {
        match self {
            NodeStep::Operator {
                workflow,
                node,
                op,
                sink,
            } => Box::pin(run_operator(
                workflow.clone(),
                node.clone(),
                op.clone(),
                sink.clone(),
                ctx,
            )),
            NodeStep::Rust { step, .. } => step.call(ctx),
        }
    }

    fn signature(&self) -> Option<StepSignature> {
        match self {
            // An operator reads and writes no run values.
            NodeStep::Operator { .. } => Some(StepSignature::new()),
            NodeStep::Rust { step, .. } => step.signature(),
        }
    }

    fn config(&self) -> tasklet::step::StepConfig {
        match self {
            NodeStep::Operator { .. } => tasklet::step::StepConfig::new(),
            NodeStep::Rust { step, .. } => step.config(),
        }
    }
}

/// The kernel's per-task cancellation, as an operator's [`CancelSignal`].
struct KernelCancel(TaskContext);

impl CancelSource for KernelCancel {
    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    fn cancelled(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.0.cancelled())
    }
}

async fn run_operator(
    workflow: String,
    node: String,
    op: Arc<dyn DynOperator>,
    sink: Arc<NodeSink>,
    ctx: TaskContext,
) -> Result<TaskStepStatusOk, TaskStepStatusErr> {
    let ids = RunIds::new(workflow, node, ctx.run_id().to_string(), ctx.attempt());
    let mut run = NodeRun::new(ids, CancelSignal::new(KernelCancel(ctx)));
    run.outputs = heddle_sdk::Outputs::with_limit(sink.output_limit);
    let result = op.run(&run).await;
    *sink.outputs.lock().unwrap_or_else(|e| e.into_inner()) = run.outputs.snapshot();
    let selected = match &result {
        Ok(Outcome::Branch { select }) => Some(select.clone()),
        _ => None,
    };
    *sink.selected.lock().unwrap_or_else(|e| e.into_inner()) = selected;
    map_result(&run, result)
}

/// Map an operator's result to the kernel's step status.
///
/// A transient error becomes the kernel's retryable `Error`, so the node's
/// retry policy applies. Permanent, configuration and cancellation errors
/// become `Permanent` (tasklet 0.8): the step fails at once and the task stays
/// scheduled.
fn map_result(
    run: &NodeRun,
    result: Result<Outcome, OperatorError>,
) -> Result<TaskStepStatusOk, TaskStepStatusErr> {
    match result {
        Ok(Outcome::Success | Outcome::Branch { .. }) => Ok(TaskStepStatusOk::Success),
        Ok(Outcome::Warned { message }) => {
            run.log.warn(&message);
            Ok(TaskStepStatusOk::HadErrors)
        }
        Ok(Outcome::Skipped { reason }) => {
            run.log.info(format!("skipped: {reason}"));
            Ok(TaskStepStatusOk::Skipped)
        }
        Ok(other) => {
            run.log
                .warn(format!("unhandled outcome {other:?}; treated as success"));
            Ok(TaskStepStatusOk::Success)
        }
        // The reason ends up in the kernel's history and the API, so mask it.
        // Only a transient error is worth another attempt; the others fail
        // the step at once and leave the task scheduled (tasklet 0.8).
        Err(e) => {
            let reason = heddle_sdk::redact::redact(&e.to_string()).into_owned();
            Err(if e.is_retryable() {
                TaskStepStatusErr::Error(reason)
            } else {
                TaskStepStatusErr::permanent(reason)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> NodeRun {
        NodeRun::new(RunIds::new("wf", "n", "0", 1), CancelSignal::never())
    }

    #[test]
    fn outcomes_map_to_kernel_statuses() {
        let r = run();
        assert_eq!(
            map_result(&r, Ok(Outcome::Success)),
            Ok(TaskStepStatusOk::Success)
        );
        assert_eq!(
            map_result(
                &r,
                Ok(Outcome::Warned {
                    message: "late".into()
                })
            ),
            Ok(TaskStepStatusOk::HadErrors)
        );
        assert_eq!(
            map_result(
                &r,
                Ok(Outcome::Skipped {
                    reason: "empty".into()
                })
            ),
            Ok(TaskStepStatusOk::Skipped)
        );
    }

    #[test]
    fn only_transient_errors_stay_retryable() {
        let r = run();
        let mapped = map_result(&r, Err(OperatorError::transient("timeout"))).unwrap_err();
        assert_eq!(mapped, TaskStepStatusErr::Error("timeout".into()));
        for err in [
            OperatorError::permanent("bad sql"),
            OperatorError::config("no such column"),
            OperatorError::Cancelled,
        ] {
            let msg = err.to_string();
            let mapped = map_result(&r, Err(err)).unwrap_err();
            assert!(!mapped.is_retryable(), "{msg}");
            assert_eq!(mapped, TaskStepStatusErr::permanent(msg));
        }
    }
}
