//! `heddle::output`: named outputs from a Rust step, the same ones operator
//! nodes publish.

use std::sync::Arc;

use serde::Serialize;
use tasklet::step::StepError;
use tasklet::TaskContext;

use crate::node::NodeSink;

/// Where a Rust step's outputs go; the coordinator puts it in each node
/// run's context.
#[derive(Clone)]
pub struct NodeOutputs(pub(crate) Arc<NodeSink>);

/// Publish output `key` from a Rust step. It is persisted with the node
/// attempt, shown in the UI and readable downstream as `nodes.<id>.<key>`,
/// like an operator's outputs, and counts toward `[outputs] max_bytes`.
/// Programs call it as `heddle::output`; the `heddle` crate has the example.
///
/// Outside a node run started by the coordinator (a step run on its own in
/// a test) there is nowhere to publish, and this is an error.
pub fn output(ctx: &TaskContext, key: &str, value: impl Serialize) -> Result<(), StepError> {
    let value = serde_json::to_value(value)
        .map_err(|e| StepError::permanent(format!("output `{key}` is not JSON: {e}")))?;
    let sink = ctx.value::<NodeOutputs>().ok_or_else(|| {
        StepError::permanent(format!(
            "output `{key}`: this step is not running as a Heddle node"
        ))
    })?;
    sink.0.set_output(key, value).map_err(StepError::permanent)
}
