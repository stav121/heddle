//! Restart recovery: what to do with runs the store still shows as going
//! when the coordinator starts (`ARCHITECTURE.md` section 8.9).
//!
//! A run is left `running` in the store by a crash, and also by a clean
//! stop that outlasted `[scheduler] shutdown_grace` (the stop leaves the run
//! as it is, so its final state can be written once, here, with the reason).
//! Each such run ends with one terminal state and a reason, after the
//! workflow's `resume_policy`:
//!
//! - `fail`: the run fails; nothing is resumed.
//! - `rerun`: the run is marked interrupted and a new run, linked to it by
//!   `retry_of`, starts it over.
//! - `retry_from_failed` (the default): the run is marked interrupted and a
//!   new linked run continues it. Nodes that had succeeded or been skipped
//!   are carried over with their outputs and branch selections; the rest run
//!   again. When that is not possible it starts over instead, and the
//!   reason says why: the workflow changed since the run started, or the
//!   remaining nodes need typed values from a finished node, which lived in
//!   memory and were lost (ADR-016). Nothing is resumed on a guess.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::Utc;
use serde_json::{Map, Value};

use super::{lock, start_planned, submit, Coordinator, CoordinatorError, Inner, Plan, RunRequest};
use crate::definitions::model::{EdgeKind, NodeWork, ResumePolicy};
use crate::definitions::Origin;
use crate::store::{
    content_hash, DagRun, DagRunId, DagRunState, NodeOutput, NodeRunId, NodeRunState, RunFilter,
    RunTrigger, Write,
};

/// How one interrupted run was resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovered {
    /// The interrupted run.
    pub run: DagRunId,
    /// Its workflow.
    pub workflow: String,
    /// The state it ended with: `Failed` or `Interrupted`.
    pub state: DagRunState,
    /// The reason recorded on it.
    pub reason: String,
    /// The run that resumes it, if any.
    pub resumed_by: Option<DagRunId>,
}

/// The nodes a resumed run starts with, as they ended in the run it
/// resumes.
pub(super) struct Seed {
    /// The run they come from; `None` for outputs given by hand.
    from: Option<DagRunId>,
    /// Node id to its final state and, for a branch, its selection.
    nodes: BTreeMap<String, (NodeRunState, Option<Vec<String>>)>,
    /// Node id to its outputs.
    outputs: Map<String, Value>,
}

/// The message every resolution starts with.
const PREFIX: &str = "interrupted by a restart";

impl Coordinator {
    /// Resolve every run the store shows as queued or running, as described
    /// in the module docs. Call it once at start-up, before serving.
    pub async fn recover(&self) -> Result<Vec<Recovered>, CoordinatorError> {
        let inner = &self.inner;
        let open = inner
            .store
            .list_dag_runs(&RunFilter {
                workflow_id: None,
                states: vec![DagRunState::Queued, DagRunState::Running],
                limit: Some(100_000),
            })
            .await?;
        // One line per workflow first, so an operator sees why old runs
        // change state at start-up.
        let mut per_workflow: BTreeMap<&str, usize> = BTreeMap::new();
        for run in &open {
            *per_workflow.entry(run.workflow_id.as_str()).or_default() += 1;
        }
        for (workflow, runs) in &per_workflow {
            tracing::info!(
                workflow,
                runs,
                "runs left queued or running by the last stop; resolving them with the workflow's resume_policy"
            );
        }
        let mut out = Vec::new();
        for run in open {
            if lock(&inner.state).runs.contains_key(&run.id) {
                continue;
            }
            let r = recover_one(inner, run).await?;
            tracing::warn!(run = %r.run, workflow = %r.workflow, state = ?r.state, "{}", r.reason);
            out.push(r);
        }
        self.flush().await;
        Ok(out)
    }
}

async fn recover_one(inner: &Arc<Inner>, run: DagRun) -> Result<Recovered, CoordinatorError> {
    let attempts = inner.store.node_attempts(run.id).await?;
    // The last attempt of each node; open ones are closed as cancelled.
    let mut last: BTreeMap<String, (NodeRunId, u32, NodeRunState)> = BTreeMap::new();
    for a in &attempts {
        let newer = last.get(&a.node_id).is_none_or(|(_, n, _)| a.attempt >= *n);
        if newer {
            last.insert(a.node_id.clone(), (a.node_run_id, a.attempt, a.state));
        }
        if !a.state.is_terminal() {
            let mut closed = a.clone();
            closed.state = NodeRunState::Cancelled;
            closed.finished_at = Some(Utc::now());
            closed.error = Some(PREFIX.to_string());
            submit(inner, Write::NodeAttempt(closed));
        }
    }

    let end = |state: DagRunState, reason: String, resumed_by: Option<DagRunId>| {
        submit(
            inner,
            Write::DagRunState {
                id: run.id,
                state,
                at: Utc::now(),
                error: Some(reason.clone()),
            },
        );
        Recovered {
            run: run.id,
            workflow: run.workflow_id.clone(),
            state,
            reason,
            resumed_by,
        }
    };

    let plan = match Plan::resolve(inner, &run.workflow_id) {
        Ok(plan) => plan,
        Err(_) => {
            let reason = format!(
                "{PREFIX}; workflow {} is no longer loaded, so it was not resumed",
                run.workflow_id
            );
            return Ok(end(DagRunState::Failed, reason, None));
        }
    };
    let request = RunRequest {
        logical_date: Some(run.logical_date),
        trigger: RunTrigger::Retry,
        params: run.params.as_object().cloned().unwrap_or_default(),
        retry_of: Some(run.id),
    };

    let start_over = match plan.def.resume_policy {
        ResumePolicy::Fail => {
            let reason = format!("{PREFIX}; resume_policy is fail, so it was not resumed");
            return Ok(end(DagRunState::Failed, reason, None));
        }
        ResumePolicy::Rerun => Some("resume_policy is rerun"),
        ResumePolicy::RetryFromFailed => {
            let carried: BTreeSet<&str> = last
                .iter()
                .filter(|(id, (_, _, s))| {
                    matches!(s, NodeRunState::Succeeded | NodeRunState::Skipped)
                        && plan.def.node(id).is_some()
                })
                .map(|(id, _)| id.as_str())
                .collect();
            let hash = content_hash(&serde_json::to_value(&*plan.def).unwrap_or(Value::Null));
            let needs_values = plan.origin == Origin::Code
                && plan.def.edges.iter().any(|e| {
                    e.kind == EdgeKind::Value
                        && carried.contains(e.from.as_str())
                        && !carried.contains(e.to.as_str())
                });
            if hash != run.definition_hash {
                Some("the workflow changed since the run started")
            } else if needs_values {
                Some(
                    "its remaining nodes need typed values that a finished node held in \
                     memory, and those were lost",
                )
            } else {
                None
            }
        }
    };

    if let Some(why) = start_over {
        let (new, _) = start_planned(inner, plan, request, None).await?;
        let reason = format!("{PREFIX}; {why}, so run {new} starts it over");
        return Ok(end(DagRunState::Interrupted, reason, Some(new)));
    }

    // Carry over what had finished, with its outputs and branch selection.
    let stored = inner.store.outputs(run.id).await?;
    let mut outputs: Map<String, Value> = Map::new();
    for o in stored {
        let entry = outputs
            .entry(o.node_id)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(m) = entry {
            m.insert(o.key, o.value);
        }
    }
    let mut nodes = BTreeMap::new();
    for (id, (_, _, state)) in &last {
        let Some(node) = plan.def.node(id) else {
            continue;
        };
        if !matches!(state, NodeRunState::Succeeded | NodeRunState::Skipped) {
            continue;
        }
        let is_branch = matches!(&node.work, NodeWork::Operator { kind, .. } if kind == "branch");
        let selected = is_branch
            .then(|| outputs.get(id).and_then(|o| o.get("selected")).cloned())
            .flatten()
            .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok());
        nodes.insert(id.clone(), (*state, selected));
    }
    outputs.retain(|k, _| nodes.contains_key(k));
    let seed = Seed {
        from: Some(run.id),
        nodes,
        outputs,
    };
    let (new, _) = start_planned(inner, plan, request, Some(seed)).await?;
    let reason = format!("{PREFIX}; run {new} continues from the nodes that had not succeeded");
    Ok(end(DagRunState::Interrupted, reason, Some(new)))
}

impl Seed {
    /// Outputs of nodes outside the run, given by hand (`heddle test`).
    pub(super) fn outputs_only(outputs: Map<String, Value>) -> Seed {
        Seed {
            from: None,
            nodes: BTreeMap::new(),
            outputs,
        }
    }
}

/// Mark the seeded nodes of new run `id` as they ended before, before any
/// node starts. They are recorded as `skipped` in the new run, with the
/// run they come from as the reason, and their outputs are copied.
pub(super) fn apply_seed(inner: &Arc<Inner>, id: DagRunId, seed: Seed) {
    let mut writes = Vec::new();
    {
        let mut state = lock(&inner.state);
        let Some(run) = state.runs.get_mut(&id) else {
            return;
        };
        for (node, (was, selected)) in &seed.nodes {
            let Some(slot) = run.nodes.get_mut(node) else {
                continue;
            };
            slot.state = *was;
            slot.selected = selected.clone();
            let node_run = NodeRunId::new();
            slot.run_id = Some(node_run);
            let verb = if *was == NodeRunState::Succeeded {
                "succeeded"
            } else {
                "was skipped"
            };
            writes.push(Write::NodeAttempt(crate::store::NodeAttempt {
                node_run_id: node_run,
                attempt: 1,
                dag_run_id: id,
                node_id: node.clone(),
                state: NodeRunState::Skipped,
                queued_at: None,
                started_at: None,
                finished_at: Some(Utc::now()),
                error: Some(match seed.from {
                    Some(from) => format!("{verb} in run {from}"),
                    None => verb.to_string(),
                }),
                map_index: None,
                kernel: Default::default(),
            }));
        }
        for (node, values) in &seed.outputs {
            run.outputs.insert(node.clone(), values.clone());
            if let Value::Object(m) = values {
                for (key, value) in m {
                    writes.push(Write::Output(NodeOutput {
                        dag_run_id: id,
                        node_id: node.clone(),
                        key: key.clone(),
                        value: value.clone(),
                    }));
                }
            }
        }
    }
    for w in writes {
        submit(inner, w);
    }
}
