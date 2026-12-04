//! Node runs: building a node's kernel task, and recording each attempt as
//! the kernel reports it.

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use heddle_sdk::{Connections, OperatorError};
use serde_json::{json, Value};
use tasklet::retry::{Jitter, RetryPolicy};
use tasklet::step::{StepConfig, StepSignature, TypeRef};
use tasklet::task::{FinishReport, RunReport, StepFuture, StepStatus, TaskStepStatusErr};
use tasklet::{Step, TaskBuilder, TaskContext};

use super::{lock, submit, ConnectionMap, Inner, NodeSlot};
use crate::definitions::eval::{eval_bool, eval_value, Names};
use crate::definitions::model::{self, ConnBinding, NodeWork, RetryDef, When};
use crate::node::{Node, NodeSink, NodeStep};
use crate::store::{
    DagRunId, KernelTiming, NodeAttempt, NodeOutput, NodeRunId, NodeRunState, Write,
};

/// The kernel task name of a node run.
pub(super) fn task_name(id: NodeRunId) -> String {
    format!("nr:{id}")
}

/// The node run a kernel task name belongs to, if it is a node task.
pub(super) fn node_run_of(task_name: Option<&str>) -> Option<NodeRunId> {
    task_name?.strip_prefix("nr:")?.parse().ok()
}

impl Default for NodeSlot {
    fn default() -> Self {
        NodeSlot {
            state: NodeRunState::Pending,
            run_id: None,
            attempt: 0,
            queued_at: None,
            started_at: None,
            attempts: Arc::new(Mutex::new(Vec::new())),
            sink: Arc::default(),
            selected: None,
        }
    }
}

/// Queue node `node` of run `run`: record it, build its step and hand the
/// task to the kernel. A node that cannot be built (an expression that fails,
/// an unknown connection) is recorded as failed instead.
pub(super) fn spawn(inner: &Arc<Inner>, run: DagRunId, node: &str) {
    let id = NodeRunId::new();
    let now = Utc::now();
    let prepared = {
        let mut state = lock(&inner.state);
        let values = state.values.get(&run).cloned().unwrap_or_default();
        let Some(active) = state.runs.get_mut(&run) else {
            return;
        };
        let Some(def) = active.def.nodes.iter().find(|n| n.id == node).cloned() else {
            return;
        };
        let names = Names {
            run: active.run_names.clone(),
            node: json!({"id": node, "attempt": 1}),
            params: active.params.clone(),
            vars: inner.vars.clone(),
            nodes: Value::Object(active.outputs.clone()),
            conns: inner.conns.clone(),
        };
        let factory = active
            .code
            .as_ref()
            .and_then(|c| c.steps.get(node).cloned());
        let when_fn = active.code.as_ref().and_then(|c| c.when.get(node).cloned());
        let run_value = active.run.clone();
        let workflow = active.workflow.clone();
        let slot = active.nodes.entry(node.to_string()).or_default();
        slot.state = NodeRunState::Queued;
        slot.run_id = Some(id);
        slot.attempt = 1;
        slot.queued_at = Some(now);
        let log = slot.attempts.clone();
        // A fresh sink per node run, so a re-run never reports old outputs.
        slot.sink = Arc::new(NodeSink::with_limit(inner.output_limit));
        let sink = slot.sink.clone();
        let stop = active.stop_flag.clone();
        state.nodes.insert(id, (run, node.to_string()));
        (
            def, names, factory, run_value, workflow, log, sink, when_fn, values, stop,
        )
    };
    let (def, names, factory, run_value, workflow, log, sink, when_fn, values, stop) = prepared;
    write_attempt(
        inner,
        run,
        node,
        id,
        1,
        NodeRunState::Queued,
        Some(now),
        None,
        None,
        None,
        None,
    );

    // `when` decides last, once the trigger rule has let the node through.
    let go = match &def.when {
        None | Some(When::Literal(true)) => Ok(true),
        Some(When::Literal(false)) => Ok(false),
        Some(When::Expr(expr)) => {
            eval_bool(expr, &names, &inner.limits).map_err(|e| format!("when: {e}"))
        }
        Some(When::Code) => match &when_fn {
            Some(f) => Ok(f(&run_value)),
            None => Err(format!(
                "node {node} has a Rust `when`, but the binary has no condition for it"
            )),
        },
    };
    match go {
        Ok(true) => {}
        Ok(false) => {
            mark(inner, run, node, NodeRunState::Skipped, None);
            return;
        }
        Err(e) => {
            mark(inner, run, node, NodeRunState::Failed, Some(e));
            return;
        }
    }

    let step = match &def.work {
        NodeWork::Operator { kind, params } => {
            match build_operator(inner, kind, params, def.conn.as_ref(), &names) {
                Ok(op) => Node::operator(node, op).into_step_with(&workflow, sink.clone()),
                Err(e) => {
                    mark(inner, run, node, NodeRunState::Failed, Some(e));
                    return;
                }
            }
        }
        NodeWork::Step(_) => match factory {
            Some(make) => NodeStep::Rust {
                node: node.to_string(),
                step: make(),
            },
            None => {
                let e = format!("node {node} is a Rust step, but the binary has no step for it");
                mark(inner, run, node, NodeRunState::Failed, Some(e));
                return;
            }
        },
    };
    let rust = match &step {
        NodeStep::Rust { step, .. } => {
            let sig = step.signature().unwrap_or_default();
            // `&mut T` is listed among the inputs too; take each type once.
            let mut inputs: Vec<TypeRef> = sig.inputs().to_vec();
            for t in sig.modified() {
                if !inputs.contains(t) {
                    inputs.push(*t);
                }
            }
            Some(RustIo {
                run: run_value,
                values,
                inputs,
                output: sig.output().filter(|t| *t != TypeRef::of::<()>()),
                sink: sink.clone(),
            })
        }
        NodeStep::Operator { .. } => None,
    };
    let tracked = Tracked {
        step,
        log,
        rust,
        stop,
        workflow: workflow.clone(),
        run,
        node: node.to_string(),
        node_run: id,
    };
    // The node's outcome comes back through these callbacks, not through the
    // event stream, which drops events for a receiver that falls behind. A
    // finished run fires `on_success` or `on_failure` with its full report; a
    // cancelled run fires neither, only `on_finish`, which follows the other
    // two and is ignored once a report was taken.
    let (ok, failed, done) = (
        inner.outcomes.clone(),
        inner.outcomes.clone(),
        inner.outcomes.clone(),
    );
    let mut builder = TaskBuilder::new(Tz::UTC)
        .once()
        .name(&task_name(id))
        .history_limit(1)
        .retry(retry_policy(&def.retry))
        .on_success(move |r| {
            let _ = ok.send(NodeOutcome::Report(r));
            std::future::ready(())
        })
        .on_failure(move |r| {
            let _ = failed.send(NodeOutcome::Report(r));
            std::future::ready(())
        })
        .on_finish(move |f| {
            let _ = done.send(NodeOutcome::Finished(f));
            std::future::ready(())
        })
        .step(tracked);
    if let Some(t) = def.timeout {
        builder = builder.timeout(t);
    }
    if let Some(pool) = &def.pool {
        builder = builder.pool(pool);
    }
    super::control::launch(inner, id, builder.build());
}

fn build_operator(
    inner: &Inner,
    kind: &str,
    params: &Value,
    conn: Option<&ConnBinding>,
    names: &Names,
) -> Result<Arc<dyn heddle_sdk::DynOperator>, String> {
    let params = eval_value(params, names, &inner.limits)?;
    let conns = bind(conn, &inner.connections).map_err(|e| e.to_string())?;
    inner
        .registry
        .build(kind, params, &conns)
        .map_err(|e| e.to_string())
}

/// A node's `conn` as the operator's [`Connections`]: a name binds the slot
/// `default`, a map binds each slot to a name.
fn bind(
    conn: Option<&ConnBinding>,
    connections: &ConnectionMap,
) -> Result<Connections, OperatorError> {
    let lookup = |name: &str| {
        connections.get(name).cloned().ok_or_else(|| {
            OperatorError::config(format!(
                "unknown connection `{name}`; connections are defined in heddle.toml"
            ))
        })
    };
    match conn {
        None => Ok(Connections::none()),
        Some(ConnBinding::Default(name)) => Ok(Connections::none().with("default", lookup(name)?)),
        Some(ConnBinding::Slots(slots)) => slots
            .iter()
            .try_fold(Connections::none(), |acc, (slot, name)| {
                Ok(acc.with(slot.as_str(), lookup(name)?))
            }),
    }
}

/// The kernel retry policy for a node's [`RetryDef`].
pub(super) fn retry_policy(r: &RetryDef) -> RetryPolicy {
    let n = r.retries as usize;
    let mut p = match r.backoff {
        model::Backoff::Fixed => RetryPolicy::fixed(n, r.delay),
        model::Backoff::Exponential => RetryPolicy::exponential(n, r.delay, 2),
    };
    if let Some(max) = r.max_delay {
        p = p.with_max_delay(max);
    }
    p.with_jitter(match r.jitter {
        model::Jitter::None => Jitter::None,
        model::Jitter::Full => Jitter::Full,
        model::Jitter::Equal => Jitter::Equal,
    })
}

/// What a node task reports when it ends, over a channel that loses
/// nothing.
pub(crate) enum NodeOutcome {
    /// The run finished, successfully or not.
    Report(RunReport),
    /// The task left the scheduler; for a cancelled run this is the only
    /// callback.
    Finished(FinishReport),
}

/// Each attempt of a node run as its step saw it, so attempt rows can be
/// written in full when the run's report arrives, whatever events were lost.
pub(super) type AttemptLog = Arc<Mutex<Vec<AttemptEntry>>>;

/// One attempt in an [`AttemptLog`].
#[derive(Debug, Clone)]
pub(super) struct AttemptEntry {
    attempt: u32,
    started: DateTime<Utc>,
    /// `None` when the attempt never returned: it timed out, or was aborted.
    finished: Option<DateTime<Utc>>,
    error: Option<String>,
}

/// The node's step as the kernel runs it. It logs each attempt, so a
/// retried attempt is stored with its reason, and wires a Rust step to its
/// run ([`RustIo`]).
struct Tracked {
    step: NodeStep,
    log: AttemptLog,
    rust: Option<RustIo>,
    /// Set when the node's run is being stopped.
    stop: Arc<std::sync::atomic::AtomicBool>,
    /// For the `heddle.node` span.
    workflow: String,
    run: DagRunId,
    node: String,
    node_run: NodeRunId,
}

/// What a Rust step reads and writes beyond its own arguments: the run, the
/// run's typed values, and the sink `heddle::output` publishes into.
struct RustIo {
    run: crate::code::Run,
    values: super::RunValues,
    /// The types the step reads or modifies.
    inputs: Vec<TypeRef>,
    /// The type it writes, if any.
    output: Option<TypeRef>,
    sink: Arc<NodeSink>,
}

impl Step for Tracked {
    fn name(&self) -> Cow<'static, str> {
        self.step.name()
    }

    fn call(&mut self, ctx: TaskContext) -> StepFuture {
        if self.stop.load(std::sync::atomic::Ordering::SeqCst) {
            // The run was stopped before this node got going.
            return Box::pin(std::future::ready(Err(TaskStepStatusErr::permanent(
                "the run was stopped",
            ))));
        }
        let mut collect = None;
        if let Some(io) = &self.rust {
            ctx.set_value(io.run.clone());
            ctx.set_value(crate::code::NodeOutputs(io.sink.clone()));
            let values = lock(&io.values);
            for t in &io.inputs {
                // The node task gets the run's own slot, not a copy, so a
                // `&mut T` step changes the value the next node reads. This is
                // safe because the compiler's `unordered-access` rule orders
                // every node that modifies `T` against every other node that
                // uses `T`: no two node runs hold one slot at the same time
                // unless both only read it, which the slot's lock allows.
                if let Some(v) = values.get(t) {
                    ctx.set_erased_value(v.clone());
                }
            }
            collect = io.output.map(|t| (t, io.values.clone(), ctx.clone()));
        }
        let attempt = ctx.attempt();
        lock(&self.log).push(AttemptEntry {
            attempt,
            started: Utc::now(),
            finished: None,
            error: None,
        });
        let log = self.log.clone();
        let (workflow, run, node, node_run) = (
            self.workflow.clone(),
            self.run,
            self.node.clone(),
            self.node_run,
        );
        let fut = self.step.call(ctx);
        Box::pin(async move {
            // Every line the node logs, its operator's or its step's, carries
            // these fields. The span is opened on the first poll, inside the
            // kernel's `tasklet.step` span (itself inside `tasklet.run`), so
            // it nests under both: tasklet 0.8 opens those in its own task,
            // where no Heddle span can wrap them.
            let span = tracing::info_span!(
                "heddle.node",
                workflow = %workflow,
                run_id = %run,
                node = %node,
                node_run_id = %node_run,
                attempt,
            );
            let fut = tracing::Instrument::instrument(fut, span);
            let result = fut.await;
            if let (Ok(_), Some((t, values, ctx))) = (&result, collect) {
                // What the step wrote becomes the run's value of that type.
                if let Some(v) = ctx.erased_value(&t) {
                    lock(&values).insert(t, v);
                }
            }
            if let Some(e) = lock(&log).iter_mut().rev().find(|e| e.attempt == attempt) {
                e.finished = Some(Utc::now());
                e.error = result.as_ref().err().map(|e| e.reason().to_string());
            }
            result
        })
    }

    // No signature: the node is the task's only step, its inputs are put in
    // place by `call`, and the kernel has nothing to order. Retry and timeout
    // come from the node (where a step's own settings were already merged by
    // the compiler), so the step config stays empty.
    fn signature(&self) -> Option<StepSignature> {
        None
    }

    fn config(&self) -> StepConfig {
        StepConfig::new()
    }
}

/// The kernel started attempt `attempt` of a node run.
pub(super) fn attempt_started(
    inner: &Arc<Inner>,
    id: NodeRunId,
    attempt: u32,
    task_id: usize,
    kernel_run: usize,
) {
    let now = Utc::now();
    let mut writes = Vec::new();
    {
        let mut state = lock(&inner.state);
        let Some((run, node)) = state.nodes.get(&id).cloned() else {
            return;
        };
        let Some(slot) = state
            .runs
            .get_mut(&run)
            .and_then(|r| r.nodes.get_mut(&node))
        else {
            return;
        };
        if attempt > 1 && slot.attempt == attempt - 1 {
            // The previous attempt failed or timed out; the step stored its
            // error unless the timeout dropped it mid-flight.
            let error = attempt_error(&slot.attempts, attempt - 1);
            writes.push(attempt_row(
                run,
                &node,
                id,
                attempt - 1,
                NodeRunState::Failed,
                slot.queued_at,
                slot.started_at,
                Some(now),
                Some(error),
                kernel(task_id, kernel_run, None),
            ));
        }
        slot.state = NodeRunState::Running;
        slot.attempt = attempt;
        slot.started_at = Some(now);
        writes.push(attempt_row(
            run,
            &node,
            id,
            attempt,
            NodeRunState::Running,
            slot.queued_at,
            Some(now),
            None,
            None,
            kernel(task_id, kernel_run, None),
        ));
    }
    for w in writes {
        super::submit_progress(inner, Write::NodeAttempt(w));
    }
}

/// The error of attempt `n` from the log; an attempt that never returned
/// timed out.
fn attempt_error(log: &AttemptLog, n: u32) -> String {
    lock(log)
        .iter()
        .rev()
        .find(|e| e.attempt == n)
        .and_then(|e| e.error.clone())
        .unwrap_or_else(|| "timed out".to_string())
}

/// A node run's report arrived: write every attempt row from it and the
/// attempt log (including any whose events were lost) and the final state.
/// Returns the DagRun to re-examine; `None` when the node is no longer
/// tracked (its outcome was already recorded).
pub(super) fn finished(inner: &Arc<Inner>, id: NodeRunId, report: &RunReport) -> Option<DagRunId> {
    let step = report.steps.first();
    let mut final_state = match step.map(|s| &s.status) {
        Some(StepStatus::Succeeded | StepStatus::HadErrors) => NodeRunState::Succeeded,
        Some(StepStatus::Skipped) => NodeRunState::Skipped,
        Some(StepStatus::Failed) => NodeRunState::Failed,
        _ => NodeRunState::Cancelled,
    };
    let mut error = step
        .and_then(|s| s.error.clone())
        .or_else(|| report.record.error.clone());
    if matches!(final_state, NodeRunState::Succeeded | NodeRunState::Skipped) {
        error = None;
    }
    let timing = KernelTiming {
        task_id: Some(report.task_id as u64),
        run_id: Some(report.record.run_id as u64),
        step_attempts: step.map(|s| s.attempts),
        trigger: Some(format!("{:?}", report.record.trigger).to_lowercase()),
        scheduled_for: report.record.scheduled_for,
        started_at: step.and_then(|s| s.started_at),
        finished_at: step
            .and_then(|s| s.finished_at)
            .or(report.record.finished_at),
    };
    let now = Utc::now();
    let (run, rows) = {
        let mut state = lock(&inner.state);
        let (run, node) = state.nodes.remove(&id)?;
        let active = state.runs.get_mut(&run)?;
        if active.stopping.is_some() && final_state == NodeRunState::Failed {
            // A node that gave up because its run was stopped was cancelled.
            final_state = NodeRunState::Cancelled;
        }
        // A branch's selection is checked against the graph: it may only
        // name nodes that need the branch.
        let def = active.def.clone();
        let slot = active.nodes.get_mut(&node)?;
        if final_state == NodeRunState::Succeeded {
            if let Some(sel) = lock(&slot.sink.selected).clone() {
                let foreign = super::dag::foreign_selections(&def, &node, &sel);
                if foreign.is_empty() {
                    slot.selected = Some(sel);
                } else {
                    final_state = NodeRunState::Failed;
                    error = Some(format!(
                        "branch {node} selected {}, which {} not need it",
                        foreign.join(", "),
                        if foreign.len() == 1 { "does" } else { "do" }
                    ));
                }
            }
        }
        let log = lock(&slot.attempts).clone();
        let last = timing
            .step_attempts
            .unwrap_or(0)
            .max(log.iter().map(|e| e.attempt).max().unwrap_or(0))
            .max(1);
        let entry = |n: u32| log.iter().rev().find(|e| e.attempt == n).cloned();
        let mut rows = Vec::new();
        for n in 1..last {
            let e = entry(n);
            let next = entry(n + 1).map(|e| e.started);
            rows.push(attempt_row(
                run,
                &node,
                id,
                n,
                NodeRunState::Failed,
                slot.queued_at,
                e.as_ref().map(|e| e.started),
                e.as_ref().and_then(|e| e.finished).or(next),
                Some(
                    e.and_then(|e| e.error)
                        .unwrap_or_else(|| "timed out".to_string()),
                ),
                KernelTiming {
                    task_id: timing.task_id,
                    run_id: timing.run_id,
                    ..KernelTiming::default()
                },
            ));
        }
        let e = entry(last);
        rows.push(attempt_row(
            run,
            &node,
            id,
            last,
            final_state,
            slot.queued_at,
            e.as_ref().map(|e| e.started).or(slot.started_at),
            Some(timing.finished_at.unwrap_or(now)),
            error,
            timing,
        ));
        slot.state = final_state;
        slot.attempt = last;
        // The outputs of the attempt that ended the node, failed or not, so a
        // failure can be diagnosed from them; downstream reads them as
        // `nodes.<id>.<key>`.
        let outputs = lock(&slot.sink.outputs).clone();
        if !outputs.is_empty() {
            let object = Value::Object(outputs.clone().into_iter().collect());
            active.outputs.insert(node.clone(), object);
        }
        let outputs: Vec<Write> = outputs
            .into_iter()
            .map(|(key, value)| {
                Write::Output(NodeOutput {
                    dag_run_id: run,
                    node_id: node.clone(),
                    key,
                    value,
                })
            })
            .collect();
        (run, (rows, outputs))
    };
    let (rows, outputs) = rows;
    super::control::release(inner, id);
    for row in rows {
        submit(inner, Write::NodeAttempt(row));
    }
    for w in outputs {
        submit(inner, w);
    }
    Some(run)
}

/// A node task ended with no report: its run was cancelled (`on_finish` with
/// no `on_success` or `on_failure` before it) or its driver was aborted (no
/// callback at all, only `TaskRemoved`).
pub(super) fn ended_without_report(
    inner: &Arc<Inner>,
    id: NodeRunId,
    reason: &str,
) -> Option<DagRunId> {
    complete(inner, id, NodeRunState::Cancelled, Some(reason.to_string()))
}

/// The kernel would not take a node's task.
pub(super) fn rejected(inner: &Arc<Inner>, id: NodeRunId, reason: String) -> Option<DagRunId> {
    complete(inner, id, NodeRunState::Failed, Some(reason))
}

fn complete(
    inner: &Arc<Inner>,
    id: NodeRunId,
    to: NodeRunState,
    error: Option<String>,
) -> Option<DagRunId> {
    let now = Utc::now();
    let (run, row) = {
        let mut state = lock(&inner.state);
        let (run, node) = state.nodes.remove(&id)?;
        let slot = state.runs.get_mut(&run)?.nodes.get_mut(&node)?;
        slot.state = to;
        let attempt = slot.attempt.max(1);
        let row = attempt_row(
            run,
            &node,
            id,
            attempt,
            to,
            slot.queued_at,
            slot.started_at,
            Some(now),
            error,
            KernelTiming::default(),
        );
        (run, row)
    };
    super::control::release(inner, id);
    submit(inner, Write::NodeAttempt(row));
    Some(run)
}

/// Record a node that will not run (or could not be built) as `state`.
pub(super) fn mark(
    inner: &Arc<Inner>,
    run: DagRunId,
    node: &str,
    to: NodeRunState,
    error: Option<String>,
) {
    let now = Utc::now();
    let row = {
        let mut state = lock(&inner.state);
        let Some(slot) = state.runs.get_mut(&run).and_then(|r| r.nodes.get_mut(node)) else {
            return;
        };
        let id = *slot.run_id.get_or_insert_with(NodeRunId::new);
        slot.state = to;
        let attempt = slot.attempt.max(1);
        let queued = slot.queued_at;
        state.nodes.remove(&id);
        attempt_row(
            run,
            node,
            id,
            attempt,
            to,
            queued,
            None,
            Some(now),
            error,
            KernelTiming::default(),
        )
    };
    submit(inner, Write::NodeAttempt(row));
}

fn kernel(task_id: usize, run_id: usize, attempts: Option<u32>) -> KernelTiming {
    KernelTiming {
        task_id: Some(task_id as u64),
        run_id: Some(run_id as u64),
        step_attempts: attempts,
        ..KernelTiming::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn write_attempt(
    inner: &Inner,
    run: DagRunId,
    node: &str,
    id: NodeRunId,
    attempt: u32,
    state: NodeRunState,
    queued_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    error: Option<String>,
    kernel: Option<KernelTiming>,
) {
    let row = attempt_row(
        run,
        node,
        id,
        attempt,
        state,
        queued_at,
        started_at,
        finished_at,
        error,
        kernel.unwrap_or_default(),
    );
    submit(inner, Write::NodeAttempt(row));
}

#[allow(clippy::too_many_arguments)]
fn attempt_row(
    run: DagRunId,
    node: &str,
    id: NodeRunId,
    attempt: u32,
    state: NodeRunState,
    queued_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    error: Option<String>,
    kernel: KernelTiming,
) -> NodeAttempt {
    NodeAttempt {
        node_run_id: id,
        attempt,
        dag_run_id: run,
        node_id: node.to_string(),
        state,
        queued_at,
        started_at,
        finished_at,
        error,
        map_index: None,
        kernel,
    }
}
