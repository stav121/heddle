//! Run control: the global limit on running nodes, the limit on active runs
//! of a workflow, the workflow timeout, and stopping a run.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use tasklet::{Task, TaskResult};

use super::{advance, lock, nodes, Inner, RunRequest};
use crate::definitions::model::Overlap;
use crate::store::{DagRunId, DagRunState, NodeRunId, RunTrigger};

/// Node tasks waiting for a place under `[scheduler] max_concurrent_nodes`.
#[derive(Default)]
pub(super) struct Gate {
    /// Node runs handed to the kernel and not yet ended.
    running: std::collections::HashSet<NodeRunId>,
    /// Built node tasks waiting their turn, oldest first.
    waiting: VecDeque<(NodeRunId, TaskResult<Task<Tz>>)>,
}

/// Hand a node task to the kernel, or queue it while `max_concurrent_nodes`
/// node runs are going. The kernel's pools apply on top of this limit.
pub(super) fn launch(inner: &Arc<Inner>, id: NodeRunId, task: TaskResult<Task<Tz>>) {
    let task = {
        let mut state = lock(&inner.state);
        let full = inner
            .max_nodes
            .is_some_and(|max| state.gate.running.len() >= max);
        if full {
            state.gate.waiting.push_back((id, task));
            super::telemetry::nodes_waiting(state.gate.waiting.len());
            return;
        }
        state.gate.running.insert(id);
        task
    };
    spawn(inner, id, task);
}

fn spawn(inner: &Arc<Inner>, id: NodeRunId, task: TaskResult<Task<Tz>>) {
    // A rejected task comes back as a `TaskRejected` event.
    if let Err(e) = inner.spawner.spawn(task) {
        if let Some(run) = nodes::rejected(inner, id, e.to_string()) {
            advance(inner, run);
        }
    }
}

/// Node run `id` ended: free its place and start the next waiting node.
pub(super) fn release(inner: &Arc<Inner>, id: NodeRunId) {
    let next = {
        let mut state = lock(&inner.state);
        if !state.gate.running.remove(&id) {
            // It never ran: drop it from the queue if it is there.
            state.gate.waiting.retain(|(w, _)| *w != id);
            return;
        }
        let next = state.gate.waiting.pop_front();
        super::telemetry::nodes_waiting(state.gate.waiting.len());
        if let Some((n, _)) = &next {
            state.gate.running.insert(*n);
        }
        next
    };
    if let Some((n, task)) = next {
        spawn(inner, n, task);
    }
}

/// Whether a scheduled run of `workflow` may start now, given its
/// `max_active_runs` (used when that is above 1; at 1 the trigger task
/// waits for each run and the kernel applies the overlap policy). With
/// `overlap: queue` one refused slot is kept and started when a run ends.
pub(super) fn admit(
    inner: &Arc<Inner>,
    workflow: &str,
    max: u32,
    overlap: Overlap,
    slot: DateTime<Utc>,
) -> bool {
    let mut state = lock(&inner.state);
    let active = state
        .runs
        .values()
        .filter(|r| r.workflow == workflow)
        .count();
    if active < max as usize {
        return true;
    }
    match overlap {
        Overlap::Skip => {
            tracing::info!(workflow, slot = %slot, "slot skipped: {active} runs are going");
        }
        Overlap::Queue => {
            tracing::info!(workflow, slot = %slot, "slot queued: {active} runs are going");
            state.queued.insert(workflow.to_string(), slot);
        }
    }
    false
}

/// A run of `workflow` ended: start the slot queued for it, if any.
pub(super) fn run_ended(inner: &Arc<Inner>, workflow: &str) {
    let Some(slot) = lock(&inner.state).queued.remove(workflow) else {
        return;
    };
    let inner = inner.clone();
    let workflow = workflow.to_string();
    tokio::spawn(async move {
        let request = RunRequest {
            logical_date: Some(slot),
            trigger: RunTrigger::Scheduled,
            params: Default::default(),
            retry_of: None,
        };
        if let Err(e) = super::start_run(&inner, &workflow, request).await {
            tracing::warn!(workflow, slot = %slot, "the queued slot did not start: {e}");
        }
    });
}

/// End run `id` early with `state` and `reason`: no node starts any more,
/// nodes not started yet are cancelled, and running nodes are cancelled
/// through the kernel, which reports them back as cancelled. The run ends
/// once they have.
pub(super) fn stop_run(
    inner: &Arc<Inner>,
    id: DagRunId,
    state_to: Option<DagRunState>,
    reason: String,
) {
    let running: Vec<NodeRunId> = {
        let mut state = lock(&inner.state);
        let Some(run) = state.runs.get_mut(&id) else {
            return;
        };
        if run.stopping.is_some() {
            return;
        }
        tracing::info!(run = %id, workflow = %run.workflow, "stopping the run: {reason}");
        run.stopping = Some((state_to, reason));
        run.stop_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        state
            .nodes
            .iter()
            .filter(|(_, (r, _))| *r == id)
            .map(|(n, _)| *n)
            .collect()
    };
    for n in running {
        let launched = lock(&inner.state).gate.running.contains(&n);
        if !launched || !inner.handle.cancel_name(&nodes::task_name(n)) {
            // Waiting under the node limit, or not yet registered with the
            // kernel: it has not started, so it is recorded as cancelled
            // here. A task that registers later finds the run stopping and
            // fails at once, which is recorded as cancelled too.
            release(inner, n);
            nodes::ended_without_report(inner, n, "the run was stopped");
        }
    }
    advance(inner, id);
}

/// Stop run `id` as failed when the workflow's `timeout` passes first.
pub(super) fn arm_timeout(inner: &Arc<Inner>, id: DagRunId, timeout: Option<Duration>) {
    let Some(limit) = timeout else {
        return;
    };
    let weak: Weak<Inner> = Arc::downgrade(inner);
    tokio::spawn(async move {
        tokio::time::sleep(limit).await;
        if let Some(inner) = weak.upgrade() {
            let reason = format!(
                "workflow timeout: the run took longer than {}",
                crate::definitions::values::format_duration(limit)
            );
            stop_run(&inner, id, Some(DagRunState::Failed), reason);
        }
    });
}
