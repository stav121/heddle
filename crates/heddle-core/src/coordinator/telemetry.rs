//! Heddle's own metrics, recorded through the `metrics` facade when the
//! `metrics` feature is on (without it every function here is empty).
//!
//! Labels are bounded: `workflow` and `node` come from the loaded
//! definitions and `state` from a fixed set. Run ids, node run ids and error
//! text are never labels, because each new value would be a new series.
//! tasklet's own `metrics` feature stays off for the same reason: it labels
//! by task name, and every node run is a task with a unique name.

use chrono::{DateTime, Utc};

use crate::store::{DagRunState, NodeAttempt};

#[cfg(feature = "metrics")]
fn seconds(from: DateTime<Utc>, to: DateTime<Utc>) -> f64 {
    (to - from).num_milliseconds().max(0) as f64 / 1000.0
}

/// A run of `workflow` started.
#[allow(unused_variables)]
pub(super) fn run_started(workflow: &str) {
    #[cfg(feature = "metrics")]
    metrics::gauge!("heddle_runs_active", "workflow" => workflow.to_string()).increment(1.0);
}

/// A run of `workflow` ended in `state` after running since `started`.
#[allow(unused_variables)]
pub(super) fn run_ended(workflow: &str, state: DagRunState, started: DateTime<Utc>) {
    #[cfg(feature = "metrics")]
    {
        let workflow = workflow.to_string();
        let state = state.as_str();
        metrics::gauge!("heddle_runs_active", "workflow" => workflow.clone()).decrement(1.0);
        metrics::counter!("heddle_runs_total", "workflow" => workflow.clone(), "state" => state)
            .increment(1);
        metrics::histogram!(
            "heddle_run_duration_seconds",
            "workflow" => workflow,
            "state" => state
        )
        .record(seconds(started, Utc::now()));
    }
}

/// A run of `workflow` was halted by a server stop; recovery records its
/// end on the next start.
#[allow(unused_variables)]
pub(super) fn run_halted(workflow: &str) {
    #[cfg(feature = "metrics")]
    metrics::gauge!("heddle_runs_active", "workflow" => workflow.to_string()).decrement(1.0);
}

/// A node attempt of `workflow` was recorded; counted once it is terminal.
#[allow(unused_variables)]
pub(super) fn attempt(workflow: &str, row: &NodeAttempt) {
    #[cfg(feature = "metrics")]
    {
        if !row.state.is_terminal() {
            return;
        }
        let labels = [
            ("workflow", workflow.to_string()),
            ("node", row.node_id.clone()),
            ("state", row.state.as_str().to_string()),
        ];
        metrics::counter!("heddle_node_attempts_total", &labels).increment(1);
        if let (Some(start), Some(end)) = (row.started_at, row.finished_at) {
            metrics::histogram!("heddle_node_duration_seconds", &labels)
                .record(seconds(start, end));
        }
    }
}

/// `waiting` node runs are held back by `[scheduler] max_concurrent_nodes`.
#[allow(unused_variables)]
pub(super) fn nodes_waiting(waiting: usize) {
    #[cfg(feature = "metrics")]
    metrics::gauge!("heddle_nodes_queued").set(waiting as f64);
}
