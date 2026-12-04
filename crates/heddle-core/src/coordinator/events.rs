//! The coordinator's loop over what the kernel reports.
//!
//! Two inputs, with different guarantees:
//!
//! - node outcomes from each node task's callbacks, over an unbounded
//!   channel that loses nothing. They decide every node's final state and
//!   its attempt rows.
//! - the kernel's broadcast event stream, which drops the oldest events for a
//!   receiver that falls behind. It is used for progress only: an attempt
//!   starting, a task rejected, and a task aborted with no callback at all.
//!
//! Outcomes are always taken first, so an event never acts on a node whose
//! report is already waiting.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use tasklet::SchedulerEvent;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::mpsc::UnboundedReceiver;

use super::nodes::{self, NodeOutcome};
use super::{advance, Inner};

pub(super) async fn run(
    inner: Arc<Inner>,
    mut events: broadcast::Receiver<SchedulerEvent>,
    mut outcomes: UnboundedReceiver<NodeOutcome>,
) {
    loop {
        tokio::select! {
            biased;
            Some(outcome) = outcomes.recv() => on_outcome(&inner, outcome),
            event = events.recv() => {
                if !inner.event_delay.is_zero() {
                    tokio::time::sleep(inner.event_delay).await;
                }
                match event {
                    Ok(SchedulerEvent::SchedulerStopped) | Err(RecvError::Closed) => {
                        drain(&inner, &mut outcomes);
                        return;
                    }
                    Ok(event) => on_event(&inner, event, &mut outcomes),
                    Err(RecvError::Lagged(missed)) => {
                        // Nothing to repair: outcomes do not travel on this
                        // stream, and attempt rows are rebuilt from each
                        // node's report.
                        inner.lagged.fetch_add(missed, Ordering::Relaxed);
                        tracing::debug!(missed, "fell behind the kernel's events");
                    }
                }
            }
        }
    }
}

/// Handle every outcome already waiting.
fn drain(inner: &Arc<Inner>, outcomes: &mut UnboundedReceiver<NodeOutcome>) {
    while let Ok(outcome) = outcomes.try_recv() {
        on_outcome(inner, outcome);
    }
}

fn on_outcome(inner: &Arc<Inner>, outcome: NodeOutcome) {
    let run = match outcome {
        NodeOutcome::Report(report) => nodes::node_run_of(report.task_name.as_deref())
            .and_then(|id| nodes::finished(inner, id, &report)),
        // After a report this finds the node no longer tracked and does
        // nothing; on its own it means the run was cancelled.
        NodeOutcome::Finished(finish) => nodes::node_run_of(finish.task_name.as_deref())
            .and_then(|id| nodes::ended_without_report(inner, id, "the node was cancelled")),
    };
    if let Some(run) = run {
        advance(inner, run);
    }
}

fn on_event(
    inner: &Arc<Inner>,
    event: SchedulerEvent,
    outcomes: &mut UnboundedReceiver<NodeOutcome>,
) {
    let run = match event {
        SchedulerEvent::StepStarted {
            task_id,
            task_name,
            run_id,
            attempt,
            ..
        } => {
            if let Some(id) = nodes::node_run_of(task_name.as_deref()) {
                nodes::attempt_started(inner, id, attempt, task_id, run_id);
            }
            None
        }
        SchedulerEvent::TaskRemoved { task_name, .. } => {
            // Every callback of a task runs before the kernel drops it, so
            // its outcome, if any, is in the channel now. Take it first; a
            // node still tracked after that had its driver aborted.
            drain(inner, outcomes);
            nodes::node_run_of(task_name.as_deref()).and_then(|id| {
                nodes::ended_without_report(inner, id, "the node was stopped before it finished")
            })
        }
        SchedulerEvent::TaskRejected { task_name, reason } => {
            match nodes::node_run_of(task_name.as_deref()) {
                Some(id) => nodes::rejected(inner, id, reason),
                None => {
                    tracing::error!(task = ?task_name, "the kernel rejected a task: {reason}");
                    None
                }
            }
        }
        SchedulerEvent::RunSkipped {
            task_name,
            scheduled_for,
            ..
        } => {
            tracing::info!(task = ?task_name, slot = %scheduled_for, "slot skipped: the previous run is still going");
            None
        }
        _ => None,
    };
    if let Some(run) = run {
        advance(inner, run);
    }
}
