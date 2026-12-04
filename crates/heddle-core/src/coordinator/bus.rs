//! Heddle's own event bus: what changed in runs, nodes and definitions, for
//! live views (SSE in L2), log capture and metrics. Every state the store
//! records is published here as it is recorded, so a subscriber and the
//! store agree.
//!
//! The bus is a broadcast channel: a subscriber that falls behind by more
//! than [`BUS_CAPACITY`] events misses the oldest ones and should re-read
//! the store. Nothing in the coordinator depends on it.

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::store::{DagRunId, DagRunState, NodeRunId, NodeRunState};

/// Events a subscriber can fall behind by before it misses some.
pub const BUS_CAPACITY: usize = 1024;

/// A change in Heddle's state.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HeddleEvent {
    /// A run started or ended.
    DagRunStateChanged {
        /// The run.
        run_id: DagRunId,
        /// Its workflow.
        workflow: String,
        /// The new state.
        state: DagRunState,
        /// Why a failed run failed.
        error: Option<String>,
        /// When.
        at: DateTime<Utc>,
    },
    /// A node attempt changed state.
    NodeRunStateChanged {
        /// The run the node belongs to.
        run_id: DagRunId,
        /// The node.
        node_id: String,
        /// The node run.
        node_run_id: NodeRunId,
        /// The attempt, from 1.
        attempt: u32,
        /// The new state.
        state: NodeRunState,
        /// The attempt's error, if it failed.
        error: Option<String>,
        /// When.
        at: DateTime<Utc>,
    },
    /// A new set of workflow definitions was loaded.
    DefinitionsReloaded {
        /// The set's generation.
        generation: u64,
        /// How many workflows it holds.
        workflows: usize,
        /// How many findings are errors.
        errors: usize,
    },
    /// Something an operator should know about the scheduler.
    SchedulerWarning {
        /// What happened.
        message: String,
    },
}
