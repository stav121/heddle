//! Domain types shared across Heddle. These are the wire and storage shapes the
//! API and (later) the store agree on. Only the summary types needed by the
//! read-only dashboard exist so far; the full workflow/DAG model lands in M1-M4.

use serde::{Deserialize, Serialize};

/// Current lifecycle state of a workflow, as shown on the dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowStatus {
    /// Scheduled and waiting for its next run.
    Idle,
    /// A run is in progress right now.
    Running,
    /// Scheduling is paused; no new runs fire until resumed.
    Paused,
    /// The most recent run ended in failure.
    Failed,
}

/// A one-line view of a workflow for the dashboard list. This is intentionally
/// small: enough to render a row, not the full definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowSummary {
    /// Stable identifier, unique within the instance.
    pub id: String,
    /// Human-readable name.
    pub name: String,
    /// Cron expression the workflow runs on.
    pub schedule: String,
    /// Current lifecycle state.
    pub status: WorkflowStatus,
    /// RFC 3339 timestamp of the last run, if any has happened.
    pub last_run: Option<String>,
    /// RFC 3339 timestamp of the next scheduled run, if scheduling is active.
    pub next_run: Option<String>,
    /// Name of the step running right now, when `status` is `running`.
    #[serde(default)]
    pub current_step: Option<String>,
    /// Error of the most recent run, when `status` is `failed`.
    #[serde(default)]
    pub last_error: Option<String>,
}
