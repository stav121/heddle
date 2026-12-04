//! Testing operators, Rust steps and whole workflows without a server.
//!
//! - Operators: [`run`], [`run_kind`] and [`run_in`] build an operator from
//!   JSON params and run it once ([`TestRun`]).
//! - Rust steps: [`StepTest`] (tasklet's `TestRun`) runs one step or a few
//!   with the values and resources it needs, and [`TestReport`] holds what
//!   they produced.
//! - Workflows: [`WorkflowTest`] runs a whole workflow, code or file, or one
//!   of its nodes, on the real coordinator against a temporary store and run
//!   directory, and returns the run as the store recorded it.
//!
//! `docs/testing.md` has worked examples of each.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use heddle_core::code::{Dag, Resources};
use heddle_core::server_config::{self, DatabaseConfig, ServerConfig};
use heddle_core::store::{DagRun, NodeAttempt, NodeOutput};
use serde::Serialize;
use serde_json::{Map, Value};

pub use heddle_core::store::{DagRunState, NodeRunState};
pub use heddle_sdk::testing::*;
pub use tasklet::testing::{TestReport, TestRun as StepTest};
pub use tasklet::RunOutcome;

use crate::Result;

/// One run of a workflow, or of one of its nodes, on the coordinator, with
/// nothing written outside a temporary directory that is removed when the
/// run ends.
///
/// ```no_run
/// # async fn demo() -> heddle::Result<()> {
/// use heddle::testing::WorkflowTest;
///
/// let report = WorkflowTest::new("daily_orders")
///     .dir("workflows")
///     .config("heddle.toml")
///     .date("2026-12-02")
///     .run()
///     .await?;
/// assert!(report.succeeded(), "{}", report.summary());
/// # Ok(())
/// # }
/// ```
#[derive(Default)]
pub struct WorkflowTest {
    workflow: String,
    code: Vec<fn() -> Dag>,
    dir: Option<PathBuf>,
    config: Option<PathBuf>,
    date: Option<String>,
    params: Map<String, Value>,
    resources: Resources,
    node: Option<String>,
    inputs: Map<String, Value>,
}

impl WorkflowTest {
    /// A test of workflow `workflow`.
    pub fn new(workflow: impl Into<String>) -> Self {
        WorkflowTest {
            workflow: workflow.into(),
            ..WorkflowTest::default()
        }
    }

    /// Make code workflow `build` (a `#[heddle::workflow]` function)
    /// available. Code workflows are never discovered here, so a test runs
    /// only what it names.
    pub fn workflow(mut self, build: fn() -> Dag) -> Self {
        self.code.push(build);
        self
    }

    /// Load workflow files from `dir`.
    pub fn dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dir = Some(dir.into());
        self
    }

    /// Read connections, pools, variables and the other settings from this
    /// `heddle.toml`. Its database, run directory and workflow directory are
    /// replaced: the test never uses the project's store or runs.
    pub fn config(mut self, path: impl Into<PathBuf>) -> Self {
        self.config = Some(path.into());
        self
    }

    /// The run's date: `YYYY-MM-DD` (midnight in the workflow's timezone) or
    /// an RFC 3339 time.
    pub fn date(mut self, date: impl Into<String>) -> Self {
        self.date = Some(date.into());
        self
    }

    /// Override workflow param `name`.
    pub fn param(mut self, name: impl Into<String>, value: impl Serialize) -> Self {
        let value = serde_json::to_value(value).unwrap_or(Value::Null);
        self.params.insert(name.into(), value);
        self
    }

    /// Share `value` with the Rust steps, as `serve().resource(..)` does.
    pub fn resource<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.resources.insert(value);
        self
    }

    /// Run only node `node`, with the nodes it needs left out.
    pub fn node(mut self, node: impl Into<String>) -> Self {
        self.node = Some(node.into());
        self
    }

    /// Stand in for output `key` of node `node`, for a test of one node
    /// (`nodes.<node>.<key>` in its expressions).
    pub fn input(mut self, node: &str, key: &str, value: impl Serialize) -> Self {
        let value = serde_json::to_value(value).unwrap_or(Value::Null);
        let entry = self
            .inputs
            .entry(node.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(m) = entry {
            m.insert(key.to_string(), value);
        }
        self
    }

    /// Run it and return the run as recorded. An `Err` means the run could
    /// not start (an unknown workflow, a workflow that does not compile); a
    /// run that ran and failed is an `Ok` report whose state says so.
    pub async fn run(self) -> Result<WorkflowReport> {
        let scratch = tempfile::tempdir()?;
        let mut server = match &self.config {
            Some(path) => server_config::load(path)?,
            None => ServerConfig::default(),
        };
        server.database = DatabaseConfig {
            url: format!(
                "sqlite://{}?mode=rwc",
                scratch.path().join("test.db").display()
            ),
            ..DatabaseConfig::default()
        };
        server.runs.dir = scratch.path().join("runs");
        server.definitions.dir = match &self.dir {
            Some(dir) => dir.clone(),
            None => scratch.path().join("workflows"),
        };
        server.definitions.watch = false;

        let registry = Arc::new(crate::cli::registry()?);
        let once = heddle_server::Once {
            workflow: self.workflow,
            node: self.node,
            date: self.date,
            params: self.params,
            inputs: self.inputs,
        };
        let result =
            heddle_server::run_once_with(server, registry, self.code, self.resources, once).await?;
        let scratch_dir = scratch.path().to_path_buf();
        scratch.close()?;
        Ok(WorkflowReport {
            run: result.run,
            attempts: result.attempts,
            outputs: result.outputs,
            scratch_dir,
        })
    }
}

/// A finished test run, as the store recorded it.
#[derive(Debug, Clone)]
pub struct WorkflowReport {
    /// The run.
    pub run: DagRun,
    /// Every node attempt.
    pub attempts: Vec<NodeAttempt>,
    /// Every node output.
    pub outputs: Vec<NodeOutput>,
    scratch_dir: PathBuf,
}

impl WorkflowReport {
    /// Whether the run succeeded.
    pub fn succeeded(&self) -> bool {
        self.run.state == DagRunState::Success
    }

    /// The final state of node `node`, from its last attempt.
    pub fn state(&self, node: &str) -> Option<NodeRunState> {
        self.last(node).map(|a| a.state)
    }

    /// The last attempt of node `node`.
    pub fn last(&self, node: &str) -> Option<&NodeAttempt> {
        self.attempts
            .iter()
            .filter(|a| a.node_id == node)
            .max_by_key(|a| a.attempt)
    }

    /// Output `key` of node `node`.
    pub fn output(&self, node: &str, key: &str) -> Option<&Value> {
        self.outputs
            .iter()
            .find(|o| o.node_id == node && o.key == key)
            .map(|o| &o.value)
    }

    /// The run's state and each node's, one per line, for assertion
    /// messages.
    pub fn summary(&self) -> String {
        let mut out = format!("run {}: {}", self.run.id, self.run.state.as_str());
        if let Some(e) = &self.run.error {
            out.push_str(&format!(" ({e})"));
        }
        for a in &self.attempts {
            out.push_str(&format!(
                "\n  {} attempt {}: {}",
                a.node_id,
                a.attempt,
                a.state.as_str()
            ));
            if let Some(e) = &a.error {
                out.push_str(&format!(" ({e})"));
            }
        }
        out
    }

    /// The temporary directory the run used. It is removed before
    /// [`WorkflowTest::run`] returns.
    pub fn scratch_dir(&self) -> &Path {
        &self.scratch_dir
    }
}
