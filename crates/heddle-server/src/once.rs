//! `heddle run --once` and `heddle test`: one run, without the HTTP server
//! and without the schedules, ending when the run ends.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use heddle_core::coordinator::{CoordinatorConfig, RunRequest};
use heddle_core::server_config::DatabaseConfig;
use heddle_core::store::{DagRun, NodeAttempt, NodeOutput, RunTrigger};
use heddle_sdk::Registry;
use serde_json::{Map, Value};

use heddle_core::code::Resources;
use heddle_core::server_config::ServerConfig;

use crate::{load, load_with, Engine, Loaded, ServeError, ServerOptions};

/// What to run.
#[derive(Debug, Clone, Default)]
pub struct Once {
    /// The workflow.
    pub workflow: String,
    /// Run only this node (`heddle test --node`), in a throwaway store and
    /// run directory.
    pub node: Option<String>,
    /// The run's date: `YYYY-MM-DD` (midnight in the workflow's timezone) or
    /// an RFC 3339 time. Now when not given.
    pub date: Option<String>,
    /// Overrides for the workflow's params.
    pub params: Map<String, Value>,
    /// For a single node: outputs of the nodes it needs, by node id.
    pub inputs: Map<String, Value>,
}

/// The finished run, as the store has it.
#[derive(Debug, Clone)]
pub struct OnceResult {
    /// The run.
    pub run: DagRun,
    /// Every node attempt.
    pub attempts: Vec<NodeAttempt>,
    /// Every node output.
    pub outputs: Vec<NodeOutput>,
}

/// Start one run of `once.workflow`, wait for it to end, and return it.
///
/// A whole run is recorded in the configured store like any other manual
/// run. A single node runs against a temporary store and run directory, so
/// testing leaves nothing behind.
pub async fn run_once(
    options: ServerOptions,
    registry: Arc<Registry>,
    once: Once,
) -> Result<OnceResult, ServeError> {
    let loaded = load(&options, &registry)?;
    let scratch = once.node.is_some();
    execute(loaded, registry, options.resources, once, scratch).await
}

/// [`run_once`] with the server config, code workflows and resources given
/// directly instead of read from the files and the environment. The run
/// uses the store and run directory in `server` as they are; this is what
/// `heddle::testing::WorkflowTest` builds on, with both in a temporary
/// directory.
pub async fn run_once_with(
    server: ServerConfig,
    registry: Arc<Registry>,
    code: Vec<fn() -> heddle_core::code::Dag>,
    resources: Resources,
    once: Once,
) -> Result<OnceResult, ServeError> {
    let loaded = load_with(server, &code, &resources, &registry)?;
    execute(loaded, registry, resources, once, false).await
}

async fn execute(
    loaded: Loaded,
    registry: Arc<Registry>,
    resources: Resources,
    once: Once,
    scratch: bool,
) -> Result<OnceResult, ServeError> {
    let Loaded {
        mut server,
        connections,
        definitions,
    } = loaded;
    let tz = definitions
        .current()
        .workflows
        .get(&once.workflow)
        .map(|w| w.definition.timezone)
        .ok_or_else(|| ServeError::Once(format!("no workflow `{}`", once.workflow)))?;
    let logical_date = once
        .date
        .as_deref()
        .map(|d| parse_date(d, tz))
        .transpose()?;

    let scratch = if scratch {
        Some(tempfile::tempdir().map_err(ServeError::Io)?)
    } else {
        None
    };
    if let Some(dir) = &scratch {
        server.database = DatabaseConfig {
            url: format!("sqlite://{}?mode=rwc", dir.path().join("test.db").display()),
            ..DatabaseConfig::default()
        };
        server.runs.dir = dir.path().join("runs");
    }
    let store = heddle_store::connect(&server.database).await?;
    let engine = Engine::start(
        definitions,
        store.clone(),
        CoordinatorConfig {
            registry,
            connections,
            server,
            resources,
            writer: Default::default(),
            event_delay: Duration::ZERO,
            schedule: false,
        },
    )?;
    let c = engine.coordinator().clone();
    let request = RunRequest {
        logical_date,
        trigger: RunTrigger::Manual,
        params: once.params,
        retry_of: None,
    };
    let started = match &once.node {
        Some(node) => {
            c.trigger_node(&once.workflow, node, request, once.inputs)
                .await
        }
        None => c.trigger(&once.workflow, request).await,
    };
    let result = match started {
        Ok(id) => {
            c.wait(id).await;
            c.flush().await;
            let run = store.dag_run(id).await?;
            let attempts = store.node_attempts(id).await?;
            let outputs = store.outputs(id).await?;
            run.map(|run| OnceResult {
                run,
                attempts,
                outputs,
            })
            .ok_or_else(|| ServeError::Once(format!("run {id} is not in the store")))
        }
        Err(e) => Err(e.into()),
    };
    engine.stop().await?;
    store.close().await;
    drop(scratch);
    result
}

/// `YYYY-MM-DD` as midnight in `tz`, or an RFC 3339 time.
fn parse_date(text: &str, tz: chrono_tz::Tz) -> Result<DateTime<Utc>, ServeError> {
    if let Ok(day) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        let midnight = day.and_hms_opt(0, 0, 0).expect("midnight exists");
        return tz
            .from_local_datetime(&midnight)
            .earliest()
            .map(|t| t.with_timezone(&Utc))
            .ok_or_else(|| ServeError::Once(format!("{text} has no midnight in {tz}")));
    }
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| {
            ServeError::Once(format!(
                "`{text}` is not a date; write YYYY-MM-DD or an RFC 3339 time"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_are_days_in_the_workflow_timezone_or_rfc3339() {
        let athens = chrono_tz::Europe::Athens;
        assert_eq!(
            parse_date("2026-12-03", athens).unwrap().to_rfc3339(),
            "2026-12-02T22:00:00+00:00"
        );
        assert_eq!(
            parse_date("2026-12-03T02:30:00+02:00", athens)
                .unwrap()
                .to_rfc3339(),
            "2026-12-03T00:30:00+00:00"
        );
        assert!(parse_date("03/12/2026", athens)
            .unwrap_err()
            .to_string()
            .contains("YYYY-MM-DD"));
    }
}
