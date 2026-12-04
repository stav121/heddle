//! A coordinator over a temporary workflow directory and SQLite store.

#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use heddle_core::code::{CodeWorkflow, Resources};
use heddle_core::coordinator::{Coordinator, CoordinatorConfig, RunRequest};
use heddle_core::definitions::{Definitions, LoadSettings};
use heddle_core::server_config::{DatabaseConfig, ServerConfig};
use heddle_core::store::{DagRun, DagRunId, NodeAttempt, Store};
use heddle_sdk::Registry;
use heddle_server::{router, Engine};
use http_body_util::BodyExt;
use tower::ServiceExt;

pub fn registry() -> Arc<Registry> {
    heddle_operators::link();
    Arc::new(Registry::from_inventory().expect("no duplicate operators"))
}

/// A running engine with its temporary directory.
pub struct Harness {
    pub dir: tempfile::TempDir,
    pub engine: Engine,
    pub store: Arc<dyn Store>,
    pub server: ServerConfig,
    pub code: Vec<CodeWorkflow>,
}

impl Harness {
    /// Write `files` into `<tmp>/workflows` and start an engine over them.
    pub async fn start(files: &[(&str, &str)]) -> Harness {
        Harness::start_with(files, |_| {}, Vec::new(), Resources::default()).await
    }

    /// As [`Harness::start`], where some files may have errors.
    pub async fn lenient(files: &[(&str, &str)], code: Vec<CodeWorkflow>) -> Harness {
        Harness::build(
            files,
            |_| {},
            code,
            Resources::default(),
            false,
            Duration::ZERO,
        )
        .await
    }

    /// As [`Harness::start`], with a pause before each kernel event is
    /// handled, so the event receiver falls behind.
    pub async fn slow_events(files: &[(&str, &str)], delay: Duration) -> Harness {
        Harness::build(files, |_| {}, Vec::new(), Resources::default(), true, delay).await
    }

    /// As [`Harness::start`], with a hook to adjust the server config, code
    /// workflows and resources.
    pub async fn start_with(
        files: &[(&str, &str)],
        tweak: impl FnOnce(&mut ServerConfig),
        code: Vec<CodeWorkflow>,
        resources: Resources,
    ) -> Harness {
        Harness::build(files, tweak, code, resources, true, Duration::ZERO).await
    }

    async fn build(
        files: &[(&str, &str)],
        tweak: impl FnOnce(&mut ServerConfig),
        code: Vec<CodeWorkflow>,
        resources: Resources,
        strict: bool,
        event_delay: Duration,
    ) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let workflows = dir.path().join("workflows");
        std::fs::create_dir_all(&workflows).unwrap();
        for (name, text) in files {
            std::fs::write(workflows.join(name), text).unwrap();
        }
        let mut server = ServerConfig::default();
        server.definitions.dir = workflows.clone();
        server.runs.dir = dir.path().join("runs");
        // Tests stop the engine with runs still going; don't wait 30 s.
        server.scheduler.shutdown_grace = "1s".into();
        server.database = DatabaseConfig {
            url: format!("sqlite://{}?mode=rwc", dir.path().join("h.db").display()),
            ..DatabaseConfig::default()
        };
        tweak(&mut server);
        let registry = registry();
        let definitions = Definitions::new(LoadSettings {
            dir: workflows,
            registry: registry.clone(),
            server: server.clone(),
            code: code.clone(),
        });
        let errors: Vec<String> = definitions
            .current()
            .diagnostics
            .iter()
            .filter(|d| d.is_error())
            .map(|d| format!("{}: {d}", d.file))
            .collect();
        assert!(!strict || errors.is_empty(), "{errors:#?}");
        let store = heddle_store::connect(&server.database).await.unwrap();
        let connections = heddle_core::server_config::resolve_connections(&server).unwrap();
        let engine = Engine::start(
            definitions,
            store.clone(),
            CoordinatorConfig {
                registry,
                connections,
                server: server.clone(),
                resources,
                writer: Default::default(),
                event_delay,
                schedule: true,
            },
        )
        .unwrap();
        Harness {
            dir,
            engine,
            store,
            server,
            code,
        }
    }

    /// Stop the engine and start a new one over the same directory and
    /// database, as a restart of the server would. It does not recover.
    pub async fn restart(self) -> Harness {
        let Harness {
            dir,
            engine,
            store,
            server,
            code,
        } = self;
        engine.stop().await.unwrap();
        store.close().await;
        let registry = registry();
        let definitions = Definitions::new(LoadSettings {
            dir: server.definitions.dir.clone(),
            registry: registry.clone(),
            server: server.clone(),
            code: code.clone(),
        });
        let store = heddle_store::connect(&server.database).await.unwrap();
        let engine = Engine::start(
            definitions,
            store.clone(),
            CoordinatorConfig {
                registry,
                connections: heddle_core::server_config::resolve_connections(&server).unwrap(),
                server: server.clone(),
                resources: Resources::default(),
                writer: Default::default(),
                event_delay: Duration::ZERO,
                schedule: true,
            },
        )
        .unwrap();
        Harness {
            dir,
            engine,
            store,
            server,
            code,
        }
    }

    pub fn coordinator(&self) -> &Coordinator {
        self.engine.coordinator()
    }

    pub fn app(&self) -> Router {
        router(self.engine.state())
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Start a run and wait for it to end.
    pub async fn run(&self, workflow: &str, request: RunRequest) -> (DagRun, Vec<NodeAttempt>) {
        let id = self
            .coordinator()
            .trigger(workflow, request)
            .await
            .expect("run starts");
        self.finished(id).await
    }

    /// Wait for run `id` to end; its row and attempts from the store.
    pub async fn finished(&self, id: DagRunId) -> (DagRun, Vec<NodeAttempt>) {
        let c = self.coordinator();
        tokio::time::timeout(Duration::from_secs(20), c.wait(id))
            .await
            .expect("the run ends within 20 s");
        c.flush().await;
        let run = self.store.dag_run(id).await.unwrap().expect("run stored");
        assert!(run.state.is_terminal(), "{run:?}");
        let attempts = self.store.node_attempts(id).await.unwrap();
        (run, attempts)
    }

    pub async fn stop(self) {
        self.engine.stop().await.unwrap();
        self.store.close().await;
    }
}

/// The last attempt row of `node`.
pub fn last<'a>(attempts: &'a [NodeAttempt], node: &str) -> &'a NodeAttempt {
    attempts
        .iter()
        .filter(|a| a.node_id == node)
        .max_by_key(|a| a.attempt)
        .unwrap_or_else(|| panic!("node {node} recorded: {attempts:#?}"))
}

pub async fn call(app: &Router, method: &str, uri: &str) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            // Heddle's own clients mark state-changing calls with the header.
            Request::builder()
                .method(method)
                .uri(uri)
                .header(heddle_server::REQUEST_HEADER, "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}
