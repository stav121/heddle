//! Heddle's HTTP server as a library: the axum API, the embedded dashboard
//! (feature `embed-ui`) and the start-up and shutdown sequence around the
//! scheduler. The `heddle` facade calls [`serve`]; tests drive [`Engine`],
//! [`router`] and [`serve_on`] directly.
//!
//! Kept as its own crate rather than folded into the facade (ADR-024) so that
//! axum, tower and the embedded UI stay out of the facade's own code, and so
//! the server can be tested without the CLI.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use heddle_core::coordinator::{Coordinator, CoordinatorConfig, CoordinatorError, RunRequest};
use heddle_core::definitions::{DefinitionSet, Definitions, LoadSettings};
use heddle_core::model::WorkflowSummary;
use heddle_core::server_config::{self, ServerConfig};
use heddle_core::store::{
    DagRun, DagRunId, DagRunState, NodeAttempt, NodeOutput, RunFilter, Store,
};
use heddle_sdk::{OperatorInfo, Registry};
use serde::Serialize;
use tower_http::trace::TraceLayer;

mod once;
pub use once::{run_once, run_once_with, Once, OnceResult};

/// Address the server binds when `HEDDLE_ADDR` is not set.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8420";

/// Environment variable that overrides the bind address.
pub const ADDR_ENV: &str = "HEDDLE_ADDR";

/// Shared state handed to every handler.
#[derive(Clone)]
pub struct AppState {
    coordinator: Coordinator,
    registry: Arc<Registry>,
}

/// Health check payload returned by `GET /api/health`.
#[derive(Serialize)]
struct Health {
    status: &'static str,
    version: &'static str,
}

/// `GET /api/health` - liveness and version.
async fn health() -> Json<Health> {
    Json(Health {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
    })
}

/// `GET /api/workflows` - every workflow with its live status.
async fn list_workflows(State(state): State<AppState>) -> Json<Vec<WorkflowSummary>> {
    Json(state.coordinator.summaries().await)
}

/// `GET /api/operators` - every registered operator with its params schema.
async fn list_operators(State(state): State<AppState>) -> Json<Vec<OperatorInfo>> {
    Json(state.registry.list().cloned().collect())
}

/// `GET /api/definitions` - the loaded workflow files and code workflows,
/// with every error and warning.
async fn get_definitions(State(state): State<AppState>) -> Json<Arc<DefinitionSet>> {
    Json(state.coordinator.definitions().current())
}

/// `POST /api/definitions/reload` - re-read the definitions directory now.
async fn reload_definitions(
    State(state): State<AppState>,
) -> Result<Json<Arc<DefinitionSet>>, StatusCode> {
    let defs = state.coordinator.definitions().clone();
    tokio::task::spawn_blocking(move || defs.reload())
        .await
        .map(Json)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// `POST /api/workflows/{id}/pause` - stop scheduling a workflow.
async fn pause_workflow(State(state): State<AppState>, Path(id): Path<String>) -> StatusCode {
    found_to_status(state.coordinator.pause(&id))
}

/// `POST /api/workflows/{id}/resume` - resume a paused workflow.
async fn resume_workflow(State(state): State<AppState>, Path(id): Path<String>) -> StatusCode {
    found_to_status(state.coordinator.resume(&id))
}

/// The run a trigger started.
#[derive(Serialize)]
struct Started {
    run_id: String,
}

/// The optional body of `POST /api/workflows/{id}/trigger`.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerBody {
    /// The slot the run is for, RFC 3339; now when left out.
    #[serde(default)]
    logical_date: Option<chrono::DateTime<chrono::FixedOffset>>,
    /// Overrides for the workflow's params.
    #[serde(default)]
    params: serde_json::Map<String, serde_json::Value>,
}

/// `POST /api/workflows/{id}/trigger` - start a manual run now, even when the
/// workflow is paused. The optional JSON body sets the run's
/// `logical_date` and overrides params. Answers `202` with the run id.
async fn trigger_workflow(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: axum::body::Bytes,
) -> Result<(StatusCode, Json<Started>), (StatusCode, String)> {
    let body: TriggerBody = if body.iter().all(u8::is_ascii_whitespace) {
        TriggerBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("invalid trigger body: {e}"),
            )
        })?
    };
    let request = RunRequest {
        logical_date: body.logical_date.map(|d| d.with_timezone(&chrono::Utc)),
        params: body.params,
        ..RunRequest::manual()
    };
    match state.coordinator.trigger(&id, request).await {
        Ok(run) => Ok((
            StatusCode::ACCEPTED,
            Json(Started {
                run_id: run.to_string(),
            }),
        )),
        Err(e @ CoordinatorError::UnknownWorkflow(_)) => {
            Err((StatusCode::NOT_FOUND, e.to_string()))
        }
        Err(e @ CoordinatorError::Stopping) => {
            Err((StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
        }
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// Filters for `GET /api/runs`.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RunsQuery {
    /// Only this workflow's runs.
    workflow: Option<String>,
    /// Only runs in these states, comma separated: `running,failed`.
    state: Option<String>,
    /// At most this many, newest logical date first (default 50, at most 500).
    limit: Option<u32>,
}

type ApiError = (StatusCode, String);

const RUN_STATES: [DagRunState; 6] = [
    DagRunState::Queued,
    DagRunState::Running,
    DagRunState::Success,
    DagRunState::Failed,
    DagRunState::Cancelled,
    DagRunState::Interrupted,
];

/// `GET /api/runs` - runs, newest first, optionally filtered.
async fn list_runs(
    State(state): State<AppState>,
    Query(q): Query<RunsQuery>,
) -> Result<Json<Vec<DagRun>>, ApiError> {
    let mut states = Vec::new();
    for name in q.state.iter().flat_map(|s| s.split(',')).map(str::trim) {
        let s = RUN_STATES
            .into_iter()
            .find(|s| s.as_str() == name)
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    format!("unknown run state `{name}`"),
                )
            })?;
        states.push(s);
    }
    let filter = RunFilter {
        workflow_id: q.workflow,
        states,
        limit: Some(q.limit.unwrap_or(50).min(500)),
    };
    state
        .coordinator
        .store()
        .list_dag_runs(&filter)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

/// A run with its node attempts and outputs.
#[derive(Serialize)]
struct RunDetail {
    run: DagRun,
    nodes: Vec<NodeAttempt>,
    outputs: Vec<NodeOutput>,
}

fn parse_run_id(id: &str) -> Result<DagRunId, ApiError> {
    id.parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, format!("`{id}` is not a run id")))
}

/// `GET /api/runs/{id}` - one run, its node attempts and outputs.
async fn get_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<RunDetail>, ApiError> {
    let id = parse_run_id(&id)?;
    let store = state.coordinator.store();
    let internal =
        |e: heddle_core::store::StoreError| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    let run = store
        .dag_run(id)
        .await
        .map_err(internal)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("no run {id}")))?;
    Ok(Json(RunDetail {
        run,
        nodes: store.node_attempts(id).await.map_err(internal)?,
        outputs: store.outputs(id).await.map_err(internal)?,
    }))
}

/// `POST /api/runs/{id}/cancel` - cancel a run in flight. Answers `202`
/// while its nodes stop; the run ends `cancelled`. `409` when it already
/// ended, `404` when there is no such run.
async fn cancel_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Started>), ApiError> {
    let id = parse_run_id(&id)?;
    if state.coordinator.cancel(id) {
        return Ok((
            StatusCode::ACCEPTED,
            Json(Started {
                run_id: id.to_string(),
            }),
        ));
    }
    match state.coordinator.store().dag_run(id).await {
        Ok(Some(run)) => Err((
            StatusCode::CONFLICT,
            format!(
                "run {id} is not in flight here (it is {})",
                run.state.as_str()
            ),
        )),
        Ok(None) => Err((StatusCode::NOT_FOUND, format!("no run {id}"))),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// Map a "was the workflow found" flag to a response code.
fn found_to_status(found: bool) -> StatusCode {
    if found {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// The axum router for the given state: the API, plus the dashboard when built
/// with `embed-ui`.
pub fn router(state: AppState) -> Router {
    let mut app = Router::new()
        .route("/api/health", get(health))
        .route("/api/workflows", get(list_workflows))
        .route("/api/operators", get(list_operators))
        .route("/api/definitions", get(get_definitions))
        .route("/api/definitions/reload", post(reload_definitions))
        .route("/api/workflows/{id}/pause", post(pause_workflow))
        .route("/api/workflows/{id}/resume", post(resume_workflow))
        .route("/api/workflows/{id}/trigger", post(trigger_workflow))
        .route("/api/runs", get(list_runs))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/cancel", post(cancel_run))
        .with_state(state);

    app = ui::attach(app);

    // No CORS layer: the dashboard is served from the same origin, and in
    // development the Vite server proxies /api, so no browser call is ever
    // cross-origin. Without one, the browser refuses every cross-origin
    // preflight, which is what `same_origin_writes` relies on.
    app.layer(axum::middleware::from_fn(same_origin_writes))
        .layer(TraceLayer::new_for_http())
}

/// The Host names a server answers to, against DNS rebinding: a page on an
/// attacker's domain whose name later resolves to 127.0.0.1 is same-origin
/// with itself, so only the Host header gives it away.
#[derive(Debug, Clone)]
pub struct HostCheck {
    /// Names accepted with any port, lower case.
    names: Vec<String>,
    /// `name:port` entries accepted as written, lower case.
    exact: Vec<String>,
}

impl HostCheck {
    /// The check for a server bound to `addr`: on a loopback address,
    /// `localhost`, `127.0.0.1` and `[::1]` with any port (so the Vite
    /// development proxy, which keeps its own port in `Host`, still works),
    /// plus `allowed`; elsewhere `allowed` only, and no check when it is
    /// empty.
    pub fn new(addr: SocketAddr, allowed: &[String]) -> Option<HostCheck> {
        let mut check = HostCheck {
            names: Vec::new(),
            exact: Vec::new(),
        };
        if addr.ip().is_loopback() {
            check.names = vec!["localhost".into(), "127.0.0.1".into(), "[::1]".into()];
        } else if allowed.is_empty() {
            return None;
        }
        for entry in allowed {
            let entry = entry.trim().to_ascii_lowercase();
            if host_name(&entry) == entry {
                check.names.push(entry);
            } else {
                check.exact.push(entry);
            }
        }
        Some(check)
    }

    /// Whether `host` (a `Host` header value) is accepted.
    pub fn allows(&self, host: &str) -> bool {
        let host = host.trim().to_ascii_lowercase();
        self.exact.contains(&host) || self.names.iter().any(|n| n == host_name(&host))
    }
}

/// `host` without its port: `localhost:8420` gives `localhost`, `[::1]:80`
/// gives `[::1]`.
fn host_name(host: &str) -> &str {
    if host.starts_with('[') {
        return host.find(']').map_or(host, |i| &host[..=i]);
    }
    match host.rsplit_once(':') {
        Some((name, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => host,
    }
}

/// Refuse every request, reads included, whose `Host` is not one `check`
/// allows (`421 Misdirected Request`).
pub fn guard_hosts(app: Router, check: HostCheck) -> Router {
    app.layer(axum::middleware::from_fn_with_state(
        Arc::new(check),
        host_guard,
    ))
}

async fn host_guard(
    State(check): State<Arc<HostCheck>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let host = request
        .headers()
        .get(axum::http::header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    if check.allows(host) {
        return next.run(request).await;
    }
    (
        StatusCode::MISDIRECTED_REQUEST,
        format!(
            "this server does not answer to Host `{host}`; add it to [server] allowed_hosts \
             in heddle.toml if it is yours"
        ),
    )
        .into_response()
}

/// The header every state-changing API request must carry.
pub const REQUEST_HEADER: &str = "x-heddle-request";

/// Refuse a state-changing request (anything but GET, HEAD and OPTIONS)
/// that a web page on another site could have sent.
///
/// A browser sends a form post or a plain `fetch` with no custom header
/// cross-origin without asking first ("simple requests"), so binding to
/// localhost alone does not stop a page the user has open from triggering
/// or cancelling runs. Requiring [`REQUEST_HEADER`] forces a CORS preflight,
/// which Heddle never approves. An `Origin` that is present and is not
/// Heddle's own (the request's `Host`) is refused as well. Tools such as
/// curl send no `Origin` and only need the header.
async fn same_origin_writes(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::{header, Method};
    use axum::response::IntoResponse;
    let refuse = |why: String| (StatusCode::FORBIDDEN, why).into_response();
    if matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) {
        return next.run(request).await;
    }
    let headers = request.headers();
    if !headers.contains_key(REQUEST_HEADER) {
        return refuse(
            "state-changing requests must carry the header `X-Heddle-Request: 1`; \
             it keeps other web pages from sending them"
                .to_string(),
        );
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
        let origin_host = origin
            .to_str()
            .ok()
            .and_then(|o| o.split_once("://"))
            .map(|(_, rest)| rest.trim_end_matches('/'));
        if host.is_none() || origin_host != host {
            return refuse(format!(
                "cross-origin request refused: Origin {} is not this server",
                origin.to_str().unwrap_or("(not text)")
            ));
        }
    }
    next.run(request).await
}

/// The running coordinator and what the API serves from it.
pub struct Engine {
    coordinator: Coordinator,
    registry: Arc<Registry>,
    allowed_hosts: Vec<String>,
}

impl Engine {
    /// Start the coordinator over `definitions`, recording into `store`.
    /// Must be called inside a Tokio runtime.
    pub fn start(
        definitions: Arc<Definitions>,
        store: Arc<dyn Store>,
        config: CoordinatorConfig,
    ) -> Result<Self, ServeError> {
        let registry = config.registry.clone();
        let allowed_hosts = config.server.server.allowed_hosts.clone();
        let coordinator = Coordinator::start(definitions, store, config)?;
        Ok(Engine {
            coordinator,
            registry,
            allowed_hosts,
        })
    }

    /// The coordinator.
    pub fn coordinator(&self) -> &Coordinator {
        &self.coordinator
    }

    /// The state the router serves from.
    pub fn state(&self) -> AppState {
        AppState {
            coordinator: self.coordinator.clone(),
            registry: self.registry.clone(),
        }
    }

    /// Stop the coordinator and wait for it. Running nodes get
    /// `[scheduler] cancel_grace` to finish before they are aborted.
    pub async fn stop(self) -> Result<(), ServeError> {
        self.coordinator.stop().await;
        tracing::info!("scheduler stopped");
        Ok(())
    }
}

/// Why the server stopped with an error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServeError {
    /// `config/workflows.toml` from the first versions is still present.
    #[error(
        "{0} is no longer read: write each workflow as a file in workflows/ \
         (see docs/workflow-format.md), then remove it"
    )]
    LegacyConfig(PathBuf),
    /// The server config (`heddle.toml`) could not be loaded.
    #[error("server config: {0}")]
    ServerConfig(#[from] server_config::ServerConfigError),
    /// A `[connections.*]` entry could not be resolved (a missing
    /// environment variable or file, an inline credential).
    #[error("{0}")]
    Connection(#[from] server_config::ConnectionError),
    /// A code-first workflow does not compile, or its id clashes with a
    /// workflow file. The message lists every finding.
    #[error("code-first workflows:\n{0}")]
    Code(String),
    /// The store could not be opened or migrated.
    #[error("store: {0}")]
    Store(#[from] heddle_core::store::StoreError),
    /// The definitions directory could not be watched.
    #[error("watching workflow files: {0}")]
    Watch(#[from] notify::Error),
    /// The coordinator could not start.
    #[error("coordinator: {0}")]
    Coordinator(#[from] CoordinatorError),
    /// `run --once` or `test` could not start the run.
    #[error("{0}")]
    Once(String),
    /// The bind address is not a socket address.
    #[error("{ADDR_ENV} is not a valid socket address: {0}")]
    Addr(String),
    /// Binding or serving HTTP failed.
    #[error("http: {0}")]
    Io(#[from] std::io::Error),
}

/// Where the server reads its config and where it listens.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    /// The server config file (`heddle.toml`).
    pub server_config_path: PathBuf,
    /// The address to bind.
    pub addr: SocketAddr,
    /// Code-first workflows (`#[heddle::workflow]` functions) to serve.
    pub code: Vec<fn() -> heddle_core::code::Dag>,
    /// Values shared with every step (`serve().resource(..)`).
    pub resources: heddle_core::code::Resources,
}

impl ServerOptions {
    /// Options from the environment: `HEDDLE_SERVER_CONFIG` (default
    /// `heddle.toml`) and `HEDDLE_ADDR` (default `127.0.0.1:8420`).
    pub fn from_env() -> Result<Self, ServeError> {
        let raw = std::env::var(ADDR_ENV).unwrap_or_else(|_| DEFAULT_ADDR.to_string());
        let addr = raw.parse().map_err(|_| ServeError::Addr(raw))?;
        Ok(ServerOptions {
            server_config_path: server_config::resolve_path(),
            addr,
            code: Vec::new(),
            resources: heddle_core::code::Resources::default(),
        })
    }
}

/// The workflow config of the first versions, refused since H7 (ADR-025).
pub const LEGACY_CONFIG: &str = "config/workflows.toml";

/// Load the server config, the workflow files and the code workflows, open
/// the store, start the coordinator, and serve the API until `shutdown`
/// resolves.
pub async fn serve(
    options: ServerOptions,
    registry: Arc<Registry>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError> {
    let Loaded {
        server,
        connections,
        definitions,
    } = load(&options, &registry)?;
    let watch_files = server.definitions.watch && server.definitions.dir.is_dir();

    let store = heddle_store::connect(&server.database).await?;
    tracing::info!(
        workflows = definitions.current().workflows.len(),
        operators = registry.list().count(),
        "loaded workflows"
    );

    let listener = match tokio::net::TcpListener::bind(options.addr).await {
        Ok(l) => l,
        Err(e) => {
            store.close().await;
            return Err(e.into());
        }
    };
    tracing::info!(addr = %options.addr, "heddle listening");

    // Watching a directory that does not exist would mean creating it as a
    // side effect of starting the server. Held until the server stops;
    // dropping it ends the watch.
    let _watch = if watch_files {
        Some(definitions.watch(heddle_core::definitions::DEFAULT_DEBOUNCE)?)
    } else {
        None
    };

    let engine = Engine::start(
        definitions,
        store.clone(),
        CoordinatorConfig {
            registry,
            connections,
            server,
            resources: options.resources,
            writer: Default::default(),
            event_delay: Default::default(),
            schedule: true,
        },
    )?;
    // Runs a crash or an earlier stop left going are resolved before the
    // API answers, so it never shows them as running.
    let recovered = engine.coordinator().recover().await?;
    if !recovered.is_empty() {
        tracing::info!(
            runs = recovered.len(),
            "resolved runs left by the last stop"
        );
    }
    let served = serve_on(listener, engine, shutdown).await;
    store.close().await;
    served
}

/// What start-up reads before anything is opened.
pub(crate) struct Loaded {
    pub(crate) server: ServerConfig,
    pub(crate) connections: heddle_core::coordinator::ConnectionMap,
    pub(crate) definitions: Arc<Definitions>,
}

/// Read the server config, resolve connections, compile the code workflows
/// and load the files beside them. Nothing is opened or bound yet, so an
/// error here leaves nothing to undo.
pub(crate) fn load(
    options: &ServerOptions,
    registry: &Arc<Registry>,
) -> Result<Loaded, ServeError> {
    // Refused rather than ignored, so a deployment that still relies on it
    // does not start with no workflows and no error.
    if let Some(path) = legacy_config(std::env::var_os("HEDDLE_CONFIG"), FsPath::new(".")) {
        return Err(ServeError::LegacyConfig(path));
    }
    let server: ServerConfig = server_config::load(&options.server_config_path)?;
    load_with(server, &options.code, &options.resources, registry)
}

/// [`load`] from a server config already in hand.
pub(crate) fn load_with(
    server: ServerConfig,
    code: &[fn() -> heddle_core::code::Dag],
    resources: &heddle_core::code::Resources,
    registry: &Arc<Registry>,
) -> Result<Loaded, ServeError> {
    // Resolved before anything else starts, so a missing secret stops the
    // server with the connection's name rather than failing the first run.
    let connections = server_config::resolve_connections(&server)?;

    // A workflow that does not compile, or a file that takes a code
    // workflow's id, stops start-up. On a later reload such a file is
    // rejected and the code workflow keeps running.
    let code = compile_code(code, resources, registry, &server)?;
    let definitions = Definitions::new(LoadSettings {
        dir: server.definitions.dir.clone(),
        registry: registry.clone(),
        server: server.clone(),
        code,
    });
    let clashes: Vec<String> = definitions
        .current()
        .diagnostics
        .iter()
        .filter(|d| d.rule == "code-workflow-clash")
        .map(ToString::to_string)
        .collect();
    if !clashes.is_empty() {
        return Err(ServeError::Code(clashes.join("\n")));
    }
    Ok(Loaded {
        server,
        connections,
        definitions,
    })
}

/// The legacy workflow config start-up must refuse: the file named by
/// `HEDDLE_CONFIG`, or `config/workflows.toml` under `base` when it exists.
fn legacy_config(env: Option<std::ffi::OsString>, base: &FsPath) -> Option<PathBuf> {
    env.map(PathBuf::from).or_else(|| {
        let default = base.join(LEGACY_CONFIG);
        default.exists().then(|| PathBuf::from(LEGACY_CONFIG))
    })
}

/// Compile the code-first workflows; any error stops start-up with every
/// finding, and warnings are logged.
fn compile_code(
    code: &[fn() -> heddle_core::code::Dag],
    resources: &heddle_core::code::Resources,
    registry: &Registry,
    server: &ServerConfig,
) -> Result<Vec<heddle_core::code::CodeWorkflow>, ServeError> {
    let ctx = heddle_core::definitions::LoadContext {
        registry,
        server,
        now: chrono::Utc::now(),
    };
    let types = resources.types();
    let (workflows, diagnostics) = heddle_core::code::compile_all(code, &ctx, Some(&types));
    let errors: Vec<String> = diagnostics
        .iter()
        .filter(|d| d.is_error())
        .map(|d| format!("{}: {d}", d.file))
        .collect();
    if !errors.is_empty() {
        return Err(ServeError::Code(errors.join("\n")));
    }
    for d in diagnostics {
        tracing::warn!(source = %d.file, workflow = ?d.workflow, node = ?d.node, "{d}");
    }
    if !workflows.is_empty() {
        tracing::info!(workflows = workflows.len(), "code-first workflows compiled");
    }
    Ok(workflows)
}

/// Serve the API on `listener` until `shutdown` resolves, then stop in order:
/// drain the HTTP server, shut the scheduler down, and wait for it.
pub async fn serve_on(
    listener: tokio::net::TcpListener,
    engine: Engine,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError> {
    let mut app = router(engine.state());
    if let Some(check) = HostCheck::new(listener.local_addr()?, &engine.allowed_hosts) {
        app = guard_hosts(app, check);
    }
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await;
    // Stop the scheduler even when the server failed, so no task outlives it.
    let stopped = engine.stop().await;
    served?;
    stopped
}

/// Resolves when the process receives Ctrl-C.
pub async fn ctrl_c() {
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::error!("failed to listen for shutdown signal: {e}");
        std::future::pending::<()>().await;
    }
    tracing::info!("shutdown signal received, stopping");
}

/// Embedded-UI build: serve the built SvelteKit app from the binary.
#[cfg(feature = "embed-ui")]
mod ui {
    use axum::{
        http::{header, StatusCode, Uri},
        response::{IntoResponse, Response},
        Router,
    };
    use rust_embed::RustEmbed;

    #[derive(RustEmbed)]
    #[folder = "$CARGO_MANIFEST_DIR/../../ui/build"]
    struct Assets;

    /// Serve any embedded asset by path, falling back to `index.html` so the
    /// single-page app can handle client-side routes.
    pub(crate) fn attach(app: Router) -> Router {
        app.fallback(static_handler)
    }

    async fn static_handler(uri: Uri) -> Response {
        let path = uri.path().trim_start_matches('/');
        let path = if path.is_empty() { "index.html" } else { path };

        match Assets::get(path) {
            Some(asset) => {
                let mime = mime_guess::from_path(path).first_or_octet_stream();
                (
                    [(header::CONTENT_TYPE, mime.as_ref())],
                    asset.data.into_owned(),
                )
                    .into_response()
            }
            None => match Assets::get("index.html") {
                Some(index) => (
                    [(header::CONTENT_TYPE, "text/html")],
                    index.data.into_owned(),
                )
                    .into_response(),
                None => (StatusCode::NOT_FOUND, "not found").into_response(),
            },
        }
    }
}

/// API-only dev build: no embedded assets, so attaching the UI is a no-op.
#[cfg(not(feature = "embed-ui"))]
mod ui {
    use axum::Router;

    pub(crate) fn attach(app: Router) -> Router {
        app
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_legacy_workflow_config_is_found_and_named() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(legacy_config(None, dir.path()), None);
        std::fs::create_dir(dir.path().join("config")).unwrap();
        std::fs::write(dir.path().join(LEGACY_CONFIG), "").unwrap();
        assert_eq!(
            legacy_config(None, dir.path()),
            Some(PathBuf::from(LEGACY_CONFIG))
        );
        assert_eq!(
            legacy_config(Some("old.toml".into()), dir.path()),
            Some(PathBuf::from("old.toml"))
        );
        let msg = ServeError::LegacyConfig(PathBuf::from(LEGACY_CONFIG)).to_string();
        assert_eq!(
            msg,
            "config/workflows.toml is no longer read: write each workflow as a file in \
             workflows/ (see docs/workflow-format.md), then remove it"
        );
    }
}
