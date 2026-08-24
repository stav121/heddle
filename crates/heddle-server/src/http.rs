//! The axum application: state, API routes, handlers, and (when built with the
//! `embed-ui` feature) the embedded dashboard.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use heddle_core::config;
use heddle_core::engine::{self, WorkflowMeta};
use heddle_core::model::WorkflowSummary;
use heddle_core::operator::Registry;
use heddle_core::tasklet::SchedulerHandle;
use serde::Serialize;
use tower_http::trace::TraceLayer;

/// Default address the server binds when `HEDDLE_ADDR` is not set.
const DEFAULT_ADDR: &str = "127.0.0.1:8420";

/// Shared state handed to every handler: the scheduler control handle and the
/// static workflow metadata to merge with live state.
#[derive(Clone)]
struct AppState {
    scheduler: SchedulerHandle,
    metas: Arc<Vec<WorkflowMeta>>,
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
    Json(engine::snapshot(&state.scheduler, &state.metas))
}

/// `POST /api/workflows/{id}/pause` - stop dispatching a workflow's schedule.
async fn pause_workflow(State(state): State<AppState>, Path(id): Path<String>) -> StatusCode {
    found_to_status(state.scheduler.pause_name(&id))
}

/// `POST /api/workflows/{id}/resume` - resume a paused workflow.
async fn resume_workflow(State(state): State<AppState>, Path(id): Path<String>) -> StatusCode {
    found_to_status(state.scheduler.resume_name(&id))
}

/// `POST /api/workflows/{id}/trigger` - run a workflow now, off-schedule.
async fn trigger_workflow(State(state): State<AppState>, Path(id): Path<String>) -> StatusCode {
    found_to_status(state.scheduler.trigger_name(&id))
}

/// Map a "was the workflow found" flag to a response code.
fn found_to_status(found: bool) -> StatusCode {
    if found {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// Build the axum router for the given state.
fn router(state: AppState) -> Router {
    let mut app = Router::new()
        .route("/api/health", get(health))
        .route("/api/workflows", get(list_workflows))
        .route("/api/workflows/{id}/pause", post(pause_workflow))
        .route("/api/workflows/{id}/resume", post(resume_workflow))
        .route("/api/workflows/{id}/trigger", post(trigger_workflow))
        .with_state(state);

    app = ui::attach(app);

    // The dev build (no embedded UI) serves the API on a different origin than
    // the Vite dev server, so allow cross-origin calls there only.
    #[cfg(not(feature = "embed-ui"))]
    {
        app = app.layer(tower_http::cors::CorsLayer::permissive());
    }

    app.layer(TraceLayer::new_for_http())
}

/// Resolve the bind address from `HEDDLE_ADDR`, falling back to the default.
fn bind_addr() -> SocketAddr {
    let raw = std::env::var("HEDDLE_ADDR").unwrap_or_else(|_| DEFAULT_ADDR.to_string());
    raw.parse()
        .unwrap_or_else(|_| panic!("HEDDLE_ADDR is not a valid socket address: {raw}"))
}

/// Load config, build the scheduler, start it, and serve the API until a
/// shutdown signal arrives (which stops both the server and the scheduler).
pub async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    let config_path = config::resolve_path();
    let config = config::load(&config_path)?;
    tracing::info!(
        path = %config_path.display(),
        workflows = config.workflows.len(),
        "loaded config"
    );

    let mut registry = Registry::new();
    heddle_operators::register_all(&mut registry);

    let engine::Built {
        mut scheduler,
        metas,
    } = engine::build(&config, &registry)?;
    let scheduler_handle = scheduler.handle();

    let state = AppState {
        scheduler: scheduler_handle.clone(),
        metas: Arc::new(metas),
    };

    let addr = bind_addr();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "heddle listening");

    // The scheduler is not `Send` (it owns step closures), so it cannot be
    // spawned; run it and the server concurrently on this task. When Ctrl-C
    // arrives the server drains, then signals the scheduler to stop, and both
    // futures complete.
    let shutdown_handle = scheduler_handle.clone();
    let server = axum::serve(listener, router(state)).with_graceful_shutdown(async move {
        shutdown_signal().await;
        shutdown_handle.shutdown();
    });

    let (server_result, _) = tokio::join!(server, scheduler.run());
    server_result?;
    Ok(())
}

/// Resolve when the process receives Ctrl-C.
async fn shutdown_signal() {
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::error!("failed to listen for shutdown signal: {e}");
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
    pub fn attach(app: Router) -> Router {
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

    pub fn attach(app: Router) -> Router {
        app
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// Build an `AppState` from a TOML config, registering the built-in operators.
    fn state_from_toml(toml: &str) -> AppState {
        let config: config::Config = ::toml::from_str(toml).expect("valid config");
        let mut registry = Registry::new();
        heddle_operators::register_all(&mut registry);
        let engine::Built { scheduler, metas } =
            engine::build(&config, &registry).expect("engine builds");
        AppState {
            scheduler: scheduler.handle(),
            metas: Arc::new(metas),
        }
    }

    #[tokio::test]
    async fn health_returns_ok_with_version() {
        let response = router(state_from_toml(""))
            .oneshot(
                Request::builder()
                    .uri("/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    }

    #[tokio::test]
    async fn workflows_reflects_config() {
        let state = state_from_toml(
            r#"
            [[workflow]]
            name = "demo"
            schedule = "* * * * * * *"

              [[workflow.step]]
              name = "greet"
              operator = "shell"
              command = "echo hi"
            "#,
        );

        let response = router(state)
            .oneshot(
                Request::builder()
                    .uri("/api/workflows")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let workflows: Vec<WorkflowSummary> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(workflows.len(), 1);
        assert_eq!(workflows[0].id, "demo");
        assert_eq!(workflows[0].schedule, "* * * * * * *");
    }

    #[tokio::test]
    async fn control_unknown_workflow_is_404() {
        let response = router(state_from_toml(""))
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/workflows/nope/pause")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
