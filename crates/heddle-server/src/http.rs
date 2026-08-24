//! The axum application: API routes, handlers, and (when built with the
//! `embed-ui` feature) the embedded dashboard.

use std::net::SocketAddr;

use axum::{routing::get, Json, Router};
use heddle_core::model::{WorkflowStatus, WorkflowSummary};
use serde::Serialize;
use tower_http::trace::TraceLayer;

/// Default address the server binds when `HEDDLE_ADDR` is not set.
const DEFAULT_ADDR: &str = "127.0.0.1:8420";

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

/// `GET /api/workflows` - list workflows with their current status.
///
/// The data is a static stub for this slice; it will come from the scheduler
/// and the store once those exist (M1/M2).
async fn list_workflows() -> Json<Vec<WorkflowSummary>> {
    Json(sample_workflows())
}

/// Placeholder workflow list so the dashboard has something to render.
fn sample_workflows() -> Vec<WorkflowSummary> {
    vec![
        WorkflowSummary {
            id: "daily-report".to_string(),
            name: "Daily report".to_string(),
            schedule: "0 6 * * *".to_string(),
            status: WorkflowStatus::Idle,
            last_run: Some("2026-08-24T06:00:00Z".to_string()),
            next_run: Some("2026-08-25T06:00:00Z".to_string()),
        },
        WorkflowSummary {
            id: "sync-inventory".to_string(),
            name: "Sync inventory".to_string(),
            schedule: "*/15 * * * *".to_string(),
            status: WorkflowStatus::Running,
            last_run: Some("2026-08-24T12:15:00Z".to_string()),
            next_run: Some("2026-08-24T12:30:00Z".to_string()),
        },
        WorkflowSummary {
            id: "nightly-backup".to_string(),
            name: "Nightly backup".to_string(),
            schedule: "0 2 * * *".to_string(),
            status: WorkflowStatus::Failed,
            last_run: Some("2026-08-24T02:00:00Z".to_string()),
            next_run: Some("2026-08-25T02:00:00Z".to_string()),
        },
        WorkflowSummary {
            id: "weekly-cleanup".to_string(),
            name: "Weekly cleanup".to_string(),
            schedule: "0 3 * * 0".to_string(),
            status: WorkflowStatus::Paused,
            last_run: Some("2026-08-18T03:00:00Z".to_string()),
            next_run: None,
        },
    ]
}

/// Build the axum router: API routes, the embedded UI (when enabled), tracing,
/// and, in the API-only dev build, permissive CORS so `npm run dev` can call it.
pub fn router() -> Router {
    let mut app = Router::new()
        .route("/api/health", get(health))
        .route("/api/workflows", get(list_workflows));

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

/// Start the HTTP server and block until a shutdown signal arrives.
pub async fn serve() {
    let addr = bind_addr();
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|e| panic!("failed to bind {addr}: {e}"));

    tracing::info!(%addr, "heddle listening");

    axum::serve(listener, router())
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");
}

/// Resolve when the process receives Ctrl-C, so the server can shut down
/// gracefully.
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

    #[tokio::test]
    async fn health_returns_ok_with_version() {
        let response = router()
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
    async fn workflows_returns_a_list() {
        let response = router()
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
        assert!(!workflows.is_empty());
    }
}
