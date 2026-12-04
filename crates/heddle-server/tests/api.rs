//! The HTTP API over a running coordinator.

mod common;

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use common::{call, Harness};
use heddle_core::model::{WorkflowStatus, WorkflowSummary};
use heddle_core::store::{DagRunId, DagRunState};
use heddle_server::{guard_hosts, serve_on, HostCheck};
use http_body_util::BodyExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const ALPHA: &str = "id: alpha\nschedule: {daily_at: \"02:30\"}\ntimezone: Europe/Athens\nnodes:\n  - id: greet\n    operator: shell\n    params: {command: echo alpha}\n";
const BETA: &str = "id: beta\nschedule: manual\nnodes:\n  - id: boom\n    operator: shell\n    params: {command: exit 3}\n";

async fn workflows(app: &Router) -> Vec<WorkflowSummary> {
    let (status, body) = call(app, "GET", "/api/workflows").await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_value(body).unwrap()
}

fn find<'a>(all: &'a [WorkflowSummary], id: &str) -> &'a WorkflowSummary {
    all.iter().find(|w| w.id == id).expect("workflow listed")
}

/// Trigger `workflow` through the API and wait for the run to end.
async fn trigger(h: &Harness, workflow: &str) -> DagRunState {
    let (status, body) = call(
        &h.app(),
        "POST",
        &format!("/api/workflows/{workflow}/trigger"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let id: DagRunId = body["run_id"].as_str().unwrap().parse().unwrap();
    h.finished(id).await.0.state
}

#[tokio::test]
async fn health_returns_ok_with_version() {
    let h = Harness::start(&[]).await;
    let (status, body) = call(&h.app(), "GET", "/api/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    h.stop().await;
}

#[tokio::test]
async fn workflows_are_listed_with_their_schedule() {
    let h = Harness::start(&[("alpha.yaml", ALPHA), ("beta.yaml", BETA)]).await;
    let all = workflows(&h.app()).await;
    assert_eq!(all.len(), 2);
    let alpha = find(&all, "alpha");
    assert_eq!(alpha.schedule, "0 30 2 * * * * Europe/Athens");
    assert_eq!(alpha.status, WorkflowStatus::Idle);
    assert_eq!(find(&all, "beta").schedule, "manual");
    assert!(all.iter().all(|w| w.last_run.is_none()));
    // The trigger task is registered a moment after start-up.
    let next = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(n) = find(&workflows(&h.app()).await, "alpha").next_run.clone() {
                return n;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("alpha has a next run");
    assert!(next.ends_with(":30:00+00:00"), "{next}");
    assert!(find(&all, "beta").next_run.is_none());
    h.stop().await;
}

#[tokio::test]
async fn control_of_an_unknown_workflow_is_404() {
    let h = Harness::start(&[]).await;
    for action in ["pause", "resume", "trigger"] {
        let (status, _) = call(&h.app(), "POST", &format!("/api/workflows/nope/{action}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{action}");
    }
    h.stop().await;
}

#[tokio::test]
async fn operators_lists_shell_with_its_params_schema() {
    let h = Harness::start(&[]).await;
    let (status, body) = call(&h.app(), "GET", "/api/operators").await;
    assert_eq!(status, StatusCode::OK);
    let shell = body
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["kind"] == "shell")
        .expect("shell is listed");
    assert_eq!(shell["shape"], "action");
    assert_eq!(shell["crate"], "heddle-operators");
    let schema = &shell["params_schema"];
    assert_eq!(schema["type"], "object");
    assert!(schema["properties"]["command"].is_object());
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggered_run_is_reported() {
    let h = Harness::start(&[("alpha.yaml", ALPHA), ("beta.yaml", BETA)]).await;
    assert_eq!(trigger(&h, "alpha").await, DagRunState::Success);
    let all = workflows(&h.app()).await;
    let alpha = find(&all, "alpha");
    assert_eq!(alpha.status, WorkflowStatus::Idle);
    assert!(alpha.last_run.is_some());
    assert!(alpha.last_error.is_none());

    assert_eq!(trigger(&h, "beta").await, DagRunState::Failed);
    let all = workflows(&h.app()).await;
    let beta = find(&all, "beta");
    assert_eq!(beta.status, WorkflowStatus::Failed);
    assert_eq!(beta.last_error.as_deref(), Some("node boom failed"));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_body_sets_the_date_and_params() {
    let h = Harness::start(&[("alpha.yaml", ALPHA)]).await;
    let response = h
        .app()
        .oneshot(
            Request::post("/api/workflows/alpha/trigger")
                .header("content-type", "application/json")
                .header(heddle_server::REQUEST_HEADER, "1")
                .body(Body::from(
                    r#"{"logical_date": "2026-12-02T02:30:00+02:00", "params": {"x": 1}}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id: DagRunId = body["run_id"].as_str().unwrap().parse().unwrap();
    let (run, _) = h.finished(id).await;
    assert_eq!(run.logical_date.to_rfc3339(), "2026-12-02T00:30:00+00:00");
    assert_eq!(run.params["x"], 1);

    let bad = h
        .app()
        .oneshot(
            Request::post("/api/workflows/alpha/trigger")
                .header(heddle_server::REQUEST_HEADER, "1")
                .body(Body::from(r#"{"date": "x"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    h.stop().await;
}

/// A POST to `uri` with the given headers, and its status and body text.
async fn post_with(app: &Router, uri: &str, headers: &[(&str, &str)]) -> (StatusCode, String) {
    let mut req = Request::post(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_sites_cannot_trigger_or_cancel_runs() {
    let h = Harness::start(&[("alpha.yaml", ALPHA)]).await;
    let app = h.app();
    let id = h
        .coordinator()
        .trigger("alpha", heddle_core::coordinator::RunRequest::manual())
        .await
        .unwrap();
    for uri in [
        "/api/workflows/alpha/trigger".to_string(),
        format!("/api/runs/{id}/cancel"),
        "/api/workflows/alpha/pause".to_string(),
        "/api/definitions/reload".to_string(),
    ] {
        // A plain form post or fetch from any page: no header.
        let (status, body) = post_with(&app, &uri, &[("host", "127.0.0.1:8420")]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}");
        assert!(body.contains("X-Heddle-Request"), "{body}");
        // The header from a page on another site.
        let (status, body) = post_with(
            &app,
            &uri,
            &[
                ("host", "127.0.0.1:8420"),
                ("origin", "https://evil.example"),
                ("x-heddle-request", "1"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}");
        assert!(body.contains("cross-origin"), "{body}");
    }
    // Heddle's own page (same origin) and curl (no Origin) get through.
    let (status, _) = post_with(
        &app,
        "/api/workflows/alpha/trigger",
        &[
            ("host", "127.0.0.1:8420"),
            ("origin", "http://127.0.0.1:8420"),
            ("x-heddle-request", "1"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = post_with(
        &app,
        "/api/workflows/alpha/trigger",
        &[("host", "127.0.0.1:8420"), ("x-heddle-request", "1")],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    // Reads need nothing.
    assert_eq!(call(&app, "GET", "/api/runs").await.0, StatusCode::OK);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loopback_server_answers_only_to_local_host_names() {
    let h = Harness::start(&[("alpha.yaml", ALPHA)]).await;
    let check = HostCheck::new("127.0.0.1:8420".parse().unwrap(), &[]).unwrap();
    let app = guard_hosts(h.app(), check);
    let get = |host: &'static str| {
        let app = app.clone();
        async move {
            let req = Request::get("/api/runs")
                .header("host", host)
                .body(Body::empty())
                .unwrap();
            app.oneshot(req).await.unwrap().status()
        }
    };
    // A rebinding page reads as nothing, GETs included.
    assert_eq!(get("evil.example").await, StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(
        get("evil.example:8420").await,
        StatusCode::MISDIRECTED_REQUEST
    );
    for ok in [
        "localhost:8420",
        "localhost",
        "127.0.0.1:8420",
        "[::1]:8420",
    ] {
        assert_eq!(get(ok).await, StatusCode::OK, "{ok}");
    }
    // The Vite development proxy keeps its own port in Host and Origin.
    let (status, _) = post_with(
        &app,
        "/api/workflows/alpha/trigger",
        &[
            ("host", "localhost:5173"),
            ("origin", "http://localhost:5173"),
            ("x-heddle-request", "1"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // Elsewhere, only the configured names, and no check without any.
    let any: std::net::SocketAddr = "0.0.0.0:8420".parse().unwrap();
    assert!(HostCheck::new(any, &[]).is_none());
    let named = HostCheck::new(any, &["heddle.example.com".into(), "ops:9000".into()]).unwrap();
    assert!(named.allows("heddle.example.com:8420"));
    assert!(named.allows("OPS:9000"));
    assert!(!named.allows("ops:9001"));
    assert!(!named.allows("localhost"));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_and_resume_through_the_api() {
    let h = Harness::start(&[("alpha.yaml", ALPHA)]).await;
    let app = h.app();
    assert_eq!(
        call(&app, "POST", "/api/workflows/alpha/pause").await.0,
        StatusCode::NO_CONTENT
    );
    let all = workflows(&app).await;
    assert_eq!(find(&all, "alpha").status, WorkflowStatus::Paused);
    assert!(find(&all, "alpha").next_run.is_none());
    // A paused workflow still runs when triggered.
    assert_eq!(trigger(&h, "alpha").await, DagRunState::Success);
    assert_eq!(
        call(&app, "POST", "/api/workflows/alpha/resume").await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        find(&workflows(&app).await, "alpha").status,
        WorkflowStatus::Idle
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_shutdown_stops_the_server_then_the_scheduler() {
    let h = Harness::start(&[("alpha.yaml", ALPHA)]).await;
    let kernel = h.coordinator().kernel().clone();
    let Harness {
        dir, engine, store, ..
    } = h;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_on(listener, engine, async {
        let _ = stop_rx.await;
    }));

    let get = |host: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let request =
            format!("GET /api/health HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        reply
    };
    let reply = get("localhost").await;
    assert!(
        reply.starts_with("HTTP/1.1 200"),
        "unexpected reply: {reply}"
    );
    // Bound to a loopback address, the server answers to local names only.
    let reply = get("evil.example").await;
    assert!(
        reply.starts_with("HTTP/1.1 421"),
        "unexpected reply: {reply}"
    );

    stop_tx.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("serve_on returned within 10 s")
        .expect("serve task did not panic");
    assert!(result.is_ok(), "serve_on failed: {result:?}");
    assert_eq!(kernel.task_count(), 0, "the kernel holds no task");
    store.close().await;
    drop(dir);
}
