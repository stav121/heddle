//! `/api/runs`: listing runs, one run with its nodes, and cancelling a run.

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use chrono::Utc;
use common::{call, Harness};
use heddle_core::code::{compile_dag, Dag, Run, WorkflowAttrs};
use heddle_core::coordinator::RunRequest;
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::{DagRunId, DagRunState, NodeRunState};
use serde_json::Value;
use tasklet::step::StepResult;

const OK: &str =
    "id: ok\nschedule: manual\nnodes:\n  - {id: a, operator: shell, params: {command: \"true\"}}\n";
const BAD: &str = "id: bad\nschedule: manual\nnodes:\n  - {id: a, operator: shell, params: {command: \"exit 2\"}}\n";
const LONG: &str = r#"
id: long
schedule: manual
nodes:
  - {id: a, operator: shell, params: {command: "true"}}
  - {id: b, operator: shell, needs: [a], params: {command: "sleep 30"}}
  - {id: c, operator: shell, needs: [b], params: {command: "true"}}
"#;

/// A value held by a run that is cancelled while it holds it.
struct Held(u8);

#[tasklet::step]
async fn take(_run: &Run) -> StepResult<Held> {
    Ok(Held(1))
}

#[tasklet::step]
async fn keep(held: &Held) -> StepResult<()> {
    let _ = held.0;
    tokio::time::sleep(Duration::from_secs(30)).await;
    Ok(())
}

fn holding() -> Dag {
    Dag::new().node(take).node(keep).with_attrs(WorkflowAttrs {
        id: "holding",
        manual: true,
        crate_name: "test",
        ..WorkflowAttrs::DEFAULT
    })
}

async fn start() -> Harness {
    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let wf = compile_dag(&holding(), "code:test", &ctx, None)
        .workflow
        .unwrap();
    Harness::start_with(
        &[("ok.yaml", OK), ("bad.yaml", BAD), ("long.yaml", LONG)],
        |s: &mut ServerConfig| s.scheduler.cancel_grace = "1s".into(),
        vec![wf],
        Default::default(),
    )
    .await
}

/// Wait until node `node` of run `id` is running.
async fn running(h: &Harness, id: DagRunId, node: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !h
            .coordinator()
            .active_runs()
            .iter()
            .any(|r| r.id == id && r.running.iter().any(|n| n == node))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the node starts");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_are_listed_filtered_and_shown_with_their_nodes() {
    let h = start().await;
    let (ok, _) = h.run("ok", RunRequest::manual()).await;
    let (bad, _) = h.run("bad", RunRequest::manual()).await;
    let app = h.app();

    let (status, body) = call(&app, "GET", "/api/runs").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 2);
    let (_, body) = call(&app, "GET", "/api/runs?workflow=ok").await;
    assert_eq!(body[0]["id"], ok.id.to_string());
    let (_, body) = call(&app, "GET", "/api/runs?state=failed,cancelled").await;
    let ids: Vec<&Value> = body.as_array().unwrap().iter().map(|r| &r["id"]).collect();
    assert_eq!(ids, [&Value::String(bad.id.to_string())]);
    assert_eq!(body[0]["error"], "node a failed");
    let (_, body) = call(&app, "GET", "/api/runs?limit=1").await;
    assert_eq!(body.as_array().unwrap().len(), 1);
    let (status, body) = call(&app, "GET", "/api/runs?state=done").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = call(&app, "GET", &format!("/api/runs/{}", ok.id)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["run"]["state"], "success");
    assert_eq!(body["run"]["trigger"], "manual");
    assert_eq!(body["nodes"][0]["node_id"], "a");
    assert_eq!(body["nodes"][0]["state"], "succeeded");
    assert!(body["nodes"][0]["kernel"]["started_at"].is_string());
    assert_eq!(body["outputs"][0]["key"], "exit_code");

    assert_eq!(
        call(&app, "GET", "/api/runs/nope").await.0,
        StatusCode::BAD_REQUEST
    );
    let unknown = format!("/api/runs/{}", DagRunId::new());
    assert_eq!(call(&app, "GET", &unknown).await.0, StatusCode::NOT_FOUND);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_cancelled_through_the_api_leaves_the_store_consistent() {
    let h = start().await;
    let app = h.app();
    let id = h
        .coordinator()
        .trigger("long", RunRequest::manual())
        .await
        .unwrap();
    running(&h, id, "b").await;

    let (status, body) = call(&app, "POST", &format!("/api/runs/{id}/cancel")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (run, attempts) = h.finished(id).await;
    assert_eq!(run.state, DagRunState::Cancelled);
    assert_eq!(run.error.as_deref(), Some("cancelled by request"));
    let state = |n: &str| common::last(&attempts, n).state;
    assert_eq!(
        (state("a"), state("b"), state("c")),
        (
            NodeRunState::Succeeded,
            NodeRunState::Cancelled,
            NodeRunState::Cancelled
        )
    );
    assert!(
        attempts.iter().all(|a| a.state.is_terminal()),
        "no node left running: {attempts:#?}"
    );
    let (_, body) = call(&app, "GET", &format!("/api/runs/{id}")).await;
    assert_eq!(body["run"]["state"], "cancelled");

    // Cancelling it again, or a run that does not exist.
    let (status, body) = call(&app, "POST", &format!("/api/runs/{id}/cancel")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(body.is_null(), "the reason is plain text");
    let unknown = format!("/api/runs/{}/cancel", DagRunId::new());
    assert_eq!(call(&app, "POST", &unknown).await.0, StatusCode::NOT_FOUND);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_code_run_drops_its_values() {
    let h = start().await;
    let id = h
        .coordinator()
        .trigger("holding", RunRequest::manual())
        .await
        .unwrap();
    running(&h, id, "keep").await;
    assert_eq!(h.coordinator().value_maps(), 1);
    let (status, _) = call(&h.app(), "POST", &format!("/api/runs/{id}/cancel")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (run, attempts) = h.finished(id).await;
    assert_eq!(run.state, DagRunState::Cancelled);
    assert_eq!(
        common::last(&attempts, "keep").state,
        NodeRunState::Cancelled
    );
    assert_eq!(h.coordinator().value_maps(), 0);
    h.stop().await;
}
