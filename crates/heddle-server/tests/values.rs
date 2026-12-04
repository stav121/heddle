//! Typed values between Rust steps, node outputs, `heddle::output`, the node
//! and run limits, and the workflow timeout.

mod common;

use std::time::Duration;

use chrono::Utc;
use common::{last, Harness};
use heddle_core::code::{
    compile_dag, output, CodeWorkflow, Dag, Node, Resources, Run, WorkflowAttrs,
};
use heddle_core::coordinator::RunRequest;
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::{DagRunState, NodeRunState};
use serde_json::{json, Map};
use tasklet::step::{Shared, StepError, StepResult};
use tasklet::TaskContext;

/// A number handed from node to node.
struct Count(i64);

/// Starts the count from the run's `start` param, and fails when asked to.
#[tasklet::step]
async fn produce(run: &Run) -> StepResult<Count> {
    if run.param::<bool>("fail").unwrap_or(false) {
        return Err(StepError::permanent("asked to fail"));
    }
    Ok(Count(run.param::<i64>("start").unwrap_or(0)))
}

/// Adds one in place.
#[tasklet::step]
async fn bump(count: &mut Count) -> StepResult<()> {
    count.0 += 1;
    Ok(())
}

/// Waits a little, so runs overlap, then writes the count to the run dir
/// and publishes it.
#[tasklet::step]
async fn record(ctx: &TaskContext, run: &Run, count: &Count) -> StepResult<()> {
    tokio::time::sleep(Duration::from_millis(300)).await;
    std::fs::write(run.dir().join("count.txt"), count.0.to_string())?;
    output(ctx, "count", count.0)?;
    Ok(())
}

fn attrs(id: &'static str) -> WorkflowAttrs {
    WorkflowAttrs {
        id,
        manual: true,
        crate_name: "test",
        max_active_runs: Some(4),
        params: &[("start", "0")],
        ..WorkflowAttrs::DEFAULT
    }
}

/// produce -> bump -> record -> shell node reading record's output.
fn counting() -> Dag {
    Dag::new()
        .node(produce)
        .node(bump)
        .node(Node::from(record).after(bump))
        .node(
            Node::op(
                "echo",
                "shell",
                json!({"command": "echo ${ nodes.record.count } > \"${ run.dir }/echo.txt\""}),
            )
            .after(record),
        )
        .with_attrs(attrs("counting"))
}

fn compile(build: fn() -> Dag, resources: Option<&Resources>) -> CodeWorkflow {
    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let types = resources.map(Resources::types);
    let r = compile_dag(&build(), "code:test", &ctx, types.as_ref());
    r.workflow
        .unwrap_or_else(|| panic!("compiles: {:#?}", r.diagnostics))
}

fn params(pairs: serde_json::Value) -> RunRequest {
    RunRequest {
        params: pairs.as_object().cloned().unwrap_or_else(Map::new),
        ..RunRequest::manual()
    }
}

fn read(h: &Harness, workflow: &str, run: &heddle_core::store::DagRun, file: &str) -> String {
    let path = h
        .path()
        .join("runs")
        .join(workflow)
        .join(run.id.to_string())
        .join(file);
    std::fs::read_to_string(path).unwrap().trim().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn values_pass_between_nodes_and_outputs_reach_expressions_and_the_store() {
    let h = Harness::start_with(
        &[],
        |_| {},
        vec![compile(counting, None)],
        Default::default(),
    )
    .await;
    let (run, attempts) = h.run("counting", params(json!({"start": 41}))).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    assert_eq!(read(&h, "counting", &run, "count.txt"), "42");
    assert_eq!(read(&h, "counting", &run, "echo.txt"), "42");
    let outputs = h.store.outputs(run.id).await.unwrap();
    let count = outputs
        .iter()
        .find(|o| o.node_id == "record" && o.key == "count")
        .expect("stored");
    assert_eq!(count.value, json!(42));
    // The shell operator's own output is stored too.
    assert!(outputs
        .iter()
        .any(|o| o.node_id == "echo" && o.key == "exit_code"));
    assert_eq!(h.coordinator().value_maps(), 0, "the run's values are gone");

    // A run that fails also drops its values.
    let (run, _) = h.run("counting", params(json!({"fail": true}))).await;
    assert_eq!(run.state, DagRunState::Failed);
    assert_eq!(h.coordinator().value_maps(), 0);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_runs_of_one_workflow_keep_their_own_values() {
    let h = Harness::start_with(
        &[],
        |_| {},
        vec![compile(counting, None)],
        Default::default(),
    )
    .await;
    let c = h.coordinator();
    let a = c
        .trigger("counting", params(json!({"start": 10})))
        .await
        .unwrap();
    let b = c
        .trigger("counting", params(json!({"start": 20})))
        .await
        .unwrap();
    assert_eq!(c.active_runs().len(), 2, "both runs are going at once");
    let (ra, _) = h.finished(a).await;
    let (rb, _) = h.finished(b).await;
    assert_eq!(
        (ra.state, rb.state),
        (DagRunState::Success, DagRunState::Success)
    );
    assert_eq!(read(&h, "counting", &ra, "count.txt"), "11");
    assert_eq!(read(&h, "counting", &rb, "count.txt"), "21");
    assert_eq!(c.value_maps(), 0);
    h.stop().await;
}

/// Lets two readers through only together.
struct Meet(tokio::sync::Barrier);

/// Reads the count, then waits at the barrier for the other reader.
#[tasklet::step]
async fn reader_one(count: &Count, meet: Shared<Meet>) -> StepResult<()> {
    tokio::time::timeout(Duration::from_secs(5), meet.0.wait())
        .await
        .map_err(|_| StepError::permanent("the other reader never came"))?;
    assert_eq!(count.0, 0);
    Ok(())
}

/// The same, as a second node.
#[tasklet::step]
async fn reader_two(count: &Count, meet: Shared<Meet>) -> StepResult<()> {
    tokio::time::timeout(Duration::from_secs(5), meet.0.wait())
        .await
        .map_err(|_| StepError::permanent("the other reader never came"))?;
    assert_eq!(count.0, 0);
    Ok(())
}

fn two_readers() -> Dag {
    Dag::new()
        .node(produce)
        .node(reader_one)
        .node(reader_two)
        .with_attrs(attrs("two_readers"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unordered_readers_of_one_value_run_at_the_same_time() {
    let mut resources = Resources::default();
    resources.insert(Meet(tokio::sync::Barrier::new(2)));
    let wf = compile(two_readers, Some(&resources));
    let h = Harness::start_with(&[], |_| {}, vec![wf], resources).await;
    let (run, attempts) = h.run("two_readers", RunRequest::manual()).await;
    // Each reader waits for the other at the barrier, so success means
    // both held the value at once, and neither hit "already borrowed".
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    for n in ["reader_one", "reader_two"] {
        assert_eq!(last(&attempts, n).state, NodeRunState::Succeeded);
    }
    h.stop().await;
}

const WIDE: &str = r#"
id: wide
schedule: manual
nodes:
  - {id: a, operator: shell, params: {command: "sleep 0.3"}}
  - {id: b, operator: shell, params: {command: "sleep 0.3"}}
  - {id: c, operator: shell, params: {command: "sleep 0.3"}}
  - {id: d, operator: shell, params: {command: "sleep 0.3"}}
  - {id: e, operator: shell, params: {command: "sleep 0.3"}}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_concurrent_nodes_holds_across_the_run() {
    let h = Harness::start_with(
        &[("wide.yaml", WIDE)],
        |s: &mut ServerConfig| s.scheduler.max_concurrent_nodes = Some(2),
        Vec::new(),
        Default::default(),
    )
    .await;
    let (run, attempts) = h.run("wide", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success);
    // The most attempts running at any moment, from their start and end.
    let spans: Vec<_> = attempts
        .iter()
        .map(|a| (a.started_at.unwrap(), a.finished_at.unwrap()))
        .collect();
    let peak = spans
        .iter()
        .map(|(s, _)| spans.iter().filter(|(s2, e2)| s2 <= s && s < e2).count())
        .max()
        .unwrap();
    assert_eq!(peak, 2, "{spans:#?}");
    h.stop().await;
}

const SLOW: &str = r#"
id: slow
schedule: manual
timeout: 1s
nodes:
  - id: long
    operator: shell
    params: {command: "sleep 30"}
  - id: after
    operator: shell
    needs: [long]
    params: {command: "true"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_workflow_timeout_cancels_what_is_running_and_fails_the_run() {
    let h = Harness::start(&[("slow.yaml", SLOW)]).await;
    let (run, attempts) = h.run("slow", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);
    assert_eq!(
        run.error.as_deref(),
        Some("workflow timeout: the run took longer than 1s")
    );
    assert_eq!(last(&attempts, "long").state, NodeRunState::Cancelled);
    assert_eq!(last(&attempts, "after").state, NodeRunState::Cancelled);
    assert!(attempts.iter().all(|a| a.state != NodeRunState::Running));
    assert_eq!(h.coordinator().value_maps(), 0);
    h.stop().await;
}

/// Sleeps long enough to be stopped by the workflow timeout.
#[tasklet::step]
async fn hold(count: &Count) -> StepResult<()> {
    let _ = count.0;
    tokio::time::sleep(Duration::from_secs(30)).await;
    Ok(())
}

fn held() -> Dag {
    Dag::new()
        .node(produce)
        .node(hold)
        .with_attrs(WorkflowAttrs {
            timeout: Some("1s"),
            ..attrs("held")
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_code_run_drops_its_values_too() {
    let h = Harness::start_with(
        &[],
        |s: &mut ServerConfig| s.scheduler.cancel_grace = "1s".into(),
        vec![compile(held, None)],
        Default::default(),
    )
    .await;
    let (run, attempts) = h.run("held", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);
    assert_eq!(last(&attempts, "hold").state, NodeRunState::Cancelled);
    assert_eq!(h.coordinator().value_maps(), 0);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_active_runs_limits_scheduled_runs() {
    let every_second = "id: tick\nschedule: \"* * * * * * *\"\nmax_active_runs: 2\noverlap: skip\nnodes:\n  - id: t\n    operator: shell\n    params: {command: sleep 4}\n";
    let h = Harness::start(&[("tick.yaml", every_second)]).await;
    let c = h.coordinator();
    let mut peak = 0;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        peak = peak.max(
            c.active_runs()
                .iter()
                .filter(|r| r.workflow == "tick")
                .count(),
        );
    }
    assert_eq!(peak, 2, "slots beyond the limit are skipped");
    h.stop().await;
}
