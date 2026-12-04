//! The coordinator end to end: DAG order and parallelism, failures,
//! retries, expressions, the schedule, and code workflows, recorded in a
//! real SQLite store.

mod common;

use std::time::Duration;

use chrono::{TimeZone, Utc};
use common::{last, Harness};
use heddle_core::code::{compile_dag, Dag, Node, Run, WorkflowAttrs};
use heddle_core::coordinator::RunRequest;
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::{DagRunState, NodeRunState, RunFilter, RunTrigger};
use serde_json::{json, Map};
use tasklet::step::StepResult;

const DIAMOND: &str = r#"
id: diamond
schedule: manual
nodes:
  - id: a
    operator: shell
    params: {command: "echo a"}
  - id: b
    operator: shell
    needs: [a]
    params: {command: "sleep 0.4"}
  - id: c
    operator: shell
    needs: [a]
    params: {command: "sleep 0.4"}
  - id: d
    operator: shell
    needs: [b, c]
    params: {command: "echo d"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_diamond_runs_in_order_with_its_middle_in_parallel() {
    let h = Harness::start(&[("diamond.yaml", DIAMOND)]).await;
    let (run, attempts) = h.run("diamond", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    assert_eq!(run.trigger, RunTrigger::Manual);
    assert!(run.started_at.is_some() && run.finished_at.is_some());

    let [a, b, c, d] = ["a", "b", "c", "d"].map(|n| last(&attempts, n).clone());
    for n in [&a, &b, &c, &d] {
        assert_eq!(n.state, NodeRunState::Succeeded, "{n:?}");
        assert_eq!(n.attempt, 1);
        assert!(n.queued_at.is_some() && n.started_at.is_some() && n.finished_at.is_some());
        // Kernel timing and identity are kept beside Heddle's own.
        assert!(
            n.kernel.task_id.is_some() && n.kernel.run_id.is_some(),
            "{n:?}"
        );
        assert_eq!(n.kernel.step_attempts, Some(1));
        assert!(n.kernel.trigger.is_some() && n.kernel.started_at.is_some());
    }
    let start = |n: &heddle_core::store::NodeAttempt| n.started_at.unwrap();
    let end = |n: &heddle_core::store::NodeAttempt| n.finished_at.unwrap();
    assert!(end(&a) <= start(&b) && end(&a) <= start(&c));
    assert!(
        start(&b) < end(&c) && start(&c) < end(&b),
        "b and c overlap: b {}..{}, c {}..{}",
        start(&b),
        end(&b),
        start(&c),
        end(&c)
    );
    assert!(start(&d) >= end(&b) && start(&d) >= end(&c));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_node_fails_its_descendants_and_the_run() {
    let failing = DIAMOND.replace("echo a", "exit 3");
    let h = Harness::start(&[("diamond.yaml", &failing)]).await;
    let (run, attempts) = h.run("diamond", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);
    assert_eq!(run.error.as_deref(), Some("node a failed"));
    let a = last(&attempts, "a");
    assert_eq!(a.state, NodeRunState::Failed);
    assert!(a.error.as_deref().unwrap().contains("exited with"), "{a:?}");
    for n in ["b", "c", "d"] {
        let row = last(&attempts, n);
        assert_eq!(row.state, NodeRunState::UpstreamFailed, "{row:?}");
        assert!(row.started_at.is_none());
    }
    h.stop().await;
}

const FLAKY: &str = r#"
id: flaky
schedule: manual
nodes:
  - id: third_time
    operator: shell
    retries: 2
    retry_delay: 1s
    params:
      command: |
        n=$(cat "${ run.dir }/count" 2>/dev/null || echo 0)
        n=$((n + 1)); echo $n > "${ run.dir }/count"
        test $n -ge 3
  - id: missing
    operator: shell
    retries: 3
    params: {command: /nonexistent/heddle-test-program, args: [x]}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_attempt_is_recorded_and_permanent_errors_are_not_retried() {
    let h = Harness::start(&[("flaky.yaml", FLAKY)]).await;
    let (run, attempts) = h.run("flaky", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);

    let mut tries: Vec<_> = attempts
        .iter()
        .filter(|a| a.node_id == "third_time")
        .collect();
    tries.sort_by_key(|a| a.attempt);
    let states: Vec<_> = tries.iter().map(|a| (a.attempt, a.state)).collect();
    assert_eq!(
        states,
        [
            (1, NodeRunState::Failed),
            (2, NodeRunState::Failed),
            (3, NodeRunState::Succeeded)
        ]
    );
    assert!(tries[0].error.as_deref().unwrap().contains("exited with"));
    assert!(tries.iter().all(|a| a.node_run_id == tries[0].node_run_id));
    assert_eq!(tries[2].kernel.step_attempts, Some(3));

    let missing: Vec<_> = attempts.iter().filter(|a| a.node_id == "missing").collect();
    assert_eq!(
        missing.len(),
        1,
        "a permanent error is not retried: {missing:#?}"
    );
    assert_eq!(missing[0].state, NodeRunState::Failed);
    h.stop().await;
}

/// Many short nodes, some retried, while the event receiver is too slow to
/// keep up: outcomes come from the node tasks' callbacks, so every node
/// still ends with its real state and attempt count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_outcomes_survive_a_lagging_event_stream() {
    let mut yaml = String::from("id: wide\nschedule: manual\nnodes:\n");
    for i in 0..300 {
        yaml.push_str(&format!(
            "  - id: n{i}\n    operator: shell\n    params: {{command: \"true\"}}\n"
        ));
    }
    for i in 0..5 {
        yaml.push_str(&format!(
            "  - id: flaky{i}\n    operator: shell\n    retries: 2\n    retry_delay: 1s\n    params:\n      command: |\n        f=\"${{ run.dir }}/flaky{i}\"; n=$(cat \"$f\" 2>/dev/null || echo 0)\n        n=$((n + 1)); echo $n > \"$f\"; test $n -ge 3\n"
        ));
    }
    yaml.push_str("  - id: join\n    operator: shell\n    needs: [");
    yaml.push_str(
        &(0..300)
            .map(|i| format!("n{i}"))
            .collect::<Vec<_>>()
            .join(", "),
    );
    yaml.push_str(", flaky0, flaky1, flaky2, flaky3, flaky4]\n    params: {command: \"true\"}\n");

    let h = Harness::slow_events(&[("wide.yaml", &yaml)], Duration::from_millis(3)).await;
    let (run, attempts) = h.run("wide", RunRequest::manual()).await;
    assert!(
        h.coordinator().lagged_events() > 0,
        "the test must make the event receiver lag"
    );
    assert_eq!(run.state, DagRunState::Success, "{:?}", run.error);
    for i in 0..300 {
        let row = last(&attempts, &format!("n{i}"));
        assert_eq!(
            (row.state, row.attempt),
            (NodeRunState::Succeeded, 1),
            "{row:?}"
        );
    }
    for i in 0..5 {
        let node = format!("flaky{i}");
        let mut rows: Vec<_> = attempts.iter().filter(|a| a.node_id == node).collect();
        rows.sort_by_key(|a| a.attempt);
        let states: Vec<_> = rows.iter().map(|a| (a.attempt, a.state)).collect();
        assert_eq!(
            states,
            [
                (1, NodeRunState::Failed),
                (2, NodeRunState::Failed),
                (3, NodeRunState::Succeeded)
            ],
            "{node}"
        );
        assert!(
            rows[0].error.as_deref().unwrap().contains("exited with"),
            "{:?}",
            rows[0]
        );
    }
    assert_eq!(last(&attempts, "join").state, NodeRunState::Succeeded);
    h.stop().await;
}

/// A node still running when the coordinator stops ends as `cancelled`, not
/// `running`, whether its task reported (`on_finish`) or was aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_stopped_at_shutdown_is_recorded_as_cancelled() {
    let slow = "id: slow\nschedule: manual\nnodes:\n  - id: wait\n    operator: shell\n    params: {command: sleep 30}\n";
    let h = Harness::start_with(
        &[("slow.yaml", slow)],
        |s: &mut ServerConfig| s.scheduler.cancel_grace = "1s".into(),
        Vec::new(),
        Default::default(),
    )
    .await;
    let id = h
        .coordinator()
        .trigger("slow", RunRequest::manual())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while h
            .coordinator()
            .active_runs()
            .iter()
            .all(|r| r.running.is_empty())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the node starts");
    let Harness {
        dir, engine, store, ..
    } = h;
    engine.stop().await.unwrap();
    let attempts = store.node_attempts(id).await.unwrap();
    let row = last(&attempts, "wait");
    assert_eq!(row.state, NodeRunState::Cancelled, "{row:?}");
    assert!(row.finished_at.is_some());
    store.close().await;
    drop(dir);
}

const STAMP: &str = r#"
id: stamp
schedule: manual
timezone: Europe/Athens
params: {who: nobody, n: 1}
nodes:
  - id: write
    operator: shell
    params:
      command: echo "${ run.date } ${ params.who } ${ params.n + 1 } ${ vars.zone }" > "${ run.dir }/out.txt"
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn params_are_evaluated_with_the_run_its_params_and_the_variables() {
    let h = Harness::start_with(
        &[("stamp.yaml", STAMP)],
        |s: &mut ServerConfig| {
            s.variables.insert("zone".into(), "eu".into());
        },
        Vec::new(),
        Default::default(),
    )
    .await;
    let mut params = Map::new();
    params.insert("who".into(), json!("ada"));
    // 23:30 UTC on the 2nd is the 3rd in Athens, the workflow's timezone.
    let request = RunRequest {
        logical_date: Some(Utc.with_ymd_and_hms(2026, 12, 2, 23, 30, 0).unwrap()),
        trigger: RunTrigger::Manual,
        params,
        retry_of: None,
    };
    let (run, attempts) = h.run("stamp", request).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    assert_eq!(run.params, json!({"who": "ada", "n": 1}));
    let out = h
        .path()
        .join("runs/stamp")
        .join(run.id.to_string())
        .join("out.txt");
    assert_eq!(
        std::fs::read_to_string(out).unwrap(),
        "2026-12-03 ada 2 eu\n"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expression_that_fails_fails_its_node_with_the_reason() {
    // Valid when the file loads; dividing by zero only fails when it runs.
    let broken = STAMP.replace("${ params.n + 1 }", "${ 10 / (params.n - 1) }");
    let h = Harness::start_with(
        &[("stamp.yaml", &broken)],
        |s: &mut ServerConfig| {
            s.variables.insert("zone".into(), "eu".into());
        },
        Vec::new(),
        Default::default(),
    )
    .await;
    let (run, attempts) = h.run("stamp", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);
    let row = last(&attempts, "write");
    assert_eq!(row.state, NodeRunState::Failed);
    let error = row.error.as_deref().unwrap();
    assert!(
        error.contains("10 / (params.n - 1)") && error.contains("zero"),
        "{error}"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_schedule_starts_runs_for_their_slot() {
    let every_second = "id: tick\nschedule: \"* * * * * * *\"\nnodes:\n  - id: t\n    operator: shell\n    params: {command: \"true\"}\n";
    let h = Harness::start(&[("tick.yaml", every_second)]).await;
    let filter = RunFilter {
        workflow_id: Some("tick".into()),
        ..RunFilter::default()
    };
    let run = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            h.coordinator().flush().await;
            let runs = h.store.list_dag_runs(&filter).await.unwrap();
            if let Some(r) = runs.into_iter().find(|r| r.state == DagRunState::Success) {
                return r;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a scheduled run succeeds within 10 s");
    assert_eq!(run.trigger, RunTrigger::Scheduled);
    assert_eq!(
        run.logical_date.timestamp_subsec_nanos(),
        0,
        "the slot, not the moment the step ran"
    );
    assert!(run.logical_date <= run.started_at.unwrap());
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_workflow_is_not_scheduled_but_can_be_triggered() {
    let every_second = "id: tick\nschedule: \"* * * * * * *\"\nenabled: false\nnodes:\n  - id: t\n    operator: shell\n    params: {command: \"true\"}\n";
    let h = Harness::start(&[("tick.yaml", every_second)]).await;
    assert!(h.coordinator().is_paused("tick"));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    h.coordinator().flush().await;
    let none = h.store.list_dag_runs(&RunFilter::default()).await.unwrap();
    assert!(none.is_empty(), "{none:#?}");
    let (run, _) = h.run("tick", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success);
    h.stop().await;
}

/// Writes the run's date into its directory.
#[tasklet::step]
async fn stamp_date(run: &Run) -> StepResult<()> {
    std::fs::write(run.dir().join("date.txt"), run.date().to_string())?;
    Ok(())
}

fn stamped() -> Dag {
    Dag::new()
        .node(stamp_date)
        .node(
            Node::op(
                "after",
                "shell",
                json!({"command": "test -f \"${ run.dir }/date.txt\""}),
            )
            .after(stamp_date),
        )
        .with_attrs(WorkflowAttrs {
            id: "stamped",
            manual: true,
            crate_name: "test",
            ..WorkflowAttrs::DEFAULT
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_code_workflow_runs_its_rust_steps_with_the_run() {
    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let wf = compile_dag(&stamped(), "code:test", &ctx, None)
        .workflow
        .expect("compiles");
    let h = Harness::start_with(&[], |_| {}, vec![wf], Default::default()).await;
    let request = RunRequest {
        logical_date: Some(Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap()),
        ..RunRequest::manual()
    };
    let (run, attempts) = h.run("stamped", request).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    let dir = h.path().join("runs/stamped").join(run.id.to_string());
    assert_eq!(
        std::fs::read_to_string(dir.join("date.txt")).unwrap(),
        "2026-12-01"
    );
    assert_eq!(last(&attempts, "after").state, NodeRunState::Succeeded);
    h.stop().await;
}
