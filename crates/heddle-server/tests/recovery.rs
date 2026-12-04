//! Restart recovery with each `resume_policy`, and stopping the server with
//! runs in flight.

mod common;

use std::time::Duration;

use chrono::Utc;
use common::{last, Harness};
use heddle_core::code::{compile_dag, Dag, Run, WorkflowAttrs};
use heddle_core::coordinator::RunRequest;
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::{
    content_hash, DagRunId, DagRunState, NewDagRun, NodeAttempt, NodeOutput, NodeRunId,
    NodeRunState, RunTrigger, Snapshot, SnapshotOrigin, Write,
};
use serde_json::json;
use tasklet::step::StepResult;

/// a publishes `exit_code`; b reads it, so carrying a over must carry its
/// outputs too.
fn pipeline(policy: &str) -> String {
    format!(
        r#"
id: pipe
schedule: manual
resume_policy: {policy}
nodes:
  - id: a
    operator: shell
    params: {{command: "echo a >> \"${{ run.dir }}/../ran\""}}
  - id: b
    operator: shell
    needs: [a]
    params: {{command: "test ${{ nodes.a.exit_code }} = 0 && echo b >> \"${{ run.dir }}/../ran\""}}
"#
    )
}

/// Leave a run of `workflow` in the store as a crash would: running, node
/// `done` succeeded with its outputs, node `going` running.
async fn crashed_run(h: &Harness, workflow: &str, done: &str, going: &str) -> DagRunId {
    let set = h.coordinator().definitions().current();
    let loaded = &set.workflows[workflow];
    let definition = serde_json::to_value(&loaded.definition).unwrap();
    let snapshot = Snapshot::new(workflow, SnapshotOrigin::File, None, definition);
    assert_eq!(snapshot.hash, content_hash(&snapshot.definition));
    h.store.put_snapshot(&snapshot).await.unwrap();
    let id = DagRunId::new();
    let now = Utc::now();
    h.store
        .insert_dag_run(&NewDagRun {
            id,
            workflow_id: workflow.into(),
            logical_date: now,
            trigger: RunTrigger::Manual,
            params: json!({}),
            definition_hash: snapshot.hash,
            retry_of: None,
            queued_at: now,
        })
        .await
        .unwrap();
    let attempt = |node: &str, state| NodeAttempt {
        node_run_id: NodeRunId::new(),
        attempt: 1,
        dag_run_id: id,
        node_id: node.into(),
        state,
        queued_at: Some(now),
        started_at: Some(now),
        finished_at: (state == NodeRunState::Succeeded).then_some(now),
        error: None,
        map_index: None,
        kernel: Default::default(),
    };
    h.store
        .apply(&[
            Write::DagRunState {
                id,
                state: DagRunState::Running,
                at: now,
                error: None,
            },
            Write::NodeAttempt(attempt(done, NodeRunState::Succeeded)),
            Write::Output(NodeOutput {
                dag_run_id: id,
                node_id: done.into(),
                key: "exit_code".into(),
                value: json!(0),
            }),
            Write::NodeAttempt(attempt(going, NodeRunState::Running)),
        ])
        .await
        .unwrap();
    id
}

fn ran(h: &Harness) -> String {
    std::fs::read_to_string(h.path().join("runs/pipe/ran")).unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_from_failed_continues_from_what_had_not_succeeded() {
    let h = Harness::start(&[("pipe.yaml", &pipeline("retry_from_failed"))]).await;
    let old = crashed_run(&h, "pipe", "a", "b").await;

    let recovered = h.coordinator().recover().await.unwrap();
    assert_eq!(recovered.len(), 1);
    let r = &recovered[0];
    let new = r.resumed_by.expect("resumed");
    assert_eq!(r.state, DagRunState::Interrupted);
    assert_eq!(
        r.reason,
        format!(
            "interrupted by a restart; run {new} continues from the nodes that had not succeeded"
        )
    );

    let (run, attempts) = h.finished(new).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    assert_eq!(run.trigger, RunTrigger::Retry);
    assert_eq!(run.retry_of, Some(old));
    let a = last(&attempts, "a");
    assert_eq!(a.state, NodeRunState::Skipped);
    assert_eq!(
        a.error.as_deref(),
        Some(format!("succeeded in run {old}").as_str())
    );
    assert_eq!(last(&attempts, "b").state, NodeRunState::Succeeded);
    assert_eq!(
        ran(&h),
        "b\n",
        "a was not run again; b read a's carried output"
    );

    let old_run = h.store.dag_run(old).await.unwrap().unwrap();
    assert_eq!(old_run.state, DagRunState::Interrupted);
    assert_eq!(old_run.error.as_deref(), Some(r.reason.as_str()));
    let old_b = last(&h.store.node_attempts(old).await.unwrap(), "b").clone();
    assert_eq!(old_b.state, NodeRunState::Cancelled);
    assert_eq!(old_b.error.as_deref(), Some("interrupted by a restart"));

    // A second start finds nothing left to resolve.
    assert!(h.coordinator().recover().await.unwrap().is_empty());
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rerun_starts_over_and_fail_does_not_resume() {
    let h = Harness::start(&[
        ("pipe.yaml", &pipeline("rerun")),
        (
            "strict.yaml",
            &pipeline("fail").replace("id: pipe", "id: strict"),
        ),
    ])
    .await;
    let old = crashed_run(&h, "pipe", "a", "b").await;
    let failed = crashed_run(&h, "strict", "a", "b").await;
    let recovered = h.coordinator().recover().await.unwrap();
    let rerun = recovered.iter().find(|r| r.run == old).unwrap();
    let new = rerun.resumed_by.unwrap();
    assert_eq!(
        rerun.reason,
        format!("interrupted by a restart; resume_policy is rerun, so run {new} starts it over")
    );
    let (run, attempts) = h.finished(new).await;
    assert_eq!(run.state, DagRunState::Success);
    assert_eq!(
        last(&attempts, "a").state,
        NodeRunState::Succeeded,
        "a ran again"
    );

    let strict = recovered.iter().find(|r| r.run == failed).unwrap();
    assert_eq!(strict.state, DagRunState::Failed);
    assert_eq!(strict.resumed_by, None);
    assert_eq!(
        strict.reason,
        "interrupted by a restart; resume_policy is fail, so it was not resumed"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_or_missing_workflow_is_not_resumed_on_a_guess() {
    let h = Harness::start(&[("pipe.yaml", &pipeline("retry_from_failed"))]).await;
    let old = crashed_run(&h, "pipe", "a", "b").await;
    // The workflow file changes before the restart.
    std::fs::write(
        h.path().join("workflows/pipe.yaml"),
        pipeline("retry_from_failed").replace("echo a", "echo A"),
    )
    .unwrap();
    h.coordinator().definitions().reload();
    let r = &h.coordinator().recover().await.unwrap()[0];
    let new = r.resumed_by.unwrap();
    assert_eq!(
        r.reason,
        format!(
            "interrupted by a restart; the workflow changed since the run started, so run {new} starts it over"
        )
    );
    assert_eq!(r.run, old);
    h.finished(new).await;

    // And a run of a workflow that is gone fails.
    let gone = crashed_run(&h, "pipe", "a", "b").await;
    std::fs::remove_file(h.path().join("workflows/pipe.yaml")).unwrap();
    h.coordinator().definitions().reload();
    let r = &h.coordinator().recover().await.unwrap()[0];
    assert_eq!((r.run, r.state), (gone, DagRunState::Failed));
    assert_eq!(
        r.reason,
        "interrupted by a restart; workflow pipe is no longer loaded, so it was not resumed"
    );
    h.stop().await;
}

/// A value from one node to the next.
struct Token(String);

#[tasklet::step]
async fn mint(run: &Run) -> StepResult<Token> {
    Ok(Token(run.id().to_string()))
}

#[tasklet::step]
async fn spend(run: &Run, token: &Token) -> StepResult<()> {
    std::fs::write(run.dir().join("token"), &token.0)?;
    Ok(())
}

fn minted() -> Dag {
    Dag::new().node(mint).node(spend).with_attrs(WorkflowAttrs {
        id: "minted",
        manual: true,
        crate_name: "test",
        ..WorkflowAttrs::DEFAULT
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_code_run_that_lost_its_values_starts_over_and_says_why() {
    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let wf = compile_dag(&minted(), "code:test", &ctx, None)
        .workflow
        .unwrap();
    let h = Harness::start_with(&[], |_| {}, vec![wf], Default::default()).await;
    crashed_run(&h, "minted", "mint", "spend").await;
    let r = &h.coordinator().recover().await.unwrap()[0];
    let new = r.resumed_by.unwrap();
    assert_eq!(r.state, DagRunState::Interrupted);
    assert_eq!(
        r.reason,
        format!(
            "interrupted by a restart; its remaining nodes need typed values that a finished \
             node held in memory, and those were lost, so run {new} starts it over"
        )
    );
    let (run, attempts) = h.finished(new).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    assert_eq!(
        last(&attempts, "mint").state,
        NodeRunState::Succeeded,
        "mint ran again"
    );
    let token = h
        .path()
        .join("runs/minted")
        .join(new.to_string())
        .join("token");
    assert_eq!(std::fs::read_to_string(token).unwrap(), new.to_string());
    h.stop().await;
}

const STOPPING: &str = r#"
id: quick
schedule: manual
nodes:
  - {id: q, operator: shell, params: {command: "sleep 0.3"}}
"#;

const LONG: &str = r#"
id: long
schedule: manual
nodes:
  - {id: first, operator: shell, params: {command: "true"}}
  - {id: wait, operator: shell, needs: [first], params: {command: "sleep 30"}}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_lets_short_runs_finish_and_leaves_long_ones_to_the_next_start() {
    let h = Harness::start_with(
        &[("quick.yaml", STOPPING), ("long.yaml", LONG)],
        |s: &mut ServerConfig| s.scheduler.cancel_grace = "1s".into(),
        Vec::new(),
        Default::default(),
    )
    .await;
    let c = h.coordinator().clone();
    let quick = c.trigger("quick", RunRequest::manual()).await.unwrap();
    let long = c.trigger("long", RunRequest::manual()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !c
            .active_runs()
            .iter()
            .any(|r| r.id == long && r.running == ["wait"])
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("wait starts");

    // `shutdown_grace` is 1 s in the harness: quick finishes within it,
    // long does not.
    let h = h.restart().await;
    let quick_run = h.store.dag_run(quick).await.unwrap().unwrap();
    assert_eq!(quick_run.state, DagRunState::Success);
    let long_run = h.store.dag_run(long).await.unwrap().unwrap();
    assert_eq!(long_run.state, DagRunState::Running, "left for recovery");
    let wait = last(&h.store.node_attempts(long).await.unwrap(), "wait").clone();
    assert_eq!(wait.state, NodeRunState::Cancelled);

    let r = &h.coordinator().recover().await.unwrap()[0];
    assert_eq!(r.run, long);
    let new = r.resumed_by.unwrap();
    let attempts = h.store.node_attempts(new).await.unwrap();
    // `first` is carried over; `wait` runs again in the new run.
    assert_eq!(last(&attempts, "first").state, NodeRunState::Skipped);
    h.stop().await;
}
