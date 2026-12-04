//! The store conformance suite: every [`Store`] implementation must pass it
//! unchanged (ADR-012). Enable the `conformance` feature of `heddle-core` in
//! the implementation's dev-dependencies and invoke
//! [`store_conformance_tests!`](crate::store_conformance_tests) with an
//! expression that opens a fresh, empty store:
//!
//! ```ignore
//! heddle_core::store_conformance_tests!(heddle_store::SqliteStore::open("sqlite::memory:", 1));
//! ```
//!
//! Each check panics with a message on failure. Timestamps used here have
//! whole microseconds, the precision both SQLite (as stored) and Postgres
//! keep.

use std::sync::Arc;

use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::json;

use super::*;

/// Generate one `#[tokio::test]` per conformance check. `$open` is an
/// expression evaluating to a future of `Result<S, E>` where `S: Store` and
/// `E: Debug`; it is evaluated once per test.
#[macro_export]
macro_rules! store_conformance_tests {
    ($open:expr) => {
        $crate::store_conformance_tests!(@tests $open;
            snapshots_round_trip_and_are_stored_once,
            a_dag_run_round_trips,
            a_run_needs_its_snapshot,
            a_slot_is_claimed_once,
            transitions_record_their_times,
            terminal_states_are_final,
            node_attempts_round_trip_with_kernel_timing,
            logs_keep_their_order_and_ignore_repeats,
            outputs_are_upserted,
            watermarks_only_move_forward,
            runs_are_listed_newest_first_and_filtered,
            a_batch_is_atomic,
            writes_to_unknown_runs_are_not_found,
            a_full_run_round_trips,
        );
    };
    (@tests $open:expr; $($check:ident),+ $(,)?) => {
        mod store_conformance {
            #[allow(unused_imports)]
            use super::*;
            $(
                #[tokio::test]
                async fn $check() {
                    let store = $open.await.expect("open a fresh store");
                    $crate::store::conformance::$check(::std::sync::Arc::new(store)).await;
                }
            )+
        }
    };
}

/// A fixed base time plus `secs`, with whole microseconds.
fn t(secs: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap() + Duration::seconds(secs)
}

async fn snapshot(store: &dyn Store, workflow: &str) -> Snapshot {
    let s = Snapshot::new(
        workflow,
        SnapshotOrigin::File,
        Some(format!("{workflow}.yaml")),
        json!({"id": workflow, "nodes": [{"id": "a", "operator": "shell"}]}),
    );
    store.put_snapshot(&s).await.expect("put snapshot");
    s
}

fn new_run(workflow: &str, hash: &str, day: i64, trigger: RunTrigger) -> NewDagRun {
    NewDagRun {
        id: DagRunId::new(),
        workflow_id: workflow.into(),
        logical_date: t(day * 86_400),
        trigger,
        params: json!({"full_refresh": false}),
        definition_hash: hash.into(),
        retry_of: None,
        queued_at: t(day * 86_400 + 5),
    }
}

fn attempt(
    run: DagRunId,
    node: &str,
    node_run: NodeRunId,
    n: u32,
    state: NodeRunState,
) -> NodeAttempt {
    NodeAttempt {
        node_run_id: node_run,
        attempt: n,
        dag_run_id: run,
        node_id: node.into(),
        state,
        queued_at: Some(t(10)),
        started_at: Some(t(11)),
        finished_at: state.is_terminal().then(|| t(12)),
        error: (state == NodeRunState::Failed).then(|| "boom".to_string()),
        map_index: None,
        kernel: KernelTiming::default(),
    }
}

/// Storing a snapshot twice keeps one row; reading it back is exact.
pub async fn snapshots_round_trip_and_are_stored_once(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    store.put_snapshot(&s).await.expect("second put is a no-op");
    assert_eq!(store.snapshot(&s.hash).await.unwrap(), Some(s));
    assert_eq!(store.snapshot("missing").await.unwrap(), None);
}

/// A new run reads back as queued with every field intact.
pub async fn a_dag_run_round_trips(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Scheduled);
    store.insert_dag_run(&run).await.unwrap();
    let got = store.dag_run(run.id).await.unwrap().expect("stored");
    assert_eq!(got.id, run.id);
    assert_eq!(got.workflow_id, "wf");
    assert_eq!(got.logical_date, run.logical_date);
    assert_eq!(got.state, DagRunState::Queued);
    assert_eq!(got.trigger, RunTrigger::Scheduled);
    assert_eq!(got.params, run.params);
    assert_eq!(got.definition_hash, s.hash);
    assert_eq!(got.queued_at, run.queued_at);
    assert_eq!(
        (got.started_at, got.finished_at, got.error),
        (None, None, None)
    );
    assert_eq!(store.dag_run(DagRunId::new()).await.unwrap(), None);
}

/// A run whose snapshot was never stored is rejected.
pub async fn a_run_needs_its_snapshot(store: Arc<dyn Store>) {
    let run = new_run("wf", "no-such-hash", 1, RunTrigger::Manual);
    let err = store.insert_dag_run(&run).await.unwrap_err();
    assert!(matches!(err, StoreError::NotFound(_)), "{err:?}");
}

/// Scheduled, catch-up and backfill runs claim their slot; manual runs and
/// retries do not.
pub async fn a_slot_is_claimed_once(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let first = new_run("wf", &s.hash, 1, RunTrigger::Scheduled);
    store.insert_dag_run(&first).await.unwrap();
    for trigger in [
        RunTrigger::Scheduled,
        RunTrigger::Backfill,
        RunTrigger::Catchup,
    ] {
        let err = store
            .insert_dag_run(&new_run("wf", &s.hash, 1, trigger))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            StoreError::DuplicateRun {
                workflow_id: "wf".into(),
                logical_date: first.logical_date
            },
            "{trigger}"
        );
    }
    store
        .insert_dag_run(&new_run("wf", &s.hash, 1, RunTrigger::Manual))
        .await
        .expect("a manual run may repeat a slot");
    let mut retry = new_run("wf", &s.hash, 1, RunTrigger::Retry);
    retry.retry_of = Some(first.id);
    store
        .insert_dag_run(&retry)
        .await
        .expect("a retry may repeat a slot");
    assert_eq!(
        store.dag_run(retry.id).await.unwrap().unwrap().retry_of,
        Some(first.id)
    );
    store
        .insert_dag_run(&new_run("other", &s.hash, 1, RunTrigger::Scheduled))
        .await
        .expect("slots are per workflow");
    store
        .insert_dag_run(&new_run("wf", &s.hash, 2, RunTrigger::Backfill))
        .await
        .expect("a different slot is free");
}

/// `Running` sets `started_at` once; a terminal state sets `finished_at`
/// and keeps the error.
pub async fn transitions_record_their_times(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Manual);
    store.insert_dag_run(&run).await.unwrap();
    let state = |state, at, error: Option<&str>| Write::DagRunState {
        id: run.id,
        state,
        at,
        error: error.map(str::to_string),
    };
    store
        .apply(&[
            state(DagRunState::Running, t(100), None),
            state(DagRunState::Running, t(150), None),
        ])
        .await
        .unwrap();
    let got = store.dag_run(run.id).await.unwrap().unwrap();
    assert_eq!(got.state, DagRunState::Running);
    assert_eq!(got.started_at, Some(t(100)), "the first start wins");
    assert_eq!(got.finished_at, None);

    store
        .apply(&[state(DagRunState::Failed, t(200), Some("node load failed"))])
        .await
        .unwrap();
    let got = store.dag_run(run.id).await.unwrap().unwrap();
    assert_eq!(got.state, DagRunState::Failed);
    assert_eq!(got.finished_at, Some(t(200)));
    assert_eq!(got.error.as_deref(), Some("node load failed"));
}

/// A late, repeated or reordered write cannot move a run or an attempt out
/// of a terminal state.
pub async fn terminal_states_are_final(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Manual);
    store.insert_dag_run(&run).await.unwrap();
    let nr = NodeRunId::new();
    store
        .apply(&[
            Write::DagRunState {
                id: run.id,
                state: DagRunState::Success,
                at: t(50),
                error: None,
            },
            Write::NodeAttempt(attempt(run.id, "a", nr, 1, NodeRunState::Succeeded)),
        ])
        .await
        .unwrap();
    store
        .apply(&[
            Write::DagRunState {
                id: run.id,
                state: DagRunState::Running,
                at: t(60),
                error: None,
            },
            Write::DagRunState {
                id: run.id,
                state: DagRunState::Failed,
                at: t(61),
                error: Some("late".into()),
            },
            Write::NodeAttempt(attempt(run.id, "a", nr, 1, NodeRunState::Running)),
        ])
        .await
        .expect("late writes are ignored, not errors");
    let got = store.dag_run(run.id).await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.finished_at, got.error),
        (DagRunState::Success, Some(t(50)), None)
    );
    let attempts = store.node_attempts(run.id).await.unwrap();
    assert_eq!(attempts[0].state, NodeRunState::Succeeded);
}

/// Several attempts of several nodes read back in order, kernel fields
/// included.
pub async fn node_attempts_round_trip_with_kernel_timing(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Manual);
    store.insert_dag_run(&run).await.unwrap();
    let (extract, load) = (NodeRunId::new(), NodeRunId::new());
    let mut first = attempt(run.id, "load", load, 1, NodeRunState::Failed);
    first.kernel = KernelTiming {
        task_id: Some(7),
        run_id: Some(0),
        step_attempts: Some(1),
        trigger: Some("Triggered".into()),
        scheduled_for: Some(t(9)),
        started_at: Some(t(11)),
        finished_at: Some(t(12)),
    };
    let second = attempt(run.id, "load", load, 2, NodeRunState::Succeeded);
    let only = attempt(run.id, "extract", extract, 1, NodeRunState::Succeeded);
    store
        .apply(&[
            Write::NodeAttempt(second.clone()),
            Write::NodeAttempt(first.clone()),
            Write::NodeAttempt(only.clone()),
        ])
        .await
        .unwrap();
    assert_eq!(
        store.node_attempts(run.id).await.unwrap(),
        vec![only, first, second]
    );
    assert!(store
        .node_attempts(DagRunId::new())
        .await
        .unwrap()
        .is_empty());
}

/// Log lines come back in `seq` order; a repeated line is not duplicated.
pub async fn logs_keep_their_order_and_ignore_repeats(store: Arc<dyn Store>) {
    let nr = NodeRunId::new();
    let line = |seq: u64, message: &str| LogLine {
        node_run_id: nr,
        attempt: 1,
        seq,
        at: t(seq as i64),
        level: if seq == 1 {
            LogLevel::Warn
        } else {
            LogLevel::Info
        },
        message: message.into(),
    };
    let lines = vec![line(0, "start"), line(1, "slow"), line(2, "done")];
    store
        .apply(&[
            Write::Log(lines[2].clone()),
            Write::Log(lines[0].clone()),
            Write::Log(lines[1].clone()),
        ])
        .await
        .unwrap();
    store.apply(&[Write::Log(lines[1].clone())]).await.unwrap();
    assert_eq!(store.logs(nr, 1).await.unwrap(), lines);
    assert!(store.logs(nr, 2).await.unwrap().is_empty());
}

/// Setting an output again replaces it.
pub async fn outputs_are_upserted(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Manual);
    store.insert_dag_run(&run).await.unwrap();
    let out = |node: &str, key: &str, value| {
        Write::Output(NodeOutput {
            dag_run_id: run.id,
            node_id: node.into(),
            key: key.into(),
            value,
        })
    };
    store
        .apply(&[
            out("load", "rows", json!(10)),
            out("fetch", "file", json!("/tmp/a.csv")),
            out("load", "rows", json!(12)),
            out("load", "meta", json!({"tables": ["a", "b"], "ok": true})),
        ])
        .await
        .unwrap();
    let got = store.outputs(run.id).await.unwrap();
    let flat: Vec<_> = got
        .iter()
        .map(|o| (o.node_id.as_str(), o.key.as_str(), o.value.clone()))
        .collect();
    assert_eq!(
        flat,
        vec![
            ("fetch", "file", json!("/tmp/a.csv")),
            ("load", "meta", json!({"tables": ["a", "b"], "ok": true})),
            ("load", "rows", json!(12)),
        ]
    );
}

/// A watermark never moves back.
pub async fn watermarks_only_move_forward(store: Arc<dyn Store>) {
    assert_eq!(store.watermark("wf").await.unwrap(), None);
    let mark = |secs| Write::Watermark {
        workflow_id: "wf".into(),
        logical_date: t(secs),
    };
    store.apply(&[mark(100)]).await.unwrap();
    store.apply(&[mark(50)]).await.unwrap();
    assert_eq!(store.watermark("wf").await.unwrap(), Some(t(100)));
    store.apply(&[mark(200)]).await.unwrap();
    assert_eq!(store.watermark("wf").await.unwrap(), Some(t(200)));
    assert_eq!(store.watermark("other").await.unwrap(), None);
}

/// Listing orders by logical date, newest first, and filters by workflow and
/// state, with a limit.
pub async fn runs_are_listed_newest_first_and_filtered(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let mut ids = Vec::new();
    for day in 1..=4 {
        let r = new_run("wf", &s.hash, day, RunTrigger::Scheduled);
        store.insert_dag_run(&r).await.unwrap();
        ids.push(r.id);
    }
    store
        .insert_dag_run(&new_run("other", &s.hash, 9, RunTrigger::Scheduled))
        .await
        .unwrap();
    store
        .apply(&[Write::DagRunState {
            id: ids[1],
            state: DagRunState::Failed,
            at: t(1),
            error: None,
        }])
        .await
        .unwrap();

    let all = store
        .list_dag_runs(&RunFilter {
            workflow_id: Some("wf".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        all.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![ids[3], ids[2], ids[1], ids[0]]
    );

    let failed = store
        .list_dag_runs(&RunFilter {
            states: vec![DagRunState::Failed],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        failed.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![ids[1]]
    );

    let two = store
        .list_dag_runs(&RunFilter {
            limit: Some(2),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(two.len(), 2);
    assert_eq!(two[0].workflow_id, "other");
}

/// When one write in a batch fails, none of the batch is applied.
pub async fn a_batch_is_atomic(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "wf").await;
    let run = new_run("wf", &s.hash, 1, RunTrigger::Manual);
    store.insert_dag_run(&run).await.unwrap();
    let err = store
        .apply(&[
            Write::DagRunState {
                id: run.id,
                state: DagRunState::Running,
                at: t(1),
                error: None,
            },
            Write::DagRunState {
                id: DagRunId::new(),
                state: DagRunState::Running,
                at: t(1),
                error: None,
            },
        ])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NotFound(_)), "{err:?}");
    assert_eq!(
        store.dag_run(run.id).await.unwrap().unwrap().state,
        DagRunState::Queued
    );
}

/// A write for a DagRun that does not exist is an error, for state and for
/// node attempts.
pub async fn writes_to_unknown_runs_are_not_found(store: Arc<dyn Store>) {
    let ghost = DagRunId::new();
    let err = store
        .apply(&[Write::DagRunState {
            id: ghost,
            state: DagRunState::Running,
            at: t(1),
            error: None,
        }])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NotFound(_)), "{err:?}");
    let err = store
        .apply(&[Write::NodeAttempt(attempt(
            ghost,
            "a",
            NodeRunId::new(),
            1,
            NodeRunState::Running,
        ))])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::NotFound(_)), "{err:?}");
}

/// A DagRun with retried node attempts, outputs, logs and a watermark, as the
/// coordinator will write it, reads back whole.
pub async fn a_full_run_round_trips(store: Arc<dyn Store>) {
    let s = snapshot(store.as_ref(), "daily_orders").await;
    let run = new_run("daily_orders", &s.hash, 3, RunTrigger::Scheduled);
    store.insert_dag_run(&run).await.unwrap();
    let (fetch, load) = (NodeRunId::new(), NodeRunId::new());
    let mut writes = vec![
        Write::DagRunState {
            id: run.id,
            state: DagRunState::Running,
            at: t(10),
            error: None,
        },
        Write::NodeAttempt(attempt(run.id, "fetch", fetch, 1, NodeRunState::Running)),
        Write::NodeAttempt(attempt(run.id, "fetch", fetch, 1, NodeRunState::Succeeded)),
        Write::Output(NodeOutput {
            dag_run_id: run.id,
            node_id: "fetch".into(),
            key: "file".into(),
            value: json!("runs/x/orders.csv"),
        }),
        Write::NodeAttempt(attempt(run.id, "load", load, 1, NodeRunState::Failed)),
        Write::NodeAttempt(attempt(run.id, "load", load, 2, NodeRunState::Succeeded)),
        Write::Output(NodeOutput {
            dag_run_id: run.id,
            node_id: "load".into(),
            key: "rows_loaded".into(),
            value: json!(1843),
        }),
    ];
    for seq in 0..3 {
        writes.push(Write::Log(LogLine {
            node_run_id: load,
            attempt: 2,
            seq,
            at: t(20 + seq as i64),
            level: LogLevel::Info,
            message: format!("line {seq}"),
        }));
    }
    writes.push(Write::DagRunState {
        id: run.id,
        state: DagRunState::Success,
        at: t(30),
        error: None,
    });
    writes.push(Write::Watermark {
        workflow_id: "daily_orders".into(),
        logical_date: run.logical_date,
    });
    store.apply(&writes).await.unwrap();

    let got = store.dag_run(run.id).await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.started_at, got.finished_at),
        (DagRunState::Success, Some(t(10)), Some(t(30)))
    );
    let attempts = store.node_attempts(run.id).await.unwrap();
    let summary: Vec<_> = attempts
        .iter()
        .map(|a| (a.node_id.as_str(), a.attempt, a.state))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("fetch", 1, NodeRunState::Succeeded),
            ("load", 1, NodeRunState::Failed),
            ("load", 2, NodeRunState::Succeeded),
        ]
    );
    assert_eq!(attempts[1].error.as_deref(), Some("boom"));
    assert_eq!(store.outputs(run.id).await.unwrap().len(), 2);
    assert_eq!(store.logs(load, 2).await.unwrap().len(), 3);
    assert_eq!(
        store.watermark("daily_orders").await.unwrap(),
        Some(run.logical_date)
    );
    assert_eq!(
        store
            .snapshot(&got.definition_hash)
            .await
            .unwrap()
            .unwrap()
            .workflow_id,
        "daily_orders"
    );
}
