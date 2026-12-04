//! The SQLite store: the conformance suite on a fresh in-memory database per
//! check, then the file-level behaviour (migrations, WAL, reopening).

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use heddle_core::server_config::DatabaseConfig;
use heddle_core::store::{
    DagRunId, DagRunState, NewDagRun, NodeOutput, RunTrigger, Snapshot, SnapshotOrigin, Store,
    StoreError, Write,
};
use heddle_store::SqliteStore;
use serde_json::json;

heddle_core::store_conformance_tests!(SqliteStore::open("sqlite::memory:", 1));

async fn seed(store: &dyn Store) -> DagRunId {
    let snap = Snapshot::new(
        "wf",
        SnapshotOrigin::File,
        Some("wf.yaml".into()),
        json!({"id": "wf"}),
    );
    store.put_snapshot(&snap).await.unwrap();
    let id = DagRunId::new();
    store
        .insert_dag_run(&NewDagRun {
            id,
            workflow_id: "wf".into(),
            logical_date: Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap(),
            trigger: RunTrigger::Scheduled,
            params: json!({}),
            definition_hash: snap.hash,
            retry_of: None,
            queued_at: Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 1).unwrap(),
        })
        .await
        .unwrap();
    store
        .apply(&[
            Write::DagRunState {
                id,
                state: DagRunState::Success,
                at: Utc.with_ymd_and_hms(2026, 12, 1, 0, 1, 0).unwrap(),
                error: None,
            },
            Write::Output(NodeOutput {
                dag_run_id: id,
                node_id: "a".into(),
                key: "rows".into(),
                value: json!(3),
            }),
        ])
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn migrations_run_on_an_empty_file_and_are_a_no_op_on_an_existing_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("heddle.db");
    assert!(!path.exists());

    let store = SqliteStore::open_path(&path).await.unwrap();
    assert!(path.exists(), "the file is created");
    assert_eq!(store.applied_migrations().await.unwrap(), vec![1]);
    let id = seed(&store).await;
    store.close().await;
    assert!(
        !dir.path().join("heddle.db-wal").exists(),
        "closing checkpoints and removes the WAL"
    );

    let again = SqliteStore::open_path(&path).await.unwrap();
    assert_eq!(
        again.applied_migrations().await.unwrap(),
        vec![1],
        "nothing re-applied"
    );
    assert!(
        again.dag_run(id).await.unwrap().is_some(),
        "existing data is untouched"
    );
}

#[tokio::test]
async fn state_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("heddle.db");
    let id = {
        let store = SqliteStore::open_path(&path).await.unwrap();
        let id = seed(&store).await;
        // Drop without closing, as a crash would.
        drop(store);
        id
    };
    let store = SqliteStore::open_path(&path).await.unwrap();
    let run = store
        .dag_run(id)
        .await
        .unwrap()
        .expect("the run is still there");
    assert_eq!(run.state, DagRunState::Success);
    assert_eq!(store.outputs(id).await.unwrap()[0].value, json!(3));
}

#[tokio::test]
async fn the_file_uses_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("heddle.db");
    let store = SqliteStore::open_path(&path).await.unwrap();
    seed(&store).await;
    assert!(
        dir.path().join("heddle.db-wal").exists(),
        "a -wal file next to the database"
    );
}

#[tokio::test]
async fn connect_picks_the_backend_from_the_url() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("x.db").display());
    let store = heddle_store::connect(&DatabaseConfig {
        url,
        max_connections: 2,
    })
    .await
    .unwrap();
    seed(store.as_ref()).await;

    for (url, needle) in [
        ("postgres://localhost/heddle", "Postgres"),
        ("mysql://localhost/heddle", "unsupported"),
    ] {
        let err = heddle_store::connect(&DatabaseConfig {
            url: url.into(),
            max_connections: 1,
        })
        .await
        .err()
        .expect("refused");
        assert!(
            matches!(&err, StoreError::Permanent(m) if m.contains(needle)),
            "{err:?}"
        );
    }
}

#[tokio::test]
async fn concurrent_readers_and_one_writer_share_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open_path(&dir.path().join("heddle.db"))
            .await
            .unwrap(),
    );
    let id = seed(store.as_ref()).await;
    let mut tasks = Vec::new();
    for i in 0..8 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            if i % 2 == 0 {
                store
                    .apply(&[Write::Output(NodeOutput {
                        dag_run_id: id,
                        node_id: format!("n{i}"),
                        key: "k".into(),
                        value: json!(i),
                    })])
                    .await
                    .map(|_| ())
            } else {
                store.dag_run(id).await.map(|_| ())
            }
        }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert_eq!(store.outputs(id).await.unwrap().len(), 5);
}
