//! `examples/sqlite-elt` end to end: its `heddle.toml` and workflow file run
//! on the coordinator with the real SQL operators, against a temporary
//! SQLite warehouse.

mod common;

use std::path::PathBuf;

use chrono::{TimeZone, Utc};
use common::Harness;
use heddle_core::coordinator::RunRequest;
use heddle_core::server_config;
use heddle_core::store::{DagRunState, NodeRunState, RunTrigger};
use serde_json::Map;

fn example_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/sqlite-elt")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pipeline_loads_builds_and_checks_one_day_per_run() {
    let dir = example_dir();
    let example = server_config::load(dir.join("heddle.toml")).unwrap();
    // The example's workflow with the export read from the example directory,
    // so the test does not depend on the working directory.
    let csv = dir.join("data/orders.csv");
    let text = std::fs::read_to_string(dir.join("workflows/daily_orders.yaml"))
        .unwrap()
        .replace("file: data/orders.csv", &format!("file: {}", csv.display()));
    let warehouse = tempfile::tempdir().unwrap();
    let warehouse_db = warehouse.path().join("warehouse.db");
    let h = Harness::start_with(
        &[("daily_orders.yaml", &text)],
        |s| {
            s.pools = example.pools.clone();
            s.connections = example.connections.clone();
            s.connections
                .get_mut("warehouse")
                .unwrap()
                .settings
                .insert("path".into(), warehouse_db.display().to_string().into());
        },
        Vec::new(),
        Default::default(),
    )
    .await;

    // Two runs, for two days in the workflow's timezone (Europe/Athens).
    for day in [2, 3] {
        let request = RunRequest {
            logical_date: Some(Utc.with_ymd_and_hms(2026, 12, day, 0, 30, 0).unwrap()),
            trigger: RunTrigger::Manual,
            params: Map::new(),
            retry_of: None,
        };
        let (run, attempts) = h.run("daily_orders", request).await;
        assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
        assert!(attempts.iter().all(|a| a.state == NodeRunState::Succeeded));
    }

    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", warehouse_db.display()))
        .await
        .unwrap();
    let rows: Vec<(String, i64, f64)> =
        sqlx::query_as("select day, orders, revenue from daily_revenue order by day")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            ("2026-12-02".to_string(), 3, 128.25),
            ("2026-12-03".to_string(), 1, 63.1)
        ]
    );
    pool.close().await;

    // A day with no orders fails the data check, and the run with it.
    let request = RunRequest {
        logical_date: Some(Utc.with_ymd_and_hms(2026, 12, 9, 0, 30, 0).unwrap()),
        ..RunRequest::manual()
    };
    let (run, attempts) = h.run("daily_orders", request).await;
    assert_eq!(run.state, DagRunState::Failed);
    assert_eq!(run.error.as_deref(), Some("node check failed"));
    assert_eq!(common::last(&attempts, "check").state, NodeRunState::Failed);
    h.stop().await;
}
