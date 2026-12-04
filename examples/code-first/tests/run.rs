//! The example's steps on their own, and the whole workflow on the
//! coordinator, with `heddle::testing`. Nothing touches the example's own
//! `heddle.db`, `warehouse.db` or `runs/`.

use example_code_first::{daily_orders, report, Built};
use heddle::testing::{NodeRunState, RunOutcome, StepTest, WorkflowTest};
use sqlx::sqlite::SqlitePoolOptions;

#[tokio::test]
async fn report_fails_permanently_when_there_were_no_orders() {
    let run = heddle::Run::new(
        "r1",
        "daily_orders_rs",
        chrono::TimeZone::with_ymd_and_hms(&chrono_tz::Europe::Athens, 2026, 12, 3, 2, 30, 0)
            .unwrap(),
        false,
        "/tmp",
        Default::default(),
    );
    let none = StepTest::new()
        .value(run.clone())
        .value(Built { orders: 0 })
        .run_step(report)
        .await
        .unwrap();
    assert_eq!(none.outcome(), RunOutcome::Failed);
    assert_eq!(
        none.steps()[0].attempts,
        1,
        "a permanent error is not retried"
    );
    assert_eq!(none.error(), Some("no orders for 2026-12-03"));

    let some = StepTest::new()
        .value(run)
        .value(Built { orders: 3 })
        .run_step(report)
        .await
        .unwrap();
    assert_eq!(some.outcome(), RunOutcome::Success);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_whole_pipeline_runs_against_a_temporary_warehouse() {
    let tmp = tempfile::tempdir().unwrap();
    let warehouse = tmp.path().join("warehouse.db");
    // The test's own config: the example's pool, its connection on a
    // temporary file. The Rust steps get a pool on the same file.
    let config = tmp.path().join("heddle.toml");
    std::fs::write(
        &config,
        format!(
            "[pools]\nwarehouse = 1\n[connections.warehouse]\nkind = \"sqlite\"\npath = \"{}\"\n",
            warehouse.display()
        ),
    )
    .unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_lazy(&format!("sqlite://{}?mode=rwc", warehouse.display()))
        .unwrap();

    let run = WorkflowTest::new("daily_orders_rs")
        .workflow(daily_orders)
        .config(&config)
        .resource(pool.clone())
        .date("2026-12-03")
        .run()
        .await
        .unwrap();
    assert!(run.succeeded(), "{}", run.summary());
    for node in [
        "export_orders",
        "schema",
        "load_raw",
        "build_daily",
        "report",
    ] {
        assert_eq!(run.state(node), Some(NodeRunState::Succeeded), "{node}");
    }
    let revenue: (i64, f64) =
        sqlx::query_as("select orders, revenue from daily_revenue where day = '2026-12-03'")
            .fetch_one(&pool)
            .await
            .unwrap();
    // The export has three orders; one has no total.
    assert_eq!(revenue, (3, 59.5));
}
