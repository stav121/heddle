//! The `TARGET_USAGE.md` pipeline written in Rust, on SQLite: export the day's
//! orders to a CSV file, load it with the built-in `sql.load` operator, build
//! the daily revenue row and report it.
//!
//! The order of the nodes comes from their types: `load_raw` is an operator
//! node, so `build_daily` names it with `.after_id(..)`; `report` reads
//! `Built`, which only `build_daily` writes.

use std::path::PathBuf;

use heddle::prelude::*;
use sqlx::SqlitePool;

/// The day's export, written by `export_orders`.
pub struct Export(pub PathBuf);

/// The daily revenue row `build_daily` wrote.
pub struct Built {
    /// Orders that day.
    pub orders: i64,
}

/// Writes the run's orders to `<run dir>/orders.csv`. A real pipeline would
/// download the export; the example writes a fixed one for the run's date.
#[heddle::step(retry = RetryPolicy::fixed(3, std::time::Duration::from_secs(10)))]
pub async fn export_orders(run: &Run) -> StepResult<Export> {
    tokio::fs::create_dir_all(run.dir())
        .await
        .map_err(|e| StepError::msg(e.to_string()))?;
    let path = run.dir().join("orders.csv");
    let day = run.date();
    let csv = format!(
        "order_id,order_date,customer,total\n1,{day},ada,42.50\n2,{day},grace,17.00\n3,{day},linus,\n"
    );
    tokio::fs::write(&path, csv)
        .await
        .map_err(|e| StepError::msg(e.to_string()))?;
    Ok(Export(path))
}

/// Creates the tables when they are missing.
#[heddle::step]
pub async fn schema(db: Shared<SqlitePool>) -> StepResult<()> {
    for sql in [
        "create table if not exists raw_orders (order_id integer, order_date text, customer text, total real)",
        "create table if not exists daily_revenue (day text primary key, orders integer not null, revenue real not null)",
    ] {
        sqlx::query(sql)
            .execute(&*db)
            .await
            .map_err(|e| StepError::msg(e.to_string()))?;
    }
    Ok(())
}

/// Builds the day's revenue row from the loaded orders.
#[heddle::step(timeout = "5m")]
pub async fn build_daily(run: &Run, db: Shared<SqlitePool>) -> StepResult<Built> {
    let day = run.date().to_string();
    sqlx::query(include_str!("../sql/build_daily.sql"))
        .bind(&day)
        .execute(&*db)
        .await
        .map_err(|e| StepError::msg(e.to_string()))?;
    let orders: i64 =
        sqlx::query_scalar("select coalesce(max(orders), 0) from daily_revenue where day = ?1")
            .bind(&day)
            .fetch_one(&*db)
            .await
            .map_err(|e| StepError::msg(e.to_string()))?;
    Ok(Built { orders })
}

/// Logs the result; no orders is a failure that retrying cannot fix.
#[heddle::step]
pub async fn report(run: &Run, built: &Built) -> StepResult<()> {
    if built.orders == 0 {
        return Err(StepError::permanent(format!(
            "no orders for {}",
            run.date()
        )));
    }
    tracing::info!(day = %run.date(), orders = built.orders, "daily revenue built");
    Ok(())
}

/// The workflow: four Rust steps and one built-in operator.
#[heddle::workflow(
    id = "daily_orders_rs",
    name = "Daily orders (Rust)",
    schedule = "0 30 2 * * * *",
    timezone = "Europe/Athens",
    catchup = true,
    retries = 2,
    node_timeout = "15m",
    timeout = "1h"
)]
pub fn daily_orders() -> Dag {
    Dag::new()
        .node(export_orders)
        .node(Node::from(schema).pool("warehouse"))
        .node(
            Node::op(
                "load_raw",
                "sql.load",
                serde_json::json!({
                    "file": "${ run.dir }/orders.csv",
                    "table": "raw_orders",
                    "mode": "truncate",
                }),
            )
            .conn("warehouse")
            .pool("warehouse")
            .after(export_orders)
            .after(schema),
        )
        .node(
            Node::from(build_daily)
                .pool("warehouse")
                .after_id("load_raw"),
        )
        .node(report)
}
