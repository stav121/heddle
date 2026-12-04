//! Serves the code-first example: `cargo run -p example-code-first -- run`
//! from `examples/code-first`. `validate` checks the workflow without
//! starting anything.

use sqlx::sqlite::SqlitePoolOptions;

#[heddle::main]
async fn main() -> heddle::Result<()> {
    // Lazy: no connection is opened until a step runs, so `validate` works
    // without the database file.
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_lazy("sqlite://warehouse.db?mode=rwc")
        .map_err(|e| heddle::Error::failed(e.to_string(), 1))?;
    // The workflow lives in this package's library. Naming it here keeps the
    // linker from dropping it; a workflow in the binary's own modules is
    // found by `#[heddle::workflow]` registration alone.
    heddle::serve()
        .workflow(example_code_first::daily_orders)
        .resource(pool)
        .run()
        .await
}
