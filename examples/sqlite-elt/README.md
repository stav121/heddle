# SQLite ELT example

Loads an order export (`data/orders.csv`) into a SQLite warehouse, builds a daily revenue
table from it, and checks that the table is not empty. It uses only the built-in
`sql.*` operators and a `sqlite` connection, so it needs no database server.

| File | What it is |
|---|---|
| `heddle.toml` | Server config: the run store, the `warehouse` connection, a pool. |
| `workflows/daily_orders.yaml` | The pipeline, one day per run, every day at 02:30 Europe/Athens. |
| `data/orders.csv` | Six orders over three days. |

## Run it

From this directory:

```sh
cargo run -p heddle-cli -- run
```

The workflow runs every day at 02:30. To run it at once for a day in the export, trigger
it from another shell with that day's slot:

```sh
curl -X POST http://127.0.0.1:8420/api/workflows/daily_orders/trigger \
  -H 'X-Heddle-Request: 1' -H 'content-type: application/json' \
  -d '{"logical_date": "2026-12-02T02:30:00+02:00"}'
```

Without a body the run is for now. A day with no orders fails the data check (`check`),
which is what that node is for.

Then look at the result:

```sh
sqlite3 warehouse.db 'select * from daily_revenue'
# 2026-12-02|3|128.25
```

Each node's log line shows what it did, for example
`loaded 6 row(s) from data/orders.csv into "raw_orders" on warehouse`. The run, every node
attempt and their timing are recorded in `heddle.db`.

## Check the workflow file

```sh
cargo run -p heddle-cli -- validate
```

CI runs this command, and `crates/heddle-server/tests/sqlite_elt_example.rs` runs the
workflow on the coordinator against a temporary database, for two days and for a day
with no orders.

## What it shows

- `conn: warehouse` binds the connection from `heddle.toml`; the operators never see
  a path or a credential in their params.
- `sql.execute` with `transaction: true` runs several statements together.
- `sql.load` with `mode: truncate` replaces the raw rows in the same transaction as
  the load, so a run, a retry or a re-run gives the same result.
- `bind` supplies `:day` from `${ run.date }`; nothing is pasted into SQL.
- `sql.query_value` with `expect_min: 1` turns a query into a data check that fails the
  run.
