# Logs, traces and metrics

Heddle logs through `tracing`. Every line a node writes, whether from an operator or a Rust
step, carries the workflow, the run, the node and the attempt. With the `metrics` feature,
Heddle also records counters, gauges and histograms about runs and nodes through the
`metrics` facade, for any recorder a program installs, such as a Prometheus exporter.
`examples/observability` does both.

## 1. Spans and log fields

Each node attempt runs inside three nested spans:

| Span | Opened by | Fields |
|---|---|---|
| `tasklet.run` | the tasklet kernel, for the node's task | `task_id`, `task_name` (`nr:<node run id>`), `run_id` (the kernel's counter), `trigger`, `outcome` |
| `tasklet.step` | the kernel, per attempt | `step_index`, `step`, `attempt` |
| `heddle.node` | Heddle, per attempt | `workflow`, `run_id` (the DagRun id), `node`, `node_run_id`, `attempt` |

`heddle.node` is the innermost of the three: the kernel opens its two spans in its own
task, where no Heddle span can enclose them. A line logged inside a node, such as
`tracing::info!("loaded {n} rows")` in a step or a `ctx.log` line in an operator, belongs to
all three, so a subscriber that prints or exports span fields attributes it to the node
run and attempt.

The stock log format prints the fields of the spans a line is in:

```text
INFO tasklet.run{..}:tasklet.step{..}:heddle.node{workflow=daily_orders run_id=01KC.. node=load_raw node_run_id=01KC.. attempt=1}: example_code_first: loaded 6 rows
```

Log levels follow `RUST_LOG`. The default is `info` for Heddle's crates and the program's
own crate, and `warn` for everything else, tasklet included. At `warn` the kernel's two
spans are filtered out and lines show `heddle.node` alone; add `tasklet=info` to see them,
along with the kernel's own lines for each run and step:

```sh
RUST_LOG=info,tasklet=info cargo run -- run
```

Storing each attempt's log lines with the run (per-attempt log capture) is not built yet.

## 2. Metrics

Turn on the facade's `metrics` feature and install a recorder before `serve()`:

```toml
[dependencies]
heddle = { version = "0.1", features = ["metrics"] }
metrics-exporter-prometheus = { version = "0.19", default-features = false, features = ["http-listener"] }
```

```rust
#[heddle::main]
async fn main() -> heddle::Result<()> {
    metrics_exporter_prometheus::PrometheusBuilder::new()
        .with_http_listener(([127, 0, 0, 1], 9100))
        .install()
        .map_err(|e| heddle::Error::failed(format!("metrics exporter: {e}"), 1))?;
    heddle::serve().run().await
}
```

Without the feature, nothing is recorded and the `metrics` crate is not compiled in.
Heddle does not serve a `/metrics` endpoint of its own yet.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `heddle_runs_active` | gauge | `workflow` | Runs in flight |
| `heddle_runs_total` | counter | `workflow`, `state` | Runs that ended, by final state |
| `heddle_run_duration_seconds` | histogram | `workflow`, `state` | Start to end of each run |
| `heddle_node_attempts_total` | counter | `workflow`, `node`, `state` | Node attempts that ended, by state; a node that never started (`upstream_failed`, `skipped`) counts once |
| `heddle_node_duration_seconds` | histogram | `workflow`, `node`, `state` | Start to end of each attempt that started |
| `heddle_nodes_queued` | gauge | none | Node runs waiting for a place under `[scheduler] max_concurrent_nodes` |

A retried node counts each attempt: two failures and a success are three in
`heddle_node_attempts_total`. Runs resolved at start-up by restart recovery are not
counted, and a run halted by a server stop is taken off `heddle_runs_active` without being
counted as ended.

### Why these labels

Every distinct label value is a new time series, which a metrics backend stores and
indexes for as long as it keeps the metric. The labels are limited to values with a known,
small set: `workflow` and `node` come from the loaded definitions, and `state` from the
fixed set of run and node states. Run ids, node run ids and error messages are never
labels, because each run would add series that never repeat. For the same reason tasklet's
own `metrics` feature stays off: it labels by task name, and every node run is a kernel
task with a name of its own (`nr:<node run id>`). Find a particular run through the API
(`GET /api/runs`), not through metrics.

## 3. Hop latency

The time from a node ending to the node that needs it starting was measured over a chain
of 50 `shell` nodes (49 hops) on 2026-12-04, on a development laptop: p50 2 ms, p95 2 ms,
max 4 ms, against a target of p95 under 250 ms. The default test suite checks only a loose
bound (p95 under 2 s), because shared CI machines are noisy. To measure against the
target:

```sh
cargo test -p heddle-server --test latency -- --ignored --nocapture
```
