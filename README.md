<p align="center">
  <img src="assets/logo-alt.svg" alt="Heddle" width="96" height="96">
</p>

<h1 align="center">Heddle</h1>

<p align="center">
  A lightweight, self-hostable workflow orchestrator that ships as a single binary.
</p>

---

Heddle schedules and runs workflows, survives restarts, and exposes a web UI and an HTTP
API to watch runs, read logs, trigger and backfill, and manage job types. It is built on
[`tasklet`](https://crates.io/crates/tasklet), an async cron-style scheduling kernel.

The name comes from weaving: a heddle guides the warp threads into the weave. Heddle guides
and sequences the threads of your work.

## Status

Early development. The `heddle` binary runs workflow DAGs, written as YAML or TOML files or
in Rust, on the [`tasklet`](https://crates.io/crates/tasklet) 0.8 scheduler. Each node
runs a built-in operator (`shell`, `http.request`, `sql.*`), your own operator or a Rust
step; nodes start as soon as the nodes they need have succeeded, with retries and
timeouts per node. Every run and every node attempt, with its timing, is recorded in a
SQLite store. Trigger rules, `when` conditions and branch nodes decide which nodes run. The HTTP API has
live status, pause, resume, trigger, run history and cancel; the dashboard lists workflows
and recent runs. Passing values and
outputs between nodes is being built.

## Build

Rust 1.94 or newer:

```sh
cargo build --release
./target/release/heddle --version
```

## Run

```sh
cargo run -p heddle-cli -- run
```

The server reads `heddle.toml` (override with `HEDDLE_SERVER_CONFIG`), runs the workflow
files in `workflows/` and listens on `127.0.0.1:8420` (override with `HEDDLE_ADDR`). Log
levels follow `RUST_LOG`; the default is `info` for Heddle's own crates and `warn` for
everything else. Ctrl-C stops the HTTP server first, then the scheduler, giving running
nodes `[scheduler] cancel_grace` (default 10 s) to finish. How runs are scheduled,
started and recorded is in [docs/running.md](docs/running.md).

The `config/workflows.toml` format of the first versions is no longer read; the server
refuses to start while that file exists. Write each workflow as a file in `workflows/`.

| Endpoint | Does |
|---|---|
| `GET /api/health` | Liveness and version. |
| `GET /api/workflows` | Every workflow with its status, last and next run, the running step, and the last error. |
| `GET /api/operators` | Every registered operator with its summary and the JSON Schema of its params. |
| `GET /api/definitions` | Workflow files loaded from the definitions directory, with every error and warning. |
| `POST /api/definitions/reload` | Re-read the definitions directory now. |
| `POST /api/workflows/{name}/pause` | Stop scheduling a workflow. |
| `POST /api/workflows/{name}/resume` | Resume a paused workflow. |
| `GET /api/runs` | Runs, newest first; filter with `?workflow=`, `?state=`, `?limit=`. |
| `GET /api/runs/{id}` | One run with its node attempts, their timing and its outputs. |
| `POST /api/runs/{id}/cancel` | Cancel a run in flight. |
| `POST /api/workflows/{name}/trigger` | Start a run now, even when paused. Optional JSON body: `logical_date` (RFC 3339) and `params`. Answers `202` with the `run_id`. |

Every `POST` must carry the header `X-Heddle-Request: 1`
(`curl -X POST -H 'X-Heddle-Request: 1' ...`). The dashboard sends it.

### Security

The API has no authentication yet; it is planned (task P1 in the project plan). Anyone who
can reach the port can trigger, pause and cancel runs. Keep the default bind address
(`127.0.0.1`), or put Heddle behind a reverse proxy that authenticates before you expose it
with `HEDDLE_ADDR`. State-changing requests are refused unless they carry
`X-Heddle-Request` and, when the browser sends an `Origin`, come from Heddle's own origin,
so a web page open in the same browser cannot send them.

A server bound to a loopback address answers only to the host names `localhost`,
`127.0.0.1` and `[::1]`, for reads as well as writes (`421` otherwise). That stops a page
whose own domain is made to resolve to 127.0.0.1 (DNS rebinding) from reading or changing
anything. On any other address, list the names clients use:

```toml
[server]
allowed_hosts = ["heddle.internal", "heddle.internal:8420"]
```

An entry without a port matches any port. With the list empty, a server on a non-loopback
address checks no host name. None of these checks replaces authentication.

Workflow files in the new format ([docs/workflow-format.md](docs/workflow-format.md)) are
loaded from `workflows/` (or `[definitions] dir` in `heddle.toml`), validated, hot-reloaded,
served at `GET /api/definitions` and run on their schedule. Check them with:

```sh
heddle validate            # or: heddle validate path/to/dir --json
```

`heddle run --once WORKFLOW` runs one workflow now and exits with its outcome;
`heddle test WORKFLOW --node NODE` runs one node on its own (see
[docs/running.md](docs/running.md)).

Workflows can also be written in Rust: async functions marked `#[heddle::step]`, ordered
by the types they read and write, collected into a `#[heddle::workflow]`. They compile to
the same model as files and are validated and listed next to them; see
[docs/code-first.md](docs/code-first.md) and `examples/code-first`.

`heddle operators` lists the operators linked into the binary. To add your own, write a
small Rust program around the `heddle` library; see [docs/operators.md](docs/operators.md).

`scripts/run.sh` starts the API with the Vite dev server for UI work, or the single binary
with the UI embedded.

## Docker

```sh
docker build -f docker/Dockerfile -t heddle:local .
docker run --rm heddle:local --version
```

Or with Compose:

```sh
docker compose -f docker/docker-compose.yml up --build
```

## Layout

| Path | What it is |
|------|------------|
| `crates/heddle` | The library a Heddle program depends on: `serve()`, the command line, the operator SDK and macros. |
| `crates/heddle-cli` | The stock `heddle` binary: `serve()` with every built-in operator. |
| `crates/heddle-sdk` | The operator SDK: `Operator`, `NodeRun`, outputs, registration, test helpers. |
| `crates/heddle-macros` | `#[heddle::operator]` and `#[heddle::main]`. |
| `crates/heddle-core` | Workflow and node model, scheduler glue over tasklet. |
| `crates/heddle-server` | HTTP API, embedded dashboard, start-up and shutdown. |
| `crates/heddle-store` | The SQLite store: schema migrations in `migrations/sqlite`, WAL mode. |
| `crates/heddle-operators` | Built-in operators: `shell`, `branch`, `http.request`, `sql.execute`, `sql.query`, `sql.query_value`, `sql.load`. |
| `examples/custom-operator` | A Heddle program with its own operator, called from a workflow file. |
| `examples/workflows` | Example workflow files; CI runs `heddle validate` over them. |
| `examples/sqlite-elt` | Load a CSV export into SQLite and build a daily mart, one day per run. |
| `examples/observability` | A Heddle program that exports Heddle's metrics to Prometheus; its test reads them back. |
| `examples/code-first` | The same kind of pipeline written in Rust with `#[heddle::step]` and `#[heddle::workflow]`; CI validates it and tests its graph. |
| `docs/` | User documentation: [workflow files](docs/workflow-format.md), [how runs work](docs/running.md), [logs, traces and metrics](docs/observability.md), [testing](docs/testing.md), [code-first workflows](docs/code-first.md), [built-in operators](docs/builtin-operators.md), [connections and secrets](docs/connections.md), [writing an operator](docs/operators.md), [storage](docs/storage.md). |

## Maintainer

Created and maintained by [Stavros Grigoriou](https://github.com/stav121).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
