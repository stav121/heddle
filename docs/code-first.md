# Code-first workflows

A workflow can be written in Rust instead of YAML or TOML. Each node is an async function
marked `#[heddle::step]`, and the order of the nodes comes from the types those functions
read and write. A code-first workflow compiles to the same model as a workflow file, so
`heddle validate`, the API, pools, retries and timeouts treat both the same way. A file
workflow and a code workflow can run side by side in one binary.

Code-first workflows are compiled, validated, listed by the API and run on their schedule
like file workflows; [running.md](running.md) describes how runs work.

`examples/code-first` is a complete program: four Rust steps and one built-in operator on
SQLite. The snippets below come from it.

## 1. The crate

A program depends on `heddle` only. The step macro reaches tasklet through `heddle`, so no
direct `tasklet` dependency is needed.

```toml
[dependencies]
heddle = "0.1"
tokio = { version = "1", features = ["fs"] }
sqlx = { version = "0.9", features = ["sqlite", "runtime-tokio"] }
```

`src/main.rs` registers the shared resources and starts the server:

```rust
#[heddle::main]
async fn main() -> heddle::Result<()> {
    let pool = SqlitePoolOptions::new()
        .connect_lazy("sqlite://warehouse.db?mode=rwc")
        .map_err(|e| heddle::Error::failed(e.to_string(), 1))?;
    heddle::serve()
        .workflow(example_code_first::daily_orders)
        .resource(pool)
        .run()
        .await
}
```

The binary has the same commands as `heddle`: `run`, `validate`, `operators`. It also loads
workflow files from `workflows/` (or `[definitions] dir` in `heddle.toml`).

## 2. Steps

A step is an async function marked `#[heddle::step]`. Its arguments say what it needs, and
its `Ok` type is the value it produces:

| Argument or return | Meaning |
|---|---|
| `x: &T` | reads the value of type `T` that another node wrote |
| `x: &mut T` | modifies that value in place |
| `x: Shared<T>` | uses the resource of type `T` given to `serve().resource(..)` |
| `run: &Run` | the run: `run.date()`, `run.logical_date()`, `run.dir()`, `run.param::<T>("name")`, `run.manual()` |
| `ctx: &TaskContext` | the tasklet context for the node run |
| `StepResult<T>` | writes a value of type `T`; `StepResult<()>` writes nothing |

```rust
pub struct Built {
    pub orders: i64,
}

#[heddle::step(timeout = "5m")]
pub async fn build_daily(run: &Run, db: Shared<SqlitePool>) -> StepResult<Built> {
    // ...
    Ok(Built { orders })
}

#[heddle::step]
pub async fn report(run: &Run, built: &Built) -> StepResult<()> {
    if built.orders == 0 {
        return Err(StepError::permanent(format!("no orders for {}", run.date())));
    }
    Ok(())
}
```

The macro takes three optional arguments:

| Argument | Example | Effect |
|---|---|---|
| `name` | `name = "load"` | the step's name, and the node's default id; the function name otherwise |
| `timeout` | `timeout = "10m"` | per-attempt timeout |
| `retry` | `retry = RetryPolicy::fixed(3, Duration::from_secs(5))` | retries after the first attempt and the delay between them |

A `StepError::permanent(..)` fails the node at once; any other error is retried under the
node's retry policy.

### Values and outputs

A value a step returns belongs to the run: the next step that takes `&T` or `&mut T` gets
it, even though each node runs as its own task. Every run has its own values, so two runs
of one workflow at the same time never see each other's. Steps that only read a value can
run at the same time; a step that takes `&mut T` is ordered against every other step that
uses `T` (section 5). Values live in memory and are dropped when the run ends; they are
never written to the store. After a restart, a run whose remaining steps need a value from
a step that had finished cannot be continued, so it starts over
([running.md](running.md) section 10).

A step can also publish small JSON outputs, the same kind operator nodes publish:

```rust
#[heddle::step]
pub async fn load(ctx: &TaskContext, rows: &Rows) -> StepResult<Loaded> {
    heddle::output(ctx, "rows_loaded", rows.0.len())?;
    Ok(Loaded(rows.0.len()))
}
```

Outputs are stored with the run and readable by later operator nodes as
`${ nodes.load.rows_loaded }`. They count toward `[outputs] max_bytes`.

## 3. Workflows

A function that returns a `Dag` and is marked `#[heddle::workflow(..)]` is a workflow:

```rust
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
        .node(load_raw_node())
        .node(Node::from(build_daily).pool("warehouse").after_id("load_raw"))
        .node(report)
}
```

The attributes are the workflow-level keys of a workflow file, with the same meaning
([workflow-format.md](workflow-format.md)):

| Attribute | Value |
|---|---|
| `id` | required; letters, digits, `_` and `-` |
| `name`, `description` | text for the UI |
| `tags` | `tags = ["finance", "daily"]` |
| `schedule`, `every`, `daily_at`, `hourly_at`, `manual` | exactly one: a 7-field cron, an interval (`"10m"`), `"02:30"`, a minute (`15`), or the bare word `manual` |
| `timezone` | an IANA name; the server's default otherwise |
| `enabled`, `catchup` | `true` or `false` |
| `max_active_runs` | an integer |
| `overlap` | `"skip"` or `"queue"` |
| `timeout` | the run's timeout, such as `"1h"` |
| `resume_policy` | `"fail"`, `"retry_from_failed"` or `"rerun"` |
| `retries`, `retry_delay`, `retry_backoff`, `retry_max_delay`, `retry_jitter` | node retry defaults; `retry_backoff` is `"fixed"` or `"exponential"`, `retry_jitter` is `"none"`, `"full"` or `"equal"` |
| `node_timeout` | the default per-attempt node timeout |
| `pool` | the default pool for every node |
| `params(..)` | `params(full_refresh = false, limit = 100, label = "x")`; read with `run.param::<T>(..)` |

The macro checks the id, every duration, every enumerated value and the cron expression
when the crate compiles, and requires exactly one schedule form.

For retry and timeout, the most specific setting wins: the step's own `#[heddle::step]`
argument, then the node's `.retries(..)` or `.timeout(..)`, then the workflow default.

## 4. Nodes

`Dag::node` takes a step function directly or a `Node`:

| Builder | Use |
|---|---|
| `Node::from(step)` or `Node::step(step)` | a node running the step; the id is the step's name |
| `Node::step_with("id", make)` | a node whose step is built by `make` for each node run |
| `Node::op("id", "kind", params)` | a node running a registered operator, such as `sql.load` or `http.request` |
| `.id("..")` | a different node id, needed when one step runs as two nodes |
| `.after(step)`, `.after_id("..")` | run after another node; see section 5 |
| `.conn(..)` | the connection of an operator node: a name, or `json!({"source": "shop_db"})` for named slots |
| `.pool("..")`, `.timeout("..")`, `.retries(n)`, `.retry_delay("..")` | node policies |
| `.trigger_rule(TriggerRule::AllDone)` | `AllSuccess` (default), `AllDone`, `OneSuccess` or `OneFailed` |
| `.when(\|run\| ..)` | run the node only when the predicate holds for the run; otherwise it is skipped |
| `.description("..")` | text for the UI |

### `step` and `step_with`

A function marked `#[heddle::step]` produces a value that implements `Clone`, so
`Node::step` (and `Node::from`) clones it for each node run. A hand-written type that
implements `tasklet::Step` but not `Clone` uses `Node::step_with`, which takes an id and a
function that builds a fresh step each time:

```rust
Node::step_with("scan", || Scanner::new(64))
```

The function is called once when the workflow compiles, to read the step's signature, and
again for each node run.

### Operators in code

A built-in or registered operator runs as a node with the same params a workflow file
gives it. The params are checked against the operator's schema when the workflow compiles.

```rust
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
.after(export_orders)
.after(schema)
```

## 5. Order

Heddle orders the nodes from the step signatures:

- A node that reads `T` runs after the node that writes `T`.
- A node that modifies `T` also runs after the node that writes `T`.
- Two nodes that use the same `T`, where at least one modifies it, must be ordered: one
  must be reachable from the other, directly or through other nodes. Otherwise the
  workflow is rejected (`unordered-access`), because the two node runs would race for the
  value.

When a node needs another to finish first but reads nothing from it, state the order:

- `.after(step)` names a step. It finds the node whose id is that step's name, or else the
  only node running that step. When one step runs as two nodes, use `.after_id(..)`.
- `.after_id("load_raw")` names a node id. Operator nodes have no step, so a step that
  follows one uses `after_id`.

The compiled workflow records each inferred edge with the type that caused it and each
explicit edge as `after`. `GET /api/definitions` returns them in the workflow's `edges`
list, which the UI uses to label the graph. A file workflow has no `edges` list; its order
is the `needs` list of each node.

## 6. Resources

`serve().resource(value)` shares one value per type with every step: a connection pool, an
HTTP client, a configuration struct. A step takes it as `Shared<T>`. A later `resource` of
the same type replaces the earlier one.

A step that uses a resource `serve()` does not provide is a validation error
(`missing-resource`).

## 7. Registration and the linker

`#[heddle::workflow]` registers the function, and `serve()` finds every registered
workflow in the binary. Calling `serve().workflow(f)` instead serves only the functions
given that way.

When the workflow lives in a library crate, including the `src/lib.rs` of the program's
own package, the linker drops the library's registration unless the binary refers to
something in that module. The workflow then silently disappears: `validate` reports 0
workflows. Name it in `main`:

```rust
heddle::serve().workflow(example_code_first::daily_orders)
```

A workflow defined in the binary's own modules is found through registration alone.

## 8. Checking a code workflow

`cargo run -- validate` compiles every code workflow next to the workflow files and
reports both:

```text
code:example-code-first: ok (workflow daily_orders_rs, 5 nodes, schedule 0 30 2 * * * * Europe/Athens)
```

A code workflow's source is `code:<crate name>`. The errors specific to code workflows:

| Rule | Cause |
|---|---|
| `missing-writer` | a node reads `T` and no node writes it |
| `duplicate-writer` | two nodes write `T`; give one a distinct type |
| `missing-resource` | a node uses `Shared<T>` and `serve()` has no `T` |
| `unordered-access` | two nodes use `T`, one modifies it, and neither runs after the other |
| `duplicate-node` | two nodes have one id; give one a distinct id with `.id(..)` |
| `missing-attributes` | a `Dag` without `#[heddle::workflow]` |
| `code-workflow-clash` | a workflow file uses the id of a code workflow |
| `no-signature` (warning) | a hand-written step reports no signature, so it runs as a root unless `.after(..)` is set |

A cycle, an unknown `after` target, a bad pool name or bad operator params are reported
with the same rules as for files.

A code workflow owns its id. When a workflow file declares the same id, the server refuses
to start and names both sources:

```text
workflow id `daily_orders_rs` is declared in code:example-code-first and in daily.yaml; rename one
```

When the clashing file appears after start-up, the reload rejects that file with the same
message and the code workflow keeps running.

To run a workflow or a step in a test, see [testing.md](testing.md). A test can also
compile a workflow without running it:

```rust
let r = heddle::compile_workflow(daily_orders, "heddle.toml")?;
assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
let def = r.workflow.unwrap().def;
assert_eq!(def.node("report").unwrap().needs, ["build_daily"]);
```

`examples/code-first/tests/graph.rs` asserts the example's graph this way.
