# Writing an operator in Rust

An operator is the code behind a workflow node. Heddle ships `shell`, `branch`,
`http.request` and the `sql.*` operators ([builtin-operators.md](builtin-operators.md));
anything else, such as a step against a system Heddle has no built-in for, is an
operator you write in Rust and link into your own Heddle binary. Workflow files then call
it by its kind, exactly like a built-in.

There are two ways to write one:

- an async function marked `#[heddle::operator]`, for most operators;
- a type implementing `heddle::Operator`, when the operator should do expensive set-up
  once per node run (prepare a query, compile a pattern) before it runs.

A runnable program with a custom operator and a workflow that calls it is in
[`examples/custom-operator`](../examples/custom-operator).

## 1. Set up a Heddle program

```toml
# Cargo.toml
[dependencies]
heddle = { path = "../heddle/crates/heddle" }    # not published yet
schemars = "1"
serde = { version = "1", features = ["derive"] }
```

```rust
// src/main.rs
#[heddle::main]
async fn main() -> heddle::Result<()> {
    heddle::serve().run().await
}
```

This binary is a complete Heddle: `cargo run -- run` starts the scheduler, the API and the
dashboard; `cargo run -- operators` lists the operators linked into it, the built-ins
included. `#[heddle::main]` sets up the Tokio runtime and logging, prints an error returned
from `main` and exits with a non-zero code.

## 2. An operator as a function

```rust
use heddle::{NodeRun, OperatorError, Outcome};

/// Parameters for `example.word_count`.
#[derive(Debug, Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct WordCountParams {
    /// File to read, relative to the working directory.
    path: String,
    /// Warn (without failing) when the file has fewer words than this.
    #[serde(default)]
    min_words: Option<u64>,
}

/// Counts the words in a text file and publishes the count as `words`.
#[heddle::operator(kind = "example.word_count")]
async fn word_count(ctx: &NodeRun, p: WordCountParams) -> Result<Outcome, OperatorError> {
    let text = tokio::fs::read_to_string(&p.path)
        .await
        .map_err(|e| OperatorError::permanent(format!("cannot read {}: {e}", p.path)))?;
    let words = text.split_whitespace().count() as u64;
    ctx.log.info(format!("{} has {words} words", p.path));
    ctx.outputs.set("words", words)?;
    Ok(Outcome::Success)
}
```

The function may take, in any order:

- **one params argument**, by value or by `&`. Its type must implement `Deserialize` and
  `JsonSchema`, and `Clone` when taken by value, because a retry calls the function again.
  The node's `params` are checked against it before anything runs, and its JSON Schema,
  including the field doc comments, is what `GET /api/operators` serves and the dashboard
  shows. Use `#[serde(deny_unknown_fields)]` so a typo in a workflow file is an error
  rather than an ignored key. An operator without parameters takes an empty struct.
- **optionally `&NodeRun`**, the node's context (section 4).

It returns `Result<(), OperatorError>` or `Result<Outcome, OperatorError>`. The function's
doc comment, up to the first blank line, becomes the operator's summary.

Attribute keys:

| Key | Required | Meaning |
|---|---|---|
| `kind` | yes | The name workflow files use. `namespace.verb`, lowercase: `acme.refresh_view`. Single words are reserved for built-ins. |
| `shape` | no | `"action"` (default) or `"branch"`. A branch operator returns `Outcome::Branch { select }`. |

Mistakes are compile errors with a message saying what to change: a missing `kind`, a
function that is not `async`, two params arguments, `&mut` params, a generic function, a
return type that is not a `Result` with `OperatorError`.

## 3. Calling it from a workflow

Any workflow file loaded by that binary can use the operator:

```toml
[[workflow]]
name = "count-readme"
schedule = "0 0 9 * * * *"

  [[workflow.step]]
  name = "count"
  operator = "example.word_count"
  path = "README.md"
  min_words = 100
```

This is today's config format, where a step's params sit next to `name` and `operator`.
The workflow file format with `nodes`, `needs` and a `params` table
(`.internal_docs/WORKFLOW_SPEC.md`) replaces it when its loader lands; operators are
called by kind the same way in both.

An operator exists only in a binary that links it. The stock `heddle` binary does not
contain your operators; your own binary contains the built-ins plus yours.

## 4. The node context

`NodeRun` is everything an operator sees while it runs. It never sees a scheduler, a
store or a workflow file.

| Field | Use |
|---|---|
| `ctx.ids` | `workflow`, `node`, `run` and `attempt` (from 1) of this attempt. |
| `ctx.log` | `debug`, `info`, `warn`, `error`. Lines carry the workflow, node and attempt. Never log a secret. |
| `ctx.outputs` | `set(key, value)` publishes a small JSON value. Outputs are capped at 64 KiB per node. Downstream nodes will read them as `nodes.<id>.<key>` once the workflow file loader exists. |
| `ctx.cancel` | `is_cancelled()` and `cancelled().await`. A long operation should race its work against `cancelled()` and return `OperatorError::Cancelled`. An operator that ignores it is aborted at the cancel grace deadline. |

## 5. Errors and outcomes

The error variant decides whether Heddle retries the attempt, so pick it deliberately:

| Return | When | Retried |
|---|---|---|
| `OperatorError::Transient` (`OperatorError::transient(e)`) | Timeouts, dropped connections, 5xx answers, deadlocks. | yes, per the node's retry policy |
| `OperatorError::Permanent` (`permanent(e)`) | Bad SQL, constraint violations, 4xx answers, a missing file. | no |
| `OperatorError::Config` (`config(e)`) | The node is misconfigured. Params errors are reported this way automatically. | no |
| `OperatorError::Cancelled` | Cancellation was observed. | no |

`?` converts `std::io::Error` to `Transient` and `serde_json::Error` to `Permanent`. Map
other errors yourself with `.map_err(OperatorError::permanent)` or `transient`.

On success return `Ok(())` or one of:

| Outcome | Recorded as |
|---|---|
| `Outcome::Success` | succeeded |
| `Outcome::Warned { message }` | succeeded with errors; the message is logged as a warning |
| `Outcome::Skipped { reason }` | skipped |
| `Outcome::Branch { select }` | for `shape = "branch"`: the dependent nodes to run |

A transient error is retried under the node's retry settings (`retries`, `retry_delay`
and the backoff in the workflow file). A permanent, configuration or cancellation error
fails the node at once, whatever its retry settings.

## 6. An operator as a type

Implement `Operator` when there is real work to do once per node run:

```rust
use heddle::{Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome};

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct GrepParams {
    /// Regular expression to look for.
    pattern: String,
    /// File to search.
    path: String,
}

struct Grep {
    re: regex::Regex,
    path: String,
}

#[heddle::async_trait]
impl Operator for Grep {
    type Params = GrepParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action("example.grep", "Count lines matching a pattern")
    }

    // Runs once per node run, before the node is marked running. An error here
    // fails the node without running it.
    fn build(p: GrepParams, _: &Connections) -> Result<Self, OperatorError> {
        let re = regex::Regex::new(&p.pattern).map_err(OperatorError::config)?;
        Ok(Grep { re, path: p.path })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let text = tokio::fs::read_to_string(&self.path).await?;
        let hits = text.lines().filter(|l| self.re.is_match(l)).count();
        ctx.outputs.set("matches", hits)?;
        Ok(Outcome::Success)
    }
}

heddle::register!(Grep);
```

`register!` adds the type to the registry. `#[heddle::async_trait]` is the `async-trait`
macro, re-exported so the crate needs no extra dependency.

## 7. Testing an operator

`heddle::testing` runs an operator once, with no scheduler, store or server:

```rust
#[tokio::test]
async fn counts_words() {
    let out = heddle::testing::run_kind("example.word_count", serde_json::json!({ "path": "README.md" }))
        .await
        .unwrap();
    assert_eq!(out.result, Ok(heddle::Outcome::Success));
    assert!(out.outputs["words"].as_u64().unwrap() > 0);
}
```

- `testing::run::<T>(params)` runs an `Operator` type.
- `testing::run_kind(kind, params)` runs any operator linked into the test binary, which is
  how `#[heddle::operator]` functions are tested.
- `testing::run_in(&registry, kind, params, cancel)` takes a cancellation signal; with
  `CancelSignal::manual()` a test can check that the operator stops when asked.

A build error (invalid params, a failing `build`) comes back as `Err`; the operator's own
result is in `out.result`, and its outputs are in `out.outputs` even when it failed.

## 8. Rules

- A kind is registered once per binary. Two crates registering the same kind stop the
  program at start-up with both crate names in the message.
- Keep params small and typed. Secrets never go in params: an operator reads them from
  its connection ([connections.md](connections.md)), and Heddle masks them in logs,
  outputs and errors.
- Make operators idempotent. A retry, a backfill or a re-run after a crash runs the same
  operator again for the same date.
- Do not hold the whole result of a large query in memory to publish it. Outputs are for
  counts, ids and paths; data stays in the systems it lives in.
