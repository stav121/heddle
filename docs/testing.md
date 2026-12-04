# Testing operators, steps and workflows

`heddle::testing` tests the three levels of a Heddle program without starting a server:
one operator, one Rust step, and a whole workflow on the real coordinator. None of them
writes to the project's store or run directory.

| What | Tool | Runs on |
|---|---|---|
| An operator | `testing::run`, `run_kind`, `run_in` | the operator alone |
| A Rust step | `testing::StepTest` | tasklet's test runner, with the values and resources you give it |
| A workflow, or one of its nodes | `testing::WorkflowTest` | the coordinator, a temporary store and run directory |

## 1. An operator

```rust
let out = heddle::testing::run_kind("example.word_count", serde_json::json!({"path": "README.md"}))
    .await
    .unwrap();
assert_eq!(out.result, Ok(heddle::Outcome::Success));
assert!(out.outputs["words"].as_u64().unwrap() > 50);
```

`run::<T>(params)` does the same for an operator type, and `run_in` takes connections.
[operators.md](operators.md) has more.

## 2. A Rust step

`StepTest` is tasklet's `TestRun`: give it the values the step reads and the resources it
uses, run the step once, and read what it wrote. The step's own timeout and retry
settings apply.

```rust
use heddle::testing::{RunOutcome, StepTest};

let report = StepTest::new()
    .value(run)                     // a heddle::Run, for steps that take `run: &Run`
    .value(Built { orders: 0 })
    .run_step(report)
    .await
    .unwrap();
assert_eq!(report.outcome(), RunOutcome::Failed);
assert_eq!(report.error(), Some("no orders for 2026-12-03"));
```

`.resource(pool)` stands in for `serve().resource(pool)`; `report.value::<T>()` and
`report.with_value(|v: &T| ..)` read what the step wrote. A step that calls
`heddle::output` fails here, because outputs belong to a node run; test it with
`WorkflowTest`.

## 3. A workflow

`WorkflowTest` runs a workflow the way `heddle run --once` does: on the coordinator, with
the real operators, expressions, retries and typed values. It returns the run as the store
recorded it.

```rust
use heddle::testing::{NodeRunState, WorkflowTest};

let run = WorkflowTest::new("daily_orders_rs")
    .workflow(daily_orders)           // a #[heddle::workflow] function
    .config("tests/heddle.toml")      // connections, pools, variables
    .resource(pool)
    .date("2026-12-03")
    .param("full_refresh", true)
    .run()
    .await?;
assert!(run.succeeded(), "{}", run.summary());
assert_eq!(run.state("report"), Some(NodeRunState::Succeeded));
assert_eq!(run.output("record", "count"), Some(&serde_json::json!(42)));
```

For workflow files, `.dir("workflows")` names the directory to load. Only the code
workflows named with `.workflow(..)` are available; nothing is discovered.

The test uses a temporary directory for its store and its run directories and removes it
before `run()` returns. From `.config(..)` it takes connections, pools, variables and the
other settings, but always replaces the database, the run directory and the workflow
directory, so a test never touches the project's own. A connection in that config is used
as written: point it at a test database or a temporary file.

To test one node, name it and give the outputs it would read from the nodes it needs:

```rust
let run = WorkflowTest::new("words")
    .workflow(words)
    .node("check")
    .input("count_words", "words", 1)
    .run()
    .await?;
```

That is the library form of `heddle test WORKFLOW --node NODE --input NODE.KEY=V`
([running.md](running.md)). A Rust step that reads a value another node writes cannot run
alone; test it with `StepTest`, or run the whole workflow.

`run()` returns an error when the run cannot start (an unknown workflow, a workflow that
does not compile). A run that starts and fails is a report whose `succeeded()` is false.

## 4. Examples

`examples/code-first/tests/run.rs` tests the `report` step with `StepTest` and runs the
whole pipeline against a temporary SQLite warehouse with `WorkflowTest`.
`crates/heddle/tests/testing.rs` covers a code workflow run whole and node by node, and
checks that nothing is left in the project directory.
