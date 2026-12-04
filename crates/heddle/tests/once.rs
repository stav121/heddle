//! `heddle run --once` and `heddle test --node` through the facade.

use std::path::Path;

use heddle::prelude::*;
use heddle_core::store::{DagRunState, RunFilter};

/// Counts the README's words and publishes the count.
struct Words(usize);

#[heddle::step]
async fn count(ctx: &TaskContext) -> StepResult<Words> {
    heddle::output(ctx, "words", 3)?;
    Ok(Words(3))
}

#[heddle::step]
async fn check(words: &Words) -> StepResult<()> {
    if words.0 == 3 {
        Ok(())
    } else {
        Err(StepError::permanent("wrong count"))
    }
}

#[heddle::workflow(id = "counted", manual)]
fn counted() -> Dag {
    Dag::new().node(count).node(check).node(
        Node::op(
            "say",
            "shell",
            serde_json::json!({"command": "test ${ nodes.count.words } = 3"}),
        )
        .after(check),
    )
}

const FILES: &[(&str, &str)] = &[
    (
        "hello.yaml",
        "id: hello\nschedule: manual\ntimezone: Europe/Athens\nnodes:\n  - id: greet\n    operator: shell\n    params: {command: \"echo ${ run.date } > ${ run.dir }/date\"}\n  - id: shout\n    operator: shell\n    needs: [greet]\n    params: {command: \"test ${ nodes.greet.exit_code } = 0 && test ${ params.loud } = yes\"}\n    when: \"${ params.loud != \\\"skip\\\" }\"\nparams: {loud: \"no\"}\n",
    ),
    (
        "broken.yaml",
        "id: broken\nschedule: manual\nnodes:\n  - id: boom\n    operator: shell\n    params: {command: exit 4}\n",
    ),
];

/// A project directory: `heddle.toml` with the store and runs inside it.
fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let flows = dir.path().join("workflows");
    std::fs::create_dir(&flows).unwrap();
    for (name, text) in FILES {
        std::fs::write(flows.join(name), text).unwrap();
    }
    std::fs::write(
        dir.path().join("heddle.toml"),
        format!(
            "[database]\nurl = \"sqlite://{}?mode=rwc\"\n[definitions]\ndir = \"{}\"\nwatch = false\n[runs]\ndir = \"{}\"\n",
            dir.path().join("h.db").display(),
            flows.display(),
            dir.path().join("runs").display()
        ),
    )
    .unwrap();
    dir
}

async fn once(dir: &Path, args: &[&str]) -> heddle::Result<()> {
    heddle::serve()
        .server_config(dir.join("heddle.toml"))
        .workflow(counted)
        .run_with_args(args.iter())
        .await
}

async fn stored_runs(dir: &Path) -> Vec<heddle_core::store::DagRun> {
    let db = heddle_core::server_config::DatabaseConfig {
        url: format!("sqlite://{}?mode=rwc", dir.join("h.db").display()),
        ..Default::default()
    };
    let store = heddle_store::connect(&db).await.unwrap();
    let runs = store.list_dag_runs(&RunFilter::default()).await.unwrap();
    store.close().await;
    runs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_once_records_the_run_and_its_exit_code_follows_the_outcome() {
    let dir = project();
    once(
        dir.path(),
        &[
            "run",
            "--once",
            "hello",
            "--date",
            "2026-12-03",
            "--param",
            "loud=yes",
        ],
    )
    .await
    .unwrap();
    let runs = stored_runs(dir.path()).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].state, DagRunState::Success);
    assert_eq!(runs[0].params["loud"], "yes");
    let date = dir
        .path()
        .join("runs/hello")
        .join(runs[0].id.to_string())
        .join("date");
    assert_eq!(std::fs::read_to_string(date).unwrap().trim(), "2026-12-03");

    let err = once(dir.path(), &["run", "--once", "broken"])
        .await
        .unwrap_err();
    assert_eq!(err.exit_code(), 1);
    assert!(err.to_string().contains("ended failed"), "{err}");

    // A code workflow: values between steps and heddle::output.
    once(dir.path(), &["run", "--once", "counted"])
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_runs_one_node_with_given_inputs_and_leaves_nothing_behind() {
    let dir = project();
    once(
        dir.path(),
        &[
            "test",
            "hello",
            "--node",
            "shout",
            "--input",
            "greet.exit_code=0",
            "--param",
            "loud=yes",
        ],
    )
    .await
    .unwrap();
    // A bad input fails the node, and the command.
    let err = once(
        dir.path(),
        &[
            "test",
            "hello",
            "--node",
            "shout",
            "--input",
            "greet.exit_code=1",
            "--param",
            "loud=yes",
        ],
    )
    .await
    .unwrap_err();
    assert_eq!(err.exit_code(), 1);
    // Nothing was written to the project's store.
    assert!(stored_runs(dir.path()).await.is_empty());

    // A Rust step that reads another node's value cannot run alone.
    let err = once(dir.path(), &["test", "counted", "--node", "check"])
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("reads values that other nodes write"),
        "{err}"
    );

    let usage = once(dir.path(), &["test", "hello"]).await.unwrap_err();
    assert!(
        usage.to_string().contains("test needs --node NODE"),
        "{usage}"
    );
}
