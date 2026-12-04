//! `heddle::testing`: steps with `StepTest`, workflows with `WorkflowTest`.

use std::collections::BTreeMap;

use chrono::TimeZone;
use heddle::prelude::*;
use heddle::testing::{NodeRunState, RunOutcome, StepTest, WorkflowTest};

/// The number of words in a text.
#[derive(Clone, Debug, PartialEq)]
struct Words(usize);

/// A text to count.
struct Text(String);

/// The default text when the run's param `text` is not set.
struct DefaultText(String);

#[heddle::step]
async fn read_text(run: &Run, default: Shared<DefaultText>) -> StepResult<Text> {
    Ok(Text(
        run.param::<String>("text")
            .unwrap_or_else(|_| default.0.clone()),
    ))
}

#[heddle::step]
async fn count_words(ctx: &TaskContext, text: &Text) -> StepResult<Words> {
    let n = text.0.split_whitespace().count();
    heddle::output(ctx, "words", n)?;
    Ok(Words(n))
}

#[heddle::workflow(id = "words", manual)]
fn words() -> Dag {
    Dag::new().node(read_text).node(count_words).node(
        Node::op(
            "check",
            "shell",
            serde_json::json!({"command": "test ${ nodes.count_words.words } -gt 1"}),
        )
        .after(count_words),
    )
}

#[tokio::test]
async fn a_step_is_tested_with_the_values_it_reads() {
    let report = StepTest::new()
        .value(Text("one two three".into()))
        .run_step(count_words)
        .await
        .unwrap();
    // `heddle::output` needs a node run; alone, the step reports that.
    assert_eq!(report.outcome(), RunOutcome::Failed);
    assert!(report
        .error()
        .unwrap()
        .contains("not running as a Heddle node"));

    let at = chrono_tz::Europe::Athens
        .with_ymd_and_hms(2026, 12, 3, 0, 0, 0)
        .unwrap();
    let run = Run::new("r1", "words", at, true, "/tmp", BTreeMap::new());
    let report = StepTest::new()
        .value(run)
        .resource(DefaultText("a b".into()))
        .run_step(read_text)
        .await
        .unwrap();
    assert_eq!(report.outcome(), RunOutcome::Success);
    assert!(report.with_value(|t: &Text| t.0 == "a b").unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_code_workflow_runs_whole_and_node_by_node() {
    let report = WorkflowTest::new("words")
        .workflow(words)
        .resource(DefaultText("unused".into()))
        .param("text", "the quick brown fox")
        .run()
        .await
        .unwrap();
    assert!(report.succeeded(), "{}", report.summary());
    assert_eq!(
        report.output("count_words", "words"),
        Some(&serde_json::json!(4))
    );
    assert_eq!(report.state("check"), Some(NodeRunState::Succeeded));

    // One operator node, its upstream output given by hand.
    let report = WorkflowTest::new("words")
        .workflow(words)
        .resource(DefaultText("unused".into()))
        .node("check")
        .input("count_words", "words", 1)
        .run()
        .await
        .unwrap();
    assert!(!report.succeeded(), "1 word fails the check");
    assert_eq!(report.state("check"), Some(NodeRunState::Failed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_test_never_touches_the_project_store_or_runs_and_cleans_up() {
    let project = tempfile::tempdir().unwrap();
    let flows = project.path().join("workflows");
    std::fs::create_dir(&flows).unwrap();
    std::fs::write(
        flows.join("hello.yaml"),
        "id: hello\nschedule: manual\nnodes:\n  - id: say\n    operator: shell\n    params: {command: \"echo ${ vars.who } > ${ run.dir }/out\"}\n",
    )
    .unwrap();
    // The project's own config points the store and runs into the project.
    std::fs::write(
        project.path().join("heddle.toml"),
        format!(
            "[database]\nurl = \"sqlite://{}?mode=rwc\"\n[runs]\ndir = \"{}\"\n[variables]\nwho = \"ada\"\n",
            project.path().join("project.db").display(),
            project.path().join("runs").display(),
        ),
    )
    .unwrap();

    let report = WorkflowTest::new("hello")
        .dir(&flows)
        .config(project.path().join("heddle.toml"))
        .date("2026-12-03")
        .run()
        .await
        .unwrap();
    assert!(report.succeeded(), "{}", report.summary());
    assert!(
        !project.path().join("project.db").exists(),
        "the project's store is untouched"
    );
    assert!(
        !project.path().join("runs").exists(),
        "the project's runs dir is untouched"
    );
    assert!(
        !report.scratch_dir().exists(),
        "the temporary directory is removed"
    );

    // An unknown workflow is an error, not a failed run.
    let err = WorkflowTest::new("nope")
        .dir(&flows)
        .run()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no workflow `nope`"), "{err}");
}
