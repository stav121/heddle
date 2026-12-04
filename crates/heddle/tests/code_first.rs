//! Code-first workflows through the facade only: `#[heddle::step]`,
//! `#[heddle::workflow]`, `serve().workflow(..)` and `heddle validate`.

use std::path::Path;
use std::time::Duration;

use chrono::TimeZone;
use heddle::prelude::*;
use heddle_core::server_config::ServerConfig;

struct Export(String);
struct Loaded(u64);
struct Http;

#[heddle::step(retry = RetryPolicy::fixed(3, Duration::from_secs(5)))]
async fn fetch(run: &Run, _http: Shared<Http>) -> StepResult<Export> {
    Ok(Export(run.date().to_string()))
}

#[heddle::step(name = "load", timeout = "10m")]
async fn load_export(_ctx: &TaskContext, export: &Export) -> StepResult<Loaded> {
    Ok(Loaded(export.0.len() as u64))
}

#[heddle::step]
async fn report(loaded: &Loaded) -> StepResult<()> {
    if loaded.0 == 0 {
        return Err(StepError::permanent("nothing loaded"));
    }
    Ok(())
}

/// The daily pipeline.
#[heddle::workflow(
    id = "daily_rs",
    name = "Daily (Rust)",
    tags = ["rust", "daily"],
    schedule = "0 30 2 * * * *",
    timezone = "Europe/Athens",
    catchup = true,
    retries = 2,
    node_timeout = "15m",
    timeout = "1h",
    params(full_refresh = false, label = "a \"quoted\" label", limit = -5),
)]
fn daily() -> Dag {
    Dag::new()
        .node(fetch)
        .node(load_export)
        .node(Node::from(report).trigger_rule(TriggerRule::AllDone))
        .node(Node::op("cleanup", "shell", serde_json::json!({ "command": "true" })).after(report))
}

#[heddle::workflow(id = "on_demand", manual)]
fn on_demand() -> Dag {
    if std::env::var_os("HEDDLE_TEST_NEVER_SET").is_some() {
        // A `return` in the body still gets the attributes.
        return Dag::new();
    }
    Dag::new().node(Node::op(
        "say",
        "shell",
        serde_json::json!({ "command": "echo hi" }),
    ))
}

fn validate(dir: &Path, builds: &[fn() -> Dag], resources: bool) -> heddle::ValidateReport {
    heddle_operators::link();
    let registry = heddle::Registry::from_inventory().unwrap();
    let now = chrono::Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap();
    let mut set = heddle_core::code::ResourceSet::new();
    if resources {
        set = set.with::<Http>();
    }
    heddle::validate_all(
        dir,
        &ServerConfig::default(),
        &registry,
        now,
        builds,
        Some(&set),
    )
}

#[test]
fn the_macro_records_the_attributes() {
    let dag = daily();
    let a = dag.attrs().unwrap();
    assert_eq!(a.id, "daily_rs");
    assert_eq!(a.tags, ["rust", "daily"]);
    assert_eq!(a.crate_name, "heddle");
    assert_eq!(a.source(), "code:heddle");
    assert_eq!(dag.node_ids(), ["fetch", "load", "report", "cleanup"]);
    assert!(on_demand().attrs().unwrap().manual);
}

#[test]
fn every_annotated_workflow_is_registered() {
    let ids: Vec<&str> = heddle_core::code::registered()
        .iter()
        .map(|b| b().attrs().unwrap().id)
        .collect();
    assert!(
        ids.contains(&"daily_rs") && ids.contains(&"on_demand"),
        "{ids:?}"
    );
}

#[test]
fn validate_compiles_code_workflows_next_to_files() {
    let dir = tempfile::tempdir().unwrap();
    let r = validate(dir.path(), &[daily, on_demand], true);
    assert_eq!(r.summary.errors, 0, "{}", r.to_text());
    assert_eq!(r.summary.workflows, 2);
    let text = r.to_text();
    assert!(
        text.contains(
            "code:heddle: ok (workflow daily_rs, 4 nodes, schedule 0 30 2 * * * * Europe/Athens)"
        ),
        "{text}"
    );

    // Without the resource, the step that uses it is reported.
    let r = validate(dir.path(), &[daily], false);
    assert_eq!(r.summary.errors, 1);
    assert!(r.diagnostics[0]
        .message
        .contains("node fetch uses Shared<Http>, which serve() does not provide"));
}

#[test]
fn a_file_with_a_code_workflow_id_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("dup.yaml"),
        "id: daily_rs\nschedule: manual\nnodes:\n  - id: a\n    operator: shell\n    params: {command: \"true\"}\n",
    )
    .unwrap();
    let r = validate(dir.path(), &[daily], true);
    let d = r
        .diagnostics
        .iter()
        .find(|d| d.rule == "code-workflow-clash")
        .expect("reported");
    assert_eq!(
        d.message,
        "workflow id `daily_rs` is declared in code:heddle and in dup.yaml; rename one"
    );
    assert_eq!(r.summary.workflows, 1, "the code workflow keeps the id");
}

#[test]
fn the_compiled_definition_has_the_inferred_graph_and_attributes() {
    heddle_operators::link();
    let registry = heddle::Registry::from_inventory().unwrap();
    let server = ServerConfig::default();
    let ctx = heddle_core::definitions::LoadContext {
        registry: &registry,
        server: &server,
        now: chrono::Utc::now(),
    };
    let wf = heddle_core::code::compile_dag(&daily(), "code:heddle", &ctx, None)
        .workflow
        .expect("compiles");
    let def = &wf.def;
    assert_eq!(def.node("load").unwrap().needs, ["fetch"]);
    assert_eq!(def.node("report").unwrap().needs, ["load"]);
    assert_eq!(def.node("cleanup").unwrap().needs, ["report"]);
    assert_eq!(def.params["label"], "a \"quoted\" label");
    assert_eq!(def.params["limit"], -5);
    assert_eq!(def.node("fetch").unwrap().retry.retries, 3);
    assert_eq!(
        def.node("load").unwrap().timeout,
        Some(Duration::from_secs(600))
    );
    assert_eq!(
        def.node("report").unwrap().timeout,
        Some(Duration::from_secs(900))
    );
}

#[tokio::test]
async fn serve_validates_only_the_workflows_it_was_given() {
    let dir = tempfile::tempdir().unwrap();
    let none = dir.path().join("no-heddle.toml");
    // `daily` needs Shared<Http>, so without the resource validation fails...
    let err = heddle::serve()
        .server_config(&none)
        .workflow(daily)
        .run_with_args(["validate", dir.path().to_str().unwrap()])
        .await
        .unwrap_err();
    assert_eq!(err.exit_code(), 1);
    // ...and with it, passes.
    heddle::serve()
        .server_config(&none)
        .workflow(daily)
        .resource(Http)
        .run_with_args(["validate", dir.path().to_str().unwrap()])
        .await
        .unwrap();
}
