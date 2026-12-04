use std::borrow::Cow;
use std::time::Duration;

use chrono::TimeZone;
use heddle_sdk::Registry;
use serde_json::json;
use tasklet::retry::RetryPolicy;
use tasklet::step::{Shared, Step, StepResult};
use tasklet::task::{StepFuture, TaskStepStatusOk};
use tasklet::TaskContext;

use super::super::{Dag, Node};
use super::*;
use crate::definitions::model::{NodeWork, When};
use crate::definitions::Severity;
use crate::server_config::ServerConfig;

struct Export;
struct Loaded;
struct Client;
struct Counter;
struct Config;

#[tasklet::step(retry = RetryPolicy::fixed(5, Duration::from_secs(10)))]
async fn fetch_orders(_run: &Run, _http: Shared<Client>) -> StepResult<Export> {
    Ok(Export)
}

#[tasklet::step]
async fn load_raw(_ctx: &TaskContext, _export: &Export) -> StepResult<Loaded> {
    Ok(Loaded)
}

#[tasklet::step(timeout = "20m")]
async fn build_daily(_run: &Run) -> StepResult<()> {
    Ok(())
}

#[tasklet::step]
async fn notify(_loaded: &Loaded) -> StepResult<()> {
    Ok(())
}

fn registry() -> Registry {
    heddle_operators::link();
    Registry::from_inventory().unwrap()
}

fn server() -> ServerConfig {
    toml::from_str("[pools]\nwarehouse = 1\n[connections.db]\nkind = \"sqlite\"\npath = \"x.db\"\n")
        .unwrap()
}

const ATTRS: WorkflowAttrs = WorkflowAttrs {
    id: "daily_orders",
    schedule: Some("0 30 2 * * * *"),
    timezone: Some("Europe/Athens"),
    catchup: Some(true),
    retries: Some(2),
    timeout: Some("1h"),
    node_timeout: Some("15m"),
    ..WorkflowAttrs::DEFAULT
};

fn compile(dag: Dag) -> CodeResult {
    compile_with_resources(dag, None)
}

fn compile_with_resources(dag: Dag, resources: Option<&ResourceSet>) -> CodeResult {
    let registry = registry();
    let server = server();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: chrono::Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap(),
    };
    compile_dag(&dag, "code:test", &ctx, resources)
}

fn errors(r: &CodeResult) -> Vec<&str> {
    r.diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .map(|d| d.message.as_str())
        .collect()
}

fn ok(r: CodeResult) -> CodeWorkflow {
    assert!(errors(&r).is_empty(), "{:#?}", r.diagnostics);
    r.workflow.expect("compiles")
}

fn target_usage_dag() -> Dag {
    Dag::new()
        .node(fetch_orders)
        .node(Node::from(load_raw).pool("warehouse"))
        .node(Node::from(build_daily).pool("warehouse").after(load_raw))
        .node(notify)
        .with_attrs(ATTRS)
}

#[test]
fn dependencies_are_inferred_from_types_and_after() {
    let wf = ok(compile(target_usage_dag()));
    let def = &wf.def;
    let needs: Vec<(&str, Vec<&str>)> = def
        .nodes
        .iter()
        .map(|n| (n.id.as_str(), n.needs.iter().map(String::as_str).collect()))
        .collect();
    assert_eq!(
        needs,
        [
            ("fetch_orders", vec![]),
            ("load_raw", vec!["fetch_orders"]),
            ("build_daily", vec!["load_raw"]),
            ("notify", vec!["load_raw"]),
        ]
    );
    let edges: Vec<(&str, &str, EdgeKind, Option<&str>)> = def
        .edges
        .iter()
        .map(|e| {
            (
                e.from.as_str(),
                e.to.as_str(),
                e.kind,
                e.type_name.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            ("fetch_orders", "load_raw", EdgeKind::Value, Some("Export")),
            ("load_raw", "build_daily", EdgeKind::After, None),
            ("load_raw", "notify", EdgeKind::Value, Some("Loaded")),
        ]
    );
    assert_eq!(wf.steps.len(), 4);
}

#[test]
fn policies_follow_step_then_node_then_workflow() {
    let wf = ok(compile(target_usage_dag()));
    let def = &wf.def;
    assert_eq!(def.id, "daily_orders");
    assert_eq!(def.timezone, chrono_tz::Europe::Athens);
    assert!(def.catchup);
    assert_eq!(def.timeout, Some(Duration::from_secs(3600)));

    let fetch = def.node("fetch_orders").unwrap();
    assert_eq!(fetch.retry.retries, 5, "the step's retry wins");
    assert_eq!(fetch.retry.delay, Duration::from_secs(10));
    let load = def.node("load_raw").unwrap();
    assert_eq!(load.retry.retries, 2, "the workflow default");
    assert_eq!(load.pool.as_deref(), Some("warehouse"));
    let build = def.node("build_daily").unwrap();
    assert_eq!(
        build.timeout,
        Some(Duration::from_secs(1200)),
        "the step's timeout"
    );

    let NodeWork::Step(st) = &fetch.work else {
        panic!("a step node")
    };
    assert_eq!(st.name, "fetch_orders");
    assert!(st.writes.as_deref().unwrap().ends_with("Export"));
    assert!(st.reads.is_empty(), "Run is not a value a node writes");
    assert!(st.resources[0].ends_with("Client"));
}

#[test]
fn step_nodes_serialize_with_step_and_signature_fields() {
    let wf = ok(compile(
        target_usage_dag().node(
            Node::op("cleanup", "shell", json!({ "command": "true" }))
                .after(notify)
                .when(|run: &Run| run.manual()),
        ),
    ));
    let v = serde_json::to_value(&wf.def).unwrap();
    let fetch = &v["nodes"][0];
    assert_eq!(fetch["step"], "fetch_orders");
    assert!(fetch.get("operator").is_none() && fetch.get("params").is_none());
    assert!(fetch["writes"].as_str().unwrap().ends_with("Export"));
    assert_eq!(v["nodes"][3]["writes"], serde_json::Value::Null);
    let cleanup = &v["nodes"][4];
    assert_eq!(cleanup["operator"], "shell");
    assert_eq!(cleanup["when"], "code");
    assert!(cleanup.get("step").is_none());
    assert_eq!(v["edges"][0]["type_name"], "Export");
    assert_eq!(wf.def.node("cleanup").unwrap().when, Some(When::Code));
    assert!(wf.when.contains_key("cleanup"));
}

#[test]
fn a_read_type_with_no_writer_is_an_error() {
    let r = compile(Dag::new().node(load_raw).with_attrs(ATTRS));
    assert_eq!(
        errors(&r),
        ["daily_orders: node load_raw reads Export, which no node writes"]
    );
    assert!(r.workflow.is_none());
    assert_eq!(r.diagnostics[0].rule, "missing-writer");
    assert_eq!(r.diagnostics[0].node.as_deref(), Some("load_raw"));
}

#[tasklet::step]
async fn fetch_backup() -> StepResult<Export> {
    Ok(Export)
}

#[test]
fn two_writers_of_one_type_is_an_error() {
    let r = compile(
        Dag::new()
            .node(fetch_orders)
            .node(fetch_backup)
            .with_attrs(ATTRS),
    );
    assert_eq!(
        errors(&r),
        ["daily_orders: Export is written by fetch_orders and fetch_backup; give one a distinct type"]
    );
}

#[tasklet::step]
async fn ping(_l: &Loaded) -> StepResult<Export> {
    Ok(Export)
}

#[test]
fn a_cycle_is_an_error() {
    let r = compile(Dag::new().node(load_raw).node(ping).with_attrs(ATTRS));
    assert_eq!(r.diagnostics[0].rule, "cycle", "{:#?}", r.diagnostics);
    assert!(
        errors(&r)[0].contains("load_raw -> ping -> load_raw")
            || errors(&r)[0].contains("ping -> load_raw -> ping")
    );
}

#[test]
fn a_missing_resource_is_an_error() {
    let r = compile_with_resources(target_usage_dag(), Some(&ResourceSet::new()));
    assert_eq!(
        errors(&r),
        ["daily_orders: node fetch_orders uses Shared<Client>, which serve() does not provide"]
    );
    let r = compile_with_resources(
        target_usage_dag(),
        Some(&ResourceSet::new().with::<Client>()),
    );
    assert!(errors(&r).is_empty());
}

/// A hand-written step with no signature, and not `Clone`.
struct Legacy(#[allow(dead_code)] std::sync::mpsc::Sender<()>);

impl Step for Legacy {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("legacy")
    }
    fn call(&mut self, _ctx: TaskContext) -> StepFuture {
        Box::pin(async { Ok(TaskStepStatusOk::Success) })
    }
}

#[test]
fn a_step_without_signature_warns_and_step_with_builds_it() {
    let r = compile(
        Dag::new()
            .node(Node::step_with("legacy", || {
                Legacy(std::sync::mpsc::channel().0)
            }))
            .with_attrs(ATTRS),
    );
    let d = &r.diagnostics[0];
    assert_eq!((d.rule, d.severity), ("no-signature", Severity::Warning));
    assert_eq!(
        d.message,
        "node legacy has no signature; it runs as a root unless .after(..) is set"
    );
    let wf = r.workflow.unwrap();
    assert_eq!(wf.steps["legacy"]().name(), "legacy");
}

#[test]
fn duplicate_ids_suggest_a_rename() {
    let r = compile(Dag::new().node(notify).node(notify).with_attrs(ATTRS));
    assert!(
        errors(&r).iter().any(|e| e.contains("Node::from(step).id")),
        "{:?}",
        errors(&r)
    );
    let wf = ok(compile(
        Dag::new()
            .node(fetch_orders)
            .node(load_raw)
            .node(notify)
            .node(Node::from(notify).id("notify_again"))
            .with_attrs(ATTRS),
    ));
    assert_eq!(wf.def.node("notify_again").unwrap().needs, ["load_raw"]);
}

#[test]
fn operator_nodes_are_checked_against_the_registry() {
    let r = compile(
        Dag::new()
            .node(Node::op("a", "no.such", json!({})))
            .node(Node::op("b", "shell", json!({ "cmd": "x" })))
            .node(Node::op("c", "sql.execute", json!({ "sql": "select 1" })))
            .node(Node::op("d", "sql.execute", json!({ "sql": "select 1" })).conn("db"))
            .with_attrs(ATTRS),
    );
    let rules: BTreeSet<(&str, &str)> = r
        .diagnostics
        .iter()
        .filter(|d| d.is_error())
        .map(|d| (d.node.as_deref().unwrap(), d.rule))
        .collect();
    assert_eq!(
        rules,
        BTreeSet::from([
            ("a", "unknown-operator"),
            ("b", "params-schema"),
            ("c", "missing-connection"),
        ]),
        "{:#?}",
        r.diagnostics
    );
}

#[test]
fn a_dag_without_attributes_is_an_error() {
    let r = compile(Dag::new().node(notify));
    assert_eq!(r.diagnostics[0].rule, "missing-attributes");
}

#[test]
fn bad_attribute_values_are_reported() {
    let r = compile(Dag::new().with_attrs(WorkflowAttrs {
        id: "Bad Id",
        timezone: Some("Mars/Olympus"),
        every: Some("10m"),
        ..ATTRS
    }));
    let rules: Vec<&str> = r.diagnostics.iter().map(|d| d.rule).collect();
    assert_eq!(
        rules,
        ["schedule"],
        "two schedules stop before anything else"
    );
    let r = compile(Dag::new().with_attrs(WorkflowAttrs {
        id: "Bad Id",
        timezone: Some("Mars/Olympus"),
        ..ATTRS
    }));
    let rules: BTreeSet<&str> = r.diagnostics.iter().map(|d| d.rule).collect();
    assert!(
        rules.contains("invalid-id") && rules.contains("timezone"),
        "{rules:?}"
    );
}

// ---- modifies ---------------------------------------------------------------

#[tasklet::step]
async fn make_counter() -> StepResult<Counter> {
    Ok(Counter)
}

#[tasklet::step]
async fn bump_a(_c: &mut Counter) -> StepResult<()> {
    Ok(())
}

#[tasklet::step]
async fn bump_b(_c: &mut Counter) -> StepResult<Config> {
    Ok(Config)
}

#[tasklet::step]
async fn read_counter(_c: &Counter) -> StepResult<()> {
    Ok(())
}

#[tasklet::step]
async fn after_config(_c: &Config) -> StepResult<()> {
    Ok(())
}

#[test]
fn two_unordered_modifiers_are_an_error() {
    let r = compile(
        Dag::new()
            .node(make_counter)
            .node(bump_a)
            .node(bump_b)
            .with_attrs(ATTRS),
    );
    assert_eq!(
        errors(&r),
        ["daily_orders: node bump_a and node bump_b both use Counter and one modifies it; order them with .after(..)"]
    );
    assert_eq!(r.diagnostics[0].rule, "unordered-access");
}

#[test]
fn an_unordered_reader_and_modifier_are_an_error() {
    let r = compile(
        Dag::new()
            .node(make_counter)
            .node(read_counter)
            .node(bump_a)
            .with_attrs(ATTRS),
    );
    assert_eq!(errors(&r).len(), 1, "{:?}", errors(&r));
    assert!(errors(&r)[0].contains("node read_counter and node bump_a both use Counter"));
}

#[test]
fn transitively_ordered_users_are_fine() {
    // bump_b -> after_config (by Config) -> bump_a (by .after): bump_b and
    // bump_a are ordered through after_config; read_counter after bump_a.
    ok(compile(
        Dag::new()
            .node(make_counter)
            .node(bump_b)
            .node(after_config)
            .node(Node::from(bump_a).after(after_config))
            .node(Node::from(read_counter).after(bump_a))
            .with_attrs(ATTRS),
    ));
    // Two readers need no order.
    ok(compile(
        Dag::new()
            .node(make_counter)
            .node(read_counter)
            .node(Node::from(read_counter).id("read_again"))
            .with_attrs(ATTRS),
    ));
}
