//! A code-first workflow and the equivalent workflow file (the
//! `TARGET_USAGE.md` pipeline) compile to the same graph shape and the same
//! workflow-level settings.

mod common;

use std::collections::BTreeSet;

use heddle_core::code::{compile_dag, Dag, Node, WorkflowAttrs};
use heddle_core::definitions::model::{TriggerRule, WorkflowDef};
use tasklet::step::StepResult;

struct Export;
struct Cleared;
struct Loaded;
struct Built;

#[tasklet::step]
async fn fetch_orders() -> StepResult<Export> {
    Ok(Export)
}

#[tasklet::step]
async fn clear_day() -> StepResult<Cleared> {
    Ok(Cleared)
}

#[tasklet::step]
async fn load_raw(_e: &Export, _c: &Cleared) -> StepResult<Loaded> {
    Ok(Loaded)
}

#[tasklet::step]
async fn build_daily(_l: &Loaded) -> StepResult<Built> {
    Ok(Built)
}

#[tasklet::step]
async fn notify(_b: &Built) -> StepResult<()> {
    Ok(())
}

fn code() -> WorkflowDef {
    let dag = Dag::new()
        .node(fetch_orders)
        .node(Node::from(clear_day).pool("warehouse"))
        .node(Node::from(load_raw).pool("warehouse"))
        .node(Node::from(build_daily).pool("warehouse"))
        .node(Node::from(notify).retries(0))
        .with_attrs(WorkflowAttrs {
            id: "daily_orders",
            schedule: Some("0 30 2 * * * *"),
            timezone: Some("Europe/Athens"),
            catchup: Some(true),
            retries: Some(2),
            retry_delay: Some("30s"),
            node_timeout: Some("15m"),
            ..WorkflowAttrs::DEFAULT
        });
    let registry = common::registry();
    let server = common::server();
    let ctx = heddle_core::definitions::LoadContext {
        registry: &registry,
        server: &server,
        now: common::now(),
    };
    let r = compile_dag(&dag, "code:test", &ctx, None);
    assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
    r.workflow.unwrap().def
}

fn shape(def: &WorkflowDef) -> Vec<(String, BTreeSet<String>)> {
    def.nodes
        .iter()
        .map(|n| (n.id.clone(), n.needs.iter().cloned().collect()))
        .collect()
}

#[test]
fn code_and_file_workflows_have_the_same_graph() {
    let file = common::load("daily_orders.yaml", &common::fixture("daily_orders.yaml"))
        .workflow
        .unwrap();
    let code = code();
    assert_eq!(shape(&code), shape(&file));
    assert_eq!(
        (
            code.id.as_str(),
            &code.schedule,
            code.timezone,
            code.catchup
        ),
        (
            file.id.as_str(),
            &file.schedule,
            file.timezone,
            file.catchup
        )
    );
    for (c, f) in code.nodes.iter().zip(&file.nodes) {
        assert_eq!(c.pool, f.pool, "{}", c.id);
        assert_eq!(c.trigger_rule, TriggerRule::AllSuccess);
        assert_eq!(c.timeout, f.timeout, "{}", c.id);
    }
    assert_eq!(code.node("notify").unwrap().retry.retries, 0);
    assert!(file.edges.is_empty(), "file workflows carry no edges");
    assert_eq!(code.edges.len(), 4);
}
