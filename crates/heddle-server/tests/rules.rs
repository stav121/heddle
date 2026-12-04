//! Trigger rules, branches, `when` and the event bus, run on the coordinator.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::Utc;
use common::{last, Harness};
use heddle_core::code::{compile_dag, Dag, Node, WorkflowAttrs};
use heddle_core::coordinator::{HeddleEvent, RunRequest};
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::{DagRunState, NodeAttempt, NodeRunState};
use serde_json::{json, Map};

fn states(attempts: &[NodeAttempt]) -> BTreeMap<String, NodeRunState> {
    let mut out = BTreeMap::new();
    for a in attempts {
        out.insert(a.node_id.clone(), last(attempts, &a.node_id).state);
    }
    out
}

fn with_params(pairs: serde_json::Value) -> RunRequest {
    let params: Map<_, _> = pairs.as_object().unwrap().clone();
    RunRequest {
        params,
        ..RunRequest::manual()
    }
}

const BRANCHY: &str = r#"
id: branchy
schedule: manual
params: {pick: x}
nodes:
  - id: pick
    operator: branch
    params: {select: "${ params.pick }"}
  - id: x
    operator: shell
    needs: [pick]
    params: {command: "true"}
  - id: y
    operator: shell
    needs: [pick]
    params: {command: "true"}
  - id: y2
    operator: shell
    needs: [y]
    params: {command: "true"}
  - id: join
    operator: shell
    needs: [x, y2]
    params: {command: "true"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_runs_what_it_selects_and_skips_the_rest() {
    use NodeRunState::*;
    let h = Harness::start(&[("branchy.yaml", BRANCHY)]).await;
    let (run, attempts) = h.run("branchy", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success, "{attempts:#?}");
    let want: BTreeMap<String, NodeRunState> = [
        ("pick", Succeeded),
        ("x", Succeeded),
        ("y", Skipped),
        ("y2", Skipped),
        ("join", Succeeded),
    ]
    .map(|(k, v)| (k.to_string(), v))
    .into();
    assert_eq!(states(&attempts), want);
    assert!(last(&attempts, "y").started_at.is_none());

    // Selecting a node that does not need the branch is an error, not a no-op.
    let (run, attempts) = h.run("branchy", with_params(json!({"pick": "join"}))).await;
    assert_eq!(run.state, DagRunState::Failed);
    let pick = last(&attempts, "pick");
    assert_eq!(pick.state, Failed);
    assert_eq!(
        pick.error.as_deref(),
        Some("branch pick selected join, which does not need it")
    );
    for n in ["x", "y", "y2", "join"] {
        assert_eq!(last(&attempts, n).state, UpstreamFailed, "{n}");
    }
    h.stop().await;
}

const RULES: &str = r#"
id: rules
schedule: manual
nodes:
  - id: ok
    operator: shell
    params: {command: "true"}
  - id: bad
    operator: shell
    params: {command: "exit 1"}
  - id: strict
    operator: shell
    needs: [ok, bad]
    params: {command: "true"}
  - id: cleanup
    operator: shell
    needs: [ok, bad]
    trigger_rule: all_done
    params: {command: "true"}
  - id: alert
    operator: shell
    needs: [ok, bad]
    trigger_rule: one_failed
    params: {command: "true"}
  - id: any
    operator: shell
    needs: [ok, bad]
    trigger_rule: one_success
    params: {command: "true"}
  - id: quiet
    operator: shell
    needs: [ok]
    trigger_rule: one_failed
    params: {command: "true"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_trigger_rule_decides_after_its_dependencies_end() {
    use NodeRunState::*;
    let h = Harness::start(&[("rules.yaml", RULES)]).await;
    let (run, attempts) = h.run("rules", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed, "bad failed");
    assert_eq!(run.error.as_deref(), Some("node bad failed"));
    let want: BTreeMap<String, NodeRunState> = [
        ("ok", Succeeded),
        ("bad", Failed),
        ("strict", UpstreamFailed),
        ("cleanup", Succeeded),
        ("alert", Succeeded),
        ("any", Succeeded),
        ("quiet", Skipped),
    ]
    .map(|(k, v)| (k.to_string(), v))
    .into();
    assert_eq!(states(&attempts), want);
    h.stop().await;
}

const GATED: &str = r#"
id: gated
schedule: manual
params: {full: false}
nodes:
  - id: always
    operator: shell
    params: {command: "true"}
  - id: maybe
    operator: shell
    needs: [always]
    when: "${ params.full }"
    params: {command: "true"}
  - id: after_maybe
    operator: shell
    needs: [maybe]
    params: {command: "true"}
  - id: off
    operator: shell
    when: false
    params: {command: "true"}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn when_skips_a_node_and_what_only_it_leads_to() {
    use NodeRunState::*;
    let h = Harness::start(&[
        ("gated.yaml", GATED),
        (
            "odd.yaml",
            "id: odd\nschedule: manual\nnodes:\n  - id: n\n    operator: shell\n    when: \"${ run.id }\"\n    params: {command: \"true\"}\n",
        ),
    ])
    .await;
    let (run, attempts) = h.run("gated", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success);
    let s = states(&attempts);
    assert_eq!(
        (s["always"], s["maybe"], s["after_maybe"], s["off"]),
        (Succeeded, Skipped, Skipped, Skipped)
    );

    let (run, attempts) = h.run("gated", with_params(json!({"full": true}))).await;
    assert_eq!(run.state, DagRunState::Success);
    let s = states(&attempts);
    assert_eq!((s["maybe"], s["after_maybe"]), (Succeeded, Succeeded));

    // A condition that is not a boolean fails the node rather than skip it.
    let (run, attempts) = h.run("odd", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Failed);
    let n = last(&attempts, "n");
    assert!(
        n.error.as_deref().unwrap().starts_with("when: ")
            && n.error
                .as_deref()
                .unwrap()
                .contains("must be true or false"),
        "{n:?}"
    );
    h.stop().await;
}

fn code_gated() -> Dag {
    Dag::new()
        .node(Node::op("first", "shell", json!({"command": "true"})))
        .node(
            Node::op("only_full", "shell", json!({"command": "true"}))
                .after_id("first")
                .when(|run| run.param::<bool>("full").unwrap_or(false)),
        )
        .with_attrs(WorkflowAttrs {
            id: "code_gated",
            manual: true,
            crate_name: "test",
            params: &[("full", "false")],
            ..WorkflowAttrs::DEFAULT
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rust_condition_is_evaluated_with_the_run() {
    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let wf = compile_dag(&code_gated(), "code:test", &ctx, None)
        .workflow
        .expect("compiles");
    let h = Harness::start_with(&[], |_| {}, vec![wf], Default::default()).await;
    let (_, attempts) = h.run("code_gated", RunRequest::manual()).await;
    assert_eq!(last(&attempts, "only_full").state, NodeRunState::Skipped);
    let (_, attempts) = h
        .run("code_gated", with_params(json!({"full": true})))
        .await;
    assert_eq!(last(&attempts, "only_full").state, NodeRunState::Succeeded);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bus_publishes_every_recorded_change_in_order() {
    let h = Harness::start(&[("gated.yaml", GATED)]).await;
    let mut bus = h.coordinator().subscribe();
    let id = h
        .coordinator()
        .trigger("gated", RunRequest::manual())
        .await
        .unwrap();
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let event = bus.recv().await.unwrap();
            let done = matches!(
                &event,
                HeddleEvent::DagRunStateChanged { run_id, state, .. }
                    if *run_id == id && state.is_terminal()
            );
            // Only this run's events; start-up also announces the first
            // definition set.
            let ours = match &event {
                HeddleEvent::DagRunStateChanged { run_id, .. }
                | HeddleEvent::NodeRunStateChanged { run_id, .. } => *run_id == id,
                _ => false,
            };
            if ours {
                seen.push(event);
            }
            if done {
                return;
            }
        }
    })
    .await
    .expect("the run ends");

    assert!(matches!(
        &seen[0],
        HeddleEvent::DagRunStateChanged { state: DagRunState::Running, workflow, .. } if workflow == "gated"
    ));
    assert!(matches!(
        seen.last().unwrap(),
        HeddleEvent::DagRunStateChanged {
            state: DagRunState::Success,
            ..
        }
    ));
    let node_states = |node: &str| -> Vec<NodeRunState> {
        seen.iter()
            .filter_map(|e| match e {
                HeddleEvent::NodeRunStateChanged { node_id, state, .. } if node_id == node => {
                    Some(*state)
                }
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        node_states("always"),
        [
            NodeRunState::Queued,
            NodeRunState::Running,
            NodeRunState::Succeeded
        ]
    );
    assert_eq!(node_states("off").last(), Some(&NodeRunState::Skipped));

    // The bus and the store agree on every node's final state.
    h.coordinator().flush().await;
    let stored = states(&h.store.node_attempts(id).await.unwrap());
    for (node, state) in stored {
        assert_eq!(node_states(&node).last(), Some(&state), "{node}");
    }

    // A reload is announced.
    h.coordinator().definitions().reload();
    let reloaded = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let HeddleEvent::DefinitionsReloaded { workflows, .. } = bus.recv().await.unwrap() {
                return workflows;
            }
        }
    })
    .await
    .expect("announced");
    assert_eq!(reloaded, 1);
    h.stop().await;
}
