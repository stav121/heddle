//! The DAG side of a run, as pure functions over node states: which nodes can
//! start, which never will, and when the run is over. The coordinator calls
//! [`advance`] after every node change and acts on the result.
//!
//! Trigger rules and branches follow `WORKFLOW_SPEC.md` sections 3.1 and
//! 3.3. A node is considered once every node it needs is terminal. A
//! dependency that is a branch node, and did not select this node, counts as
//! `Skipped` for it. `Skipped` is "nothing to do", not a failure: under
//! `all_success` a node runs when its dependencies succeeded or were
//! skipped, and is skipped itself when all of them were.

use std::collections::BTreeMap;

use crate::definitions::model::{TriggerRule, WorkflowDef};
use crate::store::{DagRunState, NodeRunState};

/// What the DAG needs to know about one node of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeView {
    /// The node's state.
    pub state: NodeRunState,
    /// For a branch node that succeeded, the nodes it selected.
    pub selected: Option<Vec<String>>,
}

impl Default for NodeView {
    fn default() -> Self {
        NodeRunState::Pending.into()
    }
}

impl From<NodeRunState> for NodeView {
    fn from(state: NodeRunState) -> Self {
        NodeView {
            state,
            selected: None,
        }
    }
}

/// What the coordinator should do next for one run.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Step {
    /// Nodes whose trigger rule holds: start them (their `when` is checked
    /// as they start).
    pub start: Vec<String>,
    /// Nodes that cannot run because a dependency failed.
    pub upstream_failed: Vec<String>,
    /// Nodes that will not run although nothing failed: their branch was not
    /// selected, or every dependency was skipped.
    pub skipped: Vec<String>,
}

impl Step {
    /// Whether there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.start.is_empty() && self.upstream_failed.is_empty() && self.skipped.is_empty()
    }
}

/// The decision for one node whose dependencies are all terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Start,
    UpstreamFailed,
    Skipped,
}

fn decide(rule: TriggerRule, deps: &[NodeRunState]) -> Decision {
    use NodeRunState::*;
    if deps.is_empty() {
        return Decision::Start;
    }
    let failed = deps
        .iter()
        .any(|s| matches!(s, Failed | UpstreamFailed | Cancelled));
    let succeeded = deps.contains(&Succeeded);
    let all_skipped = deps.iter().all(|s| *s == Skipped);
    match rule {
        TriggerRule::AllSuccess if failed => Decision::UpstreamFailed,
        TriggerRule::AllSuccess if all_skipped => Decision::Skipped,
        TriggerRule::AllSuccess => Decision::Start,
        TriggerRule::AllDone => Decision::Start,
        TriggerRule::OneSuccess if succeeded => Decision::Start,
        TriggerRule::OneSuccess if failed => Decision::UpstreamFailed,
        TriggerRule::OneSuccess => Decision::Skipped,
        TriggerRule::OneFailed if failed => Decision::Start,
        TriggerRule::OneFailed => Decision::Skipped,
    }
}

/// The next step for a run whose nodes are in `nodes` (a missing node is
/// `Pending`). Nodes are visited in definition order, so the result is
/// deterministic.
pub fn advance(def: &WorkflowDef, nodes: &BTreeMap<String, NodeView>) -> Step {
    let pending = NodeView::default();
    let view = |id: &str| nodes.get(id).unwrap_or(&pending);
    let mut step = Step::default();
    for node in &def.nodes {
        if view(&node.id).state != NodeRunState::Pending {
            continue;
        }
        // Each dependency as this node sees it: a branch that did not select
        // it counts as skipped.
        let deps: Vec<NodeRunState> = node
            .needs
            .iter()
            .map(|d| {
                let v = view(d);
                match &v.selected {
                    Some(sel) if v.state == NodeRunState::Succeeded && !sel.contains(&node.id) => {
                        NodeRunState::Skipped
                    }
                    _ => v.state,
                }
            })
            .collect();
        if !deps.iter().all(|s| s.is_terminal()) {
            continue;
        }
        let list = match decide(node.trigger_rule, &deps) {
            Decision::Start => &mut step.start,
            Decision::UpstreamFailed => &mut step.upstream_failed,
            Decision::Skipped => &mut step.skipped,
        };
        list.push(node.id.clone());
    }
    step
}

/// The run's final state once every node is terminal: `Failed` when any
/// node failed, could not run because of a failure, or was cancelled;
/// otherwise `Success`. `None` while a node is still pending, queued or
/// running.
pub fn outcome(def: &WorkflowDef, nodes: &BTreeMap<String, NodeView>) -> Option<DagRunState> {
    let mut failed = false;
    for node in &def.nodes {
        let s = nodes
            .get(&node.id)
            .map(|v| v.state)
            .unwrap_or(NodeRunState::Pending);
        if !s.is_terminal() {
            return None;
        }
        failed |= matches!(
            s,
            NodeRunState::Failed | NodeRunState::UpstreamFailed | NodeRunState::Cancelled
        );
    }
    Some(if failed {
        DagRunState::Failed
    } else {
        DagRunState::Success
    })
}

/// The ids in `selected` that are not direct children of `branch` in `def`:
/// a branch may only select nodes that need it.
pub fn foreign_selections<'a>(
    def: &WorkflowDef,
    branch: &str,
    selected: &'a [String],
) -> Vec<&'a str> {
    selected
        .iter()
        .filter(|id| {
            !def.nodes
                .iter()
                .any(|n| &n.id == *id && n.needs.iter().any(|d| d == branch))
        })
        .map(String::as_str)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definitions::model::NodeDef;
    use NodeRunState::*;

    fn node(id: &str, needs: &[&str], rule: TriggerRule) -> NodeDef {
        let mut n = NodeDef::new_operator(id, "shell", serde_json::json!({"command": "true"}));
        n.needs = needs.iter().map(|s| s.to_string()).collect();
        n.trigger_rule = rule;
        n
    }

    fn workflow(nodes: Vec<NodeDef>) -> WorkflowDef {
        let mut def = WorkflowDef::new("w");
        def.nodes = nodes;
        def
    }

    /// a -> (b, c) -> d
    fn diamond() -> WorkflowDef {
        use TriggerRule::AllSuccess as R;
        workflow(vec![
            node("a", &[], R),
            node("b", &["a"], R),
            node("c", &["a"], R),
            node("d", &["b", "c"], R),
        ])
    }

    fn states(pairs: &[(&str, NodeRunState)]) -> BTreeMap<String, NodeView> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), NodeView::from(*v)))
            .collect()
    }

    #[test]
    fn roots_start_first_then_their_children_together() {
        let def = diamond();
        assert_eq!(advance(&def, &states(&[])).start, ["a"]);
        assert!(advance(&def, &states(&[("a", Running)])).is_empty());
        assert_eq!(
            advance(&def, &states(&[("a", Succeeded)])).start,
            ["b", "c"]
        );
        let s = states(&[("a", Succeeded), ("b", Succeeded), ("c", Running)]);
        assert!(advance(&def, &s).start.is_empty(), "d waits for both");
        let s = states(&[("a", Succeeded), ("b", Succeeded), ("c", Succeeded)]);
        assert_eq!(advance(&def, &s).start, ["d"]);
    }

    #[test]
    fn a_failure_reaches_the_descendants_one_level_at_a_time() {
        let def = diamond();
        let s = states(&[("a", Failed)]);
        assert_eq!(advance(&def, &s).upstream_failed, ["b", "c"]);
        let s = states(&[("a", Failed), ("b", UpstreamFailed), ("c", UpstreamFailed)]);
        assert_eq!(advance(&def, &s).upstream_failed, ["d"]);
    }

    #[test]
    fn each_trigger_rule() {
        use TriggerRule::*;
        let cases: &[(TriggerRule, &[NodeRunState], Decision)] = &[
            (AllSuccess, &[Succeeded, Skipped], Decision::Start),
            (AllSuccess, &[Skipped, Skipped], Decision::Skipped),
            (AllSuccess, &[Succeeded, Failed], Decision::UpstreamFailed),
            (
                AllSuccess,
                &[Succeeded, Cancelled],
                Decision::UpstreamFailed,
            ),
            (AllDone, &[Failed, Skipped], Decision::Start),
            (AllDone, &[UpstreamFailed], Decision::Start),
            (OneSuccess, &[Failed, Succeeded], Decision::Start),
            (OneSuccess, &[Failed, Skipped], Decision::UpstreamFailed),
            (OneSuccess, &[Skipped], Decision::Skipped),
            (OneFailed, &[Succeeded, Failed], Decision::Start),
            (OneFailed, &[Succeeded, UpstreamFailed], Decision::Start),
            (OneFailed, &[Succeeded, Succeeded], Decision::Skipped),
        ];
        for (rule, deps, want) in cases {
            assert_eq!(decide(*rule, deps), *want, "{rule:?} {deps:?}");
        }
    }

    #[test]
    fn a_rule_waits_for_every_dependency() {
        use TriggerRule::*;
        let def = workflow(vec![
            node("a", &[], AllSuccess),
            node("b", &[], AllSuccess),
            node("any", &["a", "b"], OneSuccess),
        ]);
        let s = states(&[("a", Succeeded), ("b", Running)]);
        assert!(advance(&def, &s).is_empty());
    }

    /// pick -> (x, y); x -> x2; y -> y2; (x2, y2) -> join
    fn branchy() -> WorkflowDef {
        use TriggerRule::AllSuccess as R;
        workflow(vec![
            node("pick", &[], R),
            node("x", &["pick"], R),
            node("y", &["pick"], R),
            node("x2", &["x"], R),
            node("y2", &["y"], R),
            node("join", &["x2", "y2"], R),
        ])
    }

    #[test]
    fn a_branch_skips_what_it_did_not_select_and_what_only_that_reaches() {
        let def = branchy();
        let mut s = states(&[]);
        s.insert(
            "pick".into(),
            NodeView {
                state: Succeeded,
                selected: Some(vec!["x".into()]),
            },
        );
        let step = advance(&def, &s);
        assert_eq!(
            (step.start, step.skipped),
            (vec!["x".to_string()], vec!["y".to_string()])
        );

        s.insert("x".into(), Succeeded.into());
        s.insert("y".into(), Skipped.into());
        let step = advance(&def, &s);
        assert_eq!(
            (step.start, step.skipped),
            (vec!["x2".to_string()], vec!["y2".to_string()])
        );

        // The join needs one selected and one skipped path: it runs.
        s.insert("x2".into(), Succeeded.into());
        s.insert("y2".into(), Skipped.into());
        assert_eq!(advance(&def, &s).start, ["join"]);
        s.insert("join".into(), Succeeded.into());
        assert_eq!(outcome(&def, &s), Some(DagRunState::Success));
    }

    #[test]
    fn a_branch_may_select_only_its_children() {
        let def = branchy();
        let sel = vec!["x".to_string(), "join".to_string(), "nope".to_string()];
        assert_eq!(foreign_selections(&def, "pick", &sel), ["join", "nope"]);
    }

    #[test]
    fn the_run_ends_when_every_node_is_terminal() {
        let def = diamond();
        assert_eq!(outcome(&def, &states(&[("a", Succeeded)])), None);
        let all = |s| {
            states(&[
                ("a", Succeeded),
                ("b", Succeeded),
                ("c", s),
                ("d", Succeeded),
            ])
        };
        assert_eq!(outcome(&def, &all(Succeeded)), Some(DagRunState::Success));
        assert_eq!(outcome(&def, &all(Skipped)), Some(DagRunState::Success));
        assert_eq!(outcome(&def, &all(Failed)), Some(DagRunState::Failed));
    }
}
