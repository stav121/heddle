//! Compile a [`Dag`] to a [`WorkflowDef`]: infer the dependencies from the
//! step signatures, then hand the result to the workflow file compiler, so
//! defaults, policies, operator params, cycles and diagnostics are handled
//! once for both front ends.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{json, Map, Value};
use tasklet::retry::{Backoff, Jitter};
use tasklet::step::TypeRef;

use super::{Dag, NodeKind, Run, StepFactory, WhenFn, WorkflowAttrs};
use crate::definitions::compile::{compile_with, CodeParts};
use crate::definitions::diag::Sink;
use crate::definitions::model::{EdgeDef, EdgeKind, StepDef, TriggerRule, WorkflowDef};
use crate::definitions::{Diagnostic, LoadContext};

/// A compiled code-first workflow: its definition, and the steps and
/// conditions the definition refers to by node id.
#[derive(Clone)]
pub struct CodeWorkflow {
    /// The definition, the same model a workflow file compiles to.
    pub def: WorkflowDef,
    /// A step factory per step node.
    pub steps: BTreeMap<String, StepFactory>,
    /// A condition per node that has `Node::when`.
    pub when: BTreeMap<String, WhenFn>,
    /// Where it came from, for messages: `code:<crate>`.
    pub source: String,
}

impl std::fmt::Debug for CodeWorkflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodeWorkflow")
            .field("id", &self.def.id)
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

/// The outcome of compiling one [`Dag`].
#[derive(Debug, Clone)]
pub struct CodeResult {
    /// The workflow, when there were no errors.
    pub workflow: Option<CodeWorkflow>,
    /// Errors and warnings.
    pub diagnostics: Vec<Diagnostic>,
}

/// The resource types a program provides (`serve().resource(..)`).
#[derive(Debug, Clone, Default)]
pub struct ResourceSet(Vec<TypeRef>);

impl ResourceSet {
    /// No resources.
    pub fn new() -> Self {
        ResourceSet::default()
    }

    /// The same set with `T`.
    pub fn with<T: 'static>(mut self) -> Self {
        self.insert(TypeRef::of::<T>());
        self
    }

    /// Add a type.
    pub fn insert(&mut self, t: TypeRef) {
        if !self.0.contains(&t) {
            self.0.push(t);
        }
    }

    /// Whether `t` is provided.
    pub fn contains(&self, t: &TypeRef) -> bool {
        self.0.contains(t)
    }
}

/// `alloc::vec::Vec<app::Row>` as `Vec<app::Row>`; `app::Export` as `Export`.
fn short(t: &TypeRef) -> String {
    let name = t.name();
    let (head, rest) = name.split_at(name.find('<').unwrap_or(name.len()));
    let head = head.rsplit("::").next().unwrap_or(head);
    format!("{head}{rest}")
}

/// Per step node: what it reads, modifies, writes and uses, without the
/// types no node writes (`Run`, `()`).
struct Access {
    reads: Vec<TypeRef>,
    modifies: Vec<TypeRef>,
    writes: Option<TypeRef>,
    resources: Vec<TypeRef>,
}

/// Compile `dag`. `source` names its origin in diagnostics (`code:<crate>`);
/// `resources`, when given, are checked against the steps' `Shared<T>`
/// arguments.
pub fn compile_dag(
    dag: &Dag,
    source: &str,
    ctx: &LoadContext<'_>,
    resources: Option<&ResourceSet>,
) -> CodeResult {
    let mut sink = Sink::new(source);
    let workflow = compile_inner(dag, source, ctx, resources, &mut sink);
    CodeResult {
        workflow,
        diagnostics: sink.out,
    }
}

fn compile_inner(
    dag: &Dag,
    source: &str,
    ctx: &LoadContext<'_>,
    resources: Option<&ResourceSet>,
    sink: &mut Sink<'_>,
) -> Option<CodeWorkflow> {
    let Some(attrs) = dag.attrs() else {
        sink.error(
            "missing-attributes",
            None,
            None,
            "the Dag has no workflow attributes; mark the function #[heddle::workflow(id = \"..\")] or call Dag::with_attrs",
        );
        return None;
    };
    sink.workflow = Some(attrs.id.to_string());
    let nodes = dag.nodes();
    let excluded = [TypeRef::of::<Run>(), TypeRef::of::<()>()];
    let keep = |t: &&TypeRef| !excluded.contains(t);

    // Ids first: everything after refers to nodes by id.
    let mut first_at: HashMap<&str, usize> = HashMap::new();
    for (i, n) in nodes.iter().enumerate() {
        if first_at.insert(n.id.as_str(), i).is_some() {
            sink.error(
                "duplicate-node",
                None,
                Some(&n.id),
                format!(
                    "node id `{}` is used twice; give one a distinct id with Node::from(step).id(\"..\")",
                    n.id
                ),
            );
        }
    }

    let access: Vec<Option<Access>> = nodes
        .iter()
        .map(|n| match &n.work {
            NodeKind::Step {
                signature: Some(sig),
                ..
            } => Some(Access {
                // tasklet lists a `&mut T` among the inputs too.
                reads: sig
                    .inputs()
                    .iter()
                    .filter(keep)
                    .filter(|t| !sig.modified().contains(t))
                    .copied()
                    .collect(),
                modifies: sig.modified().iter().filter(keep).copied().collect(),
                writes: sig.output().filter(|t| keep(&t)),
                resources: sig.resources().to_vec(),
            }),
            _ => None,
        })
        .collect();

    // Writers by type.
    let mut writers: HashMap<TypeRef, Vec<usize>> = HashMap::new();
    for (i, a) in access.iter().enumerate() {
        if let Some(t) = a.as_ref().and_then(|a| a.writes) {
            writers.entry(t).or_default().push(i);
        }
    }
    let mut reported = BTreeSet::new();
    for (i, a) in access.iter().enumerate() {
        let Some(t) = a.as_ref().and_then(|a| a.writes) else {
            continue;
        };
        let ws = &writers[&t];
        if ws.len() > 1 && reported.insert(t.name()) {
            let names: Vec<&str> = ws.iter().map(|&w| nodes[w].id.as_str()).collect();
            sink.error(
                "duplicate-writer",
                None,
                Some(&nodes[i].id),
                format!(
                    "{}: {} is written by {}; give one a distinct type",
                    attrs.id,
                    short(&t),
                    names.join(" and ")
                ),
            );
        }
    }

    // Value edges, then `.after` edges; each node's needs in that order.
    let mut edges: Vec<EdgeDef> = Vec::new();
    let mut needs: Vec<Vec<String>> = vec![Vec::new(); nodes.len()];
    let mut add = |needs: &mut Vec<Vec<String>>, i: usize, from: &str, edge: EdgeDef| {
        if !needs[i].iter().any(|n| n == from) {
            needs[i].push(from.to_string());
        }
        edges.push(edge);
    };
    for (i, n) in nodes.iter().enumerate() {
        if let Some(a) = &access[i] {
            for t in a.reads.iter().chain(&a.modifies) {
                let ws: Vec<usize> = writers
                    .get(t)
                    .map(|ws| ws.iter().copied().filter(|&w| w != i).collect())
                    .unwrap_or_default();
                match ws.first() {
                    None => sink.error(
                        "missing-writer",
                        None,
                        Some(&n.id),
                        format!(
                            "{}: node {} reads {}, which no node writes",
                            attrs.id,
                            n.id,
                            short(t)
                        ),
                    ),
                    Some(&w) => {
                        let from = nodes[w].id.clone();
                        add(
                            &mut needs,
                            i,
                            &from,
                            EdgeDef {
                                from: from.clone(),
                                to: n.id.clone(),
                                kind: EdgeKind::Value,
                                type_name: Some(short(t)),
                            },
                        );
                    }
                }
            }
            if let Some(set) = resources {
                for r in a.resources.iter().filter(|r| !set.contains(r)) {
                    sink.error(
                        "missing-resource",
                        None,
                        Some(&n.id),
                        format!(
                            "{}: node {} uses Shared<{}>, which serve() does not provide",
                            attrs.id,
                            n.id,
                            short(r)
                        ),
                    );
                }
            }
        }
        for target in &n.after {
            let from = resolve_after(target, nodes);
            add(
                &mut needs,
                i,
                &from,
                EdgeDef {
                    from: from.clone(),
                    to: n.id.clone(),
                    kind: EdgeKind::After,
                    type_name: None,
                },
            );
        }
        if matches!(
            n.work,
            NodeKind::Step {
                signature: None,
                ..
            }
        ) && n.after.is_empty()
        {
            sink.warn(
                "no-signature",
                None,
                Some(&n.id),
                format!(
                    "node {} has no signature; it runs as a root unless .after(..) is set",
                    n.id
                ),
            );
        }
    }
    if sink.has_errors() {
        return None;
    }

    let tree = workflow_tree(attrs, dag, &needs, sink)?;
    let mut parts = CodeParts {
        edges,
        ..CodeParts::default()
    };
    let mut steps = BTreeMap::new();
    let mut when = BTreeMap::new();
    for (i, n) in nodes.iter().enumerate() {
        if let NodeKind::Step { name, factory, .. } = &n.work {
            let a = access[i].as_ref();
            let names = |ts: Option<&Vec<TypeRef>>| -> Vec<String> {
                ts.map(|ts| ts.iter().map(|t| t.name().to_string()).collect())
                    .unwrap_or_default()
            };
            parts.steps.insert(
                n.id.clone(),
                StepDef {
                    name: name.clone(),
                    reads: names(a.map(|a| &a.reads)),
                    modifies: names(a.map(|a| &a.modifies)),
                    writes: a.and_then(|a| a.writes).map(|t| t.name().to_string()),
                    resources: names(a.map(|a| &a.resources)),
                },
            );
            steps.insert(n.id.clone(), factory.clone());
        }
        if let Some(f) = &n.when {
            parts.when_code.insert(n.id.clone());
            when.insert(n.id.clone(), f.clone());
        }
    }

    let def = compile_with(tree, "", ctx, sink, &parts)?;
    check_ordered_access(&def, nodes, &access, attrs.id, sink);
    if sink.has_errors() {
        return None;
    }
    Some(CodeWorkflow {
        def,
        steps,
        when,
        source: source.to_string(),
    })
}

/// `.after(step)` names a step; it means the node with that id, or else the
/// one node running a step of that name.
fn resolve_after(target: &str, nodes: &[super::Node]) -> String {
    if nodes.iter().any(|n| n.id == target) {
        return target.to_string();
    }
    let by_step: Vec<&super::Node> = nodes
        .iter()
        .filter(|n| matches!(&n.work, NodeKind::Step { name, .. } if name == target))
        .collect();
    match by_step.as_slice() {
        [one] => one.id.clone(),
        // Unknown or ambiguous: the file compiler reports `unknown-node`.
        _ => target.to_string(),
    }
}

/// Nodes that touch the same value, where one of them modifies it, must be
/// ordered: tasklet hands out a value through a lock that fails rather than
/// waits, so two unordered nodes would race into "already borrowed".
fn check_ordered_access(
    def: &WorkflowDef,
    nodes: &[super::Node],
    access: &[Option<Access>],
    workflow: &str,
    sink: &mut Sink<'_>,
) {
    let index: HashMap<&str, usize> = def
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.id.as_str(), i))
        .collect();
    // reach[i] = every node that i (transitively) needs.
    let mut reach: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); def.nodes.len()];
    fn visit(i: usize, def: &WorkflowDef, index: &HashMap<&str, usize>, out: &mut BTreeSet<usize>) {
        for need in &def.nodes[i].needs {
            if let Some(&j) = index.get(need.as_str()) {
                if out.insert(j) {
                    visit(j, def, index, out);
                }
            }
        }
    }
    for (i, r) in reach.iter_mut().enumerate() {
        visit(i, def, &index, r);
    }
    let ordered = |a: usize, b: usize| reach[a].contains(&b) || reach[b].contains(&a);

    // Per type: the type, and each node using it with whether it modifies it.
    type Users = (TypeRef, Vec<(usize, bool)>);
    let mut touch: BTreeMap<&'static str, Users> = BTreeMap::new();
    for (i, a) in access.iter().enumerate() {
        let Some(a) = a else { continue };
        let Some(&ni) = index.get(nodes[i].id.as_str()) else {
            continue;
        };
        for t in &a.reads {
            touch
                .entry(t.name())
                .or_insert((*t, Vec::new()))
                .1
                .push((ni, false));
        }
        for t in &a.modifies {
            touch
                .entry(t.name())
                .or_insert((*t, Vec::new()))
                .1
                .push((ni, true));
        }
    }
    for (t, users) in touch.values() {
        for (x, &(a, a_mut)) in users.iter().enumerate() {
            for &(b, b_mut) in &users[x + 1..] {
                if (a_mut || b_mut) && !ordered(a, b) {
                    let (na, nb) = (&def.nodes[a].id, &def.nodes[b].id);
                    sink.error(
                        "unordered-access",
                        None,
                        Some(nb),
                        format!(
                            "{workflow}: node {na} and node {nb} both use {} and one modifies it; order them with .after(..)",
                            short(t)
                        ),
                    );
                }
            }
        }
    }
}

/// The workflow as the tree a workflow file would parse to.
fn workflow_tree(
    a: &WorkflowAttrs,
    dag: &Dag,
    needs: &[Vec<String>],
    sink: &mut Sink<'_>,
) -> Option<Value> {
    let mut w = Map::new();
    let mut put = |k: &str, v: Option<Value>| {
        if let Some(v) = v {
            w.insert(k.to_string(), v);
        }
    };
    put("id", Some(json!(a.id)));
    put("name", a.name.map(|v| json!(v)));
    put("description", a.description.map(|v| json!(v)));
    put("tags", Some(json!(a.tags)));
    let schedules: Vec<Value> = [
        a.schedule.map(|c| json!(c)),
        a.every.map(|e| json!({ "every": e })),
        a.daily_at.map(|d| json!({ "daily_at": d })),
        a.hourly_at.map(|m| json!({ "hourly_at": m })),
        a.manual.then(|| json!("manual")),
    ]
    .into_iter()
    .flatten()
    .collect();
    if schedules.len() > 1 {
        sink.error(
            "schedule",
            None,
            None,
            "set one of schedule, every, daily_at, hourly_at and manual",
        );
        return None;
    }
    put("schedule", schedules.into_iter().next());
    put("timezone", a.timezone.map(|v| json!(v)));
    put("enabled", a.enabled.map(|v| json!(v)));
    put("catchup", a.catchup.map(|v| json!(v)));
    put("max_active_runs", a.max_active_runs.map(|v| json!(v)));
    put("overlap", a.overlap.map(|v| json!(v)));
    put("timeout", a.timeout.map(|v| json!(v)));
    put("resume_policy", a.resume_policy.map(|v| json!(v)));

    let mut params = Map::new();
    for (name, text) in a.params {
        match serde_json::from_str::<Value>(text) {
            Ok(v) => {
                params.insert(name.to_string(), v);
            }
            Err(e) => sink.error(
                "structure",
                None,
                None,
                format!("param `{name}` is not a JSON value: {e}"),
            ),
        }
    }
    put("params", Some(Value::Object(params)));

    let mut defaults = Map::new();
    let mut def = |k: &str, v: Option<Value>| {
        if let Some(v) = v {
            defaults.insert(k.to_string(), v);
        }
    };
    def("retries", a.retries.map(|v| json!(v)));
    def("retry_delay", a.retry_delay.map(|v| json!(v)));
    def("retry_backoff", a.retry_backoff.map(|v| json!(v)));
    def("retry_max_delay", a.retry_max_delay.map(|v| json!(v)));
    def("retry_jitter", a.retry_jitter.map(|v| json!(v)));
    def("timeout", a.node_timeout.map(|v| json!(v)));
    def("pool", a.pool.map(|v| json!(v)));
    put("defaults", Some(Value::Object(defaults)));

    let nodes: Vec<Value> = dag
        .nodes()
        .iter()
        .zip(needs)
        .map(|(n, needs)| node_tree(n, needs))
        .collect();
    put("nodes", Some(Value::Array(nodes)));
    Some(Value::Object(w))
}

/// A step's duration in whole seconds, rounded up: the workflow model counts
/// seconds, and a sub-second timeout must not become zero.
fn secs(d: std::time::Duration) -> Value {
    json!(d.as_millis().div_ceil(1000) as u64)
}

fn node_tree(n: &super::Node, needs: &[String]) -> Value {
    let mut o = Map::new();
    o.insert("id".into(), json!(n.id));
    o.insert("needs".into(), json!(needs));
    let mut put = |k: &str, v: Option<Value>| {
        if let Some(v) = v {
            o.insert(k.to_string(), v);
        }
    };
    put("description", n.description.as_ref().map(|v| json!(v)));
    put("pool", n.pool.as_ref().map(|v| json!(v)));
    put("timeout", n.timeout.as_ref().map(|v| json!(v)));
    put("retries", n.retries.map(|v| json!(v)));
    put("retry_delay", n.retry_delay.as_ref().map(|v| json!(v)));
    put(
        "trigger_rule",
        n.trigger_rule.map(|r| {
            json!(match r {
                TriggerRule::AllSuccess => "all_success",
                TriggerRule::AllDone => "all_done",
                TriggerRule::OneSuccess => "one_success",
                TriggerRule::OneFailed => "one_failed",
            })
        }),
    );
    match &n.work {
        NodeKind::Op { kind, params, conn } => {
            put("operator", Some(json!(kind)));
            put("params", Some(params.clone()));
            put("conn", conn.clone());
        }
        NodeKind::Step { config, .. } => {
            put("operator", Some(json!("")));
            // The step's own settings win over the node's and the workflow's.
            if let Some(t) = config.timeout_value() {
                put("timeout", Some(secs(t)));
            }
            if let Some(p) = config.retry_value() {
                put("retries", Some(json!(p.max_retries)));
                let (delay, backoff, max) = match &p.backoff {
                    Backoff::Fixed(d) => (*d, "fixed", None),
                    Backoff::Exponential { base, max, .. } => (*base, "exponential", *max),
                };
                put("retry_delay", Some(secs(delay)));
                put("retry_backoff", Some(json!(backoff)));
                put("retry_max_delay", max.map(secs));
                put(
                    "retry_jitter",
                    Some(json!(match p.jitter {
                        Jitter::Full => "full",
                        Jitter::Equal => "equal",
                        _ => "none",
                    })),
                );
            }
        }
    }
    Value::Object(o)
}

#[cfg(test)]
mod tests;
