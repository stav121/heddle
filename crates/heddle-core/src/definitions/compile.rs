//! Compile one parsed workflow file into a [`WorkflowDef`], reporting every
//! rule in `WORKFLOW_SPEC.md` section 9 that it breaks.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use heddle_sdk::{Connections, NodeShape, Registry};
use serde::Deserialize;
use serde_json::Value;

use super::diag::Sink;
use super::expr;
use super::model::*;
use super::source::Locator;
use super::values::{parse_duration, parse_schedule};
use crate::server_config::ServerConfig;

/// Everything a file is checked against.
pub struct LoadContext<'a> {
    /// Operators linked into this binary.
    pub registry: &'a Registry,
    /// Pools, variables, connections and expression settings.
    pub server: &'a ServerConfig,
    /// "Now", for schedules that must have an upcoming slot.
    pub now: DateTime<Utc>,
}

// ---- raw shapes, as written --------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkflow {
    id: String,
    name: Option<String>,
    description: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    schedule: Option<Value>,
    timezone: Option<String>,
    enabled: Option<bool>,
    catchup: Option<bool>,
    max_active_runs: Option<u32>,
    overlap: Option<String>,
    timeout: Option<Value>,
    resume_policy: Option<String>,
    #[serde(default)]
    params: BTreeMap<String, Value>,
    #[serde(default)]
    defaults: RawPolicy,
    #[serde(default)]
    nodes: Vec<RawNode>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPolicy {
    retries: Option<u32>,
    retry_delay: Option<Value>,
    retry_backoff: Option<String>,
    retry_max_delay: Option<Value>,
    retry_jitter: Option<String>,
    timeout: Option<Value>,
    pool: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNode {
    id: String,
    operator: String,
    description: Option<String>,
    #[serde(default)]
    needs: Vec<String>,
    conn: Option<Value>,
    when: Option<Value>,
    trigger_rule: Option<String>,
    #[serde(flatten)]
    policy: RawNodePolicy,
    #[serde(default = "empty_object")]
    params: Value,
}

// Separate from RawPolicy because `flatten` and `deny_unknown_fields` do not
// combine; unknown node keys are checked by hand in `unknown_node_keys`.
#[derive(Default, Deserialize)]
struct RawNodePolicy {
    retries: Option<u32>,
    retry_delay: Option<Value>,
    retry_backoff: Option<String>,
    retry_max_delay: Option<Value>,
    retry_jitter: Option<String>,
    timeout: Option<Value>,
    pool: Option<String>,
}

const NODE_KEYS: [&str; 15] = [
    "id",
    "operator",
    "description",
    "needs",
    "conn",
    "pool",
    "when",
    "trigger_rule",
    "retries",
    "retry_delay",
    "retry_backoff",
    "retry_max_delay",
    "retry_jitter",
    "timeout",
    "params",
];

fn empty_object() -> Value {
    Value::Object(Default::default())
}

// ---- ids ---------------------------------------------------------------------

/// `[a-z][a-z0-9_.-]{0,63}`.
pub fn valid_workflow_id(id: &str) -> bool {
    valid_id(id, |c| {
        c.is_ascii_lowercase() || c.is_ascii_digit() || "_.-".contains(c)
    })
}

/// `[a-z][a-z0-9_]{0,63}`: node ids appear in expressions as `nodes.<id>`.
pub fn valid_node_id(id: &str) -> bool {
    valid_id(id, |c| {
        c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'
    })
}

fn valid_id(id: &str, rest: impl Fn(char) -> bool) -> bool {
    let mut chars = id.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase()) && id.len() <= 64 && chars.all(rest)
}

// ---- compile -------------------------------------------------------------------

/// Compile `tree` (one file) into a workflow, pushing diagnostics into `sink`.
/// Returns `None` when any error was found.
/// What a code-first workflow adds to the tree the file compiler reads: the
/// nodes that are Rust steps, the nodes with a Rust `when`, and the edges
/// inference found.
#[derive(Default)]
pub(crate) struct CodeParts {
    pub(crate) steps: BTreeMap<String, StepDef>,
    pub(crate) when_code: BTreeSet<String>,
    pub(crate) edges: Vec<EdgeDef>,
}

pub(crate) fn compile(
    tree: Value,
    text: &str,
    ctx: &LoadContext<'_>,
    sink: &mut Sink<'_>,
) -> Option<WorkflowDef> {
    compile_with(tree, text, ctx, sink, &CodeParts::default())
}

/// [`compile`] for a code-first workflow: step nodes (whose `operator` is
/// empty in `tree`) skip the operator checks and become [`NodeWork::Step`].
pub(crate) fn compile_with(
    tree: Value,
    text: &str,
    ctx: &LoadContext<'_>,
    sink: &mut Sink<'_>,
    code: &CodeParts,
) -> Option<WorkflowDef> {
    let loc = Locator::new(text);

    // Unknown keys inside nodes, which `flatten` cannot reject for us.
    if let Some(nodes) = tree.get("nodes").and_then(Value::as_array) {
        for node in nodes {
            if let Some(obj) = node.as_object() {
                let id = obj.get("id").and_then(Value::as_str);
                for key in obj.keys().filter(|k| !NODE_KEYS.contains(&k.as_str())) {
                    let line = id.and_then(|id| loc.node_key(id, key));
                    sink.error(
                        "unknown-field",
                        line,
                        id,
                        format!(
                            "unknown node field `{key}`; operator parameters go under `params`"
                        ),
                    );
                }
            }
        }
    }

    // Those findings carry the field's line; serde would repeat them at the
    // node's line.
    if sink.has_errors() {
        return None;
    }

    let raw: RawWorkflow = match serde_path_to_error::deserialize(tree) {
        Ok(raw) => raw,
        Err(e) => {
            let path = e.path().to_string();
            let (line, node) = locate_path(&path, text, &loc);
            let rule = if e.inner().to_string().starts_with("unknown field") {
                "unknown-field"
            } else {
                "structure"
            };
            sink.error(
                rule,
                line,
                node.as_deref(),
                format!("{path}: {}", e.inner()),
            );
            return None;
        }
    };
    sink.workflow = Some(raw.id.clone());

    if !valid_workflow_id(&raw.id) {
        sink.error(
            "invalid-id",
            loc.key("id"),
            None,
            format!(
                "workflow id `{}` must match [a-z][a-z0-9_.-]{{0,63}}",
                raw.id
            ),
        );
    }

    let timezone = match raw.timezone.as_deref() {
        None => Tz::UTC,
        Some(name) => name.parse::<Tz>().unwrap_or_else(|_| {
            sink.error(
                "timezone",
                loc.key("timezone"),
                None,
                format!("unknown timezone `{name}`; use an IANA name such as Europe/Athens"),
            );
            Tz::UTC
        }),
    };

    let schedule = match &raw.schedule {
        None => {
            sink.warn(
                "no-schedule",
                loc.key("id"),
                None,
                "no schedule; the workflow runs only when triggered. Write `schedule: manual` to say so",
            );
            Schedule::Manual
        }
        Some(v) => match parse_schedule(v, timezone, ctx.now) {
            Ok((s, warning)) => {
                if let Some(w) = warning {
                    sink.warn("schedule-past", loc.key("schedule"), None, w);
                }
                s
            }
            Err(e) => {
                sink.error("schedule", loc.key("schedule"), None, e);
                Schedule::Manual
            }
        },
    };

    let max_active_runs = raw.max_active_runs.unwrap_or(1);
    if max_active_runs == 0 {
        sink.error(
            "max-active-runs",
            loc.key("max_active_runs"),
            None,
            "max_active_runs must be at least 1",
        );
    } else if max_active_runs > 1 {
        sink.warn(
            "max-active-runs",
            loc.key("max_active_runs"),
            None,
            "max_active_runs above 1 is enforced by the coordinator, not the kernel: excess slots are dropped and recorded rather than queued (ADR-010)",
        );
    }

    let overlap = enum_value(
        raw.overlap.as_deref(),
        &[("skip", Overlap::Skip), ("queue", Overlap::Queue)],
        Overlap::Skip,
        "overlap",
        loc.key("overlap"),
        None,
        sink,
    );
    let resume_policy = enum_value(
        raw.resume_policy.as_deref(),
        &[
            ("fail", ResumePolicy::Fail),
            ("retry_from_failed", ResumePolicy::RetryFromFailed),
            ("rerun", ResumePolicy::Rerun),
        ],
        ResumePolicy::RetryFromFailed,
        "resume_policy",
        loc.key("resume_policy"),
        None,
        sink,
    );
    let timeout = duration_field(
        raw.timeout.as_ref(),
        "timeout",
        loc.key("timeout"),
        None,
        sink,
    );

    // Workflow params may use run.* and the rest, but never other nodes.
    for (name, value) in &raw.params {
        check_value_expressions(
            value,
            None,
            &raw,
            ctx,
            &BTreeSet::new(),
            loc.key("params"),
            sink,
            &format!("params.{name}"),
        );
    }

    let defaults = &raw.defaults;
    let mut node_ids = HashMap::new();
    for (i, n) in raw.nodes.iter().enumerate() {
        if node_ids.insert(n.id.as_str(), i).is_some() {
            sink.error(
                "duplicate-node",
                loc.node(&n.id),
                Some(&n.id),
                format!("node id `{}` is used twice", n.id),
            );
        }
        if !valid_node_id(&n.id) {
            sink.error(
                "invalid-id",
                loc.node(&n.id),
                Some(&n.id),
                format!(
                    "node id `{}` must match [a-z][a-z0-9_]{{0,63}} (it is used as nodes.<id> in expressions)",
                    n.id
                ),
            );
        }
    }

    // Dependencies: unknown names, then cycles.
    for n in &raw.nodes {
        for need in &n.needs {
            if !node_ids.contains_key(need.as_str()) {
                sink.error(
                    "unknown-node",
                    loc.node_key(&n.id, "needs"),
                    Some(&n.id),
                    format!("needs unknown node `{need}`"),
                );
            } else if need == &n.id {
                sink.error(
                    "cycle",
                    loc.node_key(&n.id, "needs"),
                    Some(&n.id),
                    "a node cannot need itself",
                );
            }
        }
    }
    let cycle = find_cycle(&raw.nodes);
    if let Some(path) = &cycle {
        sink.error(
            "cycle",
            loc.node(&path[0]),
            Some(&path[0]),
            format!("dependency cycle: {}", path.join(" -> ")),
        );
    }
    let ancestors = if cycle.is_none() {
        ancestors(&raw.nodes)
    } else {
        HashMap::new()
    };
    let dependents = dependents(&raw.nodes);

    let mut nodes = Vec::with_capacity(raw.nodes.len());
    for n in &raw.nodes {
        let id = n.id.as_str();
        let at = |key: &str| loc.node_key(id, key);

        let step = code.steps.get(id);
        // Operator and params.
        match ctx.registry.list().find(|o| o.kind == n.operator) {
            _ if step.is_some() => {}
            None => sink.error(
                "unknown-operator",
                at("operator"),
                Some(id),
                format!(
                    "unknown operator `{}`; `heddle operators` lists the registered ones",
                    n.operator
                ),
            ),
            Some(info) => {
                check_params(
                    &n.params,
                    &info.params_schema,
                    &n.operator,
                    ctx.registry,
                    // Validation has no live connections, so an operator
                    // that needs one cannot be built here; its params are
                    // still checked against the schema.
                    info.connections.iter().all(|slot| !slot.required),
                    at("params"),
                    id,
                    sink,
                );
                if info.shape == NodeShape::Branch {
                    check_branch(n, dependents.get(id), at("params"), sink);
                }
            }
        }
        if n.operator.starts_with("sql.") {
            check_sql(&n.params, at("params"), id, sink);
        }

        // Connections, pools.
        let conn = n
            .conn
            .as_ref()
            .and_then(|c| conn_binding(c, at("conn"), id, sink));
        if let Some(c) = &conn {
            for name in c.names() {
                if !ctx.server.connections.contains_key(name) {
                    sink.error(
                        "unknown-connection",
                        at("conn"),
                        Some(id),
                        format!(
                            "unknown connection `{name}`; connections are defined in heddle.toml"
                        ),
                    );
                }
            }
        }
        if let Some(info) = ctx.registry.list().find(|o| o.kind == n.operator) {
            check_slots(info, conn.as_ref(), ctx, at("conn"), id, sink);
        }
        let pool = n.policy.pool.clone().or_else(|| defaults.pool.clone());
        if let Some(p) = &pool {
            if !ctx.server.pools.contains_key(p) {
                sink.error(
                    "unknown-pool",
                    at("pool"),
                    Some(id),
                    format!("unknown pool `{p}`; pools are defined in heddle.toml"),
                );
            }
        }

        // Expressions in params, conn and when.
        let anc = ancestors.get(id).cloned().unwrap_or_default();
        check_value_expressions(
            &n.params,
            Some(id),
            &raw,
            ctx,
            &anc,
            at("params"),
            sink,
            "params",
        );
        if let Some(c) = &n.conn {
            check_value_expressions(c, Some(id), &raw, ctx, &anc, at("conn"), sink, "conn");
        }
        let when = match &n.when {
            None if code.when_code.contains(id) => Some(When::Code),
            None => None,
            Some(Value::Bool(b)) => Some(When::Literal(*b)),
            Some(Value::String(s)) => {
                let exprs = if s.contains("${") {
                    None
                } else {
                    Some(s.as_str())
                };
                match exprs {
                    Some(e) => check_expression(e, Some(id), &raw, ctx, &anc, at("when"), sink),
                    None => check_value_expressions(
                        &Value::String(s.clone()),
                        Some(id),
                        &raw,
                        ctx,
                        &anc,
                        at("when"),
                        sink,
                        "when",
                    ),
                }
                Some(When::Expr(s.clone()))
            }
            Some(other) => {
                sink.error(
                    "structure",
                    at("when"),
                    Some(id),
                    format!("when `{other}` must be a boolean or an expression string"),
                );
                None
            }
        };

        let trigger_rule = enum_value(
            n.trigger_rule.as_deref(),
            &[
                ("all_success", TriggerRule::AllSuccess),
                ("all_done", TriggerRule::AllDone),
                ("one_success", TriggerRule::OneSuccess),
                ("one_failed", TriggerRule::OneFailed),
            ],
            TriggerRule::AllSuccess,
            "trigger_rule",
            at("trigger_rule"),
            Some(id),
            sink,
        );

        let p = &n.policy;
        let retries = p.retries.or(defaults.retries).unwrap_or(0);
        let retry = RetryDef {
            retries,
            delay: duration_field(
                p.retry_delay.as_ref().or(defaults.retry_delay.as_ref()),
                "retry_delay",
                at("retry_delay"),
                Some(id),
                sink,
            )
            .unwrap_or(Duration::from_secs(30)),
            backoff: enum_value(
                p.retry_backoff
                    .as_deref()
                    .or(defaults.retry_backoff.as_deref()),
                &[
                    ("fixed", Backoff::Fixed),
                    ("exponential", Backoff::Exponential),
                ],
                Backoff::Exponential,
                "retry_backoff",
                at("retry_backoff"),
                Some(id),
                sink,
            ),
            max_delay: duration_field(
                p.retry_max_delay
                    .as_ref()
                    .or(defaults.retry_max_delay.as_ref()),
                "retry_max_delay",
                at("retry_max_delay"),
                Some(id),
                sink,
            ),
            jitter: enum_value(
                p.retry_jitter
                    .as_deref()
                    .or(defaults.retry_jitter.as_deref()),
                &[
                    ("none", Jitter::None),
                    ("full", Jitter::Full),
                    ("equal", Jitter::Equal),
                ],
                Jitter::None,
                "retry_jitter",
                at("retry_jitter"),
                Some(id),
                sink,
            ),
        };
        let node_timeout = duration_field(
            p.timeout.as_ref().or(defaults.timeout.as_ref()),
            "timeout",
            at("timeout"),
            Some(id),
            sink,
        );
        if retries > 0 && node_timeout.is_none() {
            sink.warn(
                "retries-without-timeout",
                at("retries"),
                Some(id),
                "the node retries but has no timeout, so a hung attempt is never retried",
            );
        }

        nodes.push(NodeDef {
            id: n.id.clone(),
            work: match step {
                Some(st) => NodeWork::Step(st.clone()),
                None => NodeWork::Operator {
                    kind: n.operator.clone(),
                    params: n.params.clone(),
                },
            },
            description: n.description.clone(),
            needs: n.needs.clone(),
            conn,
            pool,
            when,
            trigger_rule,
            retry,
            timeout: node_timeout,
        });
    }

    if sink.has_errors() {
        return None;
    }
    Some(WorkflowDef {
        name: raw.name.clone().unwrap_or_else(|| raw.id.clone()),
        id: raw.id,
        description: raw.description,
        tags: raw.tags,
        schedule,
        timezone,
        enabled: raw.enabled.unwrap_or(true),
        catchup: raw.catchup.unwrap_or(false),
        max_active_runs,
        overlap,
        timeout,
        resume_policy,
        params: raw.params,
        nodes,
        edges: code.edges.clone(),
    })
}

/// A serde path such as `nodes[2].retries` to a line and node id.
fn locate_path(path: &str, text: &str, loc: &Locator<'_>) -> (Option<usize>, Option<String>) {
    if let Some(rest) = path.strip_prefix("nodes[") {
        let idx: Option<usize> = rest.split(']').next().and_then(|s| s.parse().ok());
        let key = rest
            .split("].")
            .nth(1)
            .map(|k| k.split(['.', '[']).next().unwrap_or(k));
        // Find the idx-th node id line.
        let ids: Vec<&str> = text
            .lines()
            .filter_map(|l| {
                let t = l.trim_start().trim_start_matches("- ");
                let v = t.strip_prefix("id")?.trim_start();
                let v = v.strip_prefix(':').or_else(|| v.strip_prefix('='))?;
                Some(v.split('#').next()?.trim().trim_matches(['"', '\'']))
            })
            .collect();
        // The workflow id is the first `id` line; nodes follow.
        let node = idx.and_then(|i| ids.get(i + 1).map(|s| s.to_string()));
        let line = match (&node, key) {
            (Some(n), Some(k)) => loc.node_key(n, k),
            (Some(n), None) => loc.node(n),
            _ => None,
        };
        return (line, node);
    }
    let key = path.split(['.', '[']).next().unwrap_or(path);
    (loc.key(key), None)
}

#[allow(clippy::too_many_arguments)]
fn enum_value<T: Copy>(
    raw: Option<&str>,
    options: &[(&str, T)],
    default: T,
    field: &str,
    line: Option<usize>,
    node: Option<&str>,
    sink: &mut Sink<'_>,
) -> T {
    let Some(raw) = raw else { return default };
    match options.iter().find(|(name, _)| *name == raw) {
        Some((_, v)) => *v,
        None => {
            let names: Vec<_> = options.iter().map(|(n, _)| *n).collect();
            sink.error(
                "invalid-value",
                line,
                node,
                format!("{field} `{raw}` must be one of {}", names.join(", ")),
            );
            default
        }
    }
}

fn duration_field(
    v: Option<&Value>,
    field: &str,
    line: Option<usize>,
    node: Option<&str>,
    sink: &mut Sink<'_>,
) -> Option<Duration> {
    let v = v?;
    match parse_duration(v) {
        Ok(d) => Some(d),
        Err(e) => {
            sink.error("duration", line, node, format!("{field}: {e}"));
            None
        }
    }
}

fn conn_binding(
    v: &Value,
    line: Option<usize>,
    node: &str,
    sink: &mut Sink<'_>,
) -> Option<ConnBinding> {
    match v {
        Value::String(s) => Some(ConnBinding::Default(s.clone())),
        Value::Object(map) => {
            let mut slots = BTreeMap::new();
            for (slot, name) in map {
                match name.as_str() {
                    Some(n) => {
                        slots.insert(slot.clone(), n.to_string());
                    }
                    None => sink.error(
                        "structure",
                        line,
                        Some(node),
                        format!("conn.{slot} must be a connection name"),
                    ),
                }
            }
            Some(ConnBinding::Slots(slots))
        }
        other => {
            sink.error(
                "structure",
                line,
                Some(node),
                format!("conn `{other}` must be a connection name or a map of slot to name"),
            );
            None
        }
    }
}

/// The node's `conn` against the operator's connection slots: every required
/// slot is bound, every bound slot exists, and each bound connection is of a
/// kind the slot accepts.
fn check_slots(
    info: &heddle_sdk::OperatorInfo,
    conn: Option<&ConnBinding>,
    ctx: &LoadContext<'_>,
    line: Option<usize>,
    node: &str,
    sink: &mut Sink<'_>,
) {
    let kind = info.kind;
    let bound: Vec<(&str, &str)> = match conn {
        None => Vec::new(),
        Some(ConnBinding::Default(name)) => vec![("default", name.as_str())],
        Some(ConnBinding::Slots(map)) => {
            map.iter().map(|(s, n)| (s.as_str(), n.as_str())).collect()
        }
    };
    let describe =
        |slot: &heddle_sdk::ConnSlot| format!("`{}` ({})", slot.name, slot.kinds.join(" or "));
    for slot in info.connections.iter().filter(|s| s.required) {
        if !bound.iter().any(|(s, _)| *s == slot.name) {
            let how = if slot.name == "default" {
                "set `conn: <name>`".to_string()
            } else {
                format!("set `conn: {{ {}: <name> }}`", slot.name)
            };
            sink.error(
                "missing-connection",
                line,
                Some(node),
                format!(
                    "operator `{kind}` needs a connection for slot {}; {how}",
                    describe(slot)
                ),
            );
        }
    }
    for (slot_name, conn_name) in bound {
        let Some(slot) = info.connections.iter().find(|s| s.name == slot_name) else {
            let msg = if info.connections.is_empty() {
                format!("operator `{kind}` takes no connection; remove `conn`")
            } else {
                let slots: Vec<String> = info.connections.iter().map(describe).collect();
                format!(
                    "operator `{kind}` has no connection slot `{slot_name}`; its slots are {}",
                    slots.join(", ")
                )
            };
            sink.error("connection-slot", line, Some(node), msg);
            continue;
        };
        // Unknown names are reported as unknown-connection already.
        if let Some(c) = ctx.server.connections.get(conn_name) {
            if !slot.kinds.contains(&c.kind.as_str()) {
                sink.error(
                    "connection-kind",
                    line,
                    Some(node),
                    format!(
                        "connection `{conn_name}` is of kind `{}`; operator `{kind}` slot `{}` takes {}",
                        c.kind,
                        slot.name,
                        slot.kinds.join(" or ")
                    ),
                );
            }
        }
    }
}

/// Validate params against the operator's JSON Schema. A value that is an
/// expression is not checked against the schema, because its type is only
/// known once it is evaluated. Params without any expression are also given
/// to the operator's `build`, which catches checks the schema cannot express.
#[allow(clippy::too_many_arguments)]
fn check_params(
    params: &Value,
    schema: &Value,
    kind: &str,
    registry: &Registry,
    try_build: bool,
    line: Option<usize>,
    node: &str,
    sink: &mut Sink<'_>,
) {
    let validator = match jsonschema::validator_for(schema) {
        Ok(v) => v,
        Err(e) => {
            sink.error(
                "params-schema",
                line,
                Some(node),
                format!("operator `{kind}` has an invalid params schema: {e}"),
            );
            return;
        }
    };
    let mut schema_ok = true;
    for err in validator.iter_errors(params) {
        let instance = params.pointer(err.instance_path().as_str());
        if instance
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("${"))
        {
            continue;
        }
        schema_ok = false;
        let at = err.instance_path().to_string();
        let at = if at.is_empty() {
            String::new()
        } else {
            format!("params{} ", at.replace('/', "."))
        };
        sink.error("params-schema", line, Some(node), format!("{at}{err}"));
    }
    if try_build && schema_ok && !contains_expression(params) {
        if let Err(e) = registry.build(kind, params.clone(), &Connections::none()) {
            sink.error("params-build", line, Some(node), e.to_string());
        }
    }
}

fn contains_expression(v: &Value) -> bool {
    match v {
        Value::String(s) => s.contains("${"),
        Value::Array(a) => a.iter().any(contains_expression),
        Value::Object(o) => o.values().any(contains_expression),
        _ => false,
    }
}

/// SQL text never contains `${ }`, and every `:name` has a `bind` entry.
fn check_sql(params: &Value, line: Option<usize>, node: &str, sink: &mut Sink<'_>) {
    let Some(sql) = params.get("sql").and_then(Value::as_str) else {
        return;
    };
    if sql.contains("${") {
        sink.error(
            "sql-interpolation",
            line,
            Some(node),
            "${ } is not allowed in sql; write :name in the SQL and put the value under bind",
        );
    }
    let bind = params.get("bind").and_then(Value::as_object);
    match heddle_sdk::sql::placeholders(sql) {
        Err(e) => sink.error("sql-syntax", line, Some(node), format!("sql: {e}")),
        Ok(found) => {
            let used: BTreeSet<&str> = found.iter().map(|p| p.name.as_str()).collect();
            for name in &used {
                if !bind.is_some_and(|b| b.contains_key(*name)) {
                    sink.error(
                        "sql-unbound",
                        line,
                        Some(node),
                        format!("sql uses :{name} but bind has no `{name}`"),
                    );
                }
            }
            for name in bind.into_iter().flat_map(|b| b.keys()) {
                if !used.contains(name.as_str()) {
                    sink.warn(
                        "sql-unused-bind",
                        line,
                        Some(node),
                        format!("bind `{name}` is not used in sql"),
                    );
                }
            }
        }
    }
}

/// A branch selects among the nodes that need it directly.
fn check_branch(
    n: &RawNode,
    dependents: Option<&Vec<String>>,
    line: Option<usize>,
    sink: &mut Sink<'_>,
) {
    let deps = dependents.cloned().unwrap_or_default();
    if deps.is_empty() {
        sink.error(
            "branch-no-dependents",
            line,
            Some(&n.id),
            "a branch node needs at least one node that lists it in `needs`",
        );
        return;
    }
    let literal: Vec<&str> = match n.params.get("select") {
        Some(Value::String(s)) if !s.contains("${") => vec![s.as_str()],
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .filter(|s| !s.contains("${"))
            .collect(),
        _ => Vec::new(),
    };
    for s in literal {
        if !deps.iter().any(|d| d == s) {
            sink.error(
                "branch-select",
                line,
                Some(&n.id),
                format!(
                    "select `{s}` is not one of the nodes that need this branch ({})",
                    deps.join(", ")
                ),
            );
        }
    }
}

/// Walk every string in `v`, checking its `${ }` expressions.
#[allow(clippy::too_many_arguments)]
fn check_value_expressions(
    v: &Value,
    node: Option<&str>,
    wf: &RawWorkflow,
    ctx: &LoadContext<'_>,
    ancestors: &BTreeSet<String>,
    line: Option<usize>,
    sink: &mut Sink<'_>,
    field: &str,
) {
    match v {
        Value::String(s) => match expr::find_expressions(s) {
            Err(e) => sink.error("expression-parse", line, node, format!("{field}: {e}")),
            Ok(found) => {
                for e in found {
                    check_expression(e, node, wf, ctx, ancestors, line, sink);
                }
            }
        },
        Value::Array(a) => {
            for (i, item) in a.iter().enumerate() {
                check_value_expressions(
                    item,
                    node,
                    wf,
                    ctx,
                    ancestors,
                    line,
                    sink,
                    &format!("{field}[{i}]"),
                );
            }
        }
        Value::Object(o) => {
            for (k, item) in o {
                check_value_expressions(
                    item,
                    node,
                    wf,
                    ctx,
                    ancestors,
                    line,
                    sink,
                    &format!("{field}.{k}"),
                );
            }
        }
        _ => {}
    }
}

const RUN_FIELDS: [&str; 8] = [
    "id",
    "date",
    "logical_date",
    "prev_date",
    "next_date",
    "workflow",
    "manual",
    "dir",
];
const NODE_FIELDS: [&str; 2] = ["id", "attempt"];
const CONN_FIELDS: [&str; 4] = ["host", "port", "database", "user"];

/// Check one expression's syntax and the names it reads.
fn check_expression(
    e: &str,
    node: Option<&str>,
    wf: &RawWorkflow,
    ctx: &LoadContext<'_>,
    ancestors: &BTreeSet<String>,
    line: Option<usize>,
    sink: &mut Sink<'_>,
) {
    if let Err(msg) = expr::check_syntax(e) {
        sink.error("expression-parse", line, node, msg);
        return;
    }
    for r in expr::references(e) {
        let first = r.path.first().map(String::as_str);
        let problem = match (r.root.as_str(), first) {
            ("run", Some(f)) if RUN_FIELDS.contains(&f) => None,
            ("run", _) => Some(format!(
                "`{r}` is not a run field; available: run.{}",
                RUN_FIELDS.join(", run.")
            )),
            ("node", Some(f)) if NODE_FIELDS.contains(&f) && node.is_some() => None,
            ("node", _) if node.is_none() => Some(format!("`{r}` is only available inside a node")),
            ("node", _) => Some(format!(
                "`{r}` is not a node field; available: node.id, node.attempt"
            )),
            ("params", Some(p)) if wf.params.contains_key(p) => None,
            ("params", _) => Some(format!(
                "`{r}` is not a workflow param; declare it under `params`"
            )),
            ("vars", Some(v)) if ctx.server.variables.contains_key(v) => None,
            ("vars", _) => Some(format!(
                "`{r}` is not a variable in heddle.toml [variables]"
            )),
            ("conns", Some(c)) if !ctx.server.connections.contains_key(c) => {
                Some(format!("`{r}`: unknown connection `{c}`"))
            }
            ("conns", Some(_)) => match r.path.get(1) {
                Some(f) if CONN_FIELDS.contains(&f.as_str()) => None,
                _ => Some(format!(
                    "`{r}`: connections expose only {}",
                    CONN_FIELDS.join(", ")
                )),
            },
            ("conns", None) => Some(format!("`{r}` needs a connection name and a field")),
            ("nodes", _) if node.is_none() => {
                Some(format!("`{r}`: workflow params cannot read node outputs"))
            }
            ("nodes", Some(id)) if !wf.nodes.iter().any(|n| n.id == id) => {
                Some(format!("`{r}`: unknown node `{id}`"))
            }
            ("nodes", Some(id)) if !ancestors.contains(id) => {
                sink.error(
                    "not-ancestor",
                    line,
                    node,
                    format!("`{r}`: node `{id}` is not upstream of this node; add it to `needs`"),
                );
                continue;
            }
            ("nodes", Some(_)) if r.path.len() < 2 => {
                Some(format!("`{r}` needs an output key: nodes.<id>.<key>"))
            }
            ("nodes", Some(_)) => None,
            ("nodes", None) => Some(format!("`{r}` needs a node id and an output key")),
            ("env", _) if !ctx.server.expressions.allow_env => Some(
                "env(...) is disabled; set [expressions] allow_env = true in heddle.toml".into(),
            ),
            _ => None,
        };
        if let Some(message) = problem {
            sink.error("unknown-reference", line, node, message);
        }
    }
}

/// A cycle among the nodes, as a path that starts and ends at the same node.
fn find_cycle(nodes: &[RawNode]) -> Option<Vec<String>> {
    let index: HashMap<&str, &RawNode> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    #[derive(Clone, Copy, PartialEq)]
    enum Mark {
        Visiting,
        Done,
    }
    fn visit<'a>(
        id: &'a str,
        index: &HashMap<&'a str, &'a RawNode>,
        marks: &mut HashMap<&'a str, Mark>,
        stack: &mut Vec<&'a str>,
    ) -> Option<Vec<String>> {
        match marks.get(id) {
            Some(Mark::Done) => return None,
            Some(Mark::Visiting) => {
                let start = stack.iter().position(|s| *s == id).unwrap_or(0);
                let mut cycle: Vec<String> = stack[start..].iter().map(|s| s.to_string()).collect();
                cycle.push(id.to_string());
                return Some(cycle);
            }
            None => {}
        }
        marks.insert(id, Mark::Visiting);
        stack.push(id);
        if let Some(n) = index.get(id) {
            for need in &n.needs {
                if need != id && index.contains_key(need.as_str()) {
                    if let Some(c) = visit(need, index, marks, stack) {
                        return Some(c);
                    }
                }
            }
        }
        stack.pop();
        marks.insert(id, Mark::Done);
        None
    }
    let mut marks = HashMap::new();
    for n in nodes {
        if let Some(mut c) = visit(&n.id, &index, &mut marks, &mut Vec::new()) {
            // Report in dependency order: a -> needs -> ... reads as "a needs b".
            c.reverse();
            return Some(c);
        }
    }
    None
}

/// Every node's transitive dependencies. Only called on acyclic graphs.
fn ancestors(nodes: &[RawNode]) -> HashMap<String, BTreeSet<String>> {
    let index: HashMap<&str, &RawNode> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let mut memo: HashMap<String, BTreeSet<String>> = HashMap::new();
    fn walk(
        id: &str,
        index: &HashMap<&str, &RawNode>,
        memo: &mut HashMap<String, BTreeSet<String>>,
    ) -> BTreeSet<String> {
        if let Some(s) = memo.get(id) {
            return s.clone();
        }
        let mut set = BTreeSet::new();
        if let Some(n) = index.get(id) {
            for need in &n.needs {
                if index.contains_key(need.as_str()) && need != id {
                    set.insert(need.clone());
                    set.extend(walk(need, index, memo));
                }
            }
        }
        memo.insert(id.to_string(), set.clone());
        set
    }
    for n in nodes {
        walk(&n.id, &index, &mut memo);
    }
    memo
}

/// For each node, the nodes that list it directly in `needs`.
fn dependents(nodes: &[RawNode]) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for n in nodes {
        for need in &n.needs {
            map.entry(need.clone()).or_default().push(n.id.clone());
        }
    }
    map
}
