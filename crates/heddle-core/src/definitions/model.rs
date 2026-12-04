//! The canonical workflow model. Workflow files and code-first workflows both
//! compile to it; the coordinator, store and API read only this.
//!
//! Every default is applied during compilation, so two sources that mean the
//! same workflow produce equal values, whatever format they were written in.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::{Serialize, Serializer};
use serde_json::Value;

/// A workflow: a schedule, policies and a DAG of nodes.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WorkflowDef {
    /// Unique per instance.
    pub id: String,
    /// Display name; the id when not given.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Labels for filtering.
    pub tags: Vec<String>,
    /// When the workflow runs.
    pub schedule: Schedule,
    /// The timezone schedules and `run.date` are read in.
    #[serde(serialize_with = "serialize_tz")]
    pub timezone: Tz,
    /// `false`: registered but paused.
    pub enabled: bool,
    /// Whether missed slots are run on start-up.
    pub catchup: bool,
    /// How many DagRuns may run at once.
    pub max_active_runs: u32,
    /// What happens to a slot that comes due while a run is in progress.
    pub overlap: Overlap,
    /// Limit on a whole run.
    #[serde(serialize_with = "serialize_opt_duration")]
    pub timeout: Option<Duration>,
    /// What happens to a run interrupted by a restart.
    pub resume_policy: ResumePolicy,
    /// Workflow parameters, overridable at trigger time.
    pub params: BTreeMap<String, Value>,
    /// The nodes, in file order (code-first: the order they were added).
    pub nodes: Vec<NodeDef>,
    /// Why each dependency exists, for code-first workflows: the value type
    /// that links two nodes, or an explicit `.after`. Empty (and left out of
    /// the JSON) for file workflows, whose dependencies are exactly `needs`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeDef>,
}

impl WorkflowDef {
    /// The node with id `id`.
    pub fn node(&self, id: &str) -> Option<&NodeDef> {
        self.nodes.iter().find(|n| n.id == id)
    }
}

/// When a workflow runs.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Schedule {
    /// A 7-field tasklet cron expression.
    Cron(String),
    /// A fixed interval that divides its unit evenly.
    Every(#[serde(serialize_with = "serialize_duration")] Duration),
    /// Once a day at this local time.
    DailyAt {
        /// 0-23.
        hour: u32,
        /// 0-59.
        minute: u32,
    },
    /// Once an hour at this minute.
    HourlyAt {
        /// 0-59.
        minute: u32,
    },
    /// Once, at this instant.
    Once(DateTime<Utc>),
    /// Only when triggered.
    Manual,
}

impl WorkflowDef {
    /// A manual workflow with no nodes and the defaults a file without
    /// those keys gets. For building definitions in code and tests; files
    /// and `Dag`s go through the compiler instead.
    pub fn new(id: impl Into<String>) -> Self {
        let id = id.into();
        WorkflowDef {
            name: id.clone(),
            id,
            description: None,
            tags: Vec::new(),
            schedule: Schedule::Manual,
            timezone: Tz::UTC,
            enabled: true,
            catchup: false,
            max_active_runs: 1,
            overlap: Overlap::Skip,
            timeout: None,
            resume_policy: ResumePolicy::RetryFromFailed,
            params: BTreeMap::new(),
            nodes: Vec::new(),
            edges: Vec::new(),
        }
    }
}

impl NodeDef {
    /// A node running operator `kind` with `params`, no dependencies and no
    /// retries. For building definitions in code and tests.
    pub fn new_operator(id: impl Into<String>, kind: impl Into<String>, params: Value) -> Self {
        NodeDef {
            id: id.into(),
            work: NodeWork::Operator {
                kind: kind.into(),
                params,
            },
            description: None,
            needs: Vec::new(),
            conn: None,
            pool: None,
            when: None,
            trigger_rule: TriggerRule::AllSuccess,
            retry: RetryDef {
                retries: 0,
                delay: Duration::from_secs(30),
                backoff: Backoff::Fixed,
                max_delay: None,
                jitter: Jitter::None,
            },
            timeout: None,
        }
    }
}

impl Schedule {
    /// The 7-field cron expression the schedule runs on, or `None` for
    /// `Once` and `Manual`. An interval divides its unit evenly (checked when
    /// the file loads), so it is a `*/n` field.
    pub fn cron(&self) -> Option<String> {
        match self {
            Schedule::Cron(expr) => Some(expr.clone()),
            Schedule::Every(d) => {
                let s = d.as_secs();
                Some(match s {
                    1..=59 => format!("*/{s} * * * * * *"),
                    60..=3599 => format!("0 */{} * * * * *", s / 60),
                    3600..=86_399 => format!("0 0 */{} * * * *", s / 3600),
                    _ => "0 0 0 * * * *".to_string(),
                })
            }
            Schedule::DailyAt { hour, minute } => Some(format!("0 {minute} {hour} * * * *")),
            Schedule::HourlyAt { minute } => Some(format!("0 {minute} * * * * *")),
            Schedule::Once(_) | Schedule::Manual => None,
        }
    }
}

/// Overlap policy for `max_active_runs = 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Overlap {
    /// Drop a slot that comes due mid-run.
    Skip,
    /// Remember one slot and run it afterwards.
    Queue,
}

/// What to do with a run left `Running` by a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumePolicy {
    /// Leave it failed.
    Fail,
    /// Start a new run that re-runs whatever did not succeed.
    RetryFromFailed,
    /// Start a new run from scratch.
    Rerun,
}

/// One node.
///
/// Serialized by hand so a file node's JSON keeps its field order: `id`,
/// `operator`, the policies, then `params`. A step node has `step` where an
/// operator node has `operator`, and `reads`, `modifies`, `writes` and
/// `resources` where it has `params`. The work is never a tagged object, so no
/// tag can clash with a param or field name.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeDef {
    /// Unique within the workflow; a lowercase identifier.
    pub id: String,
    /// What the node runs.
    pub work: NodeWork,
    /// Optional description.
    pub description: Option<String>,
    /// Nodes this one runs after, in the order written (code-first: in the
    /// order they were inferred).
    pub needs: Vec<String>,
    /// Connections bound to the operator's slots.
    pub conn: Option<ConnBinding>,
    /// The pool the node waits in.
    pub pool: Option<String>,
    /// Condition; `false` skips the node. Kept as written.
    pub when: Option<When>,
    /// When the node runs relative to its `needs`.
    pub trigger_rule: TriggerRule,
    /// Retry policy, defaults applied.
    pub retry: RetryDef,
    /// Per-attempt timeout.
    pub timeout: Option<Duration>,
}

impl NodeDef {
    /// The operator kind, for an operator node.
    pub fn operator(&self) -> Option<&str> {
        match &self.work {
            NodeWork::Operator { kind, .. } => Some(kind),
            NodeWork::Step(_) => None,
        }
    }

    /// The params as written, for an operator node.
    pub fn params(&self) -> Option<&Value> {
        match &self.work {
            NodeWork::Operator { params, .. } => Some(params),
            NodeWork::Step(_) => None,
        }
    }
}

/// What a node runs.
#[derive(Debug, Clone, PartialEq)]
pub enum NodeWork {
    /// A registered operator with its params (file nodes, and `Node::op` in
    /// code).
    Operator {
        /// The operator kind.
        kind: String,
        /// Params as written (expressions are not evaluated).
        params: Value,
    },
    /// A Rust step from a code-first workflow.
    Step(StepDef),
}

/// The signature of a code-first step, by type name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StepDef {
    /// The step's name.
    pub name: String,
    /// Value types it reads (`&T`, `T`).
    pub reads: Vec<String>,
    /// Value types it modifies (`&mut T`).
    pub modifies: Vec<String>,
    /// The value type it writes, if any.
    pub writes: Option<String>,
    /// Resource types it uses (`Shared<T>`).
    pub resources: Vec<String>,
}

impl Serialize for NodeDef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Json<'a> {
            id: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            operator: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            step: Option<&'a str>,
            description: &'a Option<String>,
            needs: &'a [String],
            conn: &'a Option<ConnBinding>,
            pool: &'a Option<String>,
            when: &'a Option<When>,
            trigger_rule: TriggerRule,
            retry: &'a RetryDef,
            #[serde(serialize_with = "serialize_ref_opt_duration")]
            timeout: &'a Option<Duration>,
            #[serde(skip_serializing_if = "Option::is_none")]
            params: Option<&'a Value>,
            #[serde(skip_serializing_if = "Option::is_none")]
            reads: Option<&'a [String]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            modifies: Option<&'a [String]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            writes: Option<&'a Option<String>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            resources: Option<&'a [String]>,
        }
        let step = match &self.work {
            NodeWork::Step(st) => Some(st),
            NodeWork::Operator { .. } => None,
        };
        Json {
            id: &self.id,
            operator: self.operator(),
            step: step.map(|st| st.name.as_str()),
            description: &self.description,
            needs: &self.needs,
            conn: &self.conn,
            pool: &self.pool,
            when: &self.when,
            trigger_rule: self.trigger_rule,
            retry: &self.retry,
            timeout: &self.timeout,
            params: self.params(),
            reads: step.map(|st| st.reads.as_slice()),
            modifies: step.map(|st| st.modifies.as_slice()),
            writes: step.map(|st| &st.writes),
            resources: step.map(|st| st.resources.as_slice()),
        }
        .serialize(s)
    }
}

/// Why one node runs after another, in a code-first workflow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EdgeDef {
    /// The node that runs first.
    pub from: String,
    /// The node that runs after it.
    pub to: String,
    /// What created the edge.
    pub kind: EdgeKind,
    /// The value type, for [`EdgeKind::Value`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
}

/// What created an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    /// `to` reads or modifies a value `from` writes.
    Value,
    /// An explicit `.after(..)`.
    After,
}

/// How connections are bound to an operator's slots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnBinding {
    /// One connection, bound to the operator's default slot.
    Default(String),
    /// Slot name to connection name.
    Slots(BTreeMap<String, String>),
}

impl ConnBinding {
    /// Every connection name referenced.
    pub fn names(&self) -> Vec<&str> {
        match self {
            ConnBinding::Default(name) => vec![name],
            ConnBinding::Slots(map) => map.values().map(String::as_str).collect(),
        }
    }
}

/// A node condition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum When {
    /// A literal.
    Literal(bool),
    /// An expression, as written (with or without `${ }`).
    Expr(String),
    /// A Rust predicate from a code-first workflow (`Node::when`).
    Code,
}

/// When a node runs relative to the nodes it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerRule {
    /// Every needed node succeeded.
    AllSuccess,
    /// Every needed node finished, whatever the outcome.
    AllDone,
    /// At least one needed node succeeded.
    OneSuccess,
    /// At least one needed node failed.
    OneFailed,
}

/// Retry policy of a node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetryDef {
    /// Retries after the first attempt.
    pub retries: u32,
    /// Delay before the first retry.
    #[serde(serialize_with = "serialize_duration")]
    pub delay: Duration,
    /// How the delay grows.
    pub backoff: Backoff,
    /// Cap on the delay, for exponential backoff.
    #[serde(serialize_with = "serialize_opt_duration")]
    pub max_delay: Option<Duration>,
    /// Randomisation of the delay.
    pub jitter: Jitter,
}

/// Retry delay growth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    /// The same delay every time.
    Fixed,
    /// Doubling delays.
    Exponential,
}

/// Retry delay randomisation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Jitter {
    /// Exact delays.
    None,
    /// Anywhere between zero and the delay.
    Full,
    /// Between half the delay and the delay.
    Equal,
}

fn serialize_tz<S: Serializer>(tz: &Tz, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(tz.name())
}

fn serialize_duration<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&super::values::format_duration(*d))
}

fn serialize_ref_opt_duration<S: Serializer>(
    d: &&Option<Duration>,
    s: S,
) -> Result<S::Ok, S::Error> {
    serialize_opt_duration(d, s)
}

fn serialize_opt_duration<S: Serializer>(d: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
    match d {
        Some(d) => serialize_duration(d, s),
        None => s.serialize_none(),
    }
}
