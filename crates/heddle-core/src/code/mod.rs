//! The code-first front end: workflows written in Rust as a [`Dag`] of
//! tasklet steps and registered operators (`CODE_FIRST.md`).
//!
//! A [`Dag`] compiles to the same [`WorkflowDef`](crate::definitions::WorkflowDef) a workflow file does. The
//! order between step nodes is inferred from their signatures: a node that
//! reads or modifies a value type runs after the node that writes it.
//! `.after(..)` adds an order with no value. The step instances themselves stay
//! beside the definition, in [`CodeWorkflow::steps`], because the definition is
//! plain data that is compared, serialized and stored.

mod compile;
mod output;
mod run;

use std::fmt;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tasklet::step::{Step, StepConfig, StepSignature, TypeRef};
use tasklet::TaskScheduler;

pub use compile::{compile_dag, CodeResult, CodeWorkflow, ResourceSet};
pub use output::{output, NodeOutputs};
pub use run::{ParamError, Run};

use crate::definitions::model::TriggerRule;
use crate::definitions::{Diagnostic, LoadContext, Severity};

/// Builds a fresh instance of a node's step for each node run.
pub type StepFactory = Arc<dyn Fn() -> Box<dyn Step> + Send + Sync>;

/// A Rust condition on a node (`Node::when`); `false` skips the node.
pub type WhenFn = Arc<dyn Fn(&Run) -> bool + Send + Sync>;

/// The attributes of `#[heddle::workflow(..)]`, as the macro writes them.
///
/// Every field matches the workflow field of the same name in a workflow
/// file. Build it with struct update syntax from [`WorkflowAttrs::DEFAULT`].
/// Durations and enum values are text, checked when the workflow compiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowAttrs {
    /// The workflow id.
    pub id: &'static str,
    /// Display name.
    pub name: Option<&'static str>,
    /// Description.
    pub description: Option<&'static str>,
    /// Tags.
    pub tags: &'static [&'static str],
    /// A 7-field cron expression.
    pub schedule: Option<&'static str>,
    /// An interval, such as `10m`.
    pub every: Option<&'static str>,
    /// A local time, such as `02:30`.
    pub daily_at: Option<&'static str>,
    /// A minute past each hour.
    pub hourly_at: Option<u32>,
    /// Only when triggered.
    pub manual: bool,
    /// IANA timezone.
    pub timezone: Option<&'static str>,
    /// `false`: registered but paused.
    pub enabled: Option<bool>,
    /// Run missed slots on start-up.
    pub catchup: Option<bool>,
    /// Concurrent runs.
    pub max_active_runs: Option<u32>,
    /// `skip` or `queue`.
    pub overlap: Option<&'static str>,
    /// Limit on a whole run.
    pub timeout: Option<&'static str>,
    /// `fail`, `retry_from_failed` or `rerun`.
    pub resume_policy: Option<&'static str>,
    /// Default retries per node.
    pub retries: Option<u32>,
    /// Default delay before the first retry.
    pub retry_delay: Option<&'static str>,
    /// Default backoff: `fixed` or `exponential`.
    pub retry_backoff: Option<&'static str>,
    /// Default cap on the retry delay.
    pub retry_max_delay: Option<&'static str>,
    /// Default jitter: `none`, `full` or `equal`.
    pub retry_jitter: Option<&'static str>,
    /// Default per-attempt timeout of each node.
    pub node_timeout: Option<&'static str>,
    /// Default pool of each node.
    pub pool: Option<&'static str>,
    /// Workflow params: name and value as JSON text.
    pub params: &'static [(&'static str, &'static str)],
    /// The package that declares the workflow; the macro fills it in.
    pub crate_name: &'static str,
}

impl WorkflowAttrs {
    /// Every attribute unset.
    pub const DEFAULT: WorkflowAttrs = WorkflowAttrs {
        id: "",
        name: None,
        description: None,
        tags: &[],
        schedule: None,
        every: None,
        daily_at: None,
        hourly_at: None,
        manual: false,
        timezone: None,
        enabled: None,
        catchup: None,
        max_active_runs: None,
        overlap: None,
        timeout: None,
        resume_policy: None,
        retries: None,
        retry_delay: None,
        retry_backoff: None,
        retry_max_delay: None,
        retry_jitter: None,
        node_timeout: None,
        pool: None,
        params: &[],
        crate_name: "",
    };

    /// Where the workflow comes from, for messages: `code:<crate>`.
    pub fn source(&self) -> String {
        if self.crate_name.is_empty() {
            "code".to_string()
        } else {
            format!("code:{}", self.crate_name)
        }
    }
}

/// A workflow registered by `#[heddle::workflow]`. Not built by hand.
#[doc(hidden)]
pub struct WorkflowRegistration {
    /// The annotated function.
    pub build: fn() -> Dag,
}

inventory::collect!(WorkflowRegistration);

/// Every workflow function `#[heddle::workflow]` registered in this binary.
pub fn registered() -> Vec<fn() -> Dag> {
    inventory::iter::<WorkflowRegistration>
        .into_iter()
        .map(|r| r.build)
        .collect()
}

/// Values a program shares with every step (`serve().resource(..)`), by
/// type. Steps take them as `Shared<T>`.
///
/// Each value is handed to the kernel's scheduler once, when the coordinator
/// starts ([`Resources::register`]); the kernel then owns it.
#[derive(Clone, Default)]
pub struct Resources {
    values: Vec<(TypeRef, Arc<dyn ErasedResource>)>,
}

/// A resource whose concrete type is only known where it was inserted, so it
/// can still be given to [`TaskScheduler::add_resource`], which is generic.
trait ErasedResource: Send + Sync {
    fn register(&self, scheduler: &mut TaskScheduler<chrono_tz::Tz>) -> bool;
}

struct Slot<T>(Mutex<Option<T>>);

impl<T: Send + Sync + 'static> ErasedResource for Slot<T> {
    fn register(&self, scheduler: &mut TaskScheduler<chrono_tz::Tz>) -> bool {
        match self.0.lock().unwrap_or_else(|e| e.into_inner()).take() {
            Some(value) => {
                scheduler.add_resource(value);
                true
            }
            None => false,
        }
    }
}

impl fmt::Debug for Resources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.values.iter().map(|(t, _)| t.name()))
            .finish()
    }
}

impl Resources {
    /// Add `value`, replacing an earlier value of the same type.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        let t = TypeRef::of::<T>();
        self.values.retain(|(u, _)| *u != t);
        self.values
            .push((t, Arc::new(Slot(Mutex::new(Some(value))))));
    }

    /// The types provided.
    pub fn types(&self) -> ResourceSet {
        let mut set = ResourceSet::new();
        for (t, _) in &self.values {
            set.insert(*t);
        }
        set
    }

    /// Hand every value to `scheduler`. A value moves to the first scheduler
    /// it is registered with; the types of any already taken are returned.
    pub fn register(&self, scheduler: &mut TaskScheduler<chrono_tz::Tz>) -> Vec<&'static str> {
        self.values
            .iter()
            .filter(|(_, v)| !v.register(scheduler))
            .map(|(t, _)| t.name())
            .collect()
    }
}

/// Compile every workflow in `builds`. Two workflows with one id are an
/// error naming both sources; the first keeps the id.
pub fn compile_all(
    builds: &[fn() -> Dag],
    ctx: &LoadContext<'_>,
    resources: Option<&ResourceSet>,
) -> (Vec<CodeWorkflow>, Vec<Diagnostic>) {
    let mut workflows: Vec<CodeWorkflow> = Vec::new();
    let mut diagnostics = Vec::new();
    for build in builds {
        let dag = build();
        let source = dag
            .attrs()
            .map_or_else(|| "code".to_string(), WorkflowAttrs::source);
        let r = compile_dag(&dag, &source, ctx, resources);
        diagnostics.extend(r.diagnostics);
        let Some(wf) = r.workflow else { continue };
        if let Some(first) = workflows.iter().find(|w| w.def.id == wf.def.id) {
            diagnostics.push(Diagnostic {
                severity: Severity::Error,
                rule: "duplicate-workflow",
                file: source,
                line: None,
                workflow: Some(wf.def.id.clone()),
                node: None,
                message: format!(
                    "workflow id `{}` is declared in {} and in {}",
                    wf.def.id, first.source, wf.source
                ),
            });
            continue;
        }
        workflows.push(wf);
    }
    (workflows, diagnostics)
}

/// A code-first workflow's graph: nodes, and through `#[heddle::workflow]`
/// its attributes.
///
/// ```
/// # use heddle_core::code::{Dag, Node};
/// # use tasklet::step::{Step, StepSignature};
/// # use tasklet::task::{StepFuture, TaskStepStatusOk};
/// # #[derive(Clone)] struct Fetch;
/// # impl Step for Fetch {
/// #     fn name(&self) -> std::borrow::Cow<'static, str> { "fetch".into() }
/// #     fn call(&mut self, _: tasklet::TaskContext) -> StepFuture { Box::pin(async { Ok(TaskStepStatusOk::Success) }) }
/// #     fn signature(&self) -> Option<StepSignature> { Some(StepSignature::new()) }
/// # }
/// let dag = Dag::new()
///     .node(Fetch)
///     .node(Node::op("cleanup", "shell", serde_json::json!({"command": "true"})).after(Fetch));
/// assert_eq!(dag.node_ids(), ["fetch", "cleanup"]);
/// ```
#[derive(Clone, Default)]
pub struct Dag {
    attrs: Option<WorkflowAttrs>,
    nodes: Vec<Node>,
}

impl fmt::Debug for Dag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dag")
            .field("id", &self.attrs.map(|a| a.id))
            .field("nodes", &self.node_ids())
            .finish()
    }
}

impl Dag {
    /// An empty graph.
    pub fn new() -> Self {
        Dag::default()
    }

    /// The same graph with `node` added: a step (`Dag::node(fetch_orders)`)
    /// or a configured [`Node`].
    pub fn node(mut self, node: impl Into<Node>) -> Self {
        self.nodes.push(node.into());
        self
    }

    /// The same graph with the workflow's attributes. `#[heddle::workflow]`
    /// calls this; call it directly to build a workflow without the macro.
    pub fn with_attrs(mut self, attrs: WorkflowAttrs) -> Self {
        self.attrs = Some(attrs);
        self
    }

    /// The workflow attributes, if set.
    pub fn attrs(&self) -> Option<&WorkflowAttrs> {
        self.attrs.as_ref()
    }

    /// The node ids, in the order the nodes were added.
    pub fn node_ids(&self) -> Vec<String> {
        self.nodes.iter().map(|n| n.id.clone()).collect()
    }

    pub(crate) fn nodes(&self) -> &[Node] {
        &self.nodes
    }
}

/// One node of a [`Dag`]: a step or a registered operator, with its
/// settings.
///
/// Settings given here override the workflow's defaults; a step's own
/// `retry` and `timeout` (from `#[heddle::step(..)]`) override both.
#[derive(Clone)]
pub struct Node {
    pub(crate) id: String,
    pub(crate) work: NodeKind,
    pub(crate) after: Vec<String>,
    pub(crate) description: Option<String>,
    pub(crate) pool: Option<String>,
    pub(crate) timeout: Option<String>,
    pub(crate) retries: Option<u32>,
    pub(crate) retry_delay: Option<String>,
    pub(crate) trigger_rule: Option<TriggerRule>,
    pub(crate) when: Option<WhenFn>,
}

#[derive(Clone)]
pub(crate) enum NodeKind {
    Step {
        /// The step's own name, which `.after(step)` refers to.
        name: String,
        factory: StepFactory,
        signature: Option<StepSignature>,
        config: StepConfig,
    },
    Op {
        kind: String,
        params: Value,
        conn: Option<Value>,
    },
}

impl<S: Step + Clone> From<S> for Node {
    fn from(step: S) -> Self {
        Node::step(step)
    }
}

impl Node {
    /// A node running `step`, with the step's name as its id. Each node run
    /// gets a clone of `step`.
    pub fn step<S: Step + Clone>(step: S) -> Self {
        let id = step.name().into_owned();
        // A step is `Send` but need not be `Sync`; the factory must be both.
        let step = std::sync::Mutex::new(step);
        Node::step_with(id, move || {
            step.lock().unwrap_or_else(|e| e.into_inner()).clone()
        })
    }

    /// A node with id `id` running a step built by `make` for each node run,
    /// for steps that cannot be cloned.
    pub fn step_with<S: Step>(
        id: impl Into<String>,
        make: impl Fn() -> S + Send + Sync + 'static,
    ) -> Self {
        let sample = make();
        let factory: StepFactory = Arc::new(move || Box::new(make()) as Box<dyn Step>);
        Node::new(
            id.into(),
            NodeKind::Step {
                name: sample.name().into_owned(),
                signature: sample.signature(),
                config: sample.config(),
                factory,
            },
        )
    }

    /// A node running the registered operator `kind` with `params`, which
    /// are checked against the operator's schema when the workflow compiles.
    pub fn op(id: impl Into<String>, kind: impl Into<String>, params: Value) -> Self {
        Node::new(
            id.into(),
            NodeKind::Op {
                kind: kind.into(),
                params,
                conn: None,
            },
        )
    }

    fn new(id: String, work: NodeKind) -> Self {
        Node {
            id,
            work,
            after: Vec::new(),
            description: None,
            pool: None,
            timeout: None,
            retries: None,
            retry_delay: None,
            trigger_rule: None,
            when: None,
        }
    }

    /// The same node with id `id` (by default a step node's id is the
    /// step's name).
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Run after the node running `step`, with no value passed.
    pub fn after<S: Step>(self, step: S) -> Self {
        let name = step.name().into_owned();
        self.after_id(name)
    }

    /// Run after the node with id `id`.
    pub fn after_id(mut self, id: impl Into<String>) -> Self {
        self.after.push(id.into());
        self
    }

    /// Bind connections to an operator node: a connection name, or a map of
    /// slot to name (`json!({"source": "shop_db"})`).
    pub fn conn(mut self, conn: impl Into<Value>) -> Self {
        if let NodeKind::Op { conn: c, .. } = &mut self.work {
            *c = Some(conn.into());
        }
        self
    }

    /// A description shown in the UI.
    pub fn description(mut self, text: impl Into<String>) -> Self {
        self.description = Some(text.into());
        self
    }

    /// Wait in pool `name` (from `heddle.toml`).
    pub fn pool(mut self, name: impl Into<String>) -> Self {
        self.pool = Some(name.into());
        self
    }

    /// Per-attempt timeout, such as `"20m"`.
    pub fn timeout(mut self, duration: impl Into<String>) -> Self {
        self.timeout = Some(duration.into());
        self
    }

    /// Retries after the first attempt.
    pub fn retries(mut self, n: u32) -> Self {
        self.retries = Some(n);
        self
    }

    /// Delay before the first retry, such as `"30s"`.
    pub fn retry_delay(mut self, duration: impl Into<String>) -> Self {
        self.retry_delay = Some(duration.into());
        self
    }

    /// When the node runs relative to the nodes it depends on.
    pub fn trigger_rule(mut self, rule: TriggerRule) -> Self {
        self.trigger_rule = Some(rule);
        self
    }

    /// Run only when `predicate` holds for the run; otherwise the node is
    /// skipped. Evaluated when the node is due (H7).
    pub fn when(mut self, predicate: impl Fn(&Run) -> bool + Send + Sync + 'static) -> Self {
        self.when = Some(Arc::new(predicate));
        self
    }
}
