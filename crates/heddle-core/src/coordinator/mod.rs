//! The coordinator: runs workflow DAGs on the tasklet kernel and records
//! them in the store (`ARCHITECTURE.md` section 8).
//!
//! Two kinds of kernel task (ADR-004, ADR-005):
//!
//! - a trigger task `wf:{workflow}` per scheduled workflow, whose one step
//!   starts a DagRun for the slot that came due and waits for it, so the
//!   kernel's overlap policy applies to whole runs;
//! - a node task `nr:{node run id}` per node run, built with `once()`, whose
//!   one step runs the node's operator or Rust step.
//!
//! Node progress comes from the kernel's event stream, never from callbacks,
//! because a cancelled run fires none: `StepStarted` marks an attempt
//! running, `RunFinished` carries the node's final state and timing, and a
//! `TaskRemoved` with no `RunFinished` before it means the run was aborted.
//! After each node change only that node's DagRun is re-examined
//! ([`dag::advance`]).
//!
//! Every file and code workflow runs through the same path; nothing here
//! branches on where a workflow came from (ADR-015).

mod bus;
mod control;
pub mod dag;
mod events;
mod nodes;
mod oneoff;
mod recovery;
mod telemetry;
mod triggers;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use heddle_sdk::{Connection, Registry};
use serde_json::{json, Map, Value};
use tasklet::step::{RunValue, TypeRef};
use tasklet::{SchedulerHandle, TaskScheduler, TaskSpawner};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::code::{CodeWorkflow, Resources};
use crate::definitions::eval::Limits;
use crate::definitions::model::{Schedule, WorkflowDef};
use crate::definitions::{Definitions, Origin};
use crate::model::{WorkflowStatus, WorkflowSummary};
use crate::server_config::ServerConfig;
use crate::store::writer::{StoreWriter, WriterConfig, WriterHandle};
use crate::store::{
    DagRunId, DagRunState, NewDagRun, NodeRunId, NodeRunState, RunFilter, RunTrigger, Snapshot,
    SnapshotOrigin, Store, StoreError, Write,
};

pub use bus::{HeddleEvent, BUS_CAPACITY};

/// Resolved connections by name, as
/// [`resolve_connections`](crate::server_config::resolve_connections)
/// returns them.
pub type ConnectionMap = BTreeMap<String, Arc<Connection>>;

/// What the coordinator needs besides the workflows and the store.
pub struct CoordinatorConfig {
    /// Operators linked into this binary.
    pub registry: Arc<Registry>,
    /// Resolved connections from `heddle.toml`.
    pub connections: ConnectionMap,
    /// The server config: pools, variables, `[scheduler]`, `[runs]`,
    /// `[expressions]`.
    pub server: ServerConfig,
    /// Values shared with every Rust step (`serve().resource(..)`).
    pub resources: Resources,
    /// The store writer's settings.
    pub writer: WriterConfig,
    /// A pause before each kernel event is handled. Zero in production;
    /// tests set it to make the event receiver fall behind.
    #[doc(hidden)]
    pub event_delay: std::time::Duration,
    /// Whether workflows run on their schedules. `heddle run --once` and
    /// `heddle test` turn it off and start their one run by hand.
    pub schedule: bool,
}

/// Why a run could not be started, or the coordinator could not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CoordinatorError {
    /// No loaded workflow has this id.
    #[error("no workflow `{0}`")]
    UnknownWorkflow(String),
    /// The store refused the run, for example a second scheduled run for one
    /// slot.
    #[error("store: {0}")]
    Store(#[from] StoreError),
    /// The server config cannot be used.
    #[error("{0}")]
    Config(String),
    /// The coordinator is stopping and starts nothing new.
    #[error("the coordinator is stopping")]
    Stopping,
}

/// How a run is started: by the schedule or by hand.
#[derive(Debug, Clone)]
pub struct RunRequest {
    /// The slot the run is for; now, for a manual run without one.
    pub logical_date: Option<DateTime<Utc>>,
    /// Scheduled, manual and so on.
    pub trigger: RunTrigger,
    /// Overrides for the workflow's params.
    pub params: Map<String, Value>,
    /// The run this one retries or resumes, if any.
    pub retry_of: Option<DagRunId>,
}

impl RunRequest {
    /// A manual run for now with the workflow's own params.
    pub fn manual() -> Self {
        RunRequest {
            logical_date: None,
            trigger: RunTrigger::Manual,
            params: Map::new(),
            retry_of: None,
        }
    }
}

/// The coordinator. Cheap to clone; every clone drives the same scheduler.
#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<Inner>,
}

struct Inner {
    handle: SchedulerHandle,
    spawner: TaskSpawner<Tz>,
    writer: WriterHandle,
    store: Arc<dyn Store>,
    definitions: Arc<Definitions>,
    registry: Arc<Registry>,
    connections: ConnectionMap,
    /// `vars.*` for expressions.
    vars: Value,
    /// `conns.*` for expressions: non-secret fields only.
    conns: Value,
    runs_dir: PathBuf,
    limits: Limits,
    state: Mutex<State>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Node outcomes from the node tasks' callbacks; never drops one.
    outcomes: tokio::sync::mpsc::UnboundedSender<nodes::NodeOutcome>,
    /// Kernel events missed because the receiver fell behind.
    lagged: std::sync::atomic::AtomicU64,
    event_delay: std::time::Duration,
    bus: tokio::sync::broadcast::Sender<HeddleEvent>,
    /// `[outputs] max_bytes`.
    output_limit: usize,
    /// The workflow of every run in flight, for metrics labels. Its own
    /// lock, so `submit` can read it from anywhere.
    run_workflows: Mutex<HashMap<DagRunId, String>>,
    /// `[scheduler] max_concurrent_nodes`.
    max_nodes: Option<usize>,
    shutdown_grace: std::time::Duration,
    cancel_grace: std::time::Duration,
}

/// The typed values of one DagRun, by type (ADR-016). Memory only: a value
/// lives as long as its run.
pub(crate) type RunValues = Arc<Mutex<HashMap<TypeRef, RunValue>>>;

#[derive(Default)]
struct State {
    runs: HashMap<DagRunId, ActiveRun>,
    /// The DagRun and node id of every node run still in flight.
    nodes: HashMap<NodeRunId, (DagRunId, String)>,
    /// The schedule each trigger task was built from, by workflow id.
    triggers: BTreeMap<String, String>,
    /// Node runs under `max_concurrent_nodes`.
    gate: control::Gate,
    /// A slot refused by `max_active_runs` with `overlap: queue`, by workflow.
    queued: HashMap<String, DateTime<Utc>>,
    /// The typed values of each run in flight, by run. An entry is removed
    /// when its run ends, whatever the outcome.
    values: HashMap<DagRunId, RunValues>,
    /// Every workflow id seen so far, so `enabled: false` pauses a workflow
    /// once, when it first appears.
    known: BTreeSet<String>,
    paused: BTreeSet<String>,
    stopping: bool,
}

/// A DagRun in memory while it runs.
struct ActiveRun {
    workflow: String,
    def: Arc<WorkflowDef>,
    code: Option<Arc<CodeWorkflow>>,
    run: crate::code::Run,
    /// `run.*` and `params.*` for expressions.
    run_names: Value,
    params: Value,
    /// Outputs of the nodes that finished, by node: `nodes.<id>.<key>`.
    outputs: Map<String, Value>,
    nodes: BTreeMap<String, NodeSlot>,
    done: watch::Sender<Option<DagRunState>>,
    /// Set when the run is being stopped (cancel, workflow timeout): the
    /// state and reason it ends with.
    /// `None` as the state means the run is halted by a server stop: its
    /// nodes are cancelled but the run is left as it is in the store, for
    /// restart recovery to resolve.
    stopping: Option<(Option<DagRunState>, String)>,
    /// The same, for node steps that start after the stop.
    stop_flag: Arc<std::sync::atomic::AtomicBool>,
    /// When the run started, for its duration.
    started: DateTime<Utc>,
}

/// One node of an active run.
struct NodeSlot {
    state: NodeRunState,
    run_id: Option<NodeRunId>,
    attempt: u32,
    queued_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    /// Every attempt as the node's step saw it.
    attempts: nodes::AttemptLog,
    /// What the node's operator produced (branch selection, outputs).
    sink: Arc<crate::node::NodeSink>,
    /// For a branch node that succeeded, the nodes it selected.
    selected: Option<Vec<String>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Coordinator {
    /// Build the kernel scheduler, start it with the store writer and the
    /// event loop, and add a trigger task for every scheduled workflow in
    /// `definitions`. Trigger tasks follow every later reload. Must be called
    /// inside a Tokio runtime.
    pub fn start(
        definitions: Arc<Definitions>,
        store: Arc<dyn Store>,
        config: CoordinatorConfig,
    ) -> Result<Self, CoordinatorError> {
        let server = &config.server;
        let mut scheduler: TaskScheduler<Tz> =
            TaskScheduler::new(server.scheduler.max_sleep_ms.max(1) as usize, Tz::UTC);
        scheduler.grace_period(
            server
                .scheduler
                .cancel_grace()
                .map_err(CoordinatorError::Config)?,
        );
        for (name, size) in &server.pools {
            scheduler.add_pool(name, (*size).max(1) as usize);
        }
        let taken = config.resources.register(&mut scheduler);
        if !taken.is_empty() {
            return Err(CoordinatorError::Config(format!(
                "resources already given to another scheduler: {}",
                taken.join(", ")
            )));
        }
        let (writer, writer_task) = StoreWriter::spawn(store.clone(), config.writer);
        let (outcomes, outcomes_rx) = tokio::sync::mpsc::unbounded_channel();
        let limits = Limits {
            timeout: match &server.expressions.timeout {
                Some(t) => crate::definitions::values::parse_duration(&t.clone().into())
                    .map_err(|e| CoordinatorError::Config(format!("[expressions] timeout: {e}")))?,
                None => Limits::default().timeout,
            },
            allow_env: server.expressions.allow_env,
        };
        let inner = Arc::new(Inner {
            handle: scheduler.handle(),
            spawner: scheduler.spawner(),
            writer,
            store,
            definitions,
            registry: config.registry,
            vars: serde_json::to_value(&server.variables).unwrap_or(Value::Null),
            conns: conn_names(server),
            connections: config.connections,
            runs_dir: server.runs.dir.clone(),
            limits,
            state: Mutex::new(State::default()),
            outcomes,
            lagged: std::sync::atomic::AtomicU64::new(0),
            event_delay: config.event_delay,
            bus: tokio::sync::broadcast::channel(BUS_CAPACITY).0,
            output_limit: server
                .outputs
                .max_bytes()
                .map_err(CoordinatorError::Config)?,
            run_workflows: Mutex::new(HashMap::new()),
            max_nodes: server
                .scheduler
                .max_concurrent_nodes
                .map(|n| n.max(1) as usize),
            shutdown_grace: server
                .scheduler
                .shutdown_grace()
                .map_err(CoordinatorError::Config)?,
            cancel_grace: server
                .scheduler
                .cancel_grace()
                .map_err(CoordinatorError::Config)?,
            tasks: Mutex::new(Vec::new()),
        });
        triggers::note_new(&mut lock(&inner.state), &inner.definitions.current());
        // Subscribe before the scheduler runs so no event is missed.
        let events = tokio::spawn(events::run(
            inner.clone(),
            inner.handle.subscribe(),
            outcomes_rx,
        ));
        let kernel = tokio::spawn(async move { scheduler.run().await });
        let sync = tokio::spawn(triggers::follow(Arc::downgrade(&inner), config.schedule));
        lock(&inner.tasks).extend([kernel, events, sync, writer_task]);
        Ok(Coordinator { inner })
    }

    /// Start a run of `workflow` now. Returns once the run is recorded and its
    /// first nodes are spawned.
    pub async fn trigger(
        &self,
        workflow: &str,
        request: RunRequest,
    ) -> Result<DagRunId, CoordinatorError> {
        start_run(&self.inner, workflow, request)
            .await
            .map(|(id, _)| id)
    }

    /// Wait for run `id` to end and return its final state; `None` when the
    /// coordinator does not know the run (it ended before, or never ran
    /// here), in which case the store has the answer.
    pub async fn wait(&self, id: DagRunId) -> Option<DagRunState> {
        let mut rx = lock(&self.inner.state).runs.get(&id)?.done.subscribe();
        loop {
            if let Some(state) = *rx.borrow_and_update() {
                return Some(state);
            }
            rx.changed().await.ok()?;
        }
    }

    /// Stop scheduling `workflow`. Manual runs still start. `false` when no
    /// workflow has this id.
    pub fn pause(&self, workflow: &str) -> bool {
        if !self.knows(workflow) {
            return false;
        }
        lock(&self.inner.state).paused.insert(workflow.to_string());
        self.inner.handle.pause_name(&triggers::task_name(workflow));
        true
    }

    /// Resume scheduling `workflow`.
    pub fn resume(&self, workflow: &str) -> bool {
        if !self.knows(workflow) {
            return false;
        }
        lock(&self.inner.state).paused.remove(workflow);
        self.inner
            .handle
            .resume_name(&triggers::task_name(workflow));
        true
    }

    /// Whether `workflow` is paused.
    pub fn is_paused(&self, workflow: &str) -> bool {
        lock(&self.inner.state).paused.contains(workflow)
    }

    /// The runs in flight, with the nodes running in each.
    pub fn active_runs(&self) -> Vec<ActiveRunInfo> {
        let state = lock(&self.inner.state);
        let mut out: Vec<ActiveRunInfo> = state
            .runs
            .iter()
            .map(|(id, r)| ActiveRunInfo {
                id: *id,
                workflow: r.workflow.clone(),
                running: r
                    .nodes
                    .iter()
                    .filter(|(_, n)| n.state == NodeRunState::Running)
                    .map(|(id, _)| id.clone())
                    .collect(),
            })
            .collect();
        out.sort_by_key(|r| r.id);
        out
    }

    /// One summary per loaded workflow, for `GET /api/workflows`: its
    /// schedule, whether it is paused or running, the nodes running now, and
    /// the last run from the store.
    pub async fn summaries(&self) -> Vec<WorkflowSummary> {
        let set = self.inner.definitions.current();
        let active = self.active_runs();
        let mut out = Vec::with_capacity(set.workflows.len());
        for (id, loaded) in &set.workflows {
            let def = &loaded.definition;
            let last = self
                .inner
                .store
                .list_dag_runs(&RunFilter {
                    workflow_id: Some(id.clone()),
                    states: Vec::new(),
                    limit: Some(1),
                })
                .await
                .unwrap_or_default()
                .into_iter()
                .next();
            let running: Vec<String> = active
                .iter()
                .filter(|r| &r.workflow == id)
                .flat_map(|r| r.running.iter().cloned())
                .collect();
            let is_running = active.iter().any(|r| &r.workflow == id);
            let failed = last
                .as_ref()
                .is_some_and(|r| r.state == DagRunState::Failed);
            let status = if self.is_paused(id) {
                WorkflowStatus::Paused
            } else if is_running {
                WorkflowStatus::Running
            } else if failed {
                WorkflowStatus::Failed
            } else {
                WorkflowStatus::Idle
            };
            out.push(WorkflowSummary {
                id: id.clone(),
                name: def.name.clone(),
                schedule: match &def.schedule {
                    Schedule::Manual => "manual".to_string(),
                    Schedule::Once(at) => format!("once {}", at.to_rfc3339()),
                    other => format!("{} {}", other.cron().unwrap_or_default(), def.timezone),
                },
                status,
                last_run: last
                    .as_ref()
                    .map(|r| r.started_at.unwrap_or(r.queued_at).to_rfc3339()),
                next_run: (!self.is_paused(id))
                    .then(|| self.next_run(id))
                    .flatten()
                    .map(|t| t.to_rfc3339()),
                current_step: (!running.is_empty()).then(|| running.join(", ")),
                last_error: if failed {
                    last.and_then(|r| r.error)
                } else {
                    None
                },
            });
        }
        out
    }

    /// When the kernel next fires `workflow`'s trigger task.
    pub fn next_run(&self, workflow: &str) -> Option<DateTime<Utc>> {
        let id = self
            .inner
            .handle
            .id_of_name(&triggers::task_name(workflow))?;
        self.inner.handle.state_of(id)?.next_exec
    }

    /// Wait until every change recorded so far is in the store.
    pub async fn flush(&self) {
        if let Err(e) = self.inner.writer.flush().await {
            tracing::warn!("store writer did not flush: {e}");
        }
    }

    /// How many runs still hold typed values in memory. Every run's entry
    /// is dropped when it ends, so this is the number of runs in flight
    /// (for tests and diagnostics).
    #[doc(hidden)]
    pub fn value_maps(&self) -> usize {
        lock(&self.inner.state).values.len()
    }

    /// Cancel run `id`: no node starts any more, nodes not started yet are
    /// recorded as cancelled, and running nodes are cancelled through the
    /// kernel, each with `[scheduler] cancel_grace` to stop. The run ends
    /// `cancelled` once they have. `false` when the run is not in flight
    /// here (it ended, or never existed).
    pub fn cancel(&self, id: DagRunId) -> bool {
        if !lock(&self.inner.state).runs.contains_key(&id) {
            return false;
        }
        control::stop_run(
            &self.inner,
            id,
            Some(DagRunState::Cancelled),
            "cancelled by request".into(),
        );
        true
    }

    /// A receiver for every [`HeddleEvent`] from now on.
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<HeddleEvent> {
        self.inner.bus.subscribe()
    }

    /// How many kernel events the coordinator missed because it fell behind.
    /// Node outcomes do not depend on them; this is for diagnostics.
    pub fn lagged_events(&self) -> u64 {
        self.inner.lagged.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The store the coordinator records into.
    pub fn store(&self) -> &Arc<dyn Store> {
        &self.inner.store
    }

    /// The workflow definitions it runs.
    pub fn definitions(&self) -> &Arc<Definitions> {
        &self.inner.definitions
    }

    /// The kernel's control handle, for diagnostics and tests.
    pub fn kernel(&self) -> &SchedulerHandle {
        &self.inner.handle
    }

    /// Stop the kernel (running nodes get `[scheduler] cancel_grace`), wait
    /// for it, and flush the store writer. Runs still going are left as
    /// they are in the store; restart recovery resolves them (H7d).
    pub async fn stop(&self) {
        let inner = &self.inner;
        lock(&inner.state).stopping = true;
        // Runs in flight get `shutdown_grace` to finish on their own. The
        // ones still going after that are halted: their nodes are cancelled
        // (each gets `cancel_grace`) and the runs are left running in the
        // store, so the next start resolves them with the workflow's
        // `resume_policy` and records why.
        let busy = || !lock(&inner.state).runs.is_empty();
        let deadline = tokio::time::Instant::now() + inner.shutdown_grace;
        while busy() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let left: Vec<DagRunId> = lock(&inner.state).runs.keys().copied().collect();
        for id in left {
            control::stop_run(inner, id, None, "the server stopped".into());
        }
        let deadline =
            tokio::time::Instant::now() + inner.cancel_grace + std::time::Duration::from_secs(2);
        while busy() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        self.inner.handle.shutdown();
        let tasks: Vec<JoinHandle<()>> = lock(&self.inner.tasks).drain(..).collect();
        let mut tasks = tasks.into_iter();
        // The kernel, then the event loop (it ends on `SchedulerStopped`), so
        // every recorded change is in the writer before it is flushed. The
        // definitions follower never ends on its own.
        if let Some(kernel) = tasks.next() {
            let _ = kernel.await;
        }
        if let Some(events) = tasks.next() {
            let _ = events.await;
        }
        if let Some(follow) = tasks.next() {
            follow.abort();
        }
        if let Err(e) = self.inner.writer.flush().await {
            tracing::warn!("store writer did not flush on stop: {e}");
        }
    }

    fn knows(&self, workflow: &str) -> bool {
        self.inner
            .definitions
            .current()
            .workflows
            .contains_key(workflow)
    }
}

/// A run in flight, as [`Coordinator::active_runs`] lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveRunInfo {
    /// The run.
    pub id: DagRunId,
    /// Its workflow.
    pub workflow: String,
    /// The nodes running now.
    pub running: Vec<String>,
}

/// Record a new DagRun for `workflow`, then spawn its root nodes. Returns
/// the run id and a receiver that sees the final state.
async fn start_run(
    inner: &Arc<Inner>,
    workflow: &str,
    request: RunRequest,
) -> Result<(DagRunId, watch::Receiver<Option<DagRunState>>), CoordinatorError> {
    if lock(&inner.state).stopping {
        return Err(CoordinatorError::Stopping);
    }
    let plan = Plan::resolve(inner, workflow)?;
    start_planned(inner, plan, request, None).await
}

/// A loaded workflow, resolved for one run.
#[derive(Clone)]
pub(super) struct Plan {
    def: Arc<WorkflowDef>,
    code: Option<Arc<CodeWorkflow>>,
    origin: Origin,
    file: String,
}

impl Plan {
    fn resolve(inner: &Inner, workflow: &str) -> Result<Plan, CoordinatorError> {
        let set = inner.definitions.current();
        let loaded = set
            .workflows
            .get(workflow)
            .ok_or_else(|| CoordinatorError::UnknownWorkflow(workflow.to_string()))?;
        Ok(Plan {
            def: Arc::new(loaded.definition.clone()),
            code: match loaded.origin {
                Origin::Code => inner.definitions.code_workflow(workflow).map(Arc::new),
                Origin::File => None,
            },
            origin: loaded.origin,
            file: loaded.file.clone(),
        })
    }
}

/// Start a run of `plan`. With `seed`, the nodes it lists start out
/// finished, as they ended in the run being resumed.
async fn start_planned(
    inner: &Arc<Inner>,
    plan: Plan,
    request: RunRequest,
    seed: Option<recovery::Seed>,
) -> Result<(DagRunId, watch::Receiver<Option<DagRunState>>), CoordinatorError> {
    let Plan {
        def,
        code,
        origin,
        file,
    } = plan;
    let workflow_id = def.id.clone();
    let workflow = workflow_id.as_str();

    let mut params: Map<String, Value> = def.params.clone().into_iter().collect();
    params.extend(request.params);
    let params = Value::Object(params);
    let now = Utc::now();
    let logical = request.logical_date.unwrap_or(now);
    let id = DagRunId::new();

    let definition = serde_json::to_value(&*def).unwrap_or(Value::Null);
    let snapshot = Snapshot::new(
        workflow,
        match origin {
            Origin::File => SnapshotOrigin::File,
            Origin::Code => SnapshotOrigin::Code,
        },
        Some(file),
        definition,
    );
    inner.store.put_snapshot(&snapshot).await?;
    inner
        .store
        .insert_dag_run(&NewDagRun {
            id,
            workflow_id: workflow.to_string(),
            logical_date: logical,
            trigger: request.trigger,
            params: params.clone(),
            definition_hash: snapshot.hash,
            retry_of: request.retry_of,
            queued_at: now,
        })
        .await?;

    let dir = inner.runs_dir.join(workflow).join(id.to_string());
    if let Err(e) = std::fs::create_dir_all(&dir) {
        tracing::warn!(run = %id, dir = %dir.display(), "cannot create the run directory: {e}");
    }
    let local = logical.with_timezone(&def.timezone);
    let run_params: BTreeMap<String, Value> = params
        .as_object()
        .map(|m| m.clone().into_iter().collect())
        .unwrap_or_default();
    let manual = request.trigger == RunTrigger::Manual;
    let run = crate::code::Run::new(id.to_string(), workflow, local, manual, &dir, run_params);
    let run_names = json!({
        "id": id.to_string(),
        "workflow": workflow,
        "date": run.date().to_string(),
        "logical_date": local.to_rfc3339(),
        "manual": manual,
        "dir": dir.display().to_string(),
    });
    let timeout = def.timeout;
    let (done, rx) = watch::channel(None);
    {
        let mut state = lock(&inner.state);
        state.runs.insert(
            id,
            ActiveRun {
                workflow: workflow.to_string(),
                nodes: def
                    .nodes
                    .iter()
                    .map(|n| (n.id.clone(), NodeSlot::default()))
                    .collect(),
                def,
                code,
                run,
                run_names,
                params,
                outputs: Map::new(),
                done,
                stopping: None,
                stop_flag: Default::default(),
                started: now,
            },
        );
        state.values.insert(id, RunValues::default());
        lock(&inner.run_workflows).insert(id, workflow.to_string());
        telemetry::run_started(workflow);
    }
    set_run_state(inner, id, workflow, DagRunState::Running, None);
    tracing::info!(run = %id, workflow, trigger = ?request.trigger, "run started");
    control::arm_timeout(inner, id, timeout);
    if let Some(seed) = seed {
        recovery::apply_seed(inner, id, seed);
    }
    advance(inner, id);
    Ok((id, rx))
}

/// Re-examine run `id`: spawn the nodes that can start, mark the ones that
/// never will, and finish the run when every node is terminal.
fn advance(inner: &Arc<Inner>, id: DagRunId) {
    loop {
        let step = {
            let mut state = lock(&inner.state);
            let Some(run) = state.runs.get_mut(&id) else {
                return;
            };
            let states = run
                .nodes
                .iter()
                .map(|(k, n)| {
                    let view = dag::NodeView {
                        state: n.state,
                        selected: n.selected.clone(),
                    };
                    (k.clone(), view)
                })
                .collect();
            if let Some(outcome) = dag::outcome(&run.def, &states) {
                drop(state);
                finish_run(inner, id, outcome);
                return;
            }
            let mut step = dag::advance(&run.def, &states);
            if run.stopping.is_some() {
                // A stopping run starts nothing: whatever would have started,
                // or been skipped, is cancelled.
                let mut cancel = std::mem::take(&mut step.start);
                cancel.append(&mut step.skipped);
                cancel.append(&mut step.upstream_failed);
                for node in &cancel {
                    if let Some(slot) = run.nodes.get_mut(node) {
                        slot.state = NodeRunState::Cancelled;
                    }
                }
                drop(state);
                for node in &cancel {
                    nodes::mark(
                        inner,
                        id,
                        node,
                        NodeRunState::Cancelled,
                        Some("the run was stopped".into()),
                    );
                }
                if cancel.is_empty() {
                    return;
                }
                continue;
            }
            // Claim the nodes before the lock is released: `advance` runs
            // from the event loop and from `start_run` at the same time, and
            // each must not start what the other is starting.
            let claims = step
                .start
                .iter()
                .map(|n| (n, NodeRunState::Queued))
                .chain(
                    step.upstream_failed
                        .iter()
                        .map(|n| (n, NodeRunState::UpstreamFailed)),
                )
                .chain(step.skipped.iter().map(|n| (n, NodeRunState::Skipped)));
            for (node, to) in claims {
                if let Some(slot) = run.nodes.get_mut(node) {
                    slot.state = to;
                }
            }
            step
        };
        if step.is_empty() {
            return;
        }
        for node in &step.upstream_failed {
            nodes::mark(inner, id, node, NodeRunState::UpstreamFailed, None);
        }
        for node in &step.skipped {
            nodes::mark(inner, id, node, NodeRunState::Skipped, None);
        }
        for node in &step.start {
            nodes::spawn(inner, id, node);
        }
        // A node that could not be built is already terminal; look again.
    }
}

/// Record the run's final state and drop it from memory.
fn finish_run(inner: &Arc<Inner>, id: DagRunId, outcome: DagRunState) {
    let run = {
        let mut state = lock(&inner.state);
        state.values.remove(&id);
        state.runs.remove(&id)
    };
    let Some(run) = run else {
        return;
    };
    let (outcome, stopped) = match &run.stopping {
        Some((Some(state), reason)) => (*state, Some(reason.clone())),
        Some((None, _)) => {
            // Halted by a server stop: recovery writes its final state.
            lock(&inner.run_workflows).remove(&id);
            telemetry::run_halted(&run.workflow);
            tracing::info!(run = %id, workflow = %run.workflow, "run halted by the server stop");
            run.done.send_replace(Some(DagRunState::Interrupted));
            return;
        }
        None => (outcome, None),
    };
    let error = stopped.or_else(|| {
        (outcome == DagRunState::Failed).then(|| {
            let failed: Vec<&str> = run
                .nodes
                .iter()
                .filter(|(_, n)| n.state == NodeRunState::Failed)
                .map(|(k, _)| k.as_str())
                .collect();
            match failed.as_slice() {
                [] => "a node did not finish".to_string(),
                [one] => format!("node {one} failed"),
                many => format!("nodes {} failed", many.join(", ")),
            }
        })
    });
    set_run_state(inner, id, &run.workflow, outcome, error);
    lock(&inner.run_workflows).remove(&id);
    telemetry::run_ended(&run.workflow, outcome, run.started);
    control::run_ended(inner, &run.workflow);
    tracing::info!(run = %id, workflow = %run.workflow, state = ?outcome, "run finished");
    run.done.send_replace(Some(outcome));
}

/// Record a run's state and publish it.
fn set_run_state(
    inner: &Inner,
    id: DagRunId,
    workflow: &str,
    state: DagRunState,
    error: Option<String>,
) {
    let at = Utc::now();
    submit(
        inner,
        Write::DagRunState {
            id,
            state,
            at,
            error: error.clone(),
        },
    );
    publish(
        inner,
        HeddleEvent::DagRunStateChanged {
            run_id: id,
            workflow: workflow.to_string(),
            state,
            error,
            at,
        },
    );
}

/// Hand `write` to the store writer; a node attempt is also published.
fn submit(inner: &Inner, write: Write) {
    if let Write::NodeAttempt(a) = &write {
        if let Some(workflow) = lock(&inner.run_workflows).get(&a.dag_run_id) {
            telemetry::attempt(workflow, a);
        }
    }
    submit_progress(inner, write);
}

/// As [`submit`], for a row written ahead of the node's report (an attempt
/// starting, or the one before it failing). The report writes the same rows
/// again, and only those are counted in the metrics.
fn submit_progress(inner: &Inner, write: Write) {
    if let Write::NodeAttempt(a) = &write {
        publish(
            inner,
            HeddleEvent::NodeRunStateChanged {
                run_id: a.dag_run_id,
                node_id: a.node_id.clone(),
                node_run_id: a.node_run_id,
                attempt: a.attempt,
                state: a.state,
                error: a.error.clone(),
                at: a
                    .finished_at
                    .or(a.started_at)
                    .or(a.queued_at)
                    .unwrap_or_else(Utc::now),
            },
        );
    }
    if let Err(e) = inner.writer.submit(write) {
        tracing::error!("store writer refused a write: {e}");
    }
}

/// Publish on the bus. Having no subscriber is normal.
fn publish(inner: &Inner, event: HeddleEvent) {
    let _ = inner.bus.send(event);
}

/// `conns.<name>.<field>` for expressions: the non-secret fields only.
fn conn_names(server: &ServerConfig) -> Value {
    const PUBLIC: [&str; 4] = ["host", "port", "database", "user"];
    let mut out = Map::new();
    for (name, c) in &server.connections {
        let mut fields = Map::new();
        fields.insert("kind".into(), Value::String(c.kind.clone()));
        for key in PUBLIC {
            if let Some(v) = c.settings.get(key) {
                if let Ok(v) = serde_json::to_value(v) {
                    if v.is_string() || v.is_number() {
                        fields.insert(key.into(), v);
                    }
                }
            }
        }
        out.insert(name.clone(), Value::Object(fields));
    }
    Value::Object(out)
}
