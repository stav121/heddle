//! An operator and a Rust tasklet step run as the same internal node type, in
//! one tasklet task, on a real scheduler.

use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use heddle_core::node::Node;
use heddle_sdk::{
    Connections, NodeRun, Operator, OperatorError, OperatorRegistration, OperatorSpec, Outcome,
    Registry,
};
use tasklet::step::StepSignature;
use tasklet::task::{StepFuture, TaskStepStatusOk};
use tasklet::{RunOutcome, RunReport, SchedulerEvent, Step, StepStatus, TaskBuilder, TaskContext};

static OPERATOR_RUNS: AtomicUsize = AtomicUsize::new(0);

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct CountParams {
    fail: bool,
    #[serde(default)]
    transient: bool,
}

struct Count {
    fail: bool,
    transient: bool,
}

#[async_trait::async_trait]
impl Operator for Count {
    type Params = CountParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action("test.count", "Counts its runs")
    }

    fn build(p: CountParams, _: &Connections) -> Result<Self, OperatorError> {
        Ok(Count {
            fail: p.fail,
            transient: p.transient,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        OPERATOR_RUNS.fetch_add(1, Ordering::SeqCst);
        ctx.outputs.set("node", &ctx.ids.node)?;
        if self.fail && self.transient {
            Err(OperatorError::transient("asked to fail, transiently"))
        } else if self.fail {
            Err(OperatorError::permanent("asked to fail"))
        } else {
            Ok(Outcome::Success)
        }
    }
}

/// A hand-written tasklet step, as a code-first node would be.
struct Mark(Arc<AtomicUsize>);

impl Step for Mark {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("mark")
    }
    fn call(&mut self, _ctx: TaskContext) -> StepFuture {
        let hits = self.0.clone();
        Box::pin(async move {
            hits.fetch_add(1, Ordering::SeqCst);
            Ok(TaskStepStatusOk::Success)
        })
    }
    fn signature(&self) -> Option<StepSignature> {
        Some(StepSignature::new())
    }
}

fn registry() -> Registry {
    static REG: OperatorRegistration = OperatorRegistration::of::<Count>("heddle-core-tests");
    Registry::from_registrations([&REG]).unwrap()
}

async fn run_task(fail: bool) -> RunReport {
    run_task_with(fail, false).await
}

/// One run of an operator node then a Rust step, with two retries allowed.
async fn run_task_with(fail: bool, transient: bool) -> RunReport {
    let registry = registry();
    let op = registry
        .build(
            "test.count",
            serde_json::json!({ "fail": fail, "transient": transient }),
            &Connections::none(),
        )
        .unwrap();
    let hits = Arc::new(AtomicUsize::new(0));

    let task = TaskBuilder::new(Utc)
        .every("0 0 0 1 1 * 2099")
        .name("mixed")
        .retry(tasklet::RetryPolicy::fixed(2, Duration::from_millis(1)))
        .step(Node::operator("count", op).into_step("wf"))
        .step(Node::step(Mark(hits.clone())).into_step("wf"))
        .build();

    let mut scheduler = tasklet::TaskScheduler::new(20, Utc);
    scheduler.add_task(task).unwrap();
    let handle = scheduler.handle();
    let mut events = handle.subscribe();
    let runner = tokio::spawn(async move { scheduler.run().await });

    assert!(handle.trigger_name("mixed"));
    let report = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(SchedulerEvent::RunFinished { report }) = events.recv().await {
                return report;
            }
        }
    })
    .await
    .expect("run finished");

    handle.shutdown();
    runner.await.unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        if fail { 0 } else { 1 },
        "the Rust step runs only after a successful operator"
    );
    report
}

#[tokio::test]
async fn operator_and_rust_step_share_one_task() {
    let before = OPERATOR_RUNS.load(Ordering::SeqCst);
    let report = run_task(false).await;
    assert_eq!(report.record.outcome, Some(RunOutcome::Success));
    assert_eq!(report.steps.len(), 2);
    assert_eq!(report.steps[0].description.as_deref(), Some("count"));
    assert_eq!(report.steps[1].description.as_deref(), Some("mark"));
    assert!(report
        .steps
        .iter()
        .all(|s| s.status == StepStatus::Succeeded));
    assert!(OPERATOR_RUNS.load(Ordering::SeqCst) > before);
}

#[tokio::test]
async fn operator_failure_fails_the_run_with_its_reason() {
    let report = run_task(true).await;
    assert_eq!(report.record.outcome, Some(RunOutcome::Failed));
    assert_eq!(report.record.failed_step, Some(0));
    assert_eq!(report.record.error.as_deref(), Some("asked to fail"));
    assert_eq!(report.steps[1].status, StepStatus::Skipped);
}

#[tokio::test]
async fn only_a_transient_operator_error_is_retried() {
    let report = run_task_with(true, false).await;
    assert_eq!(
        report.steps[0].attempts, 1,
        "a permanent error is not retried"
    );

    let report = run_task_with(true, true).await;
    assert_eq!(report.record.outcome, Some(RunOutcome::Failed));
    assert_eq!(
        report.steps[0].attempts, 3,
        "a transient error uses its retries"
    );
    assert_eq!(
        report.record.error.as_deref(),
        Some("asked to fail, transiently")
    );
}
