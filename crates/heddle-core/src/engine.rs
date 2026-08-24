//! Scheduler glue: turn configured workflows into `tasklet` tasks, and map the
//! live scheduler state back into the API's `WorkflowSummary` shape.
//!
//! For M1 a workflow is one `tasklet` task whose steps run in sequence; DAG
//! dependencies come later.

use chrono::Utc;
use tasklet::task::{TaskStepStatusErr, TaskStepStatusOk};
use tasklet::{RunOutcome, SchedulerHandle, Task, TaskBuilder, TaskContext, TaskScheduler};

use crate::config::{Config, WorkflowConfig};
use crate::model::{WorkflowStatus, WorkflowSummary};
use crate::operator::{OperatorContext, OperatorError, Registry};

/// How often the scheduler polls for due tasks, in milliseconds.
const SCHEDULER_TICK_MS: usize = 500;

/// Errors from building the scheduler out of a config.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("workflow '{workflow}', step '{step}': {source}")]
    Operator {
        workflow: String,
        step: String,
        source: OperatorError,
    },
    #[error("workflow '{workflow}': {message}")]
    Build { workflow: String, message: String },
}

/// Static metadata for a configured workflow, kept beside the live scheduler
/// state so the API can report the schedule and description.
#[derive(Debug, Clone)]
pub struct WorkflowMeta {
    pub name: String,
    pub schedule: String,
    pub description: Option<String>,
    pub enabled: bool,
}

/// The result of building the engine: a scheduler ready to run and the metadata
/// for the workflows registered on it.
pub struct Built {
    pub scheduler: TaskScheduler<Utc>,
    pub metas: Vec<WorkflowMeta>,
}

/// Build a scheduler from `config`, resolving each step's operator against
/// `registry`. Disabled workflows are registered but start paused.
pub fn build(config: &Config, registry: &Registry) -> Result<Built, EngineError> {
    let mut scheduler = TaskScheduler::new(SCHEDULER_TICK_MS, Utc);
    let mut metas = Vec::with_capacity(config.workflows.len());

    for wf in &config.workflows {
        let task = build_task(wf, registry)?;
        scheduler
            .add_task(Ok(task))
            .map_err(|e| EngineError::Build {
                workflow: wf.name.clone(),
                message: e.to_string(),
            })?;
        metas.push(WorkflowMeta {
            name: wf.name.clone(),
            schedule: wf.schedule.clone(),
            description: wf.description.clone(),
            enabled: wf.enabled,
        });
    }

    // A disabled workflow is registered so it shows on the dashboard, but paused
    // so its schedule does not fire until resumed.
    let handle = scheduler.handle();
    for wf in &config.workflows {
        if !wf.enabled {
            handle.pause_name(&wf.name);
        }
    }

    Ok(Built { scheduler, metas })
}

/// Build a single `tasklet` task from a workflow config.
fn build_task(wf: &WorkflowConfig, registry: &Registry) -> Result<Task<Utc>, EngineError> {
    let mut builder = TaskBuilder::new(Utc).every(&wf.schedule).name(&wf.name);
    if let Some(description) = &wf.description {
        builder = builder.description(description);
    }

    for step in &wf.steps {
        let operator = registry
            .build(&step.operator, step.params.clone())
            .map_err(|source| EngineError::Operator {
                workflow: wf.name.clone(),
                step: step.name.clone(),
                source,
            })?;

        let workflow_name = wf.name.clone();
        let step_name = step.name.clone();

        builder = builder.add_step(&step.name, move |ctx: TaskContext| {
            let operator = operator.clone();
            let workflow = workflow_name.clone();
            let step = step_name.clone();
            async move {
                let op_ctx = OperatorContext {
                    workflow,
                    step,
                    run_id: ctx.run_id(),
                    attempt: ctx.attempt(),
                };
                match operator.run(&op_ctx).await {
                    Ok(()) => Ok(TaskStepStatusOk::Success),
                    Err(e) => {
                        tracing::error!(
                            workflow = %op_ctx.workflow,
                            step = %op_ctx.step,
                            error = %e,
                            "step failed"
                        );
                        Err(TaskStepStatusErr::Error)
                    }
                }
            }
        });
    }

    builder.build().map_err(|e| EngineError::Build {
        workflow: wf.name.clone(),
        message: e.to_string(),
    })
}

/// A point-in-time view of every registered workflow, merging live scheduler
/// state with the static config metadata.
pub fn snapshot(handle: &SchedulerHandle, metas: &[WorkflowMeta]) -> Vec<WorkflowSummary> {
    handle
        .statuses()
        .into_iter()
        .map(|state| {
            let name = state.name.clone().unwrap_or_else(|| state.id.to_string());
            let meta = metas.iter().find(|m| m.name == name);

            let status = if state.paused {
                WorkflowStatus::Paused
            } else if state.running {
                WorkflowStatus::Running
            } else {
                match state.last_outcome {
                    Some(RunOutcome::Failed) => WorkflowStatus::Failed,
                    _ => WorkflowStatus::Idle,
                }
            };

            let last_run = handle
                .history(state.id)
                .last()
                .map(|record| record.started_at.to_rfc3339());

            WorkflowSummary {
                schedule: meta.map(|m| m.schedule.clone()).unwrap_or_default(),
                id: name.clone(),
                name,
                status,
                last_run,
                next_run: state.next_exec.map(|t| t.to_rfc3339()),
            }
        })
        .collect()
}
