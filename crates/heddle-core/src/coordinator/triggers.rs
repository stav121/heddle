//! Trigger tasks: one kernel task `wf:{workflow}` per scheduled workflow,
//! kept in step with the loaded definitions.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde_json::Map;
use tasklet::task::{TaskStepStatusErr, TaskStepStatusOk};
use tasklet::{MissedRunPolicy, OverlapPolicy, TaskBuilder};

use super::{lock, start_run, CoordinatorError, Inner, RunRequest};
use crate::definitions::model::{Overlap, Schedule, WorkflowDef};
use crate::definitions::DefinitionSet;
use crate::store::{RunTrigger, StoreError};

/// How late a slot may fire and still start a run. A slot missed by more
/// (the process was down) is left to catch-up (L4), not run on start.
const MISSED_GRACE: Duration = Duration::from_secs(60);

/// The kernel task name of a workflow's trigger task.
pub(super) fn task_name(workflow: &str) -> String {
    format!("wf:{workflow}")
}

/// Keep the trigger tasks in step with every new definition set until the
/// coordinator is dropped.
pub(super) async fn follow(inner: Weak<Inner>, schedule: bool) {
    let Some(mut rx) = inner.upgrade().map(|i| i.definitions.subscribe()) else {
        return;
    };
    loop {
        let set = rx.borrow_and_update().clone();
        match inner.upgrade() {
            Some(i) => {
                super::publish(
                    &i,
                    super::HeddleEvent::DefinitionsReloaded {
                        generation: set.generation,
                        workflows: set.workflows.len(),
                        errors: set.diagnostics.iter().filter(|d| d.is_error()).count(),
                    },
                );
                if schedule {
                    sync(&i, &set).await
                }
            }
            None => return,
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// What a trigger task is built from; a change means rebuilding it.
fn key(def: &WorkflowDef) -> Option<String> {
    let when = match &def.schedule {
        Schedule::Once(at) if *at <= Utc::now() => return None,
        Schedule::Once(at) => format!("once {}", at.to_rfc3339()),
        other => other.cron()?,
    };
    Some(format!(
        "{when} {} {:?} {}",
        def.timezone, def.overlap, def.max_active_runs
    ))
}

/// A workflow seen for the first time with `enabled: false` starts paused;
/// after that, pause and resume decide.
pub(super) fn note_new(state: &mut super::State, set: &DefinitionSet) {
    for (id, w) in &set.workflows {
        if state.known.insert(id.clone()) && !w.definition.enabled {
            state.paused.insert(id.clone());
        }
    }
}

async fn sync(inner: &Arc<Inner>, set: &DefinitionSet) {
    let desired: BTreeMap<&str, (String, &WorkflowDef)> = set
        .workflows
        .iter()
        .filter_map(|(id, w)| key(&w.definition).map(|k| (id.as_str(), (k, &w.definition))))
        .collect();
    let current = {
        let mut state = lock(&inner.state);
        if state.stopping {
            return;
        }
        note_new(&mut state, set);
        state.triggers.clone()
    };

    for (id, old) in &current {
        if desired.get(id.as_str()).map(|(k, _)| k) != Some(old) {
            remove(inner, id).await;
        }
    }
    for (id, (k, def)) in desired {
        if current.get(id) == Some(&k) {
            continue;
        }
        match inner
            .spawner
            .spawn_get_id(build(Arc::downgrade(inner), def))
            .await
        {
            Ok(_) => {
                let paused = {
                    let mut state = lock(&inner.state);
                    state.triggers.insert(id.to_string(), k);
                    state.paused.contains(id)
                };
                if paused {
                    inner.handle.pause_name(&task_name(id));
                }
            }
            Err(e) => {
                let message = format!("cannot schedule workflow {id}: {e}");
                tracing::error!("{message}");
                super::publish(inner, super::HeddleEvent::SchedulerWarning { message });
            }
        }
    }
}

/// Remove a workflow's trigger task and wait until the kernel has dropped
/// it, so a new task can take the name. A run it started keeps going.
async fn remove(inner: &Arc<Inner>, id: &str) {
    lock(&inner.state).triggers.remove(id);
    let name = task_name(id);
    if !inner.handle.remove_name(&name) {
        return;
    }
    for _ in 0..200 {
        if inner.handle.id_of_name(&name).is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tracing::warn!(workflow = id, "the old trigger task is still registered");
}

fn build(inner: Weak<Inner>, def: &WorkflowDef) -> tasklet::TaskResult<tasklet::Task<Tz>> {
    let mut builder = TaskBuilder::new(def.timezone)
        .name(&task_name(&def.id))
        .history_limit(5)
        .overlap(match def.overlap {
            Overlap::Skip => OverlapPolicy::Skip,
            Overlap::Queue => OverlapPolicy::Queue,
        })
        .missed_runs(MissedRunPolicy::Skip {
            grace: MISSED_GRACE,
        });
    let once = match &def.schedule {
        Schedule::Once(at) => {
            builder = builder.at(*at);
            Some(*at)
        }
        other => {
            builder = builder.every(&other.cron().unwrap_or_default());
            None
        }
    };
    let workflow = def.id.clone();
    let cron = def.schedule.cron();
    let tz = def.timezone;
    // With one run at a time the step waits for the run, so the kernel's
    // overlap policy applies to whole runs (ADR-010). With more, it returns
    // at once and the coordinator limits active runs (H7c).
    let wait = def.max_active_runs <= 1;
    let max_active = def.max_active_runs;
    let overlap = def.overlap;
    builder
        .add_step("start run", move |_ctx| {
            let inner = inner.clone();
            let workflow = workflow.clone();
            let cron = cron.clone();
            async move {
                let Some(inner) = inner.upgrade() else {
                    return Ok(TaskStepStatusOk::Skipped);
                };
                let now = Utc::now();
                let slot = once
                    .or_else(|| cron.as_deref().and_then(|c| slot_at(c, tz, now)))
                    .unwrap_or(now);
                if !wait && !super::control::admit(&inner, &workflow, max_active, overlap, slot) {
                    return Ok(TaskStepStatusOk::Skipped);
                }
                let request = RunRequest {
                    logical_date: Some(slot),
                    trigger: RunTrigger::Scheduled,
                    params: Map::new(),
                    retry_of: None,
                };
                let started = start_run(&inner, &workflow, request).await;
                drop(inner);
                match started {
                    Ok((_, mut done)) => {
                        while wait && done.borrow_and_update().is_none() {
                            if done.changed().await.is_err() {
                                break;
                            }
                        }
                        Ok(TaskStepStatusOk::Success)
                    }
                    Err(CoordinatorError::Store(StoreError::DuplicateRun { .. })) => {
                        tracing::info!(workflow, slot = %slot, "the slot already has a run");
                        Ok(TaskStepStatusOk::Skipped)
                    }
                    // Permanent: no retry, and the task stays scheduled.
                    Err(e) => Err(TaskStepStatusErr::permanent(e.to_string())),
                }
            }
        })
        .build()
}

/// The slot of `cron` nearest to `now`, read in `tz`: the slot the kernel
/// is firing for, whether it fires a little late or a few milliseconds
/// early.
pub(super) fn slot_at(cron: &str, tz: Tz, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let schedule = cron::Schedule::from_str(cron).ok()?;
    let local = now.with_timezone(&tz);
    let prev = schedule
        .after(&(local + chrono::Duration::milliseconds(1)))
        .next_back();
    let next = schedule.after(&local).next();
    let distance = |t: &DateTime<Tz>| (t.with_timezone(&Utc) - now).abs();
    let slot = match (prev, next) {
        (Some(p), Some(n)) if distance(&n) < distance(&p) => n,
        (Some(p), _) => p,
        (None, n) => n?,
    };
    Some(slot.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn the_slot_is_the_latest_cron_time_not_after_now() {
        let tz = chrono_tz::Europe::Athens;
        let at = |h, m, s| {
            tz.with_ymd_and_hms(2026, 12, 3, h, m, s)
                .unwrap()
                .with_timezone(&Utc)
        };
        let cron = "0 30 2 * * * *";
        assert_eq!(slot_at(cron, tz, at(2, 30, 0)), Some(at(2, 30, 0)));
        assert_eq!(
            slot_at(cron, tz, at(2, 30, 3)),
            Some(at(2, 30, 0)),
            "fired late"
        );
        let early = at(2, 30, 0) - chrono::Duration::milliseconds(4);
        assert_eq!(slot_at(cron, tz, early), Some(at(2, 30, 0)), "fired early");
        assert_eq!(
            slot_at(cron, tz, at(14, 0, 0)),
            Some(at(2, 30, 0)),
            "the nearer of yesterday's and today's"
        );
    }

    #[test]
    fn a_past_once_and_a_manual_workflow_get_no_trigger_task() {
        let mut def = WorkflowDef::new("w");
        assert_eq!(key(&def), None);
        def.schedule = Schedule::Once(Utc::now() - chrono::Duration::hours(1));
        assert_eq!(key(&def), None);
        def.schedule = Schedule::DailyAt {
            hour: 2,
            minute: 30,
        };
        assert_eq!(key(&def).unwrap(), "0 30 2 * * * * UTC Skip 1");
    }
}
