//! [`Run`]: what a code-first node knows about the run it belongs to.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, NaiveDate};
use chrono_tz::Tz;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// The run a node belongs to, available to every step as an input (`run:
/// &Run`) without any node writing it. The coordinator provides it (H7).
#[derive(Debug, Clone, PartialEq)]
pub struct Run {
    id: String,
    workflow: String,
    logical_date: DateTime<Tz>,
    manual: bool,
    dir: PathBuf,
    params: BTreeMap<String, Value>,
}

/// A workflow param that is missing or has the wrong type.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("param `{name}`: {message}")]
pub struct ParamError {
    /// The param name.
    pub name: String,
    /// What is wrong.
    pub message: String,
}

impl Run {
    /// A run of `workflow` for the slot `logical_date`.
    pub fn new(
        id: impl Into<String>,
        workflow: impl Into<String>,
        logical_date: DateTime<Tz>,
        manual: bool,
        dir: impl Into<PathBuf>,
        params: BTreeMap<String, Value>,
    ) -> Self {
        Run {
            id: id.into(),
            workflow: workflow.into(),
            logical_date,
            manual,
            dir: dir.into(),
            params,
        }
    }

    /// The run id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The workflow id.
    pub fn workflow(&self) -> &str {
        &self.workflow
    }

    /// The run's date in the workflow's timezone (`run.date` in files).
    pub fn date(&self) -> NaiveDate {
        self.logical_date.date_naive()
    }

    /// The schedule slot the run is for (`run.logical_date`).
    pub fn logical_date(&self) -> DateTime<Tz> {
        self.logical_date
    }

    /// Whether the run was triggered by hand rather than by the schedule.
    pub fn manual(&self) -> bool {
        self.manual
    }

    /// The run's working directory (`run.dir`).
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The workflow param `name`, converted to `T`.
    pub fn param<T: DeserializeOwned>(&self, name: &str) -> Result<T, ParamError> {
        let err = |message: String| ParamError {
            name: name.to_string(),
            message,
        };
        let value = self.params.get(name).ok_or_else(|| err("not set".into()))?;
        serde_json::from_value(value.clone()).map_err(|e| err(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;

    #[test]
    fn exposes_the_run_and_its_params() {
        let at = chrono_tz::Europe::Athens
            .with_ymd_and_hms(2026, 12, 3, 0, 30, 0)
            .unwrap();
        let params = BTreeMap::from([("full_refresh".to_string(), json!(true))]);
        let run = Run::new("r1", "daily", at, false, "/tmp/r1", params);
        assert_eq!(run.date().to_string(), "2026-12-03");
        assert_eq!(
            (run.id(), run.workflow(), run.manual()),
            ("r1", "daily", false)
        );
        assert_eq!(run.dir(), Path::new("/tmp/r1"));
        assert!(run.param::<bool>("full_refresh").unwrap());
        assert!(run
            .param::<u32>("full_refresh")
            .unwrap_err()
            .message
            .contains("expected"));
        assert_eq!(
            run.param::<bool>("nope").unwrap_err().to_string(),
            "param `nope`: not set"
        );
    }
}
