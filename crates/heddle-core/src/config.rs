//! Workflow configuration: the serde schema for a workflows file and a loader.
//!
//! A workflow is a named, scheduled unit with an ordered list of steps. Each step
//! names an operator kind (e.g. `shell`) and carries that operator's parameters
//! inline. Schedules use `tasklet`'s 7-field cron
//! (`sec min hour day-of-month month day-of-week year`).

use std::path::{Path, PathBuf};

use serde::Deserialize;

/// Environment variable that overrides the config file path.
pub const CONFIG_PATH_ENV: &str = "HEDDLE_CONFIG";

/// Default config file path, relative to the working directory.
pub const DEFAULT_CONFIG_PATH: &str = "config/workflows.toml";

/// The full set of configured workflows.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Config {
    /// Each `[[workflow]]` table in the file.
    #[serde(default, rename = "workflow")]
    pub workflows: Vec<WorkflowConfig>,
}

/// A single configured workflow.
#[derive(Debug, Clone, Deserialize)]
pub struct WorkflowConfig {
    /// Unique name; also the workflow's stable id in the API.
    pub name: String,
    /// Cron schedule (tasklet 7-field format).
    pub schedule: String,
    /// Optional human-readable description.
    #[serde(default)]
    pub description: Option<String>,
    /// Whether the workflow is scheduled. A disabled workflow is registered but
    /// starts paused. Defaults to true.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Ordered steps run in sequence on each execution.
    #[serde(default, rename = "step")]
    pub steps: Vec<StepConfig>,
}

/// A single step within a workflow: one operator invocation.
#[derive(Debug, Clone, Deserialize)]
pub struct StepConfig {
    /// Step name, used in logs and step state.
    pub name: String,
    /// Operator kind to run, resolved against the registry (e.g. `shell`).
    pub operator: String,
    /// Operator-specific parameters, captured from the remaining keys.
    #[serde(flatten)]
    pub params: toml::Table,
}

fn default_enabled() -> bool {
    true
}

/// Errors from loading a config file.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse config file {path}: {source}")]
    Parse {
        path: PathBuf,
        source: toml::de::Error,
    },
}

/// Resolve the config path from `HEDDLE_CONFIG`, falling back to the default.
pub fn resolve_path() -> PathBuf {
    std::env::var_os(CONFIG_PATH_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_PATH))
}

/// Load workflows from `path`. A missing file yields an empty config so the
/// server still starts (with no workflows); read and parse errors are returned.
pub fn load(path: impl AsRef<Path>) -> Result<Config, ConfigError> {
    let path = path.as_ref();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(e) => {
            return Err(ConfigError::Read {
                path: path.to_path_buf(),
                source: e,
            })
        }
    };

    toml::from_str(&text).map_err(|e| ConfigError::Parse {
        path: path.to_path_buf(),
        source: e,
    })
}
