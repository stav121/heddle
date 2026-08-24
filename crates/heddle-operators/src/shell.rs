//! The `shell` operator: run a command and treat a non-zero exit as failure.

use std::sync::Arc;

use async_trait::async_trait;
use heddle_core::operator::{Operator, OperatorContext, OperatorError};
use serde::Deserialize;
use tokio::process::Command;

/// Parameters for the `shell` operator.
///
/// With no `args`, `command` is run as a full command line through `sh -c`, so
/// pipes and substitutions work. With `args`, `command` is the program and
/// `args` are passed verbatim (no shell involved).
#[derive(Debug, Deserialize)]
struct ShellParams {
    command: String,
    #[serde(default)]
    args: Vec<String>,
}

/// Runs a shell command as a workflow step.
pub struct ShellOperator {
    command: String,
    args: Vec<String>,
}

impl ShellOperator {
    /// Build a `shell` operator from config parameters. Registered under `shell`.
    pub fn from_params(params: toml::Table) -> Result<Arc<dyn Operator>, OperatorError> {
        let params: ShellParams =
            toml::Value::Table(params)
                .try_into()
                .map_err(|e: toml::de::Error| OperatorError::InvalidParams {
                    kind: "shell".to_string(),
                    message: e.to_string(),
                })?;

        Ok(Arc::new(ShellOperator {
            command: params.command,
            args: params.args,
        }))
    }
}

#[async_trait]
impl Operator for ShellOperator {
    fn kind(&self) -> &str {
        "shell"
    }

    async fn run(&self, ctx: &OperatorContext) -> Result<(), OperatorError> {
        let output = if self.args.is_empty() {
            Command::new("sh")
                .arg("-c")
                .arg(&self.command)
                .output()
                .await
        } else {
            Command::new(&self.command).args(&self.args).output().await
        }
        .map_err(|e| OperatorError::Failed(format!("failed to spawn command: {e}")))?;

        for line in String::from_utf8_lossy(&output.stdout).lines() {
            tracing::info!(workflow = %ctx.workflow, step = %ctx.step, "{line}");
        }
        for line in String::from_utf8_lossy(&output.stderr).lines() {
            tracing::warn!(workflow = %ctx.workflow, step = %ctx.step, "{line}");
        }

        if output.status.success() {
            Ok(())
        } else {
            Err(OperatorError::Failed(format!(
                "command exited with {}",
                output.status
            )))
        }
    }
}
