//! The `shell` operator: run a command and treat a non-zero exit as failure.

use std::collections::BTreeMap;
use std::process::Stdio;

use async_trait::async_trait;
use heddle_sdk::{Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome};
use serde::Deserialize;
use tokio::process::Command;

pub(crate) const KIND: &str = "shell";

/// Parameters for the `shell` operator.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ShellParams {
    /// The command. Without `args` it is a full command line run through
    /// `sh -c`, so pipes and substitutions work. With `args` it is the program
    /// to run, and no shell is involved.
    pub command: String,
    /// Arguments passed verbatim to `command`.
    #[serde(default)]
    pub args: Vec<String>,
    /// Extra environment variables for the command.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Working directory; defaults to the server's.
    #[serde(default)]
    pub cwd: Option<String>,
}

/// Runs a command. Stdout lines are logged at info, stderr lines at warn. The
/// exit code is published as the output `exit_code`.
#[derive(Debug)]
pub struct Shell {
    params: ShellParams,
}

#[async_trait]
impl Operator for Shell {
    type Params = ShellParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            KIND,
            "Run a command with sh -c, or a program with arguments; a non-zero exit fails the node",
        )
    }

    fn build(params: ShellParams, _: &Connections) -> Result<Self, OperatorError> {
        if params.command.trim().is_empty() {
            return Err(OperatorError::config("`command` must not be empty"));
        }
        Ok(Shell { params })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let p = &self.params;
        let mut cmd = if p.args.is_empty() {
            let mut c = Command::new("sh");
            c.arg("-c").arg(&p.command);
            c
        } else {
            let mut c = Command::new(&p.command);
            c.args(&p.args);
            c
        };
        cmd.envs(&p.env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(cwd) = &p.cwd {
            cmd.current_dir(cwd);
        }

        // A program that cannot be started will not start on a retry either.
        let child = cmd.spawn().map_err(|e| {
            OperatorError::permanent(format!("failed to start `{}`: {e}", p.command))
        })?;

        // kill_on_drop stops the process if cancellation wins the race.
        let output = tokio::select! {
            out = child.wait_with_output() => out.map_err(OperatorError::from)?,
            _ = ctx.cancel.cancelled() => return Err(OperatorError::Cancelled),
        };

        for line in String::from_utf8_lossy(&output.stdout).lines() {
            ctx.log.info(line);
        }
        for line in String::from_utf8_lossy(&output.stderr).lines() {
            ctx.log.warn(line);
        }

        if let Some(code) = output.status.code() {
            ctx.outputs.set("exit_code", code)?;
        }
        if output.status.success() {
            Ok(Outcome::Success)
        } else {
            // A failing command may well succeed when run again (a flaky
            // network call inside a script), so let the node's retry policy
            // decide.
            Err(OperatorError::transient(format!(
                "command exited with {}",
                output.status
            )))
        }
    }
}

heddle_sdk::register!(Shell);

#[cfg(test)]
mod tests {
    use heddle_sdk::testing;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn runs_a_command_line_and_publishes_the_exit_code() {
        let out = testing::run::<Shell>(json!({ "command": "echo hi | tr a-z A-Z" }))
            .await
            .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert_eq!(out.outputs["exit_code"], 0);
    }

    #[tokio::test]
    async fn non_zero_exit_is_a_transient_failure() {
        let out = testing::run::<Shell>(json!({ "command": "exit 3" }))
            .await
            .unwrap();
        let err = out.result.unwrap_err();
        assert!(err.is_retryable());
        assert!(err.to_string().contains("exit"), "{err}");
        assert_eq!(out.outputs["exit_code"], 3);
    }

    #[tokio::test]
    async fn program_with_args_and_env_bypasses_the_shell() {
        let out = testing::run::<Shell>(json!({
            "command": "sh",
            "args": ["-c", "test \"$GREETING\" = '$HOME literal'"],
            "env": { "GREETING": "$HOME literal" },
        }))
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
    }

    #[tokio::test]
    async fn cwd_is_honoured() {
        let dir = std::env::temp_dir();
        let out = testing::run::<Shell>(json!({
            "command": "test \"$(pwd -P)\" = \"$(cd \"$DIR\" && pwd -P)\"",
            "env": { "DIR": dir.to_string_lossy() },
            "cwd": dir.to_string_lossy(),
        }))
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
    }

    #[tokio::test]
    async fn missing_program_is_permanent() {
        let out = testing::run::<Shell>(json!({
            "command": "/nonexistent/heddle-test-binary",
            "args": ["x"],
        }))
        .await
        .unwrap();
        let err = out.result.unwrap_err();
        assert!(matches!(err, OperatorError::Permanent(_)), "{err:?}");
    }

    #[tokio::test]
    async fn bad_params_are_config_errors() {
        for params in [
            json!({}),
            json!({ "command": "" }),
            json!({ "command": "true", "unknown": 1 }),
        ] {
            let err = testing::run::<Shell>(params.clone()).await.unwrap_err();
            assert!(matches!(err, OperatorError::Config(_)), "{params}: {err:?}");
        }
    }

    #[tokio::test]
    async fn cancellation_stops_the_command() {
        let registration = heddle_sdk::OperatorRegistration::of::<Shell>("test");
        let registry = heddle_sdk::Registry::from_registrations([&registration]).unwrap();
        let (signal, raise) = heddle_sdk::CancelSignal::manual();
        let conns = heddle_sdk::Connections::none();
        let run = testing::run_in(
            &registry,
            KIND,
            json!({ "command": "sleep 30" }),
            &conns,
            signal,
        );
        let started = std::time::Instant::now();
        let (out, ()) = tokio::join!(run, async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            raise();
        });
        assert_eq!(out.unwrap().result, Err(OperatorError::Cancelled));
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }

    #[test]
    fn registered_with_a_schema() {
        let registry = heddle_sdk::Registry::from_inventory().unwrap();
        let info = registry
            .list()
            .find(|i| i.kind == KIND)
            .expect("shell registered");
        assert_eq!(info.crate_name, "heddle-operators");
        let props = &info.params_schema["properties"];
        assert!(props["command"]["description"]
            .as_str()
            .unwrap()
            .contains("sh -c"));
        assert_eq!(info.params_schema["required"], json!(["command"]));
    }
}
