//! The operator extension seam: the `Operator` trait, the runtime context handed
//! to it, and a `Registry` that builds operators by kind from config parameters.
//!
//! New job types are added by implementing `Operator` and registering a
//! constructor; the core does not change.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

/// Errors an operator can produce while being built or run.
#[derive(Debug, thiserror::Error)]
pub enum OperatorError {
    /// No operator is registered under the requested kind.
    #[error("unknown operator kind '{0}'")]
    UnknownKind(String),
    /// The configured parameters did not match what the operator expects.
    #[error("invalid parameters for operator '{kind}': {message}")]
    InvalidParams { kind: String, message: String },
    /// The operator ran but failed.
    #[error("{0}")]
    Failed(String),
}

/// Runtime context for a single operator invocation, derived from the task run.
#[derive(Debug, Clone)]
pub struct OperatorContext {
    /// Name of the workflow this step belongs to.
    pub workflow: String,
    /// Name of the step being run.
    pub step: String,
    /// Id of the current run (monotonic per workflow).
    pub run_id: usize,
    /// Attempt number for this step, starting at 1.
    pub attempt: u32,
}

/// A unit of work behind a workflow step. Implementations are pre-compiled Rust
/// types selected by kind and configured from parameters.
#[async_trait]
pub trait Operator: Send + Sync {
    /// The operator's kind name, e.g. `"shell"`.
    fn kind(&self) -> &str;

    /// Run one invocation. Returning `Ok` marks the step successful; returning
    /// `Err` fails the step (and, under a retry policy, may be retried).
    async fn run(&self, ctx: &OperatorContext) -> Result<(), OperatorError>;
}

/// Builds an operator instance from its configured parameters.
pub type Constructor =
    Box<dyn Fn(toml::Table) -> Result<Arc<dyn Operator>, OperatorError> + Send + Sync>;

/// Maps operator kinds to their constructors.
#[derive(Default)]
pub struct Registry {
    constructors: HashMap<String, Constructor>,
}

impl Registry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a constructor under `kind`, replacing any existing one.
    pub fn register(&mut self, kind: impl Into<String>, constructor: Constructor) {
        self.constructors.insert(kind.into(), constructor);
    }

    /// Build an operator of `kind` from `params`.
    pub fn build(
        &self,
        kind: &str,
        params: toml::Table,
    ) -> Result<Arc<dyn Operator>, OperatorError> {
        let constructor = self
            .constructors
            .get(kind)
            .ok_or_else(|| OperatorError::UnknownKind(kind.to_string()))?;
        constructor(params)
    }

    /// The registered operator kinds.
    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.constructors.keys().map(String::as_str)
    }
}
