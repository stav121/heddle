//! Diagnostics: what the loader found wrong, and where.

use serde::Serialize;

/// How bad a finding is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// The workflow is not loaded (or the previous version stays live).
    Error,
    /// Loaded, but probably not what the author meant.
    Warning,
}

/// One finding. `rule` is a stable code, used by tests and by CI tooling that
/// reads `heddle validate --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Diagnostic {
    /// Error or warning.
    pub severity: Severity,
    /// Stable rule code, for example `unknown-operator`.
    pub rule: &'static str,
    /// The file, relative to the workflow directory.
    pub file: String,
    /// 1-based line, when it could be located.
    pub line: Option<usize>,
    /// The workflow id, when known.
    pub workflow: Option<String>,
    /// The node id, when the finding is about a node.
    pub node: Option<String>,
    /// What is wrong and, where possible, what to write instead.
    pub message: String,
}

impl Diagnostic {
    /// Whether this finding stops the workflow from loading.
    pub fn is_error(&self) -> bool {
        self.severity == Severity::Error
    }
}

impl std::fmt::Display for Diagnostic {
    /// `file:line: node x: error[rule]: message`
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.file)?;
        if let Some(line) = self.line {
            write!(f, ":{line}")?;
        }
        write!(f, ": ")?;
        if let Some(node) = &self.node {
            write!(f, "node {node}: ")?;
        }
        let sev = match self.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
        };
        write!(f, "{sev}[{}]: {}", self.rule, self.message)
    }
}

/// Collects diagnostics for one file.
pub(crate) struct Sink<'a> {
    pub(crate) file: &'a str,
    pub(crate) workflow: Option<String>,
    pub(crate) out: Vec<Diagnostic>,
}

impl<'a> Sink<'a> {
    pub(crate) fn new(file: &'a str) -> Self {
        Sink {
            file,
            workflow: None,
            out: Vec::new(),
        }
    }

    pub(crate) fn push(
        &mut self,
        severity: Severity,
        rule: &'static str,
        line: Option<usize>,
        node: Option<&str>,
        message: impl Into<String>,
    ) {
        self.out.push(Diagnostic {
            severity,
            rule,
            file: self.file.to_string(),
            line,
            workflow: self.workflow.clone(),
            node: node.map(str::to_string),
            message: message.into(),
        });
    }

    pub(crate) fn error(
        &mut self,
        rule: &'static str,
        line: Option<usize>,
        node: Option<&str>,
        message: impl Into<String>,
    ) {
        self.push(Severity::Error, rule, line, node, message);
    }

    pub(crate) fn warn(
        &mut self,
        rule: &'static str,
        line: Option<usize>,
        node: Option<&str>,
        message: impl Into<String>,
    ) {
        self.push(Severity::Warning, rule, line, node, message);
    }

    pub(crate) fn has_errors(&self) -> bool {
        self.out.iter().any(Diagnostic::is_error)
    }
}
