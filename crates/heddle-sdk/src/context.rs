//! The context an operator runs against.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde_json::Value;

use crate::OperatorError;

/// Default cap on the total serialized size of one node's outputs.
pub const DEFAULT_OUTPUT_LIMIT: usize = 64 * 1024;

/// Identity of the node attempt being run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunIds {
    /// The workflow id.
    pub workflow: String,
    /// The node id within the workflow.
    pub node: String,
    /// The run this attempt belongs to. Opaque; a ULID once runs are persisted.
    pub run: String,
    /// The attempt number, from 1.
    pub attempt: u32,
}

impl RunIds {
    /// Identity for one attempt.
    pub fn new(
        workflow: impl Into<String>,
        node: impl Into<String>,
        run: impl Into<String>,
        attempt: u32,
    ) -> Self {
        RunIds {
            workflow: workflow.into(),
            node: node.into(),
            run: run.into(),
            attempt,
        }
    }
}

/// Everything an operator can see while it runs. It never sees a scheduler, a
/// store or a workflow file.
#[non_exhaustive]
pub struct NodeRun {
    /// Which node attempt this is.
    pub ids: RunIds,
    /// The node attempt's log.
    pub log: NodeLog,
    /// Named values this node publishes for downstream nodes and the UI.
    pub outputs: Outputs,
    /// Whether the run has been asked to stop.
    pub cancel: CancelSignal,
}

impl NodeRun {
    /// A context for one attempt, with an empty output set and the given
    /// cancellation signal.
    pub fn new(ids: RunIds, cancel: CancelSignal) -> Self {
        NodeRun {
            log: NodeLog { ids: ids.clone() },
            ids,
            outputs: Outputs::default(),
            cancel,
        }
    }
}

/// The log of one node attempt. Lines are emitted as `tracing` events carrying
/// the workflow, node and attempt, which is what the per-attempt log capture
/// keys on. Registered secrets are masked before a line is emitted.
#[derive(Debug, Clone)]
pub struct NodeLog {
    ids: RunIds,
}

macro_rules! log_method {
    ($(#[$doc:meta])* $name:ident, $level:ident) => {
        $(#[$doc])*
        pub fn $name(&self, message: impl Display) {
            let text = message.to_string();
            tracing::$level!(
                workflow = %self.ids.workflow,
                node = %self.ids.node,
                attempt = self.ids.attempt,
                "{}",
                crate::redact::redact(&text)
            );
        }
    };
}

impl NodeLog {
    log_method!(
        /// Detail useful when diagnosing one run.
        debug,
        debug
    );
    log_method!(
        /// What the node did: rows copied, files written.
        info,
        info
    );
    log_method!(
        /// Degraded but continuing.
        warn,
        warn
    );
    log_method!(
        /// Something failed and needs a human.
        error,
        error
    );
}

/// Named JSON values a node publishes, read downstream as `nodes.<id>.<key>`.
/// The total serialized size is capped.
#[derive(Debug)]
pub struct Outputs {
    values: Mutex<BTreeMap<String, Value>>,
    limit: usize,
}

impl Default for Outputs {
    fn default() -> Self {
        Outputs::with_limit(DEFAULT_OUTPUT_LIMIT)
    }
}

impl Outputs {
    /// An empty set capped at `limit` bytes of serialized JSON.
    pub fn with_limit(limit: usize) -> Self {
        Outputs {
            values: Mutex::new(BTreeMap::new()),
            limit,
        }
    }

    /// Publish `value` under `key`, replacing an earlier value. Registered
    /// secrets inside it are masked. Fails with a permanent error when the
    /// value cannot be serialized or the outputs would exceed the size cap.
    pub fn set(&self, key: &str, value: impl Serialize) -> Result<(), OperatorError> {
        let value = crate::redact::redact_json(serde_json::to_value(value)?);
        let mut values = self.values.lock().unwrap_or_else(|e| e.into_inner());
        let mut next = values.clone();
        next.insert(key.to_string(), value);
        let size = serde_json::to_vec(&next)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if size > self.limit {
            return Err(OperatorError::permanent(format!(
                "outputs would be {size} bytes, over the {} byte limit (key '{key}')",
                self.limit
            )));
        }
        *values = next;
        Ok(())
    }

    /// The value published under `key`, if any.
    pub fn get(&self, key: &str) -> Option<Value> {
        self.values
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    /// Every published value, by key.
    pub fn snapshot(&self) -> BTreeMap<String, Value> {
        self.values
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Where a [`CancelSignal`] reads cancellation from. The runtime implements it
/// over the kernel's task context; tests use [`CancelSignal::manual`].
pub trait CancelSource: Send + Sync {
    /// Whether cancellation has been requested.
    fn is_cancelled(&self) -> bool;
    /// Resolves once cancellation is requested.
    fn cancelled(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Cancellation as seen by an operator. Honouring it is part of the contract:
/// an operator that ignores it is aborted at the cancel grace deadline.
#[derive(Clone)]
pub struct CancelSignal(Arc<dyn CancelSource>);

impl std::fmt::Debug for CancelSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelSignal")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancelSignal {
    /// A signal backed by `source`.
    pub fn new(source: impl CancelSource + 'static) -> Self {
        CancelSignal(Arc::new(source))
    }

    /// A signal that is never raised.
    pub fn never() -> Self {
        CancelSignal::new(Never)
    }

    /// A signal raised by calling the returned function, for tests and tools.
    pub fn manual() -> (Self, impl Fn() + Send + Sync + 'static) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let raise = move || {
            let _ = tx.send(true);
        };
        (CancelSignal::new(Manual(rx)), raise)
    }

    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Resolves once cancellation is requested. Use it in `tokio::select!`
    /// next to the operator's own work.
    pub async fn cancelled(&self) {
        self.0.cancelled().await
    }
}

struct Never;

impl CancelSource for Never {
    fn is_cancelled(&self) -> bool {
        false
    }
    fn cancelled(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }
}

struct Manual(tokio::sync::watch::Receiver<bool>);

impl CancelSource for Manual {
    fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }
    fn cancelled(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let mut rx = self.0.clone();
        Box::pin(async move {
            // An error means the sender is gone, so the signal can never be
            // raised; wait forever rather than reporting a false cancellation.
            if rx.wait_for(|raised| *raised).await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outputs_set_get_and_replace() {
        let out = Outputs::default();
        out.set("rows", 3).unwrap();
        out.set("rows", 4).unwrap();
        out.set("file", "a.csv").unwrap();
        assert_eq!(out.get("rows"), Some(Value::from(4)));
        assert_eq!(out.snapshot().len(), 2);
        assert_eq!(out.get("missing"), None);
    }

    #[test]
    fn outputs_over_the_limit_are_rejected_and_not_stored() {
        let out = Outputs::with_limit(32);
        out.set("small", 1).unwrap();
        let err = out.set("big", "x".repeat(100)).unwrap_err();
        assert!(matches!(err, OperatorError::Permanent(ref m) if m.contains("limit")));
        assert_eq!(out.get("big"), None);
        assert_eq!(out.get("small"), Some(Value::from(1)));
    }

    #[tokio::test]
    async fn manual_signal_raises() {
        let (signal, raise) = CancelSignal::manual();
        assert!(!signal.is_cancelled());
        let waiter = {
            let signal = signal.clone();
            tokio::spawn(async move { signal.cancelled().await })
        };
        raise();
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("cancelled() resolved")
            .unwrap();
        assert!(signal.is_cancelled());
    }

    #[tokio::test]
    async fn never_signal_stays_quiet() {
        let signal = CancelSignal::never();
        assert!(!signal.is_cancelled());
        let res =
            tokio::time::timeout(std::time::Duration::from_millis(20), signal.cancelled()).await;
        assert!(res.is_err(), "never() must not resolve");
    }
}

#[cfg(test)]
mod redaction_tests {
    use super::*;

    #[test]
    fn outputs_mask_secrets() {
        let secret = crate::Secret::new("s3cr3t-output-value");
        let out = Outputs::default();
        out.set("url", format!("https://u:{}@host/x", secret.expose()))
            .unwrap();
        assert_eq!(out.get("url"), Some(Value::from("https://u:***@host/x")));
    }
}
