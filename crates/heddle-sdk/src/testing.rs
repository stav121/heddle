//! Helpers for testing operators without a scheduler, a store or a server.
//!
//! ```
//! # use heddle_sdk::*;
//! # #[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
//! # struct P { name: String }
//! # #[operator(kind = "doc.greet")]
//! # async fn greet(ctx: &NodeRun, p: P) -> Result<(), OperatorError> {
//! #     ctx.outputs.set("text", format!("hello, {}", p.name))
//! # }
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let out = heddle_sdk::testing::run_kind("doc.greet", serde_json::json!({"name": "ada"}))
//!     .await
//!     .unwrap();
//! assert_eq!(out.result, Ok(Outcome::Success));
//! assert_eq!(out.outputs["text"], "hello, ada");
//! # }
//! ```

use std::collections::BTreeMap;

use serde_json::Value;

use crate::{
    CancelSignal, Connections, NodeRun, Operator, OperatorError, OperatorRegistration, Outcome,
    Registry, RunIds,
};

/// What one test run of an operator produced.
#[derive(Debug)]
pub struct TestRun {
    /// The operator's result.
    pub result: Result<Outcome, OperatorError>,
    /// The outputs it published, also on failure.
    pub outputs: BTreeMap<String, Value>,
}

/// Build operator type `T` from JSON params and run it once. A build error is
/// returned as `Err`; a run error is in [`TestRun::result`].
pub async fn run<T: Operator>(params: Value) -> Result<TestRun, OperatorError> {
    run_with::<T>(params, Connections::none()).await
}

/// [`run`] with connections bound.
pub async fn run_with<T: Operator>(
    params: Value,
    conns: Connections,
) -> Result<TestRun, OperatorError> {
    let registration = OperatorRegistration::of::<T>("test");
    let registry = Registry::from_registrations([&registration])
        .map_err(|e| OperatorError::config(e.to_string()))?;
    run_in(
        &registry,
        T::spec().kind,
        params,
        &conns,
        CancelSignal::never(),
    )
    .await
}

/// Look up `kind` among the operators linked into the test binary and run it
/// once. Useful for `#[operator]` functions, whose generated type is hidden.
pub async fn run_kind(kind: &str, params: Value) -> Result<TestRun, OperatorError> {
    let registry = Registry::from_inventory().map_err(|e| OperatorError::config(e.to_string()))?;
    run_in(
        &registry,
        kind,
        params,
        &Connections::none(),
        CancelSignal::never(),
    )
    .await
}

/// Run `kind` from `registry` once with the given connections and
/// cancellation signal.
pub async fn run_in(
    registry: &Registry,
    kind: &str,
    params: Value,
    conns: &Connections,
    cancel: CancelSignal,
) -> Result<TestRun, OperatorError> {
    let op = registry
        .build(kind, params, conns)
        .map_err(OperatorError::redacted)?;
    let ctx = NodeRun::new(RunIds::new("test", kind, "test-run", 1), cancel);
    let result = op.run(&ctx).await;
    // Errors leave the operator the way the runtime reports them: masked.
    let result = result.map_err(OperatorError::redacted);
    Ok(TestRun {
        result,
        outputs: ctx.outputs.snapshot(),
    })
}
