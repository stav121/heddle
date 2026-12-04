//! The operator SDK for Heddle.
//!
//! An operator is the executable behind a workflow node: a Rust type that
//! declares typed parameters, builds itself once per node run, and runs once
//! against a [`NodeRun`] context. Operators are compiled in and register
//! themselves through [`inventory`], so linking a crate is enough to make its
//! operators available.
//!
//! Two ways to write one:
//!
//! - implement [`Operator`] and call [`register!`] (for operators that do
//!   expensive set-up once in [`Operator::build`]);
//! - mark an async function with [`#[operator]`](operator), which generates the
//!   trait implementation and the registration.
//!
//! ```
//! use heddle_sdk::{operator, NodeRun, OperatorError};
//!
//! /// Parameters for [`greet`].
//! #[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
//! struct GreetParams {
//!     /// Who to greet.
//!     name: String,
//! }
//!
//! /// Logs a greeting and publishes it as the output `text`.
//! #[operator(kind = "example.greet")]
//! async fn greet(ctx: &NodeRun, p: GreetParams) -> Result<(), OperatorError> {
//!     let text = format!("hello, {}", p.name);
//!     ctx.log.info(&text);
//!     ctx.outputs.set("text", &text)
//! }
//! # fn main() {}
//! ```
//!
//! This crate is the stable surface for operator authors; Heddle's internals
//! may change behind it. The specification is `.internal_docs/PLUGIN_API.md`.

// Lets the code `#[operator]` generates, which names `::heddle_sdk`, compile in
// this crate's own tests and doc tests.
extern crate self as heddle_sdk;

mod context;
mod error;
mod operator;
pub mod redact;
mod registry;
mod spec;
pub mod sql;
pub mod testing;

pub use context::{
    CancelSignal, CancelSource, NodeLog, NodeRun, Outputs, RunIds, DEFAULT_OUTPUT_LIMIT,
};
pub use error::OperatorError;
pub use operator::{Connection, Connections, DynOperator, Operator, Outcome};
pub use redact::Secret;
pub use registry::{OperatorInfo, OperatorRegistration, Registry, RegistryError};
pub use spec::{ConnSlot, NodeShape, OperatorSpec};

/// Turn an async function into a registered operator. See the crate docs and
/// `docs/operators.md`.
pub use heddle_macros::operator;

/// The `async-trait` attribute, for `impl Operator` blocks.
pub use async_trait::async_trait;

/// Register an [`Operator`] implementation so [`Registry::from_inventory`]
/// finds it. Use it once per type, at module level, in the crate that defines
/// the operator.
///
/// ```
/// use heddle_sdk::*;
///
/// struct Noop;
///
/// #[derive(serde::Deserialize, schemars::JsonSchema)]
/// struct NoParams {}
///
/// #[async_trait::async_trait]
/// impl Operator for Noop {
///     type Params = NoParams;
///     fn spec() -> OperatorSpec {
///         OperatorSpec::action("example.noop", "Does nothing")
///     }
///     fn build(_: NoParams, _: &Connections) -> Result<Self, OperatorError> {
///         Ok(Noop)
///     }
///     async fn run(&self, _: &NodeRun) -> Result<Outcome, OperatorError> {
///         Ok(Outcome::Success)
///     }
/// }
///
/// heddle_sdk::register!(Noop);
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! register {
    ($ty:ty) => {
        $crate::__private::inventory::submit! {
            $crate::OperatorRegistration::of::<$ty>(::core::env!("CARGO_PKG_NAME"))
        }
    };
}

/// Re-exports used by the code `#[operator]` and [`register!`] generate. Not a
/// public API; anything here may change without notice.
#[doc(hidden)]
pub mod __private {
    pub use async_trait::async_trait;
    pub use inventory;

    use crate::Outcome;

    /// What an operator function may return in its `Ok` variant.
    pub trait IntoOutcome {
        /// Convert into the outcome the runtime records.
        fn into_outcome(self) -> Outcome;
    }

    impl IntoOutcome for () {
        fn into_outcome(self) -> Outcome {
            Outcome::Success
        }
    }

    impl IntoOutcome for Outcome {
        fn into_outcome(self) -> Outcome {
            self
        }
    }
}
