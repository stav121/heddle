//! Heddle as a library.
//!
//! A crate that depends on `heddle` can register its own operators with
//! [`#[heddle::operator]`](operator) and start a full Heddle (scheduler, HTTP
//! API, dashboard, CLI) with [`serve`]:
//!
//! ```no_run
//! use heddle::{NodeRun, OperatorError};
//!
//! /// Parameters for [`greet`].
//! #[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
//! struct GreetParams {
//!     /// Who to greet.
//!     name: String,
//! }
//!
//! /// Logs a greeting.
//! #[heddle::operator(kind = "example.greet")]
//! async fn greet(ctx: &NodeRun, p: GreetParams) -> Result<(), OperatorError> {
//!     ctx.log.info(format!("hello, {}", p.name));
//!     Ok(())
//! }
//!
//! #[heddle::main]
//! async fn main() -> heddle::Result<()> {
//!     heddle::serve().run().await
//! }
//! ```
//!
//! The binary then accepts the same commands as the stock `heddle` binary
//! (`run`, `operators`, `--version`), and its workflow files can call
//! `example.greet` next to the built-in operators.
//!
//! Workflows can also be written in Rust: steps marked [`#[heddle::step]`](step)
//! grouped into a [`Dag`] by a function marked
//! [`#[heddle::workflow]`](workflow). See `docs/code-first.md`.

// Lets macro-generated code that names `::heddle` compile inside this crate's
// own tests and doc tests.
extern crate self as heddle;

mod cli;
mod error;
mod logging;
pub mod testing;

pub use cli::{
    compile_workflow, serve, validate, validate_all, FileReport, Serve, Summary, ValidateReport,
};
pub use error::{Error, Result};

pub use heddle_sdk::{
    async_trait, redact, register, CancelSignal, ConnSlot, Connection, Connections, NodeLog,
    NodeRun, NodeShape, Operator, OperatorError, OperatorInfo, OperatorRegistration, OperatorSpec,
    Outcome, Outputs, Registry, RunIds, Secret,
};

pub use heddle_core::code::{Dag, Node, ParamError, Run, WorkflowAttrs};

/// Publish a named output from a Rust step: stored with the node attempt,
/// shown in the UI, and readable by later operator nodes as
/// `${ nodes.<id>.<key> }`. It counts toward `[outputs] max_bytes`.
///
/// ```
/// use heddle::prelude::*;
///
/// struct Rows(Vec<u32>);
/// struct Loaded(usize);
///
/// #[heddle::step]
/// async fn load(ctx: &TaskContext, rows: &Rows) -> StepResult<Loaded> {
///     heddle::output(ctx, "rows_loaded", rows.0.len())?;
///     Ok(Loaded(rows.0.len()))
/// }
///
/// let dag = Dag::new().node(load);
/// assert_eq!(dag.node_ids(), ["load"]);
/// ```
pub use heddle_core::code::output;

/// The code-first front end in full: compiling a [`Dag`], resources and the
/// compiled form. Most programs need only [`Dag`], [`Node`] and the macros.
pub use heddle_core::code;

/// The workflow model both front ends compile to.
pub use heddle_core::definitions::model;
pub use heddle_core::definitions::model::TriggerRule;
pub use tasklet::step::{Shared, StepError, StepResult};
pub use tasklet::{RetryPolicy, TaskContext};

/// Turn an async function into a tasklet step a [`Dag`] can run: its
/// arguments are the values it reads (`&T`), modifies (`&mut T`) and the
/// resources it uses (`Shared<T>`); its `Ok` type is the value it writes.
/// Arguments: `name = ".."`, `timeout = "5m"`, `retry = <RetryPolicy>`.
/// It is tasklet's `#[tasklet::step]`, reached through this crate, so a
/// program needs no direct `tasklet` dependency.
pub use heddle_macros::step;

/// Turn a function returning a [`Dag`] into a registered workflow. See
/// `docs/code-first.md` for the attributes.
pub use heddle_macros::workflow;

/// Turn an async function into a registered operator. See `docs/operators.md`.
pub use heddle_macros::operator;

/// Run an async `main` as a Heddle program: Tokio runtime, logging, and exit
/// codes. Pair it with [`serve`].
pub use heddle_macros::main;

/// The version of Heddle this binary was built with.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The usual imports for a Heddle program.
pub mod prelude {
    pub use crate::{
        main, operator, serve, step, workflow, Dag, Node, NodeRun, Operator, OperatorError,
        OperatorSpec, Outcome, Result, RetryPolicy, Run, Shared, StepError, StepResult,
        TaskContext, TriggerRule,
    };
}

/// Support code for the macros. Not a public API; anything here may change
/// without notice.
#[doc(hidden)]
pub mod __private {
    pub use heddle_sdk::__private::*;

    pub use heddle_core::code::WorkflowRegistration;
    pub use tasklet;

    use std::future::Future;

    /// What `#[heddle::main]` accepts as the return type of `main`.
    pub trait MainOutput {
        /// The process exit code, after reporting any error on stderr.
        fn report(self) -> i32;
    }

    impl MainOutput for () {
        fn report(self) -> i32 {
            0
        }
    }

    impl MainOutput for crate::Result<()> {
        fn report(self) -> i32 {
            match self {
                Ok(()) => 0,
                Err(e) => {
                    eprintln!("error: {e}");
                    e.exit_code()
                }
            }
        }
    }

    /// The body of a `#[heddle::main]` function: a multi-threaded runtime,
    /// logging with Heddle's defaults plus `info` for the calling crate, then
    /// the future, then the exit code.
    pub fn run_main<F>(crate_name: &str, main: F)
    where
        F: Future,
        F::Output: MainOutput,
    {
        crate::cli::init_tracing(crate_name);
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(e) => {
                eprintln!("error: failed to start the Tokio runtime: {e}");
                std::process::exit(1);
            }
        };
        let code = runtime.block_on(main).report();
        // Drop the runtime before exiting so its tasks are shut down.
        drop(runtime);
        if code != 0 {
            std::process::exit(code);
        }
    }
}
