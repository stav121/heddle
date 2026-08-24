//! Core of Heddle: the workflow domain model, the coordinator, the scheduler
//! glue over `tasklet`, and the `Operator` and `Store` extension traits.
//!
//! This is a scaffold. It currently only wires in the `tasklet` scheduling
//! kernel and exposes the crate version. The model and traits land in later
//! milestones (see `.internal_docs/ARCHITECTURE.md`).

pub mod config;
pub mod engine;
pub mod model;
pub mod operator;

/// The `tasklet` scheduling kernel Heddle is built on, re-exported so the rest
/// of the workspace depends on a single pinned version.
pub use tasklet;

/// Version of the Heddle core crate, taken from Cargo at build time.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
