//! Core of Heddle: the internal workflow and node model, the scheduler glue over
//! `tasklet`, and the `Store` trait with its writer task. Operators come from
//! `heddle-sdk`; store implementations from `heddle-store`.
//!
//! The [`coordinator`] runs workflow DAGs from both front ends on the
//! kernel; [`node`] is the node type both compile to.

pub mod code;
pub mod coordinator;
pub mod definitions;
pub mod model;
pub mod node;
pub mod server_config;
pub mod store;

/// The `tasklet` scheduling kernel Heddle is built on, re-exported so the rest
/// of the workspace depends on a single pinned version.
pub use tasklet;

/// Version of the Heddle core crate, taken from Cargo at build time.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
