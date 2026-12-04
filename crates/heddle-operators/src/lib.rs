//! Built-in operators for Heddle, written against the public SDK
//! (`heddle-sdk`) with no private shortcuts. Each registers itself through
//! `inventory` when this crate is linked.
//!
//! | Kind | Does |
//! |---|---|
//! | `shell` | Runs a command; a non-zero exit fails the node. |
//! | `branch` | Chooses which of the nodes that need it run. |
//! | `http.request` | Sends one HTTP request. |
//! | `sql.execute` | Runs statements, optionally in one transaction. |
//! | `sql.query` | Publishes a small query result as rows. |
//! | `sql.query_value` | Publishes one value, optionally range-checked. |
//! | `sql.load` | Loads a CSV or NDJSON file into a table. |
//!
//! The `sql.*` operators work on `postgres` and `sqlite` connections and bind
//! every value (`:name` in the SQL, the value under `bind`); `http.request`
//! takes an optional `http` connection whose `base_url` and credentials it
//! uses. `docs/operators.md` is the reference for all of them.

mod branch;
mod http;
mod shell;
mod sql;

pub use branch::{Branch, BranchParams, Selection};
pub use http::{HttpRequest, HttpRequestParams};
pub use shell::{Shell, ShellParams};
pub use sql::execute::{SqlExecute, SqlExecuteParams};
pub use sql::load::{LoadFormat, LoadMode, SqlLoad, SqlLoadParams};
pub use sql::query::{SqlQuery, SqlQueryParams, SqlQueryValue, SqlQueryValueParams};

/// Makes sure the linker keeps this crate's operator registrations.
///
/// Registrations are statics that nothing refers to by name, so a linker may
/// drop them along with an otherwise unused crate. Calling this from the binary
/// (the `heddle` facade does) creates the reference that keeps them.
#[inline(never)]
pub fn link() {
    std::hint::black_box((
        shell::KIND,
        branch::KIND,
        http::KIND,
        sql::execute::KIND,
        sql::query::QUERY_KIND,
        sql::query::VALUE_KIND,
        sql::load::KIND,
    ));
}
