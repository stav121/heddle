//! Store implementations for Heddle. SQLite is the default and the only one
//! built so far; Postgres follows behind a feature (P2, ADR-012).
//!
//! Queries are written by hand per backend. `sqlx::Any` is avoided because
//! its type mapping is lossy for the timestamp and JSON columns.

mod sqlite;

use std::sync::Arc;

use heddle_core::server_config::DatabaseConfig;
use heddle_core::store::{Store, StoreError};

pub use sqlite::SqliteStore;

/// Open the store `config` names, creating and migrating it as needed.
pub async fn connect(config: &DatabaseConfig) -> Result<Arc<dyn Store>, StoreError> {
    let url = config.url.as_str();
    if url.starts_with("sqlite:") {
        let store = SqliteStore::open(url, config.max_connections).await?;
        Ok(Arc::new(store))
    } else if url.starts_with("postgres:") || url.starts_with("postgresql:") {
        Err(StoreError::Permanent(
            "the Postgres store is not built yet; use a sqlite: URL".into(),
        ))
    } else {
        Err(StoreError::Permanent(format!(
            "unsupported database URL `{url}`; expected sqlite:..."
        )))
    }
}
