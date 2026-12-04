//! The SQLite store: one file, WAL mode, migrations embedded in the binary.

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use heddle_core::store::{
    DagRun, DagRunId, KernelTiming, LogLine, NewDagRun, NodeAttempt, NodeOutput, NodeRunId,
    RunFilter, Snapshot, Store, StoreError, Write,
};
use serde_json::Value;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteRow,
    SqliteSynchronous,
};
use sqlx::{Row, Sqlite, Transaction};

/// The migrations in `migrations/sqlite`, compiled into the binary.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations/sqlite");

/// A [`Store`] in one SQLite file.
///
/// The file is opened in WAL mode, so the API can read while the writer
/// writes, with `synchronous = NORMAL` (a committed transaction survives a
/// process crash; the last ones may be lost on power loss) and foreign keys on.
#[derive(Debug, Clone)]
pub struct SqliteStore {
    pool: SqlitePool,
}

impl SqliteStore {
    /// Open (creating if missing) the database at `url`, such as
    /// `sqlite://heddle.db?mode=rwc` or `sqlite::memory:`, and run pending
    /// migrations.
    pub async fn open(url: &str, max_connections: u32) -> Result<Self, StoreError> {
        let options = SqliteConnectOptions::from_str(url)
            .map_err(|e| StoreError::Permanent(format!("invalid database URL `{url}`: {e}")))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        // An in-memory database exists per connection, so it gets exactly one.
        let max = if url.contains(":memory:") {
            1
        } else {
            max_connections.max(1)
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(max)
            .connect_with(options)
            .await
            .map_err(map_err)?;
        MIGRATOR
            .run(&pool)
            .await
            .map_err(|e| StoreError::Permanent(format!("migrating the database: {e}")))?;
        tracing::info!(url, "store opened");
        Ok(SqliteStore { pool })
    }

    /// Open the file at `path` (see [`SqliteStore::open`]).
    pub async fn open_path(path: &std::path::Path) -> Result<Self, StoreError> {
        Self::open(&format!("sqlite://{}?mode=rwc", path.display()), 5).await
    }

    /// Versions of the migrations applied to this database, in order.
    pub async fn applied_migrations(&self) -> Result<Vec<i64>, StoreError> {
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&self.pool)
            .await
            .map_err(map_err)
    }
}

// ---- conversions ---------------------------------------------------------------

/// Fixed-width UTC text with microseconds, so text order is time order.
fn ts(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

fn opt_ts(t: Option<DateTime<Utc>>) -> Option<String> {
    t.map(ts)
}

fn parse_ts(s: &str) -> Result<DateTime<Utc>, StoreError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| StoreError::Corrupt(format!("timestamp `{s}`: {e}")))
}

fn get_ts(row: &SqliteRow, col: &str) -> Result<DateTime<Utc>, StoreError> {
    parse_ts(&row.try_get::<String, _>(col).map_err(map_err)?)
}

fn get_opt_ts(row: &SqliteRow, col: &str) -> Result<Option<DateTime<Utc>>, StoreError> {
    row.try_get::<Option<String>, _>(col)
        .map_err(map_err)?
        .map(|s| parse_ts(&s))
        .transpose()
}

fn get_str(row: &SqliteRow, col: &str) -> Result<String, StoreError> {
    row.try_get::<String, _>(col).map_err(map_err)
}

fn get_opt_str(row: &SqliteRow, col: &str) -> Result<Option<String>, StoreError> {
    row.try_get::<Option<String>, _>(col).map_err(map_err)
}

fn get_json(row: &SqliteRow, col: &str) -> Result<Value, StoreError> {
    serde_json::from_str(&get_str(row, col)?)
        .map_err(|e| StoreError::Corrupt(format!("{col}: {e}")))
}

fn get_parsed<T: FromStr>(row: &SqliteRow, col: &str) -> Result<T, StoreError>
where
    T::Err: std::fmt::Display,
{
    let s = get_str(row, col)?;
    s.parse()
        .map_err(|e| StoreError::Corrupt(format!("{col} `{s}`: {e}")))
}

fn get_opt_u64(row: &SqliteRow, col: &str) -> Result<Option<u64>, StoreError> {
    Ok(row
        .try_get::<Option<i64>, _>(col)
        .map_err(map_err)?
        .map(|v| v as u64))
}

/// Classify a sqlx error: busy, locked and connection trouble are transient.
fn map_err(e: sqlx::Error) -> StoreError {
    match &e {
        sqlx::Error::Database(db) => {
            // SQLITE_BUSY (5), SQLITE_LOCKED (6) and their extended codes.
            let code = db.code().and_then(|c| c.parse::<i64>().ok()).unwrap_or(0);
            match code & 0xff {
                5 | 6 => StoreError::Transient(db.message().to_string()),
                _ if db.is_foreign_key_violation() => {
                    StoreError::NotFound(db.message().to_string())
                }
                _ => StoreError::Permanent(db.message().to_string()),
            }
        }
        sqlx::Error::PoolTimedOut | sqlx::Error::Io(_) | sqlx::Error::WorkerCrashed => {
            StoreError::Transient(e.to_string())
        }
        sqlx::Error::PoolClosed => StoreError::Transient("the database pool is closed".into()),
        sqlx::Error::RowNotFound => StoreError::NotFound(e.to_string()),
        sqlx::Error::ColumnDecode { .. } | sqlx::Error::Decode(_) => {
            StoreError::Corrupt(e.to_string())
        }
        _ => StoreError::Permanent(e.to_string()),
    }
}

fn dag_run_from_row(row: &SqliteRow) -> Result<DagRun, StoreError> {
    Ok(DagRun {
        id: get_parsed(row, "id")?,
        workflow_id: get_str(row, "workflow_id")?,
        logical_date: get_ts(row, "logical_date")?,
        state: get_parsed(row, "state")?,
        trigger: get_parsed(row, "trigger")?,
        params: get_json(row, "params")?,
        definition_hash: get_str(row, "definition_hash")?,
        retry_of: get_opt_str(row, "retry_of")?
            .map(|s| s.parse::<DagRunId>())
            .transpose()
            .map_err(|e| StoreError::Corrupt(format!("retry_of: {e}")))?,
        queued_at: get_ts(row, "queued_at")?,
        started_at: get_opt_ts(row, "started_at")?,
        finished_at: get_opt_ts(row, "finished_at")?,
        error: get_opt_str(row, "error")?,
    })
}

fn attempt_from_row(row: &SqliteRow) -> Result<NodeAttempt, StoreError> {
    Ok(NodeAttempt {
        node_run_id: get_parsed(row, "node_run_id")?,
        attempt: row.try_get::<i64, _>("attempt").map_err(map_err)? as u32,
        dag_run_id: get_parsed(row, "dag_run_id")?,
        node_id: get_str(row, "node_id")?,
        state: get_parsed(row, "state")?,
        queued_at: get_opt_ts(row, "queued_at")?,
        started_at: get_opt_ts(row, "started_at")?,
        finished_at: get_opt_ts(row, "finished_at")?,
        error: get_opt_str(row, "error")?,
        map_index: get_opt_u64(row, "map_index")?.map(|v| v as u32),
        kernel: KernelTiming {
            task_id: get_opt_u64(row, "k_task_id")?,
            run_id: get_opt_u64(row, "k_run_id")?,
            step_attempts: get_opt_u64(row, "k_step_attempts")?.map(|v| v as u32),
            trigger: get_opt_str(row, "k_trigger")?,
            scheduled_for: get_opt_ts(row, "k_scheduled_for")?,
            started_at: get_opt_ts(row, "k_started_at")?,
            finished_at: get_opt_ts(row, "k_finished_at")?,
        },
    })
}

async fn apply_one(tx: &mut Transaction<'_, Sqlite>, write: &Write) -> Result<(), StoreError> {
    match write {
        Write::DagRunState {
            id,
            state,
            at,
            error,
        } => {
            let at = ts(*at);
            let terminal = state.is_terminal();
            // The NOT IN list is DagRunState::is_terminal; keep them in step.
            let done = sqlx::query(
                "UPDATE dag_runs SET state = ?1, \
                   started_at = CASE WHEN ?1 = 'running' AND started_at IS NULL THEN ?2 ELSE started_at END, \
                   finished_at = CASE WHEN ?3 THEN ?2 ELSE finished_at END, \
                   error = COALESCE(?4, error) \
                 WHERE id = ?5 AND state NOT IN ('success', 'failed', 'cancelled', 'interrupted')",
            )
                .bind(state.as_str())
                .bind(&at)
                .bind(terminal)
                .bind(error.as_deref())
                .bind(id.to_string())
                .execute(&mut **tx)
                .await
                .map_err(map_err)?;
            if done.rows_affected() == 0 {
                // Either the run is already terminal (a late write, ignored)
                // or it does not exist (a bug upstream, reported).
                let exists: Option<i64> = sqlx::query_scalar("SELECT 1 FROM dag_runs WHERE id = ?")
                    .bind(id.to_string())
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(map_err)?;
                if exists.is_none() {
                    return Err(StoreError::NotFound(format!("dag run {id}")));
                }
            }
        }
        Write::NodeAttempt(a) => {
            // The NOT IN list is NodeRunState::is_terminal; keep them in step.
            let sql =
                "INSERT INTO node_runs (node_run_id, attempt, dag_run_id, node_id, state, \
                   queued_at, started_at, finished_at, error, map_index, \
                   k_task_id, k_run_id, k_step_attempts, k_trigger, k_scheduled_for, k_started_at, k_finished_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17) \
                 ON CONFLICT (node_run_id, attempt) DO UPDATE SET \
                   state = excluded.state, queued_at = excluded.queued_at, \
                   started_at = excluded.started_at, finished_at = excluded.finished_at, \
                   error = excluded.error, map_index = excluded.map_index, \
                   k_task_id = excluded.k_task_id, k_run_id = excluded.k_run_id, \
                   k_step_attempts = excluded.k_step_attempts, k_trigger = excluded.k_trigger, \
                   k_scheduled_for = excluded.k_scheduled_for, k_started_at = excluded.k_started_at, \
                   k_finished_at = excluded.k_finished_at \
                 WHERE node_runs.state NOT IN ('succeeded', 'failed', 'cancelled', 'skipped', 'upstream_failed')";
            let k = &a.kernel;
            sqlx::query(sql)
                .bind(a.node_run_id.to_string())
                .bind(a.attempt as i64)
                .bind(a.dag_run_id.to_string())
                .bind(&a.node_id)
                .bind(a.state.as_str())
                .bind(opt_ts(a.queued_at))
                .bind(opt_ts(a.started_at))
                .bind(opt_ts(a.finished_at))
                .bind(a.error.as_deref())
                .bind(a.map_index.map(|v| v as i64))
                .bind(k.task_id.map(|v| v as i64))
                .bind(k.run_id.map(|v| v as i64))
                .bind(k.step_attempts.map(|v| v as i64))
                .bind(k.trigger.as_deref())
                .bind(opt_ts(k.scheduled_for))
                .bind(opt_ts(k.started_at))
                .bind(opt_ts(k.finished_at))
                .execute(&mut **tx)
                .await
                .map_err(map_err)?;
        }
        Write::Log(l) => {
            // A repeated line (a retried batch) is ignored, not duplicated.
            sqlx::query(
                "INSERT OR IGNORE INTO node_run_logs (node_run_id, attempt, seq, at, level, message) \
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(l.node_run_id.to_string())
            .bind(l.attempt as i64)
            .bind(l.seq as i64)
            .bind(ts(l.at))
            .bind(l.level.as_str())
            .bind(&l.message)
            .execute(&mut **tx)
            .await
            .map_err(map_err)?;
        }
        Write::Output(o) => {
            sqlx::query(
                "INSERT INTO node_outputs (dag_run_id, node_id, key, value) VALUES (?, ?, ?, ?) \
                 ON CONFLICT (dag_run_id, node_id, key) DO UPDATE SET value = excluded.value",
            )
            .bind(o.dag_run_id.to_string())
            .bind(&o.node_id)
            .bind(&o.key)
            .bind(o.value.to_string())
            .execute(&mut **tx)
            .await
            .map_err(map_err)?;
        }
        Write::Watermark {
            workflow_id,
            logical_date,
        } => {
            sqlx::query(
                "INSERT INTO watermarks (workflow_id, logical_date, updated_at) VALUES (?, ?, ?) \
                 ON CONFLICT (workflow_id) DO UPDATE SET \
                   logical_date = excluded.logical_date, updated_at = excluded.updated_at \
                 WHERE excluded.logical_date > watermarks.logical_date",
            )
            .bind(workflow_id)
            .bind(ts(*logical_date))
            .bind(ts(Utc::now()))
            .execute(&mut **tx)
            .await
            .map_err(map_err)?;
        }
    }
    Ok(())
}

#[async_trait]
impl Store for SqliteStore {
    async fn put_snapshot(&self, s: &Snapshot) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT OR IGNORE INTO definition_snapshots \
               (hash, workflow_id, origin, origin_ref, definition, created_at) \
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&s.hash)
        .bind(&s.workflow_id)
        .bind(s.origin.as_str())
        .bind(s.origin_ref.as_deref())
        .bind(s.definition.to_string())
        .bind(ts(Utc::now()))
        .execute(&self.pool)
        .await
        .map_err(map_err)?;
        Ok(())
    }

    async fn snapshot(&self, hash: &str) -> Result<Option<Snapshot>, StoreError> {
        let row = sqlx::query(
            "SELECT hash, workflow_id, origin, origin_ref, definition \
             FROM definition_snapshots WHERE hash = ?",
        )
        .bind(hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_err)?;
        row.map(|r| {
            Ok(Snapshot {
                hash: get_str(&r, "hash")?,
                workflow_id: get_str(&r, "workflow_id")?,
                origin: get_parsed(&r, "origin")?,
                origin_ref: get_opt_str(&r, "origin_ref")?,
                definition: get_json(&r, "definition")?,
            })
        })
        .transpose()
    }

    async fn insert_dag_run(&self, run: &NewDagRun) -> Result<(), StoreError> {
        let result = sqlx::query(
            "INSERT INTO dag_runs (id, workflow_id, logical_date, state, trigger, params, \
               definition_hash, retry_of, queued_at) \
             VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, ?)",
        )
        .bind(run.id.to_string())
        .bind(&run.workflow_id)
        .bind(ts(run.logical_date))
        .bind(run.trigger.as_str())
        .bind(run.params.to_string())
        .bind(&run.definition_hash)
        .bind(run.retry_of.map(|r| r.to_string()))
        .bind(ts(run.queued_at))
        .execute(&self.pool)
        .await;
        match result {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
                if db.message().contains("dag_runs.id") {
                    Err(StoreError::Permanent(format!(
                        "dag run {} already exists",
                        run.id
                    )))
                } else {
                    Err(StoreError::DuplicateRun {
                        workflow_id: run.workflow_id.clone(),
                        logical_date: run.logical_date,
                    })
                }
            }
            Err(sqlx::Error::Database(db)) if db.is_foreign_key_violation() => {
                Err(StoreError::NotFound(format!(
                    "snapshot {} or retried run for dag run {}",
                    run.definition_hash, run.id
                )))
            }
            Err(e) => Err(map_err(e)),
        }
    }

    async fn dag_run(&self, id: DagRunId) -> Result<Option<DagRun>, StoreError> {
        sqlx::query("SELECT * FROM dag_runs WHERE id = ?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(map_err)?
            .map(|r| dag_run_from_row(&r))
            .transpose()
    }

    async fn list_dag_runs(&self, filter: &RunFilter) -> Result<Vec<DagRun>, StoreError> {
        let mut sql = String::from("SELECT * FROM dag_runs WHERE 1 = 1");
        if filter.workflow_id.is_some() {
            sql.push_str(" AND workflow_id = ?");
        }
        if !filter.states.is_empty() {
            let marks = vec!["?"; filter.states.len()].join(", ");
            sql.push_str(&format!(" AND state IN ({marks})"));
        }
        sql.push_str(" ORDER BY logical_date DESC, id DESC LIMIT ?");
        // Only `?` placeholders are added to the text; every value is bound.
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(wf) = &filter.workflow_id {
            q = q.bind(wf);
        }
        for s in &filter.states {
            q = q.bind(s.as_str());
        }
        q = q.bind(filter.limit.unwrap_or(100) as i64);
        q.fetch_all(&self.pool)
            .await
            .map_err(map_err)?
            .iter()
            .map(dag_run_from_row)
            .collect()
    }

    async fn apply(&self, writes: &[Write]) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(map_err)?;
        for w in writes {
            apply_one(&mut tx, w).await?;
        }
        tx.commit().await.map_err(map_err)
    }

    async fn node_attempts(&self, dag_run: DagRunId) -> Result<Vec<NodeAttempt>, StoreError> {
        sqlx::query("SELECT * FROM node_runs WHERE dag_run_id = ? ORDER BY node_id, attempt")
            .bind(dag_run.to_string())
            .fetch_all(&self.pool)
            .await
            .map_err(map_err)?
            .iter()
            .map(attempt_from_row)
            .collect()
    }

    async fn logs(&self, node_run: NodeRunId, attempt: u32) -> Result<Vec<LogLine>, StoreError> {
        sqlx::query(
            "SELECT * FROM node_run_logs WHERE node_run_id = ? AND attempt = ? ORDER BY seq",
        )
        .bind(node_run.to_string())
        .bind(attempt as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(map_err)?
        .iter()
        .map(|r| {
            Ok(LogLine {
                node_run_id: get_parsed(r, "node_run_id")?,
                attempt: r.try_get::<i64, _>("attempt").map_err(map_err)? as u32,
                seq: r.try_get::<i64, _>("seq").map_err(map_err)? as u64,
                at: get_ts(r, "at")?,
                level: get_parsed(r, "level")?,
                message: get_str(r, "message")?,
            })
        })
        .collect()
    }

    async fn outputs(&self, dag_run: DagRunId) -> Result<Vec<NodeOutput>, StoreError> {
        sqlx::query("SELECT * FROM node_outputs WHERE dag_run_id = ? ORDER BY node_id, key")
            .bind(dag_run.to_string())
            .fetch_all(&self.pool)
            .await
            .map_err(map_err)?
            .iter()
            .map(|r| {
                Ok(NodeOutput {
                    dag_run_id: get_parsed(r, "dag_run_id")?,
                    node_id: get_str(r, "node_id")?,
                    key: get_str(r, "key")?,
                    value: get_json(r, "value")?,
                })
            })
            .collect()
    }

    async fn watermark(&self, workflow_id: &str) -> Result<Option<DateTime<Utc>>, StoreError> {
        let s: Option<String> =
            sqlx::query_scalar("SELECT logical_date FROM watermarks WHERE workflow_id = ?")
                .bind(workflow_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(map_err)?;
        s.map(|s| parse_ts(&s)).transpose()
    }

    /// Close every connection. Closing the last one checkpoints the WAL into
    /// the main file.
    async fn close(&self) {
        self.pool.close().await;
    }
}
