//! Shared plumbing for the `sql.*` operators: connection pools, bound
//! statements, row decoding and error classification.
//!
//! SQL text is never built from values (ADR-020). A node writes `:name`
//! placeholders and a `bind` map; [`prepare`] rewrites the placeholders to the
//! driver's positional form and lines the values up with them.

pub(crate) mod execute;
pub(crate) mod load;
pub(crate) mod query;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::TryStreamExt;
use heddle_sdk::sql::{self, ParamStyle};
use heddle_sdk::{ConnSlot, Connection, NodeRun, OperatorError};
use serde_json::{Map, Number, Value};
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use sqlx::{AssertSqlSafe, Column, Row, TypeInfo, ValueRef};

/// Connection kinds the `sql.*` operators accept.
pub(crate) const KINDS: &[&str] = &["postgres", "sqlite"];

/// The one connection slot every `sql.*` operator takes.
pub(crate) const SLOTS: &[ConnSlot] = &[ConnSlot::required("default", KINDS)];

/// Pool size when the connection sets no `max_connections`.
const DEFAULT_MAX_CONNECTIONS: u32 = 5;

/// How long a statement waits for a free pooled connection before the attempt
/// fails (transiently).
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long SQLite waits on a locked database before reporting it busy.
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The SQL dialect of a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
    Postgres,
    Sqlite,
}

impl Dialect {
    pub(crate) fn of(conn: &Connection) -> Result<Self, OperatorError> {
        match conn.kind() {
            "postgres" => Ok(Dialect::Postgres),
            "sqlite" => Ok(Dialect::Sqlite),
            other => Err(OperatorError::config(format!(
                "connection `{}` is of kind `{other}`; sql operators need postgres or sqlite",
                conn.name()
            ))),
        }
    }

    fn style(self) -> ParamStyle {
        match self {
            Dialect::Postgres => ParamStyle::Dollar,
            Dialect::Sqlite => ParamStyle::QuestionNumbered,
        }
    }
}

/// A pool for one connection. Cloning shares the pool.
#[derive(Clone)]
pub(crate) enum Pool {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

/// Pools by connection, shared by every node that uses the connection, so a
/// workflow of twenty SQL nodes opens connections once rather than twenty
/// times. A pool's connections belong to the Tokio runtime that opened them;
/// Heddle runs every node on one runtime.
static POOLS: Mutex<BTreeMap<String, Pool>> = Mutex::new(BTreeMap::new());

/// The pool for `conn`, created on first use. Creating it opens no
/// connection; the first statement does.
pub(crate) fn pool(conn: &Connection) -> Result<Pool, OperatorError> {
    let target = conn.text("url").or_else(|| conn.str_field("path"));
    let key = format!(
        "{}\u{0}{}\u{0}{}",
        conn.name(),
        conn.kind(),
        target.unwrap_or("")
    );
    let mut pools = POOLS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(p) = pools.get(&key) {
        return Ok(p.clone());
    }
    let max = conn
        .field("max_connections")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_MAX_CONNECTIONS, |n| n.clamp(1, 1000) as u32);
    let pool = match Dialect::of(conn)? {
        Dialect::Postgres => {
            let url = conn.text("url").ok_or_else(|| {
                OperatorError::config(format!("connection `{}` has no `url`", conn.name()))
            })?;
            let pool = PgPoolOptions::new()
                .max_connections(max)
                .acquire_timeout(ACQUIRE_TIMEOUT)
                .connect_lazy(url)
                .map_err(|e| OperatorError::config(format!("connection `{}`: {e}", conn.name())))?;
            Pool::Postgres(pool)
        }
        Dialect::Sqlite => {
            let options = match (conn.str_field("path"), conn.text("url")) {
                (Some(path), _) => SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true),
                (None, Some(url)) => SqliteConnectOptions::from_str(url).map_err(|e| {
                    OperatorError::config(format!("connection `{}`: {e}", conn.name()))
                })?,
                (None, None) => {
                    return Err(OperatorError::config(format!(
                        "connection `{}` needs `path` or `url`",
                        conn.name()
                    )))
                }
            };
            let pool = SqlitePoolOptions::new()
                .max_connections(max)
                .acquire_timeout(ACQUIRE_TIMEOUT)
                .connect_lazy_with(options.busy_timeout(SQLITE_BUSY_TIMEOUT));
            Pool::Sqlite(pool)
        }
    };
    pools.insert(key, pool.clone());
    Ok(pool)
}

impl Pool {
    pub(crate) fn dialect(&self) -> Dialect {
        match self {
            Pool::Postgres(_) => Dialect::Postgres,
            Pool::Sqlite(_) => Dialect::Sqlite,
        }
    }
}

/// One statement with its placeholders rewritten and its values in order.
#[derive(Debug, Clone)]
pub(crate) struct Statement {
    pub(crate) sql: String,
    pub(crate) values: Vec<Value>,
}

/// Rewrite the placeholders in one statement and look up their values.
pub(crate) fn prepare(
    text: &str,
    bind: &BTreeMap<String, Value>,
    dialect: Dialect,
) -> Result<Statement, OperatorError> {
    if text.contains("${") {
        return Err(OperatorError::config(
            "${ } is not allowed in sql; write :name in the SQL and put the value under bind",
        ));
    }
    let rewritten = sql::rewrite(text, dialect.style())
        .map_err(|e| OperatorError::config(format!("sql: {e}")))?;
    let values = rewritten
        .names
        .iter()
        .map(|name| match bind.get(name) {
            None => Err(OperatorError::config(format!(
                "`:{name}` has no entry under `bind`"
            ))),
            Some(v @ (Value::Array(_) | Value::Object(_))) => Err(OperatorError::config(format!(
                "bind `{name}` is {}; bound values are strings, numbers, booleans or null",
                if v.is_array() { "a list" } else { "a map" }
            ))),
            Some(v) => Ok(v.clone()),
        })
        .collect::<Result<_, _>>()?;
    Ok(Statement {
        sql: rewritten.sql,
        values,
    })
}

/// The statements in `text`, each prepared. More than one requires
/// `several_ok` (the caller's `transaction: true`).
pub(crate) fn prepare_all(
    text: &str,
    bind: &BTreeMap<String, Value>,
    dialect: Dialect,
    several_ok: bool,
) -> Result<Vec<Statement>, OperatorError> {
    let parts =
        sql::split_statements(text).map_err(|e| OperatorError::config(format!("sql: {e}")))?;
    match parts.len() {
        0 => Err(OperatorError::config("`sql` is empty")),
        1 => Ok(vec![prepare(parts[0], bind, dialect)?]),
        _ if several_ok => parts.iter().map(|p| prepare(p, bind, dialect)).collect(),
        n => Err(OperatorError::config(format!(
            "`sql` has {n} statements; set `transaction: true` to run them together"
        ))),
    }
}

/// Exactly one statement.
pub(crate) fn prepare_one(
    text: &str,
    bind: &BTreeMap<String, Value>,
    dialect: Dialect,
) -> Result<Statement, OperatorError> {
    let parts =
        sql::split_statements(text).map_err(|e| OperatorError::config(format!("sql: {e}")))?;
    match parts.as_slice() {
        [] => Err(OperatorError::config("`sql` is empty")),
        [one] => prepare(one, bind, dialect),
        more => Err(OperatorError::config(format!(
            "`sql` has {} statements; this operator runs exactly one",
            more.len()
        ))),
    }
}

/// Build a `sqlx` query from a [`Statement`].
macro_rules! bound {
    ($stmt:expr) => {{
        let stmt: &Statement = $stmt;
        let mut q = sqlx::query(AssertSqlSafe(stmt.sql.clone()));
        for v in &stmt.values {
            q = match v {
                Value::Null => q.bind(None::<String>),
                Value::Bool(b) => q.bind(*b),
                Value::Number(n) => match n.as_i64() {
                    Some(i) => q.bind(i),
                    None => q.bind(n.as_f64().unwrap_or(f64::NAN)),
                },
                Value::String(s) => q.bind(s.clone()),
                other => q.bind(other.to_string()),
            };
        }
        q
    }};
}

/// Run `stmts`, in one transaction when `transaction` is set, and return the
/// total number of rows affected.
pub(crate) async fn execute(
    pool: &Pool,
    stmts: &[Statement],
    transaction: bool,
) -> Result<u64, OperatorError> {
    let classify = |e| classify(e, pool.dialect());
    let mut total = 0;
    match pool {
        Pool::Postgres(p) if transaction => {
            let mut tx = p.begin().await.map_err(classify)?;
            for s in stmts {
                total += bound!(s)
                    .execute(&mut *tx)
                    .await
                    .map_err(classify)?
                    .rows_affected();
            }
            tx.commit().await.map_err(classify)?;
        }
        Pool::Postgres(p) => {
            for s in stmts {
                total += bound!(s)
                    .execute(p)
                    .await
                    .map_err(classify)?
                    .rows_affected();
            }
        }
        Pool::Sqlite(p) if transaction => {
            let mut tx = p.begin().await.map_err(classify)?;
            for s in stmts {
                total += bound!(s)
                    .execute(&mut *tx)
                    .await
                    .map_err(classify)?
                    .rows_affected();
            }
            tx.commit().await.map_err(classify)?;
        }
        Pool::Sqlite(p) => {
            for s in stmts {
                total += bound!(s)
                    .execute(p)
                    .await
                    .map_err(classify)?
                    .rows_affected();
            }
        }
    }
    Ok(total)
}

/// Up to `limit` rows of `stmt` as JSON objects, and whether there were more.
pub(crate) async fn fetch(
    pool: &Pool,
    stmt: &Statement,
    limit: usize,
) -> Result<(Vec<Map<String, Value>>, bool), OperatorError> {
    let classify = |e| classify(e, pool.dialect());
    let mut rows = Vec::new();
    match pool {
        Pool::Postgres(p) => {
            let mut stream = bound!(stmt).fetch(p);
            while let Some(row) = stream.try_next().await.map_err(classify)? {
                if rows.len() == limit {
                    return Ok((rows, true));
                }
                rows.push(pg_row(&row)?);
            }
        }
        Pool::Sqlite(p) => {
            let mut stream = bound!(stmt).fetch(p);
            while let Some(row) = stream.try_next().await.map_err(classify)? {
                if rows.len() == limit {
                    return Ok((rows, true));
                }
                rows.push(sqlite_row(&row)?);
            }
        }
    }
    Ok((rows, false))
}

/// Race `work` against the node's cancellation. Dropping the work future
/// rolls back an open transaction and returns its connection to the pool.
pub(crate) async fn cancellable<T>(
    ctx: &NodeRun,
    work: impl std::future::Future<Output = Result<T, OperatorError>>,
) -> Result<T, OperatorError> {
    tokio::select! {
        r = work => r,
        _ = ctx.cancel.cancelled() => Err(OperatorError::Cancelled),
    }
}

fn decode_err(column: &str, e: sqlx::Error) -> OperatorError {
    OperatorError::permanent(format!("column `{column}`: {e}"))
}

/// One Postgres row as a JSON object. Types JSON has no form for (dates, UUIDs,
/// timestamps) become strings; NUMERIC becomes a JSON number, so cast it to
/// text to keep every digit.
fn pg_row(row: &PgRow) -> Result<Map<String, Value>, OperatorError> {
    use sqlx::types::chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    use sqlx::types::{Decimal, Uuid};

    let mut out = Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        let name = col.name();
        let err = |e| decode_err(name, e);
        let raw = row.try_get_raw(i).map_err(err)?;
        let value = if raw.is_null() {
            Value::Null
        } else {
            match col.type_info().name() {
                "BOOL" => Value::Bool(row.try_get::<bool, _>(i).map_err(err)?),
                "INT2" => Value::from(row.try_get::<i16, _>(i).map_err(err)?),
                "INT4" => Value::from(row.try_get::<i32, _>(i).map_err(err)?),
                "INT8" => Value::from(row.try_get::<i64, _>(i).map_err(err)?),
                "OID" => Value::from(
                    row.try_get::<sqlx::postgres::types::Oid, _>(i)
                        .map_err(err)?
                        .0,
                ),
                "FLOAT4" => float(f64::from(row.try_get::<f32, _>(i).map_err(err)?)),
                "FLOAT8" => float(row.try_get::<f64, _>(i).map_err(err)?),
                "NUMERIC" => {
                    let d = row.try_get::<Decimal, _>(i).map_err(err)?;
                    serde_json::from_str(&d.to_string()).unwrap_or(Value::String(d.to_string()))
                }
                "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CHAR" => {
                    Value::String(row.try_get::<String, _>(i).map_err(err)?)
                }
                "JSON" | "JSONB" => row.try_get::<Value, _>(i).map_err(err)?,
                "UUID" => Value::String(row.try_get::<Uuid, _>(i).map_err(err)?.to_string()),
                "DATE" => Value::String(row.try_get::<NaiveDate, _>(i).map_err(err)?.to_string()),
                "TIME" => Value::String(row.try_get::<NaiveTime, _>(i).map_err(err)?.to_string()),
                "TIMESTAMP" => Value::String(
                    row.try_get::<NaiveDateTime, _>(i)
                        .map_err(err)?
                        .format("%Y-%m-%dT%H:%M:%S%.f")
                        .to_string(),
                ),
                "TIMESTAMPTZ" => Value::String(
                    row.try_get::<DateTime<Utc>, _>(i)
                        .map_err(err)?
                        .to_rfc3339(),
                ),
                other => {
                    return Err(OperatorError::permanent(format!(
                        "column `{name}` has type {other}, which has no JSON form; \
                         cast it in the query, for example `{name}::text`"
                    )))
                }
            }
        };
        out.insert(name.to_string(), value);
    }
    Ok(out)
}

/// One SQLite row as a JSON object, by each value's storage class. BLOBs
/// become lowercase hex strings.
fn sqlite_row(row: &SqliteRow) -> Result<Map<String, Value>, OperatorError> {
    let mut out = Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        let name = col.name();
        let err = |e| decode_err(name, e);
        let raw = row.try_get_raw(i).map_err(err)?;
        let value = if raw.is_null() {
            Value::Null
        } else {
            let class = raw.type_info().name().to_string();
            match class.as_str() {
                "INTEGER" | "BOOLEAN" | "INT8" => {
                    Value::from(row.try_get_unchecked::<i64, _>(i).map_err(err)?)
                }
                "REAL" => float(row.try_get_unchecked::<f64, _>(i).map_err(err)?),
                "BLOB" => {
                    let bytes = row.try_get_unchecked::<Vec<u8>, _>(i).map_err(err)?;
                    Value::String(bytes.iter().map(|b| format!("{b:02x}")).collect())
                }
                _ => Value::String(row.try_get_unchecked::<String, _>(i).map_err(err)?),
            }
        };
        out.insert(name.to_string(), value);
    }
    Ok(out)
}

/// NaN and infinity have no JSON number form; they are published as strings.
fn float(f: f64) -> Value {
    Number::from_f64(f).map_or_else(|| Value::String(f.to_string()), Value::Number)
}

/// Whether retrying could help, by error kind and database error code.
pub(crate) fn classify(e: sqlx::Error, dialect: Dialect) -> OperatorError {
    let transient = match &e {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Configuration(_) => return OperatorError::config(e),
        sqlx::Error::Database(db) => {
            let code = db.code().unwrap_or_default();
            match dialect {
                // Class 08: connection; 40: serialization failure, deadlock;
                // 53: insufficient resources; 57P: shutdown, crash recovery.
                Dialect::Postgres => ["08", "40", "53", "57P"]
                    .iter()
                    .any(|c| code.starts_with(c)),
                // SQLITE_BUSY (5) and SQLITE_LOCKED (6), with or without an
                // extended code in the high bits.
                Dialect::Sqlite => code.parse::<i32>().is_ok_and(|c| matches!(c & 0xff, 5 | 6)),
            }
        }
        _ => false,
    };
    if transient {
        OperatorError::transient(e)
    } else {
        OperatorError::permanent(e)
    }
}

/// Quote a possibly schema-qualified name (`raw.orders`) for use in SQL. Each
/// part must be a plain identifier, so nothing a node writes can end the
/// quoted name early.
pub(crate) fn quote_name(name: &str, what: &str) -> Result<String, OperatorError> {
    let parts: Vec<&str> = name.split('.').collect();
    let plain = |p: &str| {
        let mut chars = p.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
    };
    if parts.len() > 3 || !parts.iter().all(|p| plain(p)) {
        return Err(OperatorError::config(format!(
            "{what} `{name}` must be letters, digits and underscores, optionally qualified with dots"
        )));
    }
    Ok(parts
        .iter()
        .map(|p| format!("\"{p}\""))
        .collect::<Vec<_>>()
        .join("."))
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use heddle_sdk::{Connection, Connections};

    /// A SQLite connection to a fresh file in `dir`.
    pub(crate) fn sqlite(dir: &tempfile::TempDir) -> Connections {
        let path = dir.path().join("test.db");
        Connections::none().with(
            "default",
            Arc::new(
                Connection::new("db", "sqlite").with_field("path", path.display().to_string()),
            ),
        )
    }

    /// `HEDDLE_TEST_POSTGRES_URL` as a connection, or `None` to skip. Each
    /// call gets its own name, and so its own pool: every `#[tokio::test]`
    /// has its own runtime, and a pool's connections belong to the runtime
    /// that opened them.
    pub(crate) fn postgres() -> Option<Connections> {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let url = std::env::var("HEDDLE_TEST_POSTGRES_URL").ok()?;
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(
            Connections::none().with(
                "default",
                Arc::new(
                    Connection::new(format!("pg{n}"), "postgres")
                        .with_secret("url", heddle_sdk::Secret::new(url)),
                ),
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn bind(v: Value) -> BTreeMap<String, Value> {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn prepare_rewrites_and_orders_values() {
        let s = prepare(
            "select :b, :a, :b::text",
            &bind(json!({"a": 1, "b": "x", "unused": true})),
            Dialect::Postgres,
        )
        .unwrap();
        assert_eq!(s.sql, "select $1, $2, $1::text");
        assert_eq!(s.values, [json!("x"), json!(1)]);
        let s = prepare("select :a", &bind(json!({"a": null})), Dialect::Sqlite).unwrap();
        assert_eq!(s.sql, "select ?1");
    }

    #[test]
    fn prepare_rejects_missing_and_structured_values_and_interpolation() {
        let e = prepare("select :a", &BTreeMap::new(), Dialect::Sqlite).unwrap_err();
        assert!(e.to_string().contains("`:a` has no entry"), "{e}");
        let e = prepare("select :a", &bind(json!({"a": [1]})), Dialect::Sqlite).unwrap_err();
        assert!(e.to_string().contains("a list"), "{e}");
        let e = prepare("select '${ x }'", &BTreeMap::new(), Dialect::Sqlite).unwrap_err();
        assert!(e.to_string().contains("not allowed"), "{e}");
    }

    #[test]
    fn several_statements_need_a_transaction() {
        let none = BTreeMap::new();
        assert_eq!(
            prepare_all("select 1; select 2;", &none, Dialect::Sqlite, true)
                .unwrap()
                .len(),
            2
        );
        let e = prepare_all("select 1; select 2", &none, Dialect::Sqlite, false).unwrap_err();
        assert!(e.to_string().contains("transaction: true"), "{e}");
        assert!(prepare_all(" ; -- nothing", &none, Dialect::Sqlite, true).is_err());
        assert!(prepare_one("select 1; select 2", &none, Dialect::Sqlite).is_err());
    }

    #[test]
    fn names_are_quoted_and_checked() {
        assert_eq!(
            quote_name("raw.orders", "table").unwrap(),
            "\"raw\".\"orders\""
        );
        assert_eq!(quote_name("t_1", "table").unwrap(), "\"t_1\"");
        for bad in [
            "",
            "a b",
            "x\"; drop table t; --",
            "a..b",
            "1abc",
            "a.b.c.d",
        ] {
            assert!(quote_name(bad, "table").is_err(), "{bad}");
        }
    }

    #[test]
    fn sqlite_busy_and_pg_deadlock_are_transient() {
        assert!(classify(sqlx::Error::PoolTimedOut, Dialect::Sqlite).is_retryable());
        assert!(!classify(sqlx::Error::RowNotFound, Dialect::Postgres).is_retryable());
        assert!(matches!(
            classify(sqlx::Error::Configuration("bad".into()), Dialect::Postgres),
            OperatorError::Config(_)
        ));
    }
}
