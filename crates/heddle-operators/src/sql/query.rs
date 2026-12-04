//! The `sql.query` and `sql.query_value` operators: read results into
//! outputs.

use std::collections::BTreeMap;

use async_trait::async_trait;
use heddle_sdk::{
    Connection, Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome,
};
use serde::Deserialize;
use serde_json::Value;

use super::{cancellable, fetch, pool, prepare_one, Dialect, Statement, SLOTS};

pub(crate) const QUERY_KIND: &str = "sql.query";
pub(crate) const VALUE_KIND: &str = "sql.query_value";

fn default_max_rows() -> usize {
    1000
}

/// Parameters for `sql.query`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlQueryParams {
    /// One query. Values go in `bind` and are written `:name` here.
    pub sql: String,
    /// Values for the `:name` placeholders in `sql`.
    #[serde(default)]
    pub bind: BTreeMap<String, Value>,
    /// The most rows the query may return. More is a failure rather than a
    /// silent cut. Outputs are capped in size too (64 KiB per node by
    /// default), so this operator is for small results.
    #[serde(default = "default_max_rows")]
    #[schemars(range(min = 1))]
    pub max_rows: usize,
}

/// Runs a query and publishes its rows as `rows` (a list of objects keyed by
/// column name) and their number as `row_count`.
#[derive(Debug)]
pub struct SqlQuery {
    conn: Connection,
    statement: Statement,
    max_rows: usize,
}

#[async_trait]
impl Operator for SqlQuery {
    type Params = SqlQueryParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            QUERY_KIND,
            "Run a query and publish its rows (small results); publishes rows and row_count",
        )
        .with_connections(SLOTS)
    }

    fn build(p: SqlQueryParams, conns: &Connections) -> Result<Self, OperatorError> {
        if p.max_rows == 0 {
            return Err(OperatorError::config("`max_rows` must be at least 1"));
        }
        let conn = conns.get("default")?.clone();
        let statement = prepare_one(&p.sql, &p.bind, Dialect::of(&conn)?)?;
        Ok(SqlQuery {
            conn,
            statement,
            max_rows: p.max_rows,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let pool = pool(&self.conn)?;
        let (rows, more) = cancellable(ctx, fetch(&pool, &self.statement, self.max_rows)).await?;
        if more {
            return Err(OperatorError::permanent(format!(
                "the query returned more than max_rows ({}) rows; narrow it or raise max_rows",
                self.max_rows
            )));
        }
        ctx.log.info(format!(
            "query on `{}` returned {} row(s)",
            self.conn.name(),
            rows.len()
        ));
        ctx.outputs.set("row_count", rows.len())?;
        ctx.outputs.set("rows", rows)?;
        Ok(Outcome::Success)
    }
}

heddle_sdk::register!(SqlQuery);

/// Parameters for `sql.query_value`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlQueryValueParams {
    /// A query returning exactly one row with one column.
    pub sql: String,
    /// Values for the `:name` placeholders in `sql`.
    #[serde(default)]
    pub bind: BTreeMap<String, Value>,
    /// Fail the node when the value is below this. Makes the node a data
    /// check, for example "at least one row was loaded".
    #[serde(default)]
    pub expect_min: Option<f64>,
    /// Fail the node when the value is above this.
    #[serde(default)]
    pub expect_max: Option<f64>,
}

/// Runs a query that returns one value and publishes it as `value`,
/// optionally checking it against `expect_min` and `expect_max`.
#[derive(Debug)]
pub struct SqlQueryValue {
    conn: Connection,
    statement: Statement,
    expect_min: Option<f64>,
    expect_max: Option<f64>,
}

#[async_trait]
impl Operator for SqlQueryValue {
    type Params = SqlQueryValueParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            VALUE_KIND,
            "Run a query that returns one value and publish it as value, optionally checking its range",
        )
        .with_connections(SLOTS)
    }

    fn build(p: SqlQueryValueParams, conns: &Connections) -> Result<Self, OperatorError> {
        if let (Some(min), Some(max)) = (p.expect_min, p.expect_max) {
            if min > max {
                return Err(OperatorError::config(format!(
                    "expect_min ({min}) is greater than expect_max ({max})"
                )));
            }
        }
        let conn = conns.get("default")?.clone();
        let statement = prepare_one(&p.sql, &p.bind, Dialect::of(&conn)?)?;
        Ok(SqlQueryValue {
            conn,
            statement,
            expect_min: p.expect_min,
            expect_max: p.expect_max,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let pool = pool(&self.conn)?;
        let (mut rows, more) = cancellable(ctx, fetch(&pool, &self.statement, 1)).await?;
        if more {
            return Err(OperatorError::permanent(
                "the query returned more than one row",
            ));
        }
        let Some(row) = rows.pop() else {
            return Err(OperatorError::permanent("the query returned no rows"));
        };
        if row.len() != 1 {
            return Err(OperatorError::permanent(format!(
                "the query returned {} columns; sql.query_value needs exactly one",
                row.len()
            )));
        }
        let value = row
            .into_iter()
            .next()
            .map(|(_, v)| v)
            .unwrap_or(Value::Null);
        // Published before the range check so a failed check still shows
        // what the value was.
        ctx.outputs.set("value", &value)?;
        ctx.log
            .info(format!("query on `{}` returned {value}", self.conn.name()));
        self.check(&value)?;
        Ok(Outcome::Success)
    }
}

impl SqlQueryValue {
    /// The range check. A value outside the range does not change on retry,
    /// so it is a permanent failure.
    fn check(&self, value: &Value) -> Result<(), OperatorError> {
        if self.expect_min.is_none() && self.expect_max.is_none() {
            return Ok(());
        }
        let n = match value {
            Value::Number(n) => n.as_f64(),
            Value::String(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        }
        .ok_or_else(|| {
            OperatorError::permanent(format!(
                "expect_min/expect_max need a number, and the query returned {value}"
            ))
        })?;
        if let Some(min) = self.expect_min.filter(|m| n < *m) {
            return Err(OperatorError::permanent(format!(
                "value {n} is below expect_min {min}"
            )));
        }
        if let Some(max) = self.expect_max.filter(|m| n > *m) {
            return Err(OperatorError::permanent(format!(
                "value {n} is above expect_max {max}"
            )));
        }
        Ok(())
    }
}

heddle_sdk::register!(SqlQueryValue);

#[cfg(test)]
mod tests {
    use heddle_sdk::testing;
    use serde_json::json;

    use super::super::execute::SqlExecute;
    use super::super::test_support;
    use super::*;

    async fn seeded() -> (tempfile::TempDir, Connections) {
        let dir = tempfile::tempdir().unwrap();
        let conns = test_support::sqlite(&dir);
        testing::run_with::<SqlExecute>(
            json!({
                "sql": "create table t (id integer, name text, score real, raw blob);
                        insert into t values (1, 'a', 1.5, x'00ff'), (2, null, 2.0, null), (3, 'c', null, null)",
                "transaction": true,
            }),
            conns.clone(),
        )
        .await
        .unwrap()
        .result
        .unwrap();
        (dir, conns)
    }

    #[tokio::test]
    async fn query_publishes_rows_as_objects() {
        let (_dir, conns) = seeded().await;
        let out = testing::run_with::<SqlQuery>(
            json!({ "sql": "select id, name, score, raw from t where id < :lt order by id", "bind": { "lt": 3 } }),
            conns,
        )
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert_eq!(out.outputs["row_count"], 2);
        assert_eq!(
            out.outputs["rows"],
            json!([
                { "id": 1, "name": "a", "score": 1.5, "raw": "00ff" },
                { "id": 2, "name": null, "score": 2.0, "raw": null },
            ])
        );
    }

    #[tokio::test]
    async fn too_many_rows_is_a_permanent_failure() {
        let (_dir, conns) = seeded().await;
        let out = testing::run_with::<SqlQuery>(
            json!({ "sql": "select id from t", "max_rows": 2 }),
            conns,
        )
        .await
        .unwrap();
        let e = out.result.unwrap_err();
        assert!(!e.is_retryable());
        assert!(e.to_string().contains("max_rows (2)"), "{e}");
    }

    #[tokio::test]
    async fn query_value_checks_shape_and_range() {
        let (_dir, conns) = seeded().await;
        let run = |params: Value| testing::run_with::<SqlQueryValue>(params, conns.clone());

        let out = run(json!({ "sql": "select count(*) from t", "expect_min": 1, "expect_max": 3 }))
            .await
            .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert_eq!(out.outputs["value"], 3);

        let out = run(json!({ "sql": "select count(*) from t", "expect_min": 10 }))
            .await
            .unwrap();
        assert!(out
            .result
            .unwrap_err()
            .to_string()
            .contains("below expect_min 10"));
        assert_eq!(
            out.outputs["value"], 3,
            "the value is published even when the check fails"
        );

        let out = run(json!({ "sql": "select count(*) from t", "expect_max": 2 }))
            .await
            .unwrap();
        assert!(out
            .result
            .unwrap_err()
            .to_string()
            .contains("above expect_max 2"));

        for (sql, needle) in [
            ("select id from t where id > 99", "no rows"),
            ("select id from t", "more than one row"),
            ("select id, name from t where id = 1", "2 columns"),
        ] {
            let e = run(json!({ "sql": sql }))
                .await
                .unwrap()
                .result
                .unwrap_err();
            assert!(e.to_string().contains(needle), "{sql}: {e}");
        }

        let e = run(json!({ "sql": "select name from t where id = 1", "expect_min": 0 }))
            .await
            .unwrap()
            .result
            .unwrap_err();
        assert!(e.to_string().contains("need a number"), "{e}");

        let e = run(json!({ "sql": "select 1", "expect_min": 2, "expect_max": 1 }))
            .await
            .unwrap_err();
        assert!(matches!(e, OperatorError::Config(_)));
    }

    #[tokio::test]
    async fn bad_sql_is_permanent() {
        let (_dir, conns) = seeded().await;
        let out = testing::run_with::<SqlQuery>(json!({ "sql": "select nope from t" }), conns)
            .await
            .unwrap();
        let e = out.result.unwrap_err();
        assert!(!e.is_retryable());
        assert!(e.to_string().contains("nope"), "{e}");
    }

    #[tokio::test]
    async fn postgres_types_have_json_forms_when_configured() {
        let Some(conns) = test_support::postgres() else {
            eprintln!("HEDDLE_TEST_POSTGRES_URL is not set; skipping");
            return;
        };
        let out = testing::run_with::<SqlQuery>(
            json!({
                "sql": "select 1::int2 as a, 2::int4 as b, 3::int8 as c, 1.5::float8 as d, 12.50::numeric as e,
                               'x'::text as f, true as g, '2026-12-03'::date as h,
                               '2026-12-03 10:00:00+00'::timestamptz as i, '{\"k\": 1}'::jsonb as j,
                               null::text as k, :v as l",
                "bind": { "v": "bound" },
            }),
            conns.clone(),
        )
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        let row = &out.outputs["rows"][0];
        assert_eq!(row["a"], 1);
        assert_eq!(row["c"], 3);
        assert_eq!(row["e"], 12.5);
        assert_eq!(row["g"], true);
        assert_eq!(row["h"], "2026-12-03");
        assert_eq!(row["i"], "2026-12-03T10:00:00+00:00");
        assert_eq!(row["j"], json!({"k": 1}));
        assert_eq!(row["k"], Value::Null);
        assert_eq!(row["l"], "bound");

        let e = testing::run_with::<SqlQuery>(
            json!({ "sql": "select '1 day'::interval as iv" }),
            conns,
        )
        .await
        .unwrap()
        .result
        .unwrap_err();
        assert!(e.to_string().contains("iv::text"), "{e}");
    }
}
