//! The `sql.execute` operator: run statements for their effect.

use std::collections::BTreeMap;

use async_trait::async_trait;
use heddle_sdk::{
    Connection, Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome,
};
use serde::Deserialize;
use serde_json::Value;

use super::{cancellable, execute, pool, prepare_all, Dialect, Statement, SLOTS};

pub(crate) const KIND: &str = "sql.execute";

/// Parameters for `sql.execute`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlExecuteParams {
    /// The statement to run. Values go in `bind` and are written `:name`
    /// here; `${ }` is not allowed. Several statements separated by `;` need
    /// `transaction: true`.
    pub sql: String,
    /// Values for the `:name` placeholders in `sql`.
    #[serde(default)]
    pub bind: BTreeMap<String, Value>,
    /// Run every statement in one transaction: all of them take effect or
    /// none does.
    #[serde(default)]
    pub transaction: bool,
}

/// Runs one statement, or several in one transaction, and publishes the number
/// of rows affected as `rows_affected`.
#[derive(Debug)]
pub struct SqlExecute {
    conn: Connection,
    statements: Vec<Statement>,
    transaction: bool,
}

#[async_trait]
impl Operator for SqlExecute {
    type Params = SqlExecuteParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            KIND,
            "Run one SQL statement, or several in one transaction; publishes rows_affected",
        )
        .with_connections(SLOTS)
    }

    fn build(p: SqlExecuteParams, conns: &Connections) -> Result<Self, OperatorError> {
        let conn = conns.get("default")?.clone();
        let statements = prepare_all(&p.sql, &p.bind, Dialect::of(&conn)?, p.transaction)?;
        Ok(SqlExecute {
            conn,
            statements,
            transaction: p.transaction,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let pool = pool(&self.conn)?;
        let rows = cancellable(ctx, execute(&pool, &self.statements, self.transaction)).await?;
        ctx.log.info(format!(
            "{} statement(s) on `{}`: {rows} row(s) affected",
            self.statements.len(),
            self.conn.name()
        ));
        ctx.outputs.set("rows_affected", rows)?;
        Ok(Outcome::Success)
    }
}

heddle_sdk::register!(SqlExecute);

#[cfg(test)]
mod tests {
    use heddle_sdk::testing;
    use serde_json::json;

    use super::super::test_support;
    use super::*;

    #[tokio::test]
    async fn runs_statements_in_a_transaction_and_counts_rows() {
        let dir = tempfile::tempdir().unwrap();
        let conns = test_support::sqlite(&dir);
        let out = testing::run_with::<SqlExecute>(
            json!({
                "sql": "create table t (id integer, name text);
                        insert into t values (1, :name), (2, :name);
                        update t set name = 'x' where id = :id",
                "bind": { "name": "it's; fine", "id": 2 },
                "transaction": true,
            }),
            conns.clone(),
        )
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert_eq!(out.outputs["rows_affected"], 3);

        // The bound value went in verbatim, quote and semicolon included.
        let out = testing::run_with::<super::super::query::SqlQueryValue>(
            json!({ "sql": "select name from t where id = 1" }),
            conns,
        )
        .await
        .unwrap();
        assert_eq!(out.outputs["value"], "it's; fine");
    }

    #[tokio::test]
    async fn a_failing_statement_rolls_back_the_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let conns = test_support::sqlite(&dir);
        let setup = json!({ "sql": "create table t (id integer primary key)" });
        testing::run_with::<SqlExecute>(setup, conns.clone())
            .await
            .unwrap()
            .result
            .unwrap();

        let out = testing::run_with::<SqlExecute>(
            json!({ "sql": "insert into t values (1); insert into t values (1)", "transaction": true }),
            conns.clone(),
        )
        .await
        .unwrap();
        let err = out.result.unwrap_err();
        assert!(
            !err.is_retryable(),
            "a constraint violation is permanent: {err}"
        );
        assert!(err.to_string().contains("UNIQUE"), "{err}");

        let count = testing::run_with::<super::super::query::SqlQueryValue>(
            json!({ "sql": "select count(*) from t" }),
            conns,
        )
        .await
        .unwrap();
        assert_eq!(count.outputs["value"], 0);
    }

    #[tokio::test]
    async fn build_errors_are_configuration_errors() {
        let dir = tempfile::tempdir().unwrap();
        for (params, needle) in [
            (json!({ "sql": "select 1; select 2" }), "transaction: true"),
            (json!({ "sql": "select :x" }), "`:x` has no entry"),
            (json!({ "sql": "  " }), "empty"),
        ] {
            let e = testing::run_with::<SqlExecute>(params, test_support::sqlite(&dir))
                .await
                .unwrap_err();
            assert!(matches!(e, OperatorError::Config(_)), "{e}");
            assert!(e.to_string().contains(needle), "{e}");
        }
        let e = testing::run::<SqlExecute>(json!({ "sql": "select 1" }))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("no connection for slot 'default'"),
            "{e}"
        );
    }

    #[tokio::test]
    async fn postgres_round_trip_when_configured() {
        let Some(conns) = test_support::postgres() else {
            eprintln!("HEDDLE_TEST_POSTGRES_URL is not set; skipping");
            return;
        };
        let out = testing::run_with::<SqlExecute>(
            json!({
                "sql": "create temp table heddle_exec (d date);
                        insert into heddle_exec values (:day::date), (:day::date)",
                "bind": { "day": "2026-12-03" },
                "transaction": true,
            }),
            conns,
        )
        .await
        .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert_eq!(out.outputs["rows_affected"], 2);
    }
}
