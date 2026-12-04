use heddle_sdk::testing;
use serde_json::{json, Value};

use super::super::execute::SqlExecute;
use super::super::query::SqlQuery;
use super::super::test_support;
use super::*;

async fn table(conns: &Connections, ddl: &str) {
    testing::run_with::<SqlExecute>(json!({ "sql": ddl, "transaction": true }), conns.clone())
        .await
        .unwrap()
        .result
        .unwrap();
}

async fn rows(conns: &Connections, sql: &str) -> Value {
    let out = testing::run_with::<SqlQuery>(json!({ "sql": sql }), conns.clone())
        .await
        .unwrap();
    out.result.unwrap();
    out.outputs["rows"].clone()
}

#[tokio::test]
async fn loads_csv_with_header_nulls_and_quoting() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    table(
        &conns,
        "create table orders (id integer, note text, total real)",
    )
    .await;
    let file = dir.path().join("orders.csv");
    std::fs::write(
        &file,
        "id,note,total\n1,\"a, \"\"quoted\"\" note\",9.5\n2,,3\n",
    )
    .unwrap();

    let params = json!({ "file": file, "table": "orders" });
    let out = testing::run_with::<SqlLoad>(params.clone(), conns.clone())
        .await
        .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["rows_loaded"], 2);
    assert_eq!(
        rows(&conns, "select id, note, total from orders order by id").await,
        json!([
            { "id": 1, "note": "a, \"quoted\" note", "total": 9.5 },
            { "id": 2, "note": null, "total": 3.0 },
        ])
    );

    // Appending loads the rows again; truncating replaces them.
    testing::run_with::<SqlLoad>(params.clone(), conns.clone())
        .await
        .unwrap()
        .result
        .unwrap();
    assert_eq!(
        rows(&conns, "select count(*) as n from orders").await,
        json!([{ "n": 4 }])
    );
    let mut truncate = params;
    truncate["mode"] = json!("truncate");
    testing::run_with::<SqlLoad>(truncate, conns.clone())
        .await
        .unwrap()
        .result
        .unwrap();
    assert_eq!(
        rows(&conns, "select count(*) as n from orders").await,
        json!([{ "n": 2 }])
    );
}

#[tokio::test]
async fn loads_ndjson_and_headerless_csv_by_columns() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    table(&conns, "create table ev (id integer, kind text, data text)").await;

    let nd = dir.path().join("ev.ndjson");
    std::fs::write(
        &nd,
        "{\"id\": 1, \"kind\": \"a\", \"data\": {\"x\": 1}}\n\n{\"id\": 2, \"kind\": null}\n",
    )
    .unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": nd, "format": "ndjson", "table": "ev" }),
        conns.clone(),
    )
    .await
    .unwrap();
    assert_eq!(out.outputs["rows_loaded"], 2, "{:?}", out.result);

    let picked = dir.path().join("picked.ndjson");
    std::fs::write(&picked, "{\"id\": 5, \"kind\": \"e\", \"ignored\": 1}\n").unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": picked, "format": "ndjson", "table": "ev", "columns": ["id", "kind"] }),
        conns.clone(),
    )
    .await
    .unwrap();
    assert_eq!(out.outputs["rows_loaded"], 1, "{:?}", out.result);

    let csv = dir.path().join("ev.csv");
    std::fs::write(&csv, "3,c\n4,d\n").unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": csv, "table": "ev", "header": false, "columns": ["id", "kind"] }),
        conns.clone(),
    )
    .await
    .unwrap();
    assert_eq!(out.outputs["rows_loaded"], 2, "{:?}", out.result);

    assert_eq!(
        rows(&conns, "select id, kind, data from ev order by id").await,
        json!([
            { "id": 1, "kind": "a", "data": "{\"x\":1}" },
            { "id": 2, "kind": null, "data": null },
            { "id": 3, "kind": "c", "data": null },
            { "id": 4, "kind": "d", "data": null },
            { "id": 5, "kind": "e", "data": null },
        ])
    );
}

#[tokio::test]
async fn many_rows_load_in_batches() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    table(&conns, "create table n (a integer, b integer, c integer)").await;
    let file = dir.path().join("n.csv");
    let mut text = String::from("a,b,c\n");
    for i in 0..2500 {
        text.push_str(&format!("{i},{i},{i}\n"));
    }
    std::fs::write(&file, text).unwrap();
    let out = testing::run_with::<SqlLoad>(json!({ "file": file, "table": "n" }), conns.clone())
        .await
        .unwrap();
    assert_eq!(out.outputs["rows_loaded"], 2500, "{:?}", out.result);
    assert_eq!(
        rows(&conns, "select sum(a) as s from n").await,
        json!([{ "s": 2500 * 2499 / 2 }])
    );
}

#[tokio::test]
async fn a_bad_line_fails_and_loads_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    table(&conns, "create table t (a integer, b integer)").await;
    let file = dir.path().join("t.csv");
    let mut text = String::from("a,b\n");
    for i in 0..1500 {
        text.push_str(&format!("{i},{i}\n"));
    }
    text.push_str("1,2,3\n");
    std::fs::write(&file, text).unwrap();
    let out = testing::run_with::<SqlLoad>(json!({ "file": file, "table": "t" }), conns.clone())
        .await
        .unwrap();
    let e = out.result.unwrap_err();
    assert!(!e.is_retryable());
    assert!(e.to_string().contains("has 3 fields; expected 2"), "{e}");
    assert_eq!(
        rows(&conns, "select count(*) as n from t").await,
        json!([{ "n": 0 }])
    );

    let out = testing::run_with::<SqlLoad>(
        json!({ "file": dir.path().join("missing.csv"), "table": "t" }),
        conns.clone(),
    )
    .await
    .unwrap();
    let e = out.result.unwrap_err();
    assert!(
        !e.is_retryable() && e.to_string().contains("cannot open"),
        "{e}"
    );

    let nd = dir.path().join("bad.ndjson");
    std::fs::write(&nd, "{\"a\": 1}\n[1, 2]\n").unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": nd, "format": "ndjson", "table": "t" }),
        conns,
    )
    .await
    .unwrap();
    let e = out.result.unwrap_err();
    assert!(e.to_string().contains("line 2 is not a JSON object"), "{e}");
}

#[tokio::test]
async fn a_missing_table_is_a_permanent_failure() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    let file = dir.path().join("t.csv");
    std::fs::write(&file, "a\n1\n").unwrap();
    let out = testing::run_with::<SqlLoad>(json!({ "file": file, "table": "nope" }), conns)
        .await
        .unwrap();
    let e = out.result.unwrap_err();
    assert!(!e.is_retryable() && e.to_string().contains("nope"), "{e}");
}

#[tokio::test]
async fn an_empty_file_in_truncate_mode_empties_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let conns = test_support::sqlite(&dir);
    table(
        &conns,
        "create table t (a integer); insert into t values (1)",
    )
    .await;
    let file = dir.path().join("empty.ndjson");
    std::fs::write(&file, "").unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": file, "format": "ndjson", "table": "t", "mode": "truncate" }),
        conns.clone(),
    )
    .await
    .unwrap();
    assert_eq!(out.outputs["rows_loaded"], 0, "{:?}", out.result);
    assert_eq!(
        rows(&conns, "select count(*) as n from t").await,
        json!([{ "n": 0 }])
    );
}

#[tokio::test]
async fn names_are_checked_at_build() {
    let dir = tempfile::tempdir().unwrap();
    for (params, needle) in [
        (json!({ "file": "f", "table": "t; drop table x" }), "table"),
        (
            json!({ "file": "f", "table": "t", "columns": ["a b"] }),
            "column",
        ),
        (
            json!({ "file": "f", "table": "t", "columns": [] }),
            "must not be empty",
        ),
        (
            json!({ "file": "f", "table": "t", "header": false }),
            "needs `columns`",
        ),
    ] {
        let e = testing::run_with::<SqlLoad>(params, test_support::sqlite(&dir))
            .await
            .unwrap_err();
        assert!(e.to_string().contains(needle), "{e}");
    }
}

#[test]
fn copy_csv_quotes_values_and_leaves_nulls_bare() {
    let mut buf = Vec::new();
    encode_csv(
        &[vec![Some("a\"b".into()), None, Some(String::new())]],
        &mut buf,
    );
    assert_eq!(String::from_utf8(buf).unwrap(), "\"a\"\"b\",,\"\"\n");
}

#[tokio::test]
async fn postgres_copy_when_configured() {
    let Some(conns) = test_support::postgres() else {
        eprintln!("HEDDLE_TEST_POSTGRES_URL is not set; skipping");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    table(
        &conns,
        "drop table if exists heddle_load_test; create table heddle_load_test (id int, note text, day date)",
    )
    .await;
    let file = dir.path().join("x.csv");
    std::fs::write(&file, "id,note,day\n1,\"x,y\",2026-12-03\n2,,2026-12-04\n").unwrap();
    let params = json!({ "file": file, "table": "heddle_load_test", "mode": "truncate" });
    for _ in 0..2 {
        let out = testing::run_with::<SqlLoad>(params.clone(), conns.clone())
            .await
            .unwrap();
        assert_eq!(
            out.outputs.get("rows_loaded"),
            Some(&json!(2)),
            "{:?}",
            out.result
        );
    }
    assert_eq!(
        rows(
            &conns,
            "select id, note, day from heddle_load_test order by id"
        )
        .await,
        json!([
            { "id": 1, "note": "x,y", "day": "2026-12-03" },
            { "id": 2, "note": null, "day": "2026-12-04" },
        ])
    );
    let bad = dir.path().join("bad.csv");
    std::fs::write(&bad, "id,note,day\n1,a,not-a-date\n").unwrap();
    let out = testing::run_with::<SqlLoad>(
        json!({ "file": bad, "table": "heddle_load_test", "mode": "truncate" }),
        conns.clone(),
    )
    .await
    .unwrap();
    assert!(!out.result.unwrap_err().is_retryable());
    assert_eq!(
        rows(&conns, "select count(*) as n from heddle_load_test").await,
        json!([{ "n": 2 }]),
        "a failed load leaves the table as it was"
    );
    table(&conns, "drop table heddle_load_test").await;
}
