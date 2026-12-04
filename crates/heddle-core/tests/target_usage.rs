//! The `TARGET_USAGE.md` workflow loads, and its YAML and TOML forms compile to
//! the same model.

mod common;

use std::time::Duration;

use heddle_core::definitions::model::{
    Backoff, ConnBinding, Jitter, Overlap, ResumePolicy, Schedule, TriggerRule,
};

#[test]
fn target_usage_workflow_loads() {
    let r = common::load("daily_orders.yaml", &common::fixture("daily_orders.yaml"));
    assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
    let wf = r.workflow.expect("loads");

    assert_eq!(wf.id, "daily_orders");
    assert_eq!(wf.name, "Daily orders");
    assert_eq!(wf.schedule, Schedule::Cron("0 30 2 * * * *".into()));
    assert_eq!(wf.timezone, chrono_tz::Europe::Athens);
    assert!(wf.catchup && wf.enabled);
    assert_eq!(wf.max_active_runs, 1);
    assert_eq!(wf.overlap, Overlap::Skip);
    assert_eq!(wf.resume_policy, ResumePolicy::RetryFromFailed);

    let ids: Vec<_> = wf.nodes.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "fetch_orders",
            "clear_day",
            "load_raw",
            "build_daily",
            "notify"
        ]
    );

    let fetch = wf.node("fetch_orders").unwrap();
    assert_eq!(fetch.retry.retries, 5, "node overrides defaults");
    assert_eq!(fetch.retry.delay, Duration::from_secs(30));
    assert_eq!(fetch.retry.backoff, Backoff::Exponential);
    assert_eq!(fetch.retry.jitter, Jitter::None);
    assert_eq!(
        fetch.timeout,
        Some(Duration::from_secs(900)),
        "defaults apply"
    );
    assert_eq!(fetch.conn, Some(ConnBinding::Default("shop_api".into())));
    assert_eq!(
        fetch.params().unwrap()["query"]["date"],
        "${ run.date }",
        "expressions kept as written"
    );

    let load = wf.node("load_raw").unwrap();
    assert_eq!(load.needs, ["fetch_orders", "clear_day"]);
    assert_eq!(load.pool.as_deref(), Some("warehouse"));
    assert_eq!(load.trigger_rule, TriggerRule::AllSuccess);

    assert_eq!(wf.node("notify").unwrap().retry.retries, 0);
}

#[test]
fn yaml_and_toml_compile_to_the_same_model() {
    let yaml = common::load("daily_orders.yaml", &common::fixture("daily_orders.yaml"));
    let toml = common::load("daily_orders.toml", &common::fixture("daily_orders.toml"));
    assert!(toml.diagnostics.is_empty(), "{:#?}", toml.diagnostics);
    let (yaml, toml) = (yaml.workflow.unwrap(), toml.workflow.unwrap());
    assert_eq!(yaml, toml);
    // And the serialized form the API serves is identical too.
    assert_eq!(
        serde_json::to_value(&yaml).unwrap(),
        serde_json::to_value(&toml).unwrap()
    );
}

/// The API JSON of a file workflow is pinned byte for byte, so model changes
/// (such as code-first nodes) cannot change what clients of
/// `GET /api/definitions` see for file workflows. Regenerate deliberately with
/// `HEDDLE_BLESS=1`.
#[test]
fn file_workflow_api_json_is_pinned() {
    let r = common::load("daily_orders.yaml", &common::fixture("daily_orders.yaml"));
    let json = serde_json::to_string_pretty(&r.workflow.unwrap()).unwrap() + "\n";
    let path = format!(
        "{}/tests/fixtures/daily_orders.api.json",
        env!("CARGO_MANIFEST_DIR")
    );
    if std::env::var_os("HEDDLE_BLESS").is_some() {
        std::fs::write(&path, &json).unwrap();
    }
    assert_eq!(json, std::fs::read_to_string(&path).unwrap());
}
