//! `heddle validate`: the text and `--json` reports, compared with committed
//! snapshots. Run with `UPDATE_SNAPSHOTS=1` to rewrite them after an
//! intended change, and review the diff.

use std::path::Path;

use chrono::TimeZone;
use heddle::ValidateReport;
use heddle_core::server_config::ServerConfig;

fn report(dir: &str) -> ValidateReport {
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/validate");
    let registry = heddle::Registry::from_inventory().unwrap();
    let now = chrono::Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap();
    heddle::validate(&base.join(dir), &ServerConfig::default(), &registry, now)
}

fn check_snapshot(name: &str, actual: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/snapshots")
        .join(name);
    if std::env::var_os("UPDATE_SNAPSHOTS").is_some() {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "{}: {e}; run with UPDATE_SNAPSHOTS=1 to create it",
            path.display()
        )
    });
    assert_eq!(
        actual, expected,
        "snapshot {name} differs; rerun with UPDATE_SNAPSHOTS=1 if intended"
    );
}

#[test]
fn a_clean_directory() {
    let r = report("ok");
    assert_eq!(r.summary.errors, 0);
    assert_eq!(r.summary.workflows, 2);
    check_snapshot("ok.json", &r.to_json());
    check_snapshot("ok.txt", &r.to_text());
}

#[test]
fn a_directory_with_errors_and_warnings() {
    let r = report("bad");
    assert!(r.summary.errors >= 3);
    assert_eq!(r.summary.warnings, 1);
    assert_eq!(
        r.summary.workflows, 1,
        "only the file with just a warning loads"
    );
    check_snapshot("bad.json", &r.to_json());
    check_snapshot("bad.txt", &r.to_text());
}

#[tokio::test]
async fn the_command_exits_1_on_errors_and_0_when_clean() {
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/validate");
    let none = base.join("no-such-server-config.toml");
    let bad = heddle::serve()
        .server_config(&none)
        .run_with_args(["validate", base.join("bad").to_str().unwrap(), "--json"])
        .await
        .unwrap_err();
    assert_eq!(bad.exit_code(), 1);
    assert!(bad.to_string().contains("error(s)"));

    heddle::serve()
        .server_config(&none)
        .run_with_args(["validate", base.join("ok").to_str().unwrap()])
        .await
        .unwrap();

    let usage = heddle::serve()
        .run_with_args(["validate", "--yaml"])
        .await
        .unwrap_err();
    assert_eq!(usage.exit_code(), 2);
}

#[tokio::test]
async fn migrate_creates_the_database_named_in_heddle_toml() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("state.db");
    let cfg = dir.path().join("heddle.toml");
    std::fs::write(
        &cfg,
        format!("[database]\nurl = \"sqlite://{}?mode=rwc\"\n", db.display()),
    )
    .unwrap();
    heddle::serve()
        .server_config(&cfg)
        .run_with_args(["migrate"])
        .await
        .unwrap();
    assert!(db.exists());

    std::fs::write(&cfg, "[database]\nurl = \"postgres://localhost/x\"\n").unwrap();
    let err = heddle::serve()
        .server_config(&cfg)
        .run_with_args(["migrate"])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Postgres"), "{err}");
}
