//! Shared set-up for the loader tests: the built-in operators and a server
//! config with the connections, pools and variables the fixtures use.
#![allow(dead_code)]

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use heddle_core::definitions::{
    load_source, Diagnostic, FileResult, Format, LoadContext, Severity,
};
use heddle_core::server_config::ServerConfig;
use heddle_sdk::Registry;

/// The built-in operators.
pub fn registry() -> Arc<Registry> {
    heddle_operators::link();
    Arc::new(Registry::from_inventory().expect("no duplicate kinds"))
}

/// Connections `warehouse`, `shop_api`, `alerts`; pool `warehouse`; variable
/// `mart_schema`.
pub fn server() -> ServerConfig {
    toml::from_str(
        r#"
        [pools]
        warehouse = 2
        [variables]
        mart_schema = "mart"
        [connections.warehouse]
        kind = "postgres"
        [connections.shop_api]
        kind = "http"
        [connections.alerts]
        kind = "http"
        "#,
    )
    .unwrap()
}

/// A fixed "now", so schedule checks do not depend on the clock.
pub fn now() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap()
}

pub fn load(file: &str, text: &str) -> FileResult {
    let registry = registry();
    let server = server();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: now(),
    };
    let format = if file.ends_with(".toml") {
        Format::Toml
    } else {
        Format::Yaml
    };
    load_source(file, text, format, &ctx)
}

pub fn errors(r: &FileResult) -> Vec<&Diagnostic> {
    r.diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .collect()
}

pub fn fixture(name: &str) -> String {
    let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}
