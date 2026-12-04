//! A Heddle program with metrics and node-attributed logs.
//!
//! It installs a Prometheus recorder, then serves as any Heddle binary does.
//! From `examples/observability`:
//!
//! ```sh
//! cargo run -p example-observability -- run
//! curl -s localhost:9100/metrics | grep heddle_     # after the first run
//! ```
//!
//! Every log line a node writes carries the run, the node and the attempt,
//! from the `heddle.node` span (see `docs/observability.md`).

use metrics_exporter_prometheus::PrometheusBuilder;

/// Where Prometheus scrapes the metrics.
const METRICS_ADDR: ([u8; 4], u16) = ([127, 0, 0, 1], 9100);

#[heddle::main]
async fn main() -> heddle::Result<()> {
    // Installed before `serve()`, so the first run is counted. Heddle's
    // metrics need the facade's `metrics` feature (see Cargo.toml).
    PrometheusBuilder::new()
        .with_http_listener(METRICS_ADDR)
        .install()
        .map_err(|e| heddle::Error::failed(format!("metrics exporter: {e}"), 1))?;
    heddle::serve().run().await
}

#[cfg(test)]
mod tests {
    use metrics_exporter_prometheus::PrometheusBuilder;

    /// One run of the example's workflow ends up in the Prometheus text.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_shows_up_in_the_prometheus_output() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let example = env!("CARGO_MANIFEST_DIR");
        std::fs::write(
            dir.path().join("heddle.toml"),
            format!(
                "[database]\nurl = \"sqlite://{}?mode=rwc\"\n[definitions]\ndir = \"{example}/workflows\"\nwatch = false\n[runs]\ndir = \"{}\"\n",
                dir.path().join("h.db").display(),
                dir.path().join("runs").display(),
            ),
        )
        .unwrap();
        heddle::serve()
            .server_config(dir.path().join("heddle.toml"))
            .run_with_args(["run", "--once", "tick"])
            .await
            .unwrap();

        let text = handle.render();
        assert!(
            text.contains(r#"heddle_runs_total{workflow="tick",state="success"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(
                r#"heddle_node_attempts_total{workflow="tick",node="say",state="succeeded"} 1"#
            ),
            "{text}"
        );
    }
}
