//! Heddle's own metrics (feature `metrics`), recorded through the `metrics`
//! facade with bounded labels.

mod common;

use common::Harness;
use heddle_core::coordinator::RunRequest;
use heddle_core::store::DagRunState;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::MetricKind;

const FLOW: &str = r#"
id: measured
schedule: manual
nodes:
  - {id: ok, operator: shell, params: {command: "true"}}
  - {id: bad, operator: shell, retries: 1, retry_delay: 1s, params: {command: "exit 1"}}
  - {id: after, operator: shell, needs: [bad], params: {command: "true"}}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_and_node_attempts_are_counted_with_bounded_labels() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder.install().unwrap();

    let h = Harness::start(&[("measured.yaml", FLOW)]).await;
    for _ in 0..2 {
        let (run, _) = h.run("measured", RunRequest::manual()).await;
        assert_eq!(run.state, DagRunState::Failed);
    }
    h.stop().await;

    let snapshot = snapshotter.snapshot().into_vec();
    let find = |name: &str, labels: &[(&str, &str)]| {
        snapshot
            .iter()
            .find(|(key, ..)| {
                let k = key.key();
                k.name() == name
                    && labels
                        .iter()
                        .all(|(l, v)| k.labels().any(|x| x.key() == *l && x.value() == *v))
            })
            .map(|entry| &entry.3)
    };
    assert_eq!(
        find(
            "heddle_runs_total",
            &[("workflow", "measured"), ("state", "failed")]
        ),
        Some(&DebugValue::Counter(2))
    );
    // `bad` fails twice per run (one retry); `after` never starts.
    assert_eq!(
        find(
            "heddle_node_attempts_total",
            &[
                ("workflow", "measured"),
                ("node", "bad"),
                ("state", "failed")
            ]
        ),
        Some(&DebugValue::Counter(4))
    );
    assert_eq!(
        find(
            "heddle_node_attempts_total",
            &[("node", "after"), ("state", "upstream_failed")]
        ),
        Some(&DebugValue::Counter(2))
    );
    assert!(matches!(
        find("heddle_node_duration_seconds", &[("node", "ok"), ("state", "succeeded")]),
        Some(DebugValue::Histogram(v)) if v.len() == 2
    ));
    assert!(matches!(
        find("heddle_run_duration_seconds", &[("workflow", "measured")]),
        Some(DebugValue::Histogram(v)) if v.len() == 2
    ));
    assert!(matches!(
        find("heddle_runs_active", &[("workflow", "measured")]),
        Some(DebugValue::Gauge(g)) if g.into_inner() == 0.0
    ));

    // Only bounded labels, and nothing from tasklet's own metrics.
    for (key, _, _, _) in &snapshot {
        let k = key.key();
        assert!(k.name().starts_with("heddle_"), "{}", k.name());
        for label in k.labels() {
            assert!(
                ["workflow", "node", "state"].contains(&label.key()),
                "{} has label {}",
                k.name(),
                label.key()
            );
        }
        let _ = key.kind() == MetricKind::Counter;
    }
}
