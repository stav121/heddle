//! NFR-3: the delay between a node ending and the node that needs it
//! starting, over a chain of 50 nodes.
//!
//! The default suite only checks a loose bound, because CI machines are
//! noisy. The target (p95 under 250 ms) is checked on purpose:
//!
//! ```sh
//! cargo test -p heddle-server --test latency -- --ignored --nocapture
//! ```

mod common;

use chrono::Duration;
use common::{last, Harness};
use heddle_core::coordinator::RunRequest;
use heddle_core::store::DagRunState;

const NODES: usize = 50;

/// The hop delays of one run of the chain, sorted, in milliseconds.
async fn hops() -> Vec<i64> {
    let mut yaml = String::from("id: chain\nschedule: manual\nnodes:\n");
    for i in 0..NODES {
        yaml.push_str(&format!("  - id: n{i}\n    operator: shell\n"));
        if i > 0 {
            yaml.push_str(&format!("    needs: [n{}]\n", i - 1));
        }
        yaml.push_str("    params: {command: \"true\"}\n");
    }
    let h = Harness::start(&[("chain.yaml", &yaml)]).await;
    let (run, attempts) = h.run("chain", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success);
    let mut out: Vec<i64> = (1..NODES)
        .map(|i| {
            let before = last(&attempts, &format!("n{}", i - 1)).finished_at.unwrap();
            let after = last(&attempts, &format!("n{i}")).started_at.unwrap();
            (after - before).max(Duration::zero()).num_milliseconds()
        })
        .collect();
    out.sort_unstable();
    h.stop().await;
    out
}

fn p95(sorted: &[i64]) -> i64 {
    sorted[(sorted.len() * 95).div_ceil(100) - 1]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hops_stay_within_a_loose_bound() {
    let h = hops().await;
    assert!(p95(&h) < 2_000, "p95 {} ms: {h:?}", p95(&h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing target; run on purpose, see the module docs"]
async fn hops_meet_the_nfr_3_target() {
    let h = hops().await;
    let (p50, p95, max) = (h[h.len() / 2], p95(&h), h[h.len() - 1]);
    println!(
        "hop latency over {} hops: p50 {p50} ms, p95 {p95} ms, max {max} ms",
        h.len()
    );
    assert!(p95 < 250, "p95 {p95} ms");
}
