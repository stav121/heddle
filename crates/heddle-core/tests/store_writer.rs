//! The store writer against a fake store that can be slow and can fail:
//! batching, order, retries, no lost critical writes, and a submit path that
//! never waits.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use heddle_core::store::writer::{StoreWriter, SubmitError, WriterConfig};
use heddle_core::store::*;

/// Records applied writes. Can sleep per call, fail the first N calls
/// transiently, fail forever, or reject one marked write permanently.
#[derive(Default)]
struct FakeStore {
    applied: Mutex<Vec<Write>>,
    calls: AtomicU32,
    delay: Mutex<Duration>,
    transient_failures: Mutex<u32>,
    always_fail: Mutex<bool>,
    reject_node: Mutex<Option<String>>,
}

impl FakeStore {
    fn applied(&self) -> Vec<Write> {
        self.applied.lock().unwrap().clone()
    }
}

#[async_trait]
impl Store for FakeStore {
    async fn apply(&self, writes: &[Write]) -> Result<(), StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let delay = *self.delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if *self.always_fail.lock().unwrap() {
            return Err(StoreError::Transient("database is locked".into()));
        }
        {
            let mut left = self.transient_failures.lock().unwrap();
            if *left > 0 {
                *left -= 1;
                return Err(StoreError::Transient("database is busy".into()));
            }
        }
        if let Some(bad) = self.reject_node.lock().unwrap().as_deref() {
            if writes
                .iter()
                .any(|w| matches!(w, Write::Output(o) if o.node_id == bad))
            {
                return Err(StoreError::Permanent("CHECK constraint failed".into()));
            }
        }
        self.applied.lock().unwrap().extend_from_slice(writes);
        Ok(())
    }

    async fn put_snapshot(&self, _: &Snapshot) -> Result<(), StoreError> {
        Ok(())
    }
    async fn snapshot(&self, _: &str) -> Result<Option<Snapshot>, StoreError> {
        Ok(None)
    }
    async fn insert_dag_run(&self, _: &NewDagRun) -> Result<(), StoreError> {
        Ok(())
    }
    async fn dag_run(&self, _: DagRunId) -> Result<Option<DagRun>, StoreError> {
        Ok(None)
    }
    async fn list_dag_runs(&self, _: &RunFilter) -> Result<Vec<DagRun>, StoreError> {
        Ok(vec![])
    }
    async fn node_attempts(&self, _: DagRunId) -> Result<Vec<NodeAttempt>, StoreError> {
        Ok(vec![])
    }
    async fn logs(&self, _: NodeRunId, _: u32) -> Result<Vec<LogLine>, StoreError> {
        Ok(vec![])
    }
    async fn outputs(&self, _: DagRunId) -> Result<Vec<NodeOutput>, StoreError> {
        Ok(vec![])
    }
    async fn watermark(&self, _: &str) -> Result<Option<DateTime<Utc>>, StoreError> {
        Ok(None)
    }
}

fn at(n: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap() + chrono::Duration::milliseconds(n)
}

/// A critical write whose position is recoverable from `n`.
fn state(run: DagRunId, n: i64) -> Write {
    Write::DagRunState {
        id: run,
        state: if n % 2 == 0 {
            DagRunState::Running
        } else {
            DagRunState::Success
        },
        at: at(n),
        error: None,
    }
}

fn output(run: DagRunId, node: &str) -> Write {
    Write::Output(NodeOutput {
        dag_run_id: run,
        node_id: node.into(),
        key: "k".into(),
        value: serde_json::json!(1),
    })
}

fn log(seq: u64) -> Write {
    Write::Log(LogLine {
        node_run_id: NodeRunId::new(),
        attempt: 1,
        seq,
        at: at(seq as i64),
        level: LogLevel::Info,
        message: "line".into(),
    })
}

fn positions(writes: &[Write]) -> Vec<i64> {
    writes
        .iter()
        .filter_map(|w| match w {
            Write::DagRunState { at: t, .. } => Some((*t - at(0)).num_milliseconds()),
            _ => None,
        })
        .collect()
}

fn fast() -> WriterConfig {
    WriterConfig {
        retry_initial: Duration::from_millis(5),
        retry_max: Duration::from_millis(20),
        ..WriterConfig::default()
    }
}

#[tokio::test]
async fn writes_are_applied_in_order_and_in_batches() {
    let store = Arc::new(FakeStore::default());
    let (writer, _task) = StoreWriter::spawn(store.clone(), fast());
    let run = DagRunId::new();
    for n in 0..1000 {
        writer.submit(state(run, n)).unwrap();
    }
    writer.flush().await.unwrap();
    assert_eq!(positions(&store.applied()), (0..1000).collect::<Vec<_>>());
    let calls = store.calls.load(Ordering::SeqCst);
    assert!(
        calls < 100,
        "1000 writes took {calls} transactions; expected batching"
    );
}

#[tokio::test]
async fn transient_failures_are_retried_and_no_terminal_write_is_lost() {
    let store = Arc::new(FakeStore::default());
    *store.transient_failures.lock().unwrap() = 5;
    let (writer, _task) = StoreWriter::spawn(store.clone(), fast());
    let run = DagRunId::new();
    for n in 0..10 {
        writer.submit(state(run, n)).unwrap();
    }
    writer.flush().await.unwrap();
    assert_eq!(positions(&store.applied()), (0..10).collect::<Vec<_>>());
    let stats = writer.stats();
    assert_eq!(stats.retries, 5);
    assert_eq!(stats.skipped, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_never_waits_for_a_slow_failing_store() {
    let store = Arc::new(FakeStore::default());
    *store.delay.lock().unwrap() = Duration::from_millis(50);
    *store.transient_failures.lock().unwrap() = 3;
    let config = WriterConfig {
        channel_capacity: 16,
        batch_max: 64,
        ..fast()
    };
    let (writer, _task) = StoreWriter::spawn(store.clone(), config);
    let run = DagRunId::new();

    // A simulated coordinator: a burst of state changes and log lines while
    // the store takes 50 ms per transaction and fails three times.
    let mut worst = Duration::ZERO;
    let started = Instant::now();
    let mut critical = 0;
    for n in 0..20_000i64 {
        let w = if n % 4 == 0 {
            critical += 1;
            state(run, n)
        } else {
            log(n as u64)
        };
        let t = Instant::now();
        let r = writer.submit(w);
        worst = worst.max(t.elapsed());
        assert!(matches!(r, Ok(()) | Err(SubmitError::LogDropped)), "{r:?}");
    }
    let burst = started.elapsed();
    println!("20000 submits in {burst:?}, slowest {worst:?}");
    assert!(
        worst < Duration::from_millis(10),
        "a submit waited {worst:?}"
    );
    assert!(burst < Duration::from_secs(1), "the burst took {burst:?}");

    let stats = writer.stats();
    assert!(
        stats.overflow > 0 || stats.dropped_logs > 0,
        "the channel filled up: {stats:?}"
    );

    writer.flush().await.unwrap();
    let applied = positions(&store.applied());
    assert_eq!(applied.len(), critical, "every critical write was applied");
    assert!(
        applied.windows(2).all(|w| w[0] < w[1]),
        "in submission order"
    );
    assert!(
        writer.stats().dropped_logs > 0,
        "logs were dropped, and counted"
    );
}

#[tokio::test]
async fn a_growing_overflow_raises_and_clears_the_high_water_mark() {
    let store = Arc::new(FakeStore::default());
    *store.delay.lock().unwrap() = Duration::from_millis(20);
    let config = WriterConfig {
        channel_capacity: 1,
        batch_max: 4,
        overflow_warn: 10,
        ..fast()
    };
    let (writer, _task) = StoreWriter::spawn(store.clone(), config);
    let run = DagRunId::new();
    for n in 0..50 {
        writer.submit(state(run, n)).unwrap();
    }
    let stats = writer.stats();
    assert!(stats.overflow >= 10 && stats.overflow_high, "{stats:?}");

    writer.flush().await.unwrap();
    let stats = writer.stats();
    assert_eq!(stats.overflow, 0);
    assert!(!stats.overflow_high, "cleared once drained: {stats:?}");
    assert_eq!(positions(&store.applied()), (0..50).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_permanently_rejected_write_is_skipped_without_losing_its_batch() {
    let store = Arc::new(FakeStore::default());
    *store.reject_node.lock().unwrap() = Some("bad".into());
    let (writer, _task) = StoreWriter::spawn(store.clone(), fast());
    let run = DagRunId::new();
    writer.submit(state(run, 0)).unwrap();
    writer.submit(output(run, "bad")).unwrap();
    writer.submit(state(run, 1)).unwrap();
    writer.submit(output(run, "good")).unwrap();
    writer.flush().await.unwrap();
    let applied = store.applied();
    assert_eq!(positions(&applied), vec![0, 1]);
    assert!(applied
        .iter()
        .any(|w| matches!(w, Write::Output(o) if o.node_id == "good")));
    assert!(!applied
        .iter()
        .any(|w| matches!(w, Write::Output(o) if o.node_id == "bad")));
    assert_eq!(writer.stats().skipped, 1);
}

#[tokio::test]
async fn log_only_batches_are_dropped_after_their_attempts() {
    let store = Arc::new(FakeStore::default());
    *store.always_fail.lock().unwrap() = true;
    let config = WriterConfig {
        log_attempts: 3,
        ..fast()
    };
    let (writer, _task) = StoreWriter::spawn(store.clone(), config);
    writer.submit(log(0)).unwrap();
    writer.submit(log(1)).unwrap();
    tokio::time::timeout(Duration::from_secs(5), writer.flush())
        .await
        .expect("a failing store does not hold log lines forever")
        .unwrap();
    let stats = writer.stats();
    assert_eq!(stats.skipped, 2);
    assert_eq!(stats.retries, 3);
}

#[tokio::test]
async fn critical_writes_wait_out_a_long_outage() {
    let store = Arc::new(FakeStore::default());
    *store.always_fail.lock().unwrap() = true;
    let (writer, task) = StoreWriter::spawn(store.clone(), fast());
    let run = DagRunId::new();
    writer.submit(state(run, 1)).unwrap();
    // Many retries later the store comes back; the write must still land.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(writer.stats().retries >= 5);
    *store.always_fail.lock().unwrap() = false;
    writer.flush().await.unwrap();
    assert_eq!(positions(&store.applied()), vec![1]);
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn dropping_every_handle_drains_then_stops() {
    let store = Arc::new(FakeStore::default());
    *store.delay.lock().unwrap() = Duration::from_millis(5);
    let config = WriterConfig {
        channel_capacity: 4,
        ..fast()
    };
    let (writer, task) = StoreWriter::spawn(store.clone(), config);
    let run = DagRunId::new();
    for n in 0..100 {
        writer.submit(state(run, n)).unwrap();
    }
    drop(writer);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the writer stops")
        .unwrap();
    assert_eq!(positions(&store.applied()), (0..100).collect::<Vec<_>>());
}

#[tokio::test]
async fn submitting_after_the_writer_stopped_is_an_error() {
    let store = Arc::new(FakeStore::default());
    let (writer, task) = StoreWriter::spawn(store, fast());
    task.abort();
    let _ = task.await;
    assert_eq!(writer.submit(log(0)), Err(SubmitError::Closed));
}
