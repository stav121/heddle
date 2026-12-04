//! The store writer: one task that applies [`Write`]s in batches, so the
//! coordinator never waits on the database (NFR-9).
//!
//! [`WriterHandle::submit`] never blocks and never awaits. Writes go into a
//! bounded channel. When the channel is full:
//!
//! - a critical write (every state change, output and watermark) goes to an
//!   overflow queue instead, so it is never lost; while the overflow is not
//!   empty, every later critical write goes there too, which keeps the order
//!   in which state changes were submitted;
//! - a log line is dropped and counted, with a warning.
//!
//! An overflow that grows past `overflow_warn` writes means the store cannot
//! keep up; the writer logs one warning when it crosses that mark and one
//! line when the overflow has drained again, and [`WriterStats`] reports the
//! state in between.
//!
//! The writer applies what it has in one transaction, up to `batch_max`
//! writes. A transient failure is retried with exponential backoff, logged at
//! `error` on every attempt, and a batch with critical writes is retried until
//! it succeeds. A permanent failure splits the batch to find the bad write,
//! which is logged and skipped so it cannot block the writes behind it.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;

use super::{Store, Write};

/// Writer tuning.
#[derive(Debug, Clone)]
pub struct WriterConfig {
    /// Capacity of the bounded channel.
    pub channel_capacity: usize,
    /// Most writes applied in one transaction.
    pub batch_max: usize,
    /// First retry delay after a transient failure.
    pub retry_initial: Duration,
    /// Longest retry delay.
    pub retry_max: Duration,
    /// Attempts for a batch of log lines only, after which it is dropped.
    pub log_attempts: u32,
    /// Overflow length at which the writer warns that the store is falling
    /// behind.
    pub overflow_warn: usize,
}

impl Default for WriterConfig {
    fn default() -> Self {
        WriterConfig {
            channel_capacity: 1024,
            batch_max: 256,
            retry_initial: Duration::from_millis(100),
            retry_max: Duration::from_secs(5),
            log_attempts: 5,
            overflow_warn: 10_000,
        }
    }
}

// Flush is rare; boxing every write to shrink it would add an allocation per
// write on the coordinator's path.
#[allow(clippy::large_enum_variant)]
enum Msg {
    Write(Write),
    Flush(oneshot::Sender<()>),
}

struct Shared {
    overflow: Mutex<VecDeque<Write>>,
    overflow_warn: usize,
    /// Set while the overflow is at or above `overflow_warn`, until it drains.
    overflow_high: AtomicBool,
    wake: Notify,
    dropped_logs: AtomicU64,
    skipped: AtomicU64,
    retries: AtomicU64,
}

/// Why a write was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SubmitError {
    /// The writer has stopped.
    #[error("the store writer has stopped")]
    Closed,
    /// A log line was dropped because the writer is behind.
    #[error("the store writer is behind; the log line was dropped")]
    LogDropped,
}

/// Counters for monitoring the writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterStats {
    /// Log lines dropped because the channel was full.
    pub dropped_logs: u64,
    /// Writes skipped after a permanent failure.
    pub skipped: u64,
    /// Failed transactions that were retried.
    pub retries: u64,
    /// Critical writes waiting in the overflow queue right now.
    pub overflow: usize,
    /// Whether the overflow reached `overflow_warn` and has not drained
    /// since.
    pub overflow_high: bool,
}

/// Submits writes to a running [`StoreWriter`]. Cheap to clone.
#[derive(Clone)]
pub struct WriterHandle {
    tx: mpsc::Sender<Msg>,
    shared: Arc<Shared>,
}

impl WriterHandle {
    /// Queue `write` without waiting. Critical writes are always accepted
    /// while the writer runs; a log line is dropped when the writer is behind.
    pub fn submit(&self, write: Write) -> Result<(), SubmitError> {
        if self.tx.is_closed() {
            return Err(SubmitError::Closed);
        }
        if write.is_critical() {
            let mut overflow = self
                .shared
                .overflow
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Once anything is in the overflow, later critical writes queue
            // behind it, so state changes are applied in submission order.
            if !overflow.is_empty() {
                overflow.push_back(write);
                self.after_overflow_push(overflow);
                return Ok(());
            }
            match self.tx.try_send(Msg::Write(write)) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(Msg::Write(w))) => {
                    overflow.push_back(w);
                    self.after_overflow_push(overflow);
                    Ok(())
                }
                Err(_) => Err(SubmitError::Closed),
            }
        } else {
            match self.tx.try_send(Msg::Write(write)) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    let n = self.shared.dropped_logs.fetch_add(1, Ordering::Relaxed) + 1;
                    // One warning per thousand drops keeps the log readable.
                    if n == 1 || n.is_multiple_of(1000) {
                        tracing::warn!(dropped = n, "store writer is behind; dropping log lines");
                    }
                    Err(SubmitError::LogDropped)
                }
                Err(mpsc::error::TrySendError::Closed(_)) => Err(SubmitError::Closed),
            }
        }
    }

    /// Warn once when the overflow reaches the mark, then wake the writer.
    fn after_overflow_push(&self, overflow: std::sync::MutexGuard<'_, VecDeque<Write>>) {
        let len = overflow.len();
        drop(overflow);
        if len >= self.shared.overflow_warn
            && !self.shared.overflow_high.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                waiting = len,
                threshold = self.shared.overflow_warn,
                "store writer is falling behind: critical writes are queueing in memory; \
                 check the database's health and latency"
            );
        }
        self.shared.wake.notify_one();
    }

    /// Wait until every write submitted before this call has been applied (or
    /// skipped after a permanent failure). For shutdown and tests; it does wait.
    pub async fn flush(&self) -> Result<(), SubmitError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Msg::Flush(tx))
            .await
            .map_err(|_| SubmitError::Closed)?;
        self.shared.wake.notify_one();
        rx.await.map_err(|_| SubmitError::Closed)
    }

    /// Current counters.
    pub fn stats(&self) -> WriterStats {
        WriterStats {
            dropped_logs: self.shared.dropped_logs.load(Ordering::Relaxed),
            skipped: self.shared.skipped.load(Ordering::Relaxed),
            retries: self.shared.retries.load(Ordering::Relaxed),
            overflow: self
                .shared
                .overflow
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            overflow_high: self.shared.overflow_high.load(Ordering::Relaxed),
        }
    }
}

/// The task that applies writes. Start it with [`StoreWriter::spawn`].
pub struct StoreWriter;

impl StoreWriter {
    /// Start the writer on its own task. It stops after every handle is
    /// dropped and everything queued has been applied.
    pub fn spawn(store: Arc<dyn Store>, config: WriterConfig) -> (WriterHandle, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.channel_capacity.max(1));
        let shared = Arc::new(Shared {
            overflow: Mutex::new(VecDeque::new()),
            overflow_warn: config.overflow_warn.max(1),
            overflow_high: AtomicBool::new(false),
            wake: Notify::new(),
            dropped_logs: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            retries: AtomicU64::new(0),
        });
        let task = tokio::spawn(run(store, config, rx, shared.clone()));
        (WriterHandle { tx, shared }, task)
    }
}

async fn run(
    store: Arc<dyn Store>,
    config: WriterConfig,
    mut rx: mpsc::Receiver<Msg>,
    shared: Arc<Shared>,
) {
    let mut open = true;
    // A write received while idle starts the next batch.
    let mut carry: Option<Write> = None;
    loop {
        let mut batch: Vec<Write> = carry.take().into_iter().collect();
        let mut flushes: Vec<oneshot::Sender<()>> = Vec::new();

        // Channel first: everything in it was submitted before anything in
        // the overflow.
        while batch.len() < config.batch_max {
            match rx.try_recv() {
                Ok(Msg::Write(w)) => batch.push(w),
                Ok(Msg::Flush(done)) => {
                    // A flush covers what came before it, including the
                    // overflow, so drain that before answering.
                    flushes.push(done);
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    open = false;
                    break;
                }
            }
        }
        {
            let mut overflow = shared.overflow.lock().unwrap_or_else(|e| e.into_inner());
            let room = config.batch_max.saturating_sub(batch.len());
            let take = if flushes.is_empty() {
                room.min(overflow.len())
            } else {
                overflow.len()
            };
            batch.extend(overflow.drain(..take));
        }

        if !batch.is_empty() {
            apply_with_retry(store.as_ref(), &config, &shared, batch).await;
        }
        let overflow_empty = shared
            .overflow
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty();
        // Cleared before flushes are answered, so a flushed writer reports
        // the state it is in.
        if overflow_empty && shared.overflow_high.swap(false, Ordering::Relaxed) {
            tracing::info!("store writer caught up: the overflow queue is empty");
        }
        for done in flushes {
            let _ = done.send(());
        }
        if !open && overflow_empty && rx.is_empty() {
            return;
        }
        if overflow_empty && rx.is_empty() && open {
            tokio::select! {
                msg = rx.recv() => match msg {
                    Some(Msg::Write(w)) => carry = Some(w),
                    Some(Msg::Flush(done)) => {
                        let _ = done.send(());
                    }
                    None => open = false,
                },
                _ = shared.wake.notified() => {}
            }
        }
    }
}

/// Apply `batch`, retrying transient failures and isolating permanent ones.
async fn apply_with_retry(
    store: &dyn Store,
    config: &WriterConfig,
    shared: &Shared,
    batch: Vec<Write>,
) {
    let critical = batch.iter().any(Write::is_critical);
    let mut delay = config.retry_initial;
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        match store.apply(&batch).await {
            Ok(()) => {
                if attempt > 1 {
                    tracing::info!(
                        writes = batch.len(),
                        attempt,
                        "store write succeeded after retries"
                    );
                }
                return;
            }
            Err(e) if e.is_transient() => {
                shared.retries.fetch_add(1, Ordering::Relaxed);
                if !critical && attempt >= config.log_attempts {
                    shared
                        .skipped
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                    tracing::error!(error = %e, lines = batch.len(), attempt, "dropping log lines after repeated store failures");
                    return;
                }
                tracing::error!(error = %e, writes = batch.len(), attempt, retry_in_ms = delay.as_millis() as u64, "store write failed; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(config.retry_max);
            }
            Err(e) => {
                if batch.len() == 1 {
                    shared.skipped.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(error = %e, write = ?batch[0], "store rejected a write; skipping it");
                    return;
                }
                // Find the bad write without losing the good ones: apply them
                // one at a time, in order.
                tracing::warn!(error = %e, writes = batch.len(), "store rejected a batch; applying its writes one by one");
                for w in batch {
                    Box::pin(apply_with_retry(store, config, shared, vec![w])).await;
                }
                return;
            }
        }
    }
}
