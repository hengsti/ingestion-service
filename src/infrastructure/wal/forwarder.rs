use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{ensure, Result};
use metrics::{counter, histogram};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tracing::{error, warn};

use crate::infrastructure::operations::{OutputOperation, SinkState};
use crate::infrastructure::sink::{Sink, SinkError};
use crate::infrastructure::wal::codec::wal_record_frame_size_with_target;
use crate::infrastructure::wal::subscription::WalSubscription;
use crate::infrastructure::wal::types::{WalEntry, WalEvent, WalOffset};

/// Upper bound on the exponential retry backoff while a sink failure
/// persists. Keeps the hold-and-retry loop from sleeping unbounded.
const RETRY_BACKOFF_CAP_MS: u64 = 5_000;

/// Initial retry backoff is clamped to this so a large `flush_interval_ms`
/// doesn't delay recovery from a brief outage.
const RETRY_BACKOFF_START_CAP_MS: u64 = 1_000;
const RETRY_OUTAGE_DURATION_METRIC: &str = "wal_forwarder_retry_outage_seconds";
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const _: () = assert!(
    2 * crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES
        + 4
        + 4 * std::mem::size_of::<WalEvent>()
        < MAX_BATCH_BYTES
);

#[derive(Default)]
struct PendingBatch {
    events: Vec<WalEvent>,
    through: Option<WalOffset>,
    charged_bytes: usize,
}

impl PendingBatch {
    fn charge(event: &WalEvent) -> Result<usize> {
        let frame = wal_record_frame_size_with_target(
            event.topic.len(),
            event.payload.len(),
            event.sink_target.as_deref(),
        )?;
        // Include the event's contribution to the HTTP body.
        Ok(frame + event.payload.len() + 1)
    }

    fn total_charge(&self) -> usize {
        self.charged_bytes + self.events.capacity() * std::mem::size_of::<WalEvent>()
    }

    fn reserve_for(&mut self, charge: usize) -> bool {
        let event_size = std::mem::size_of::<WalEvent>();
        if self.events.is_empty() && self.total_charge() + charge > MAX_BATCH_BYTES {
            self.events = Vec::new();
        }
        if self.events.len() == self.events.capacity() {
            let additional = self.events.capacity().max(4);
            if !self.events.is_empty()
                && self.total_charge() + additional * event_size + charge > MAX_BATCH_BYTES
            {
                return false;
            }
            self.events.reserve_exact(additional);
        }
        self.total_charge() + charge <= MAX_BATCH_BYTES
    }

    fn push(&mut self, entry: WalEntry, charge: usize) {
        self.charged_bytes += charge;
        self.through = Some(entry.offset_after);
        self.events.push(entry.event);
    }
}

fn initial_backoff_ms(flush_interval_ms: u64) -> u64 {
    flush_interval_ms.clamp(1, RETRY_BACKOFF_START_CAP_MS)
}

/// Drains the WAL subscription, batches entries, writes them to `sink`, and
/// advances the WAL cursor only after a successful flush.
///
/// Batches have a positive record limit and a 4 MiB charge for framed events,
/// metadata and the request body. One decoded lookahead can wait for an
/// incompatible or full batch. A ticker and a shutdown signal flush partial batches.
/// The loop exits
/// cleanly when the subscription is closed (`next()` returns `Ok(None)`).
///
/// On any sink failure the batch is held and retried with bounded backoff
/// without advancing the cursor, so the WAL buffers across the outage; new
/// entries accumulate on disk (not in RAM) because `next()` isn't polled while
/// a flush is in flight.
///
/// # Errors
/// Returns an error on invalid batch limits or WAL read failure without committing
/// the affected batch.
/// Sink failures are handled in-loop with bounded backoff, and cursor commit
/// failures are retried in-loop until durable.
pub async fn run_forwarder(
    mut sub: WalSubscription,
    sink: Arc<dyn Sink>,
    batch_size: usize,
    flush_interval_ms: u64,
    output: OutputOperation,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    ensure!(
        batch_size > 0 && flush_interval_ms > 0,
        "forwarder limits must be positive"
    );
    let state = &output.forwarder;
    let alive = state.liveness_handle();
    alive.store(true, Ordering::Relaxed);
    let _liveness = ForwarderLiveness(alive);
    let mut batch = PendingBatch::default();
    let mut ticker = tokio::time::interval(Duration::from_millis(flush_interval_ms));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut draining = *shutdown.borrow();
    let mut watch_shutdown = !draining;

    loop {
        let has_data = tokio::select! {
            biased;
            signal = async {
                shutdown
                    .wait_for(|requested| *requested)
                    .await
                    .map(|requested| *requested)
            }, if watch_shutdown => {
                watch_shutdown = false;
                draining = signal.unwrap_or(false);
                if draining && !batch.events.is_empty() {
                    flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
                }
                continue;
            }
            _ = ticker.tick() => {
                if !batch.events.is_empty() {
                    flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
                }
                continue;
            }
            ready = sub.wait_or_advance() => ready,
        };
        // Only the notification is cancellable. Repeated timer ticks cannot
        // abandon blocking decodes with their buffers still in flight.
        let next = if has_data {
            sub.next_until(sub.durable_head()).await
        } else {
            sub.next().await
        };
        let entry = match next {
            Ok(Some(entry)) => entry,
            Ok(None) if has_data => {
                if draining && !batch.events.is_empty() {
                    flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
                }
                continue;
            }
            Ok(None) => {
                if !batch.events.is_empty() {
                    flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
                }
                return Ok(());
            }
            Err(error) => {
                state.read_failed.store(true, Ordering::Relaxed);
                return Err(error);
            }
        };
        let charge = PendingBatch::charge(&entry.event)?;
        if batch
            .events
            .first()
            .is_some_and(|first| first.sink_target != entry.event.sink_target)
            || !batch.reserve_for(charge)
        {
            ensure!(
                !batch.events.is_empty(),
                "WAL record exceeds forwarder batch limit"
            );
            flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
            ensure!(
                batch.reserve_for(charge),
                "WAL record exceeds forwarder batch limit"
            );
        }
        if batch.events.is_empty() {
            state.set_oldest_pending(entry.event.ts_ms);
            state.batch_pending.store(true, Ordering::Relaxed);
        }
        let caught_up = entry.offset_after == sub.durable_head();
        batch.push(entry, charge);
        if (draining && caught_up)
            || batch.events.len() >= batch_size
            || batch.total_charge() == MAX_BATCH_BYTES
        {
            flush(&sink, &mut batch, &mut sub, flush_interval_ms, &output).await?;
        }
    }
}

struct ForwarderLiveness(Arc<AtomicBool>);

impl Drop for ForwarderLiveness {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Writes the buffered batch to the sink and commits the WAL cursor up to the
/// end of the last entry.
///
/// - On success the cursor advances and the batch clears.
/// - On any sink error the batch is held and retried with exponential backoff
///   (capped at [`RETRY_BACKOFF_CAP_MS`]) without advancing the cursor.
/// - After a successful write, cursor commits are retried with bounded backoff
///   until durable before accepting more WAL.
async fn flush(
    sink: &Arc<dyn Sink>,
    batch: &mut PendingBatch,
    sub: &mut WalSubscription,
    flush_interval_ms: u64,
    output: &OutputOperation,
) -> Result<()> {
    let state = &output.forwarder;
    let highest = batch.through.expect("flush called with a non-empty batch");
    let count = batch.events.len() as u64;

    let mut backoff_ms = initial_backoff_ms(flush_interval_ms);
    let mut outage_started_at: Option<Instant> = None;
    loop {
        #[cfg(all(feature = "integration-test-hooks", debug_assertions))]
        crate::test_hooks::barrier("before_sink").await?;
        match sink.write(&batch.events).await {
            Ok(()) => {
                state.set_sink(SinkState::Healthy);
                if let Some(started_at) = outage_started_at.take() {
                    histogram!(RETRY_OUTAGE_DURATION_METRIC)
                        .record(started_at.elapsed().as_secs_f64());
                }
                counter!("wal_forwarder_delivered_total").increment(count);
                counter!("ingest_output_delivered_total", "sink" => output.id.clone(), "backend" => output.backend).increment(count);
                break;
            }
            Err(sink_error) => {
                let (permanent, e) = match sink_error {
                    SinkError::Permanent(e) => (true, e),
                    SinkError::Retryable(e) => (false, e),
                };
                state.set_sink(if permanent {
                    SinkState::Blocked
                } else {
                    SinkState::Retrying
                });
                outage_started_at.get_or_insert_with(Instant::now);
                if permanent {
                    error!(
                        error = %e,
                        sink = %output.id,
                        count,
                        backoff_ms,
                        "permanent sink failure; retaining batch until repaired"
                    );
                } else {
                    warn!(
                        error = %e,
                        sink = %output.id,
                        count,
                        backoff_ms,
                        "retryable sink failure; holding batch, will retry"
                    );
                }
                counter!("wal_forwarder_retry_total").increment(1);
                counter!("ingest_output_retry_total", "sink" => output.id.clone(), "backend" => output.backend).increment(1);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(RETRY_BACKOFF_CAP_MS);
            }
        }
    }

    // Reached only after a successful write.
    // Keep retrying commit until durable so the forwarder does not exit and the
    // sink write is not replayed.
    let mut commit_backoff_ms = initial_backoff_ms(flush_interval_ms);
    loop {
        match sub.commit(highest).await {
            Ok(()) => {
                counter!("wal_forwarder_committed_total").increment(count);
                counter!("ingest_output_committed_total", "sink" => output.id.clone(), "backend" => output.backend).increment(count);
                state.commit_retrying.store(false, Ordering::Relaxed);
                state.batch_pending.store(false, Ordering::Relaxed);
                if highest == sub.durable_head() {
                    state.set_oldest_pending(0);
                }
                break;
            }
            Err(e) => {
                state.commit_retrying.store(true, Ordering::Relaxed);
                warn!(
                    error = %e,
                    sink = %output.id,
                    count,
                    backoff_ms = commit_backoff_ms,
                    "WAL cursor commit failed after sink write; retrying"
                );
                counter!("wal_forwarder_commit_retry_total").increment(1);
                counter!("ingest_output_commit_retry_total", "sink" => output.id.clone(), "backend" => output.backend).increment(1);
                tokio::time::sleep(Duration::from_millis(commit_backoff_ms)).await;
                commit_backoff_ms = (commit_backoff_ms * 2).min(RETRY_BACKOFF_CAP_MS);
            }
        }
    }

    batch.events.clear();
    batch.through = None;
    batch.charged_bytes = 0;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use std::collections::VecDeque;
    use std::fs;
    use std::future::Future;
    use std::io::{Seek, SeekFrom, Write};
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use tempfile::tempdir;

    use crate::infrastructure::wal::cursor::read_cursor;
    use crate::infrastructure::wal::subscription::WalSubscription;
    use crate::infrastructure::wal::test_support::sample_event;
    use crate::infrastructure::wal::types::{WalOffset, WalOptions};
    use crate::infrastructure::wal::wal::Wal;

    enum Resp {
        Ok,
        Retry,
        Perm,
    }

    struct MockSink {
        responses: Mutex<VecDeque<Resp>>,
        calls: AtomicUsize,
        batches: Mutex<Vec<Vec<String>>>,
        cursor_dir: Option<PathBuf>,
        cursor_snapshots: Mutex<Vec<Option<WalOffset>>>,
    }

    impl MockSink {
        fn new(responses: Vec<Resp>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
                calls: AtomicUsize::new(0),
                batches: Mutex::new(Vec::new()),
                cursor_dir: None,
                cursor_snapshots: Mutex::new(Vec::new()),
            }
        }

        fn with_cursor_dir(mut self, path: &std::path::Path) -> Self {
            self.cursor_dir = Some(path.to_path_buf());
            self
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl Sink for MockSink {
        fn write<'a>(
            &'a self,
            batch: &'a [WalEvent],
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.batches
                    .lock()
                    .unwrap()
                    .push(batch.iter().map(|event| event.payload.clone()).collect());
                if let Some(dir) = &self.cursor_dir {
                    self.cursor_snapshots
                        .lock()
                        .unwrap()
                        .push(read_cursor(dir).unwrap());
                }
                match self.responses.lock().unwrap().pop_front() {
                    Some(Resp::Ok) | None => Ok(()),
                    Some(Resp::Retry) => Err(SinkError::Retryable(anyhow::anyhow!("transient"))),
                    Some(Resp::Perm) => Err(SinkError::Permanent(anyhow::anyhow!("poison"))),
                }
            })
        }
    }

    fn opts(dir: &std::path::Path) -> WalOptions {
        WalOptions {
            dir: dir.to_path_buf(),
            max_bytes: 128 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 32,
        }
    }

    fn test_output(wal: &Wal, sub: &WalSubscription) -> OutputOperation {
        OutputOperation::new(
            Arc::from("test"),
            "influx",
            true,
            sub.forwarder_state(),
            wal.capacity_handle(),
        )
    }

    fn run_test_forwarder(
        sub: WalSubscription,
        sink: Arc<dyn Sink>,
        batch_size: usize,
        flush_interval_ms: u64,
        output: OutputOperation,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        async move {
            let _shutdown_tx = shutdown_tx;
            run_forwarder(
                sub,
                sink,
                batch_size,
                flush_interval_ms,
                output,
                shutdown_rx,
            )
            .await
        }
    }

    async fn drain(sub: &mut WalSubscription, n: usize) -> PendingBatch {
        let mut batch = PendingBatch::default();
        for _ in 0..n {
            let entry = tokio::time::timeout(Duration::from_millis(500), sub.next())
                .await
                .expect("timed out draining")
                .expect("WAL subscription failed")
                .expect("subscription closed early");
            let charge = PendingBatch::charge(&entry.event).expect("sample event fits a batch");
            batch.push(entry, charge);
        }
        batch
    }

    #[test]
    fn test_pending_batch_accounts_for_allocated_event_capacity() -> Result<()> {
        let event = sample_event(0);
        let charge = PendingBatch::charge(&event)?;
        let offset = WalOffset {
            segment_id: 1,
            byte_offset: 1,
        };
        let mut batch = PendingBatch {
            events: Vec::with_capacity(1024),
            ..PendingBatch::default()
        };

        batch.push(
            WalEntry {
                offset,
                offset_after: offset,
                event,
            },
            charge,
        );

        assert_eq!(
            batch.total_charge(),
            charge + batch.events.capacity() * std::mem::size_of::<WalEvent>()
        );
        let remaining = MAX_BATCH_BYTES - batch.total_charge();
        assert!(batch.reserve_for(remaining));
        assert!(!batch.reserve_for(remaining + 1));
        Ok(())
    }

    #[test]
    fn test_pending_batch_releases_excess_capacity_for_large_record() -> Result<()> {
        let event = sample_event(0);
        let charge = PendingBatch::charge(&event)?;
        let offset = WalOffset {
            segment_id: 1,
            byte_offset: 1,
        };
        let mut batch = PendingBatch {
            events: Vec::with_capacity(MAX_BATCH_BYTES / std::mem::size_of::<WalEvent>() - 1),
            ..PendingBatch::default()
        };
        batch.push(
            WalEntry {
                offset,
                offset_after: offset,
                event,
            },
            charge,
        );
        batch.events.clear();
        batch.charged_bytes = 0;
        let retained_capacity = batch.events.capacity();
        let large_record_charge = 2 * 1024 * 1024;

        assert!(batch.reserve_for(large_record_charge));
        assert!(batch.events.capacity() < retained_capacity);
        assert!(batch.total_charge() + large_record_charge <= MAX_BATCH_BYTES);
        Ok(())
    }

    #[test]
    fn test_pending_batch_accepts_maximum_wal_record() -> Result<()> {
        let event = WalEvent {
            sink_target: None,
            topic: "t".into(),
            ts_ms: 1,
            payload: "x"
                .repeat(crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES - 25),
        };
        let charge = PendingBatch::charge(&event)?;
        let mut batch = PendingBatch::default();

        assert!(batch.reserve_for(charge));
        assert!(batch.total_charge() + charge <= MAX_BATCH_BYTES);
        Ok(())
    }

    #[tokio::test]
    async fn test_byte_limit_retry_preserves_cursor_and_lookahead_order() -> Result<()> {
        let dir = tempdir()?;
        let (wal, sub) = Wal::open(opts(dir.path())).await?;
        let mock = Arc::new(
            MockSink::new(vec![Resp::Retry, Resp::Ok, Resp::Ok]).with_cursor_dir(dir.path()),
        );
        let output = test_output(&wal, &sub);
        let forwarder = tokio::spawn(run_test_forwarder(sub, mock.clone(), 100, 60_000, output));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut expected = Vec::new();
        for index in 0..3 {
            let mut event = sample_event(index);
            event.payload = format!("{index}{}", "x".repeat(799_999));
            expected.push(event.payload.clone());
            assert!(wal.append_durable(event).await.is_ok());
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while mock.call_count() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        drop(wal);

        tokio::time::timeout(Duration::from_secs(10), forwarder).await???;

        let batches = mock.batches.lock().unwrap();
        assert_eq!(batches.len(), 3);
        assert!(batches[0] == expected[..2]);
        assert!(batches[1] == expected[..2]);
        assert!(batches[2] == expected[2..]);
        let cursors = mock.cursor_snapshots.lock().unwrap();
        assert_eq!(cursors[0], None);
        assert_eq!(cursors[1], None);
        assert!(cursors[2].is_some());
        assert!(read_cursor(dir.path())? > cursors[2]);
        Ok(())
    }

    #[tokio::test]
    async fn test_wal_capacity_outage_recovery_reclaims_and_readmits() -> Result<()> {
        let dir = tempdir()?;
        let mut options = opts(dir.path());
        options.max_bytes = 3 * 1024 * 1024;
        let (wal, sub) = Wal::open(options).await?;
        let event = WalEvent {
            sink_target: None,
            topic: "t".to_string(),
            ts_ms: 1,
            payload: "x"
                .repeat(crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES - 25),
        };
        assert!(wal.append_durable(event.clone()).await.is_ok());
        assert!(wal.append_durable(event.clone()).await.is_ok());
        let mut rejected = match wal.append_durable(event).await {
            Err(crate::infrastructure::wal::types::AppendDurableError::Capacity(event)) => event,
            _ => panic!("a full journal must return the rejected event"),
        };
        let mock = Arc::new(MockSink::new((0..100).map(|_| Resp::Retry).collect()));
        let sink: Arc<dyn Sink> = mock.clone();
        let output = test_output(&wal, &sub);
        let forwarder = tokio::spawn(run_test_forwarder(sub, sink, 1, 10, output));

        tokio::time::timeout(Duration::from_secs(2), async {
            while mock.call_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert!(read_cursor(dir.path())?.is_none());
        mock.responses.lock().unwrap().clear();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match wal.append_durable(rejected).await {
                    Ok(()) => break,
                    Err(crate::infrastructure::wal::types::AppendDurableError::Capacity(event)) => {
                        rejected = event;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(_) => panic!("reclaimed capacity should admit the event"),
                }
            }
        })
        .await?;
        drop(wal);
        tokio::time::timeout(Duration::from_secs(5), forwarder).await???;
        assert_eq!(
            read_cursor(dir.path())?
                .context("committed cursor")?
                .segment_id,
            3
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_flush_retryable_then_success_commits_once_without_dropping() {
        let dir = tempdir().unwrap();
        let (wal, mut sub) = Wal::open(opts(dir.path())).await.unwrap();
        wal.try_append(sample_event(0)).unwrap();
        wal.try_append(sample_event(1)).unwrap();
        tokio::task::yield_now().await;

        let mut batch = drain(&mut sub, 2).await;
        let highest = batch.through.expect("batch has an offset");

        let expected_payloads: Vec<String> = batch
            .events
            .iter()
            .map(|event| event.payload.clone())
            .collect();
        let mock = Arc::new(MockSink::new(vec![Resp::Retry, Resp::Ok]).with_cursor_dir(dir.path()));
        let sink: Arc<dyn Sink> = mock.clone();
        let output = test_output(&wal, &sub);

        // Small interval keeps the retry backoff sleep negligible.
        flush(&sink, &mut batch, &mut sub, 1, &output)
            .await
            .unwrap();

        assert_eq!(mock.call_count(), 2, "batch should be retried then succeed");
        assert!(batch.events.is_empty(), "batch cleared after success");
        assert_eq!(
            *mock.batches.lock().unwrap(),
            vec![expected_payloads.clone(), expected_payloads],
            "retryable failure must replay the complete batch"
        );
        assert_eq!(
            *mock.cursor_snapshots.lock().unwrap(),
            vec![None, None],
            "cursor must remain unchanged before the successful write"
        );
        assert_eq!(
            read_cursor(dir.path()).unwrap(),
            Some(highest),
            "cursor must advance only after the successful write"
        );
    }

    #[tokio::test]
    async fn test_forwarder_retains_permanent_failure_until_recovery() {
        let dir = tempdir().unwrap();
        let (wal, mut sub) = Wal::open(opts(dir.path())).await.unwrap();
        wal.try_append(sample_event(0)).unwrap();
        wal.try_append(sample_event(1)).unwrap();
        tokio::task::yield_now().await;

        let mut batch = drain(&mut sub, 2).await;
        let highest = batch.through.expect("batch has an offset");
        let expected_payloads: Vec<String> = batch
            .events
            .iter()
            .map(|event| event.payload.clone())
            .collect();
        let mock = Arc::new(MockSink::new(vec![Resp::Perm, Resp::Ok]).with_cursor_dir(dir.path()));
        let sink: Arc<dyn Sink> = mock.clone();
        let output = test_output(&wal, &sub);

        flush(&sink, &mut batch, &mut sub, 1, &output)
            .await
            .unwrap();

        assert_eq!(mock.call_count(), 2, "permanent failure must be retried");
        assert_eq!(
            *mock.batches.lock().unwrap(),
            vec![expected_payloads.clone(), expected_payloads],
            "retry must send the complete unchanged batch"
        );
        assert_eq!(read_cursor(dir.path()).unwrap(), Some(highest));
    }

    #[tokio::test]
    async fn test_flush_success_commits_and_advances_cursor() {
        let dir = tempdir().unwrap();
        let (wal, mut sub) = Wal::open(opts(dir.path())).await.unwrap();
        wal.try_append(sample_event(0)).unwrap();
        tokio::task::yield_now().await;

        let mut batch = drain(&mut sub, 1).await;
        let highest = batch.through.expect("batch has an offset");

        let mock = Arc::new(MockSink::new(vec![Resp::Ok]));
        let sink: Arc<dyn Sink> = mock.clone();
        let output = test_output(&wal, &sub);

        flush(&sink, &mut batch, &mut sub, 1, &output)
            .await
            .unwrap();

        assert_eq!(mock.call_count(), 1);
        assert_eq!(read_cursor(dir.path()).unwrap(), Some(highest));
    }

    #[tokio::test]
    async fn test_durable_readiness_backlog_age_survives_partial_batch_commit() -> Result<()> {
        let dir = tempdir()?;
        let (wal, mut sub) = Wal::open(opts(dir.path())).await?;
        assert!(wal.append_durable(sample_event(0)).await.is_ok());
        assert!(wal.append_durable(sample_event(1)).await.is_ok());
        let mut batch = drain(&mut sub, 1).await;
        let state = sub.forwarder_state();
        state.set_oldest_pending(batch.events[0].ts_ms);
        let sink: Arc<dyn Sink> = Arc::new(MockSink::new(Vec::new()));
        let output = test_output(&wal, &sub);

        flush(&sink, &mut batch, &mut sub, 1, &output).await?;

        assert!(
            state.oldest_pending_age_seconds(chrono::Utc::now().timestamp_millis()) > 0.0,
            "a successful batch commit must not hide unread pending output"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_durable_readiness_sink_outage_preserves_intake_and_recovers() -> Result<()> {
        use crate::infrastructure::operations::Operations;
        use std::sync::atomic::AtomicBool;

        for permanent in [false, true] {
            let dir = tempdir()?;
            let (wal, sub) = Wal::open(opts(dir.path())).await?;
            let mut event = sample_event(0);
            event.ts_ms = chrono::Utc::now().timestamp_millis() - 60_000;
            assert!(wal.append_durable(event).await.is_ok());
            drop(wal);
            drop(sub);
            let (wal, sub) = Wal::open(opts(dir.path())).await?;
            let state = sub.forwarder_state();
            let output = test_output(&wal, &sub);
            let operations = Operations::new(
                Arc::new(AtomicBool::new(true)),
                vec![output.clone()],
                wal.capacity_handle(),
            );
            operations.update_admission(1, 1, 0);
            let responses = (0..100)
                .map(|_| if permanent { Resp::Perm } else { Resp::Retry })
                .collect();
            let mock = Arc::new(MockSink::new(responses));
            let forwarder = tokio::spawn(run_test_forwarder(sub, mock.clone(), 1, 10, output));

            tokio::time::timeout(Duration::from_secs(2), async {
                let expected = if permanent { "blocked" } else { "retrying" };
                while state.sink().label() != expected {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            assert!(
                operations.ready(),
                "sink failure alone must not stop durable intake"
            );
            assert!(
                state.oldest_pending_age_seconds(chrono::Utc::now().timestamp_millis()) >= 60.0
            );
            assert!(read_cursor(dir.path())?.is_none());

            mock.responses.lock().expect("mock responses").clear();
            tokio::time::timeout(Duration::from_secs(2), async {
                while state.oldest_pending_age_seconds(chrono::Utc::now().timestamp_millis()) != 0.0
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            assert_eq!(state.sink().label(), "healthy");
            assert!(operations.ready());
            assert!(read_cursor(dir.path())?.is_some());
            drop(wal);
            tokio::time::timeout(Duration::from_secs(2), forwarder).await???;
            assert!(!state.alive.load(Ordering::Relaxed));
            assert!(!operations.ready());
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_forwarder_stops_on_corrupt_record_without_committing() -> Result<()> {
        let dir = tempdir()?;
        let (wal, sub) = Wal::open(opts(dir.path())).await?;
        let first = sample_event(0);
        let first_payload = first.payload.clone();
        let mut first_frame = Vec::new();
        crate::infrastructure::wal::codec::encode_into(&mut first_frame, &first)?;
        assert!(wal.append_durable(first).await.is_ok());
        assert!(wal.append_durable(sample_event(1)).await.is_ok());

        let path = crate::infrastructure::wal::segment::segment_path(dir.path(), 1);
        let mut file = fs::OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::Start(first_frame.len() as u64 + 4))?;
        file.write_all(&[0xFF; 8])?;
        file.sync_all()?;

        let mock = Arc::new(MockSink::new(Vec::new()));
        let sink: Arc<dyn Sink> = mock.clone();
        let state = sub.forwarder_state();
        let output = test_output(&wal, &sub);
        let result = run_forwarder(sub, sink, 10, 60_000, output, watch::channel(false).1).await;

        let error = result.expect_err("WAL read failures must stop the forwarder");
        assert!(state.read_failed.load(Ordering::Relaxed));
        assert!(!state.alive.load(Ordering::Relaxed));
        assert!(
            error.to_string().contains("durable offset 1:"),
            "failure should identify its WAL offset: {error:#}"
        );
        let batches = mock.batches.lock().unwrap();
        assert!(batches.len() <= 1, "only the valid record may be flushed");
        assert!(
            batches
                .iter()
                .flatten()
                .all(|payload| payload == &first_payload),
            "corrupt records must not reach the sink: {batches:?}"
        );
        drop(batches);
        let cursor = read_cursor(dir.path())?;
        assert!(
            cursor.is_none()
                || cursor
                    == Some(WalOffset {
                        segment_id: 1,
                        byte_offset: first_frame.len() as u64,
                    }),
            "cursor must stop at or before the corrupt record, got {cursor:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_flush_commit_transient_failure_retries_without_rewriting_sink() {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        let (wal, mut sub) = Wal::open(opts(&dir_path)).await.unwrap();
        wal.try_append(sample_event(0)).unwrap();
        tokio::task::yield_now().await;

        let mut batch = drain(&mut sub, 1).await;
        let highest = batch.through.expect("batch has an offset");

        let mock = Arc::new(MockSink::new(vec![Resp::Ok]));
        let sink: Arc<dyn Sink> = mock.clone();
        let output = test_output(&wal, &sub);

        fs::remove_dir_all(&dir_path).unwrap();
        let recreate_dir = dir_path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            fs::create_dir_all(recreate_dir).unwrap();
        });

        flush(&sink, &mut batch, &mut sub, 5, &output)
            .await
            .unwrap();

        assert_eq!(
            mock.call_count(),
            1,
            "sink write must not be replayed while commit is retried"
        );
        assert_eq!(read_cursor(&dir_path).unwrap(), Some(highest));
    }

    #[tokio::test]
    async fn test_forwarder_retains_pending_batch_on_blocked_shutdown() {
        let dir = tempdir().unwrap();
        let (wal, sub) = Wal::open(opts(dir.path())).await.unwrap();
        wal.try_append(sample_event(0)).unwrap();

        let responses = (0..100).map(|_| Resp::Perm).collect();
        let sink: Arc<dyn Sink> = Arc::new(MockSink::new(responses));
        let output = test_output(&wal, &sub);
        let mut handle = tokio::spawn(run_test_forwarder(sub, sink, 1, 10, output));
        drop(wal);

        let completed = tokio::time::timeout(Duration::from_millis(100), &mut handle).await;
        if completed.is_err() {
            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());
        }
        assert!(
            completed.is_err(),
            "blocked forwarder must not report success"
        );
        assert_eq!(read_cursor(dir.path()).unwrap(), None);

        let (_wal, mut replay_sub) = Wal::open(opts(dir.path())).await.unwrap();
        let replayed = drain(&mut replay_sub, 1).await;
        assert_eq!(replayed.events[0].payload, sample_event(0).payload);
    }

    #[test]
    fn test_retry_outage_metric_names_are_stable() {
        assert_eq!(
            RETRY_OUTAGE_DURATION_METRIC,
            "wal_forwarder_retry_outage_seconds"
        );
    }

    #[test]
    fn test_initial_backoff_never_busy_loops() {
        assert_eq!(initial_backoff_ms(0), 1);
        assert_eq!(initial_backoff_ms(25), 25);
        assert_eq!(initial_backoff_ms(u64::MAX), RETRY_BACKOFF_START_CAP_MS);
    }
}
