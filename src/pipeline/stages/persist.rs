use std::future::Future;
use std::pin::Pin;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Instant;

use metrics::{counter, histogram};
use tokio::sync::{watch, Notify};
use tracing::warn;

use crate::{
    infrastructure::wal::{
        types::{AppendDurableError, WalEvent},
        wal::Wal,
    },
    pipeline::{
        context::PipelineContext,
        outcome::DeferredReason,
        stage::{PipelineStage, StageFlow, StageResult},
    },
};

#[derive(Clone)]
pub struct PersistStage {
    wals: Vec<Arc<Wal>>,
    stop_signal: Option<watch::Receiver<bool>>,
}

impl PersistStage {
    /// Receives the WALs in the same order used to compile route outputs.
    pub fn new(wals: Vec<Arc<Wal>>) -> Self {
        Self {
            wals,
            stop_signal: None,
        }
    }

    /// Stops pressure waits when shutdown starts or durable intake has stopped.
    pub fn with_stop_signal(mut self, stopped: watch::Receiver<bool>) -> Self {
        self.stop_signal = Some(stopped);
        self
    }

    async fn append(
        &self,
        output: Option<WalEvent>,
        sink_index: usize,
        route_id: &Arc<str>,
        attempt: &AppendAttempt,
    ) -> Result<(), &'static str> {
        let Some(mut event) = output else {
            return Ok(());
        };
        let Some(wal) = self.wals.get(sink_index) else {
            attempt.fail();
            return Err("missing_wal");
        };
        let mut stop_signal = self.stop_signal.clone();
        let mut capacity_warned = false;
        let mut queue_warned = false;
        loop {
            let capacity = wal.capacity_notified();
            tokio::pin!(capacity);
            capacity.as_mut().enable();
            let writer = wal.writer_notified();
            tokio::pin!(writer);
            writer.as_mut().enable();
            let (rejected, queue_full) = match wal.append_durable(event).await {
                Ok(()) => return Ok(()),
                Err(AppendDurableError::Capacity(rejected)) => (rejected, false),
                Err(AppendDurableError::Full(rejected)) => (rejected, true),
                Err(error) => {
                    attempt.fail();
                    return Err(match error {
                        AppendDurableError::Closed(_) => {
                            counter!("ingest_queue_closed_total", "route" => route_id.clone())
                                .increment(1);
                            "queue_closed"
                        }
                        AppendDurableError::Durability(_) => {
                            counter!("ingest_durability_ack_failed_total", "route" => route_id.clone()).increment(1);
                            "durability_failed"
                        }
                        _ => "invalid_frame",
                    });
                }
            };
            event = rejected;
            if queue_full {
                if !queue_warned {
                    counter!("ingest_queue_full_total", "route" => route_id.clone()).increment(1);
                    warn!(sink_index, "WAL writer queue full; waiting for progress");
                    queue_warned = true;
                }
                if attempt
                    .wait_until_stopped(writer.as_mut(), stop_signal.as_mut())
                    .await
                {
                    return Err("stopped");
                }
            } else {
                if !capacity_warned {
                    counter!("wal_capacity_full_total").increment(1);
                    warn!(
                        sink_index,
                        "WAL capacity exhausted; waiting for reclaimed segments"
                    );
                    capacity_warned = true;
                }
                if attempt
                    .wait_until_stopped(capacity.as_mut(), stop_signal.as_mut())
                    .await
                {
                    return Err("stopped");
                }
            }
        }
    }
}

#[derive(Default)]
struct AppendAttempt {
    failed: AtomicBool,
    failure: Notify,
}

impl AppendAttempt {
    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.failure.notify_waiters();
    }

    async fn wait_until_stopped(
        &self,
        progress: impl Future<Output = ()>,
        stop_signal: Option<&mut watch::Receiver<bool>>,
    ) -> bool {
        let failed = self.failure.notified();
        tokio::pin!(failed);
        failed.as_mut().enable();
        if self.failed.load(Ordering::Acquire) {
            return true;
        }
        let stopped = async {
            if let Some(receiver) = stop_signal {
                if !*receiver.borrow() {
                    let _ = receiver.changed().await;
                }
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            _ = failed => true,
            _ = stopped => true,
            _ = progress => false,
        }
    }
}

impl PipelineStage for PersistStage {
    fn name(&self) -> &'static str {
        "persist"
    }

    fn run<'a>(
        &'a self,
        ctx: &'a mut PipelineContext,
    ) -> Pin<Box<dyn Future<Output = StageResult> + Send + 'a>> {
        Box::pin(async move {
            let start = Instant::now();
            let route_id = ctx.route()?.metric_label();
            let [a, b, c, d] = ctx.take_prepared_outputs()?;
            let attempt = AppendAttempt::default();
            #[cfg(all(feature = "integration-test-hooks", debug_assertions))]
            crate::test_hooks::barrier("before_append").await?;

            let (a, b, c, d) = tokio::join!(
                self.append(a, 0, &route_id, &attempt),
                self.append(b, 1, &route_id, &attempt),
                self.append(c, 2, &route_id, &attempt),
                self.append(d, 3, &route_id, &attempt),
            );
            let mut failed = [a, b, c, d].into_iter().filter_map(Result::err);
            if let Some(first) = failed.next() {
                let reason = failed.find(|reason| *reason != "stopped").unwrap_or(first);
                warn!(topic = %ctx.topic(), reason, "WAL fan-out incomplete; deferring input");
                ctx.mark_deferred(DeferredReason::PersistenceFailure);
                histogram!("ingest_persist_duration_seconds", "route" => route_id, "result" => reason)
                    .record(start.elapsed().as_secs_f64());
                return Ok(StageFlow::Stop);
            }
            #[cfg(all(feature = "integration-test-hooks", debug_assertions))]
            crate::test_hooks::barrier("after_sync").await?;
            ctx.mark_output_stored();
            counter!("ingest_messages_enqueued_total", "route" => route_id.clone()).increment(1);
            histogram!("ingest_persist_duration_seconds", "route" => route_id, "result" => "success")
                .record(start.elapsed().as_secs_f64());
            Ok(StageFlow::Continue)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::{mpsc, Mutex, OnceLock};
    use std::time::Duration;

    use anyhow::Context;
    use tempfile::tempdir;

    use super::*;
    use crate::{
        config::routes,
        infrastructure::router::{CompiledRoute, RouteSet},
        infrastructure::sink::Encoder,
        infrastructure::source::{AckHandle, CompletionToken},
        infrastructure::wal::{
            segment::segment_path,
            subscription::WalSubscription,
            test_support::TestIoStep,
            types::{WalEvent, WalOptions},
        },
        model::messages::telemetry::{TelemetryRecord, TelemetryValue},
        pipeline::outcome::{DeferredReason, PipelineOutcome},
        pipeline::runner::PipelineRunner,
        pipeline::{context::PipelineContext, stage::StageFlow},
    };

    fn telemetry_record() -> TelemetryRecord {
        TelemetryRecord {
            route_id: "firmware-sensor".to_owned(),
            device_id: "esp32-1".to_owned(),
            measurement: "test_measurement".to_owned(),
            timestamp_ms: 1_700_000_000_000,
            tags: std::collections::BTreeMap::from([
                ("device_id".to_owned(), "esp32-1".to_owned()),
                ("room".to_owned(), "living_room".to_owned()),
            ]),
            fields: std::collections::BTreeMap::from([
                ("mqtt_retained".to_owned(), TelemetryValue::Boolean(false)),
                ("temp_c".to_owned(), TelemetryValue::Float(22.5)),
            ]),
            source_topic: "smarthome/esp32-1/bme680".to_owned(),
            retained: Some(false),
        }
    }

    fn ctx_with_record() -> PipelineContext {
        static ROUTE: OnceLock<Arc<CompiledRoute>> = OnceLock::new();
        let route = ROUTE.get_or_init(|| {
            let routes = RouteSet::compile(
                routes::load("config/routes.json").expect("load routes"),
                "smarthome/_dlq/ingest",
                &[crate::config::sinks::test_sink()],
            )
            .expect("compile routes");
            routes
                .select("smarthome/esp32-1/bme680")
                .expect("select sensor route")
        });
        let mut ctx = PipelineContext::new("smarthome/esp32-1/bme680", vec![]);
        ctx.set_route(route.clone());
        ctx.set_telemetry_record(telemetry_record());
        let event = WalEvent {
            sink_target: Some(ctx.route().unwrap().outputs()[0].target().to_owned()),
            topic: ctx.topic().to_owned(),
            ts_ms: 1,
            payload: expected_line_protocol(),
        };
        let mut prepared = std::array::from_fn(|_| None);
        prepared[0] = Some(event);
        ctx.set_prepared_outputs(prepared);
        ctx
    }

    fn expected_line_protocol() -> String {
        let mut out = String::new();
        crate::infrastructure::sink::influx::InfluxEncoder.encode(&telemetry_record(), &mut out);
        out
    }

    async fn open_wal(dir: &std::path::Path, queue_capacity: usize) -> (Arc<Wal>, WalSubscription) {
        let (wal, sub) = Wal::open(WalOptions {
            dir: dir.to_path_buf(),
            max_bytes: 128 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity,
        })
        .await
        .expect("wal open");
        (Arc::new(wal), sub)
    }

    async fn recv_one(sub: &mut WalSubscription, ms: u64) -> Option<WalEvent> {
        match tokio::time::timeout(Duration::from_millis(ms), sub.next()).await {
            Ok(Ok(Some(entry))) => Some(entry.event),
            Ok(Ok(None)) | Err(_) => None,
            Ok(Err(error)) => panic!("WAL subscription failed: {error:#}"),
        }
    }

    fn select_second_output(ctx: &mut PipelineContext) {
        let [first, _, _, _] = ctx.take_prepared_outputs().unwrap();
        ctx.set_prepared_outputs([first.clone(), first, None, None]);
    }

    #[tokio::test]
    async fn fan_out_reports_one_completion_after_both_syncs_or_defers_a_late_failure(
    ) -> anyhow::Result<()> {
        for (blocked, fail) in [(0, false), (1, false), (1, true)] {
            let dir = tempdir()?;
            let (a, a_sub) = open_wal(&dir.path().join("a"), 1).await;
            let (b, b_sub) = open_wal(&dir.path().join("b"), 1).await;
            let wals = vec![a, b];
            let mut readers = [a_sub, b_sub];
            let (release, wait) = mpsc::channel();
            let wait = Mutex::new(wait);
            *wals[blocked].test_io_hook.lock().unwrap() = Some(Arc::new(move |step| {
                if step == TestIoStep::Sync {
                    wait.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(3))
                        .map_err(std::io::Error::other)?;
                    if fail {
                        return Err(std::io::Error::other("late sink WAL sync failure"));
                    }
                }
                Ok(())
            }));

            let runner = PipelineRunner::new().add_stage(PersistStage::new(wals));
            let mut input = ctx_with_record();
            select_second_output(&mut input);
            let (tx, mut receipts) = tokio::sync::mpsc::channel(1);
            let source = AckHandle::new(CompletionToken([9, 0, 0]), tx);
            let run = tokio::spawn(async move {
                let outcome = runner.run(&mut input).await;
                assert!(source.complete(outcome).await);
            });
            let healthy = 1 - blocked;
            assert!(recv_one(&mut readers[healthy], 1000).await.is_some());
            assert!(receipts.try_recv().is_err());
            let _ = release.send(());
            run.await?;
            let receipt = receipts.recv().await.context("one source completion")?;
            assert_eq!(receipt.token, CompletionToken([9, 0, 0]));
            if fail {
                assert_eq!(
                    receipt.outcome,
                    PipelineOutcome::Deferred(DeferredReason::PersistenceFailure)
                );
            } else {
                assert_eq!(receipt.outcome, PipelineOutcome::OutputStored);
                assert!(recv_one(&mut readers[blocked], 500).await.is_some());
            }
            assert!(receipts.recv().await.is_none());
            assert!(recv_one(&mut readers[healthy], 30).await.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_on_telemetry_record_appends_to_wal_and_returns_continue() {
        let dir = tempdir().unwrap();
        let (wal, mut sub) = open_wal(dir.path(), 16).await;
        let stage = PersistStage::new(vec![wal]);
        let mut ctx = ctx_with_record();

        let result = stage.run(&mut ctx).await;

        assert!(matches!(result, Ok(StageFlow::Continue)));
        assert!(!ctx.should_quarantine());
        assert!(ctx.output_stored());

        let event = recv_one(&mut sub, 500).await.expect("event should arrive");
        assert_eq!(event.topic, "smarthome/esp32-1/bme680");
        assert_eq!(event.payload, expected_line_protocol());
    }

    #[tokio::test]
    async fn shutdown_still_persists_when_wal_has_capacity() {
        let dir = tempdir().unwrap();
        let (wal, mut sub) = open_wal(dir.path(), 16).await;
        let (_stop_tx, stop_rx) = watch::channel(true);
        let stage = PersistStage::new(vec![wal]).with_stop_signal(stop_rx);
        let mut ctx = ctx_with_record();

        assert!(matches!(stage.run(&mut ctx).await, Ok(StageFlow::Continue)));
        assert!(ctx.output_stored());
        assert_eq!(
            recv_one(&mut sub, 500)
                .await
                .expect("durable event")
                .payload,
            expected_line_protocol()
        );
    }

    #[tokio::test]
    async fn test_wal_capacity_persist_waits_for_reclaim_without_routing_to_dlq(
    ) -> anyhow::Result<()> {
        let dir = tempdir()?;
        let (wal, mut sub) = Wal::open(WalOptions {
            dir: dir.path().to_path_buf(),
            max_bytes: 3 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 8,
        })
        .await?;
        let wal = Arc::new(wal);
        let event = WalEvent {
            sink_target: None,
            topic: "t".to_string(),
            ts_ms: 1,
            payload: "x"
                .repeat(crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES - 25),
        };
        wal.append_durable(event.clone())
            .await
            .expect("first append");
        wal.append_durable(event).await.expect("second append");
        let (used, max) = wal.capacity_handle().snapshot();
        let frame_bytes =
            (max - used - crate::infrastructure::wal::capacity::SEGMENT_ALLOWANCE_BYTES) as usize;
        wal.append_durable(WalEvent {
            sink_target: None,
            topic: "t".to_string(),
            ts_ms: 2,
            payload: "x".repeat(frame_bytes - 29),
        })
        .await
        .expect("fill remaining capacity");

        let (healthy, mut healthy_sub) = open_wal(&dir.path().join("healthy"), 1).await;
        let stage = PersistStage::new(vec![Arc::clone(&wal), healthy]);
        let mut ctx = ctx_with_record();
        select_second_output(&mut ctx);
        let mut run = stage.run(&mut ctx);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run.as_mut())
                .await
                .is_err()
        );
        assert!(recv_one(&mut healthy_sub, 500).await.is_some());
        let first = sub
            .next()
            .await
            .context("reading first record")?
            .context("first record")?;
        let second = sub
            .next()
            .await
            .context("reading second record")?
            .context("second record")?;
        sub.commit(first.offset_after).await?;
        sub.commit(second.offset_after).await?;
        let result = tokio::time::timeout(Duration::from_secs(2), run.as_mut()).await?;
        assert!(matches!(result, Ok(StageFlow::Continue)));
        drop(run);
        assert!(!ctx.should_quarantine());
        assert!(recv_one(&mut healthy_sub, 30).await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_wal_capacity_wait_stops_without_acknowledging_or_losing_wal() -> anyhow::Result<()>
    {
        let dir = tempdir()?;
        let (wal, mut sub) = Wal::open(WalOptions {
            dir: dir.path().to_path_buf(),
            max_bytes: 3 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 8,
        })
        .await?;
        let wal = Arc::new(wal);
        let event = WalEvent {
            sink_target: None,
            topic: "t".to_owned(),
            ts_ms: 1,
            payload: "x"
                .repeat(crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES - 25),
        };
        wal.append_durable(event.clone())
            .await
            .expect("first append");
        wal.append_durable(event).await.expect("second append");
        let (used, max) = wal.capacity_handle().snapshot();
        let frame_bytes =
            (max - used - crate::infrastructure::wal::capacity::SEGMENT_ALLOWANCE_BYTES) as usize;
        wal.append_durable(WalEvent {
            sink_target: None,
            topic: "t".to_owned(),
            ts_ms: 2,
            payload: "x".repeat(frame_bytes - 29),
        })
        .await
        .expect("fill remaining capacity");

        let (stop_tx, stop_rx) = watch::channel(false);
        let stage = PersistStage::new(vec![wal]).with_stop_signal(stop_rx);
        let mut ctx = ctx_with_record();
        let pipeline = PipelineRunner::new().add_stage(stage);
        let mut run = Box::pin(pipeline.run(&mut ctx));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run.as_mut())
                .await
                .is_err()
        );

        stop_tx.send(true)?;
        let result = tokio::time::timeout(Duration::from_secs(1), run.as_mut()).await?;
        drop(run);

        assert_eq!(
            result,
            PipelineOutcome::Deferred(DeferredReason::PersistenceFailure)
        );
        assert_eq!(
            ctx.deferred_reason(),
            Some(DeferredReason::PersistenceFailure)
        );
        assert!(!ctx.output_stored());
        assert!(!ctx.should_quarantine());
        assert!(!result.is_ack_eligible());

        drop(pipeline);
        for expected_ts in [1, 1, 2] {
            let entry = tokio::time::timeout(Duration::from_secs(1), sub.next())
                .await??
                .context("existing WAL record must remain readable")?;
            assert_eq!(entry.event.ts_ms, expected_ts);
        }
        assert!(tokio::time::timeout(Duration::from_secs(1), sub.next())
            .await??
            .is_none());
        assert!(crate::infrastructure::wal::cursor::read_cursor(dir.path())?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_wal_capacity_retried_event_survives_a_full_writer_queue() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let (wal, mut sub) = Wal::open(WalOptions {
            dir: dir.path().to_path_buf(),
            max_bytes: 3 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 1,
        })
        .await?;
        let wal = Arc::new(wal);
        let large = WalEvent {
            sink_target: None,
            topic: "t".to_owned(),
            ts_ms: 1,
            payload: "x"
                .repeat(crate::infrastructure::wal::codec::MAX_WAL_RECORD_PAYLOAD_BYTES - 25),
        };
        wal.append_durable(large.clone())
            .await
            .expect("first append");
        wal.append_durable(large).await.expect("second append");
        let (used, max) = wal.capacity_handle().snapshot();
        let frame_bytes =
            (max - used - crate::infrastructure::wal::capacity::SEGMENT_ALLOWANCE_BYTES) as usize;
        wal.append_durable(WalEvent {
            sink_target: None,
            topic: "t".to_owned(),
            ts_ms: 2,
            payload: "x".repeat(frame_bytes - 29),
        })
        .await
        .expect("fill remaining capacity");

        let stage = PersistStage::new(vec![Arc::clone(&wal)]);
        let mut ctx = ctx_with_record();
        let mut run = stage.run(&mut ctx);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run.as_mut())
                .await
                .is_err()
        );

        let first = sub
            .next()
            .await
            .context("reading first record")?
            .context("first record")?;
        let second = sub
            .next()
            .await
            .context("reading second record")?
            .context("second record")?;
        sub.commit(first.offset_after).await?;
        sub.commit(second.offset_after).await?;

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        *wal.test_io_hook.lock().expect("WAL hook lock") = Some(Arc::new(move |step| {
            if step == TestIoStep::Write {
                if let Some(tx) = entered_tx.lock().expect("entered lock").take() {
                    let _ = tx.send(());
                    release_rx
                        .lock()
                        .expect("release lock")
                        .recv_timeout(Duration::from_secs(5))
                        .expect("release stalled writer");
                }
            }
            Ok(())
        }));
        let small = WalEvent {
            sink_target: None,
            topic: "queue".to_owned(),
            ts_ms: 3,
            payload: "value".to_owned(),
        };
        wal.try_append(small.clone()).expect("writer append");
        tokio::time::timeout(Duration::from_secs(2), entered_rx).await??;
        wal.try_append(small).expect("fill writer queue");

        let while_full = tokio::time::timeout(Duration::from_millis(100), run.as_mut()).await;
        release_tx.send(())?;
        assert!(
            while_full.is_err(),
            "an event deferred by capacity must not be sent to DLQ when the writer queue is full"
        );
        let result = tokio::time::timeout(Duration::from_secs(2), run.as_mut()).await?;
        assert!(matches!(result, Ok(StageFlow::Continue)));
        drop(run);
        assert!(!ctx.should_quarantine());
        Ok(())
    }

    #[tokio::test]
    async fn test_persist_waits_for_initial_writer_queue_contention() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let (wal, _sub) = open_wal(dir.path(), 1).await;
        let stage = PersistStage::new(vec![wal.clone()]);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        *wal.test_io_hook.lock().expect("WAL hook lock") = Some(Arc::new(move |step| {
            if step == TestIoStep::Write {
                if let Some(tx) = entered_tx.lock().expect("entered lock").take() {
                    let _ = tx.send(());
                    release_rx
                        .lock()
                        .expect("release lock")
                        .recv_timeout(Duration::from_secs(5))
                        .expect("writer release");
                }
            }
            Ok(())
        }));
        let event = WalEvent {
            sink_target: None,
            topic: "queue".into(),
            ts_ms: 1,
            payload: "value".into(),
        };
        wal.try_append(event.clone()).expect("writer append");
        tokio::time::timeout(Duration::from_secs(2), entered_rx).await??;
        wal.try_append(event).expect("fill writer queue");

        let mut ctx = ctx_with_record();
        let mut run = stage.run(&mut ctx);
        let while_full = tokio::time::timeout(Duration::from_millis(100), run.as_mut()).await;
        release_tx.send(())?;
        assert!(
            while_full.is_err(),
            "transient writer contention must retain the event"
        );
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), run.as_mut()).await?,
            Ok(StageFlow::Continue)
        ));
        drop(run);
        assert!(!ctx.should_quarantine());
        assert!(ctx.output_stored());
        Ok(())
    }

    #[tokio::test]
    async fn run_defers_when_wal_writer_has_exited() {
        let dir = tempdir().unwrap();
        let (wal, _sub) = Wal::open(WalOptions {
            dir: dir.path().to_path_buf(),
            max_bytes: 128 * 1024 * 1024,
            // Tiny segment limit guarantees rotation on the second record.
            segment_bytes: 1,
            queue_capacity: 64,
        })
        .await
        .expect("wal open");
        let wal = Arc::new(wal);
        let stage = PersistStage::new(vec![wal]);

        let mut first = ctx_with_record();
        assert!(matches!(
            stage.run(&mut first).await,
            Ok(StageFlow::Continue)
        ));

        // Force rotation-open to fail by pre-creating segment 2 path as a directory.
        let seg2 = segment_path(dir.path(), 2);
        fs::create_dir_all(&seg2).unwrap();

        // Second append is accepted into the queue; writer then hits fatal open
        // error while rotating and exits, disconnecting the channel.
        let mut second = ctx_with_record();
        let _ = stage.run(&mut second).await;

        // Wait until a subsequent append observes the closed sender.
        let mut closed = None;
        for _ in 0..200 {
            let mut ctx = ctx_with_record();
            let result = stage.run(&mut ctx).await;
            if ctx.deferred_reason() == Some(DeferredReason::PersistenceFailure) {
                closed = Some((result, ctx));
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let (result, ctx) = closed.expect("WAL channel should close after writer fatal exit");
        assert!(matches!(result, Ok(StageFlow::Stop)));
        assert!(!ctx.should_quarantine());
    }

    #[tokio::test]
    async fn run_defers_sync_failure_without_quarantining_input() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let (wal, _sub) = open_wal(dir.path(), 16).await;
        *wal.test_io_hook.lock().expect("WAL hook lock") = Some(Arc::new(|step| {
            if step == TestIoStep::Sync {
                Err(std::io::Error::other("sync failure"))
            } else {
                Ok(())
            }
        }));
        let stage = PersistStage::new(vec![wal]);
        let mut ctx = ctx_with_record();

        assert!(matches!(stage.run(&mut ctx).await?, StageFlow::Stop));
        assert_eq!(
            ctx.deferred_reason(),
            Some(DeferredReason::PersistenceFailure)
        );
        assert!(!ctx.should_quarantine());
        Ok(())
    }

    #[tokio::test]
    async fn run_without_telemetry_record_returns_error() {
        let dir = tempdir().unwrap();
        let (wal, _sub) = open_wal(dir.path(), 16).await;
        let stage = PersistStage::new(vec![wal]);
        let mut ctx = PipelineContext::new("smarthome/esp32-1/bme680", vec![]);

        let result = stage.run(&mut ctx).await;

        assert!(result.is_err());
        assert!(!ctx.should_quarantine());
    }
}
