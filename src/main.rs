mod calculations;
mod config;
mod infrastructure;
mod model;
mod pipeline;

#[cfg(all(feature = "integration-test-hooks", debug_assertions))]
mod test_hooks;

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use std::time::Duration;

use anyhow::{bail, Context, Result};
use config::Config;
use infrastructure::cache::{http, state::CacheState};
use infrastructure::operations::{Operations, OutputOperation};
use infrastructure::output::OutputJournals;
use infrastructure::prometheus::MetricsServer;
use infrastructure::quarantine::Quarantine;
use infrastructure::source::{build_source, IngestDispatcher, IngestJob};
use infrastructure::wal::forwarder::run_forwarder;
use infrastructure::wal::types::WalOptions;
use pipeline::{
    context::PipelineContext,
    runner::PipelineRunner,
    stages::{
        cache_update::CacheUpdateStage, decode::DecodeStage, dlq::DlqPublishStage,
        observe::ObserveStage, persist::PersistStage, telemetry_mapping::TelemetryMappingStage,
        validate_output::ValidateOutputStage, validate_raw::ValidateRawStage,
    },
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tracing::{error, info, warn};

use crate::infrastructure::sink::build_output;

struct SourceLivenessGuard(Arc<AtomicBool>);

impl Drop for SourceLivenessGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

struct IngestWorkerLivenessGuard(Arc<AtomicBool>);

impl Drop for IngestWorkerLivenessGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

fn worker_count() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 8))
        .unwrap_or(4)
}

fn worker_queue_capacities(total_capacity: usize, requested_workers: usize) -> Vec<usize> {
    let worker_total = requested_workers.min(total_capacity);
    let base_capacity = total_capacity / worker_total;
    let remainder = total_capacity % worker_total;

    (0..worker_total)
        .map(|worker_id| base_capacity + usize::from(worker_id < remainder))
        .collect()
}

/// Waits for `SIGTERM`, the default signal Docker sends on `stop`/`down`.
///
/// # Errors
///
/// Returns an error if the OS signal handler cannot be installed.
#[cfg(unix)]
async fn wait_for_sigterm() -> std::io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm = signal(SignalKind::terminate())?;
    sigterm.recv().await;
    Ok(())
}

/// Non-Unix platforms have no `SIGTERM`; never resolves so `ctrl_c` remains
/// the sole shutdown trigger there.
#[cfg(not(unix))]
async fn wait_for_sigterm() -> std::io::Result<()> {
    std::future::pending().await
}

async fn recv_worker_job(
    rx: &mut mpsc::Receiver<IngestJob>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<IngestJob> {
    loop {
        if *shutdown_rx.borrow() {
            return rx.try_recv().ok();
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() {
                    return rx.try_recv().ok();
                }
            }
            job = rx.recv() => return job,
        }
    }
}

async fn drain_workers(
    workers: &mut JoinSet<Result<()>>,
    stop_persistence: &watch::Sender<bool>,
    deadline: tokio::time::Instant,
) {
    let _ = stop_persistence.send(true);
    let drain = async {
        while let Some(res) = workers.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => error!(error = %err, "worker failed during shutdown"),
                Err(err) => error!(error = %err, "worker join failed during shutdown"),
            }
        }
    };
    if tokio::time::timeout_at(deadline, drain).await.is_err() {
        warn!("worker drain deadline reached; unfinished input remains unacknowledged");
        workers.shutdown().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    if run_config_check_command()? {
        return Ok(());
    }

    if infrastructure::quarantine::run_maintenance_command().await? {
        return Ok(());
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let cfg = Config::from_env()?;
    info!(?cfg, "starting ingestion service");

    let (configs, routes) = cfg.compile_outputs()?;
    let dlq_topic = cfg.dlq_topic.clone();
    let routes = Arc::new(routes);
    let required_outputs: Vec<_> = (0..configs.len())
        .map(|index| routes.uses_sink(index))
        .collect();
    let adapters = configs
        .iter()
        .map(|config| {
            build_output(&config.backend).with_context(|| format!("building sink '{}'", config.id))
        })
        .collect::<Result<Vec<_>>>()?;

    // Check the locked output layout before recovery can change either journal.
    let mut journals = OutputJournals::open(
        cfg.wal_dir.clone(),
        cfg.quarantine_dir.clone(),
        &configs,
        cfg.wal_segment_bytes,
        cfg.wal_queue_capacity,
    )
    .await?;

    // Cache / HTTP state.
    let app_state = CacheState::new(cfg.cache_ttl_ms, cfg.cache_buffer);
    let source_ready = Arc::new(AtomicBool::new(false));

    let (quarantine, quarantine_subscription) = Quarantine::open(WalOptions {
        dir: cfg.quarantine_dir.clone(),
        max_bytes: cfg.quarantine_max_bytes,
        segment_bytes: cfg.wal_segment_bytes,
        queue_capacity: cfg.wal_queue_capacity,
    })
    .await?;
    drop(quarantine_subscription);
    let quarantine = Arc::new(quarantine);
    let quarantine_capacity = quarantine.capacity_handle();

    let (flush_tx, flush_rx) = watch::channel(false);
    let (persistence_stop_tx, persistence_stop_rx) = watch::channel(false);
    let mut forwarders = JoinSet::new();
    let mut pending_forwarders = Vec::with_capacity(configs.len());
    let mut forwarder_ids = Vec::with_capacity(configs.len());
    let mut output_states = Vec::with_capacity(configs.len());
    let mut wals = Vec::with_capacity(configs.len());
    let mut encoders = Vec::with_capacity(configs.len());
    let batch_size = cfg.batch_size;
    let flush_interval_ms = cfg.flush_interval_ms;
    for (index, ((config, (wal, subscriber)), (encoder, sink))) in configs
        .iter()
        .zip(std::mem::take(&mut journals.outputs))
        .zip(adapters)
        .enumerate()
    {
        let output = OutputOperation::new(
            Arc::from(config.id.as_str()),
            config.backend.name(),
            required_outputs[index],
            subscriber.forwarder_state(),
            wal.capacity_handle(),
        );
        output_states.push(output.clone());
        pending_forwarders.push((subscriber, sink, output));
        wals.push(Arc::new(wal));
        encoders.push(encoder);
    }
    let operations = Arc::new(Operations::new(
        source_ready.clone(),
        output_states,
        quarantine_capacity.clone(),
    ));

    let http_state = app_state.clone();
    let cache_bind = cfg.cache_bind.clone();
    let operations_http = operations.clone();
    let mut _http_task = tokio::spawn(async move {
        let app = http::router(http_state, operations_http);
        let listener = tokio::net::TcpListener::bind(&cache_bind)
            .await
            .expect("failed to bind CACHE_BIND");

        if let Err(err) = axum::serve(listener, app).await {
            error!(error = %err, "HTTP server error");
        }
    });

    // Metrics server.
    let _metrics_server =
        MetricsServer::start(&cfg.metrics_bind, &routes, operations.clone()).await?;

    for (subscriber, sink, output) in pending_forwarders {
        let flush = flush_rx.clone();
        let task = forwarders.spawn(async move {
            run_forwarder(
                subscriber,
                sink,
                batch_size,
                flush_interval_ms,
                output,
                flush,
            )
            .await
        });
        forwarder_ids.push(task.id());
    }

    // Input source.
    let (source, dlq_publisher) = build_source(&cfg, routes.as_ref(), operations.clone()).await?;

    // Pipeline.
    let pipeline = Arc::new(
        PipelineRunner::new()
            .add_stage(DecodeStage::new())
            .add_stage(ValidateRawStage::new(routes.clone()))
            .add_stage(TelemetryMappingStage::new())
            .add_stage(ValidateOutputStage::new(encoders))
            .add_stage(CacheUpdateStage::new(app_state.clone()))
            .add_stage(PersistStage::new(wals.clone()).with_stop_signal(persistence_stop_rx))
            .add_stage(ObserveStage::new())
            .with_failure_stage(DlqPublishStage::new(
                dlq_publisher,
                dlq_topic.clone(),
                quarantine.clone(),
            )),
    );

    info!("pipeline initialized");

    // Worker queue: one channel per worker, round-robin dispatch.
    let worker_capacities = worker_queue_capacities(cfg.input_queue_capacity, worker_count());
    let worker_total = worker_capacities.len();
    info!(workers = worker_total, "starting pipeline workers");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut workers = JoinSet::new();
    let mut job_txs: Vec<mpsc::Sender<IngestJob>> = Vec::with_capacity(worker_total);

    for (worker_id, queue_capacity) in worker_capacities.into_iter().enumerate() {
        let (tx, mut rx) = mpsc::channel::<IngestJob>(queue_capacity);
        job_txs.push(tx);

        let pipeline = pipeline.clone();
        let mut shutdown_rx = shutdown_rx.clone();
        let workers_alive = operations.workers_alive.clone();

        workers.spawn(async move {
            let _liveness = IngestWorkerLivenessGuard(workers_alive);
            info!(worker_id, "pipeline worker started");

            loop {
                let job = match recv_worker_job(&mut rx, &mut shutdown_rx).await {
                    Some(j) => j,
                    None => break,
                };

                let mut ctx = PipelineContext::new_with_metadata(
                    job.topic,
                    job.payload,
                    job.received_at_ms,
                    job.metadata.retained,
                );
                ctx.set_receive_sequence(job.receive_sequence);
                ctx.set_qos(job.metadata.qos);
                if let Some(reason) = job.rejection {
                    ctx.mark_rejection(reason.reason());
                }
                let outcome = pipeline.run(&mut ctx).await;
                if let Some(acknowledgement) = job.acknowledgement {
                    if !acknowledgement.complete(outcome).await {
                        warn!(topic = %ctx.topic(), "pipeline outcome could not be returned to source");
                    }
                }
            }

            info!(worker_id, "pipeline worker stopped");
            Ok::<(), anyhow::Error>(())
        });
    }

    // Source task dispatches into the worker queue via `IngestDispatcher`.
    let dispatcher = IngestDispatcher::new(job_txs.clone());
    let (source_stop_tx, source_stop_rx) = watch::channel(false);
    let source_future = source.run(dispatcher, source_stop_rx);
    let source_ready_task = source_ready.clone();
    let mut source_task = tokio::spawn(async move {
        let _liveness = SourceLivenessGuard(source_ready_task);
        source_future.await
    });

    let mut fatal_err = None;
    let mut source_joined = false;
    let mut intake_stopped = false;
    let mut writer_health = tokio::time::interval(Duration::from_millis(100));
    writer_health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let shutdown_request = shutdown_request();
    tokio::pin!(shutdown_request);

    loop {
        let intake_failure = tokio::select! {
            () = &mut shutdown_request => break,
            res = &mut _http_task => {
                fatal_err.get_or_insert_with(|| match res {
                    Ok(()) => anyhow::anyhow!("HTTP server stopped unexpectedly"),
                    Err(error) => error.into(),
                });
                break;
            }
            result = &mut source_task, if !source_joined => {
                source_joined = true;
                if !intake_stopped {
                    match result {
                        Ok(Ok(())) => info!("input source stopped"),
                        Ok(Err(err)) => { fatal_err.get_or_insert(err); }
                        Err(err) => { fatal_err.get_or_insert(err.into()); }
                    }
                    break;
                }
                None
            }
            result = forwarders.join_next_with_id(), if !forwarders.is_empty() => {
                let Some(result) = result else { continue; };
                let (task, error) = match result {
                    Ok((task, Ok(()))) => (task, anyhow::anyhow!("forwarder exited before shutdown")),
                    Ok((task, Err(error))) => (task, error),
                    Err(error) => (error.id(), error.into()),
                };
                let index = forwarder_ids.iter().position(|id| *id == task)
                    .expect("forwarder task belongs to one configured sink");
                error!(sink = %configs[index].id, %error, "output forwarder stopped");
                required_outputs[index].then_some(error)
            }
            result = workers.join_next(), if !workers.is_empty() => {
                Some(match result {
                    Some(Ok(Err(error))) => error,
                    Some(Err(error)) => error.into(),
                    _ => anyhow::anyhow!("pipeline worker stopped unexpectedly"),
                })
            }
            _ = writer_health.tick(), if !intake_stopped => {
                if !quarantine_capacity.is_writable() {
                    Some(anyhow::anyhow!("quarantine journal writer failed"))
                } else {
                    wals.iter().enumerate()
                    .filter(|(index, _)| required_outputs[*index])
                    .find_map(|(index, wal)| wal.writer_failure()
                        .map(|error| anyhow::anyhow!("WAL writer for sink '{}' failed: {error}", configs[index].id)))
                }
            }
        };
        if let Some(error) = intake_failure {
            if !intake_stopped {
                error!(%error, "durable intake stopped");
                intake_stopped = true;
                operations.accepting.store(false, Ordering::Relaxed);
                source_ready.store(false, Ordering::Relaxed);
                let _ = persistence_stop_tx.send(true);
                let _ = source_stop_tx.send(true);
            }
            fatal_err.get_or_insert(error);
        }
    }

    operations.accepting.store(false, Ordering::Relaxed);
    source_ready.store(false, Ordering::Relaxed);
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let _ = source_stop_tx.send(true);
    let _ = shutdown_tx.send(true);
    let _ = flush_tx.send(true);
    drop(job_txs);

    let drain_source = async {
        if !source_joined {
            match tokio::time::timeout_at(drain_deadline, &mut source_task).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => {
                    fatal_err.get_or_insert(error);
                }
                Ok(Err(error)) => {
                    fatal_err.get_or_insert(error.into());
                }
                Err(_) => source_task.abort(),
            }
        }
    };
    tokio::join!(
        drain_source,
        drain_workers(&mut workers, &persistence_stop_tx, drain_deadline)
    );
    drop(pipeline);
    drop(quarantine);
    drop(wals);

    let drain_forwarders = async {
        while let Some(result) = forwarders.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    fatal_err.get_or_insert(error);
                }
                Err(error) => {
                    fatal_err.get_or_insert(error.into());
                }
            }
        }
    };
    if tokio::time::timeout_at(drain_deadline, drain_forwarders)
        .await
        .is_err()
    {
        warn!("output drain deadline reached; uncommitted entries remain for replay");
        forwarders.shutdown().await;
    }

    info!("ingestion service stopped");

    // A fatal source or forwarder error exits non-zero after the drain attempt.
    match fatal_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

async fn shutdown_request() {
    tokio::select! {
        () = async {
            #[cfg(all(feature = "integration-test-hooks", debug_assertions))]
            if let Some(dir) = std::env::var_os("INGEST_TEST_HOOK_DIR").map(std::path::PathBuf::from) {
                while !dir.join("shutdown.request").exists() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                return;
            }
            std::future::pending::<()>().await;
        } => info!("test shutdown requested"),
        result = tokio::signal::ctrl_c() => match result {
            Ok(()) => info!("shutdown signal received"),
            Err(error) => error!(%error, "failed to listen for ctrl-c"),
        },
        result = wait_for_sigterm() => match result {
            Ok(()) => info!("SIGTERM received"),
            Err(error) => error!(%error, "failed to listen for sigterm"),
        },
    }
}

fn run_config_check_command() -> Result<bool> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [flag] if flag == "--check-config" => {
            if let Err(error) = check_config() {
                let diagnostic: String = format!("{error:#}").chars().take(1024).collect();
                bail!("configuration check failed: {diagnostic}");
            }
            Ok(true)
        }
        [flag] if flag == "--check-wal-settled" => {
            if let Err(error) = check_wal_settled() {
                let diagnostic: String = format!("{error:#}").chars().take(1024).collect();
                bail!("candidate WAL settlement check failed: {diagnostic}");
            }
            Ok(true)
        }
        [flag, ..] if flag == "--check-config" => {
            bail!("usage: --check-config");
        }
        [flag, ..] if flag == "--check-wal-settled" => {
            bail!("usage: --check-wal-settled");
        }
        _ => Ok(false),
    }
}

fn check_config() -> Result<()> {
    let cfg = Config::from_env()?;
    let (sinks, routes) = cfg.compile_outputs()?;
    println!(
        "Configuration is valid ({} routes, {} sinks).",
        routes.subscriptions().len(),
        sinks.len(),
    );
    Ok(())
}

fn check_wal_settled() -> Result<()> {
    let cfg = Config::from_env()?;
    cfg.compile_outputs()?;
    OutputJournals::check_drained(&cfg.wal_dir)?;
    println!("No pending candidate WAL; settlement is proven.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn source_liveness_guard_marks_task_not_alive_when_dropped() {
        let alive = Arc::new(AtomicBool::new(true));

        drop(SourceLivenessGuard(alive.clone()));

        assert!(!alive.load(Ordering::Relaxed));
    }

    #[test]
    fn worker_queue_capacities_preserve_small_total_capacity() {
        assert_eq!(worker_queue_capacities(1, 4), vec![1]);
        assert_eq!(worker_queue_capacities(5, 3), vec![2, 2, 1]);
    }

    #[test]
    fn worker_queue_capacities_sum_to_configured_capacity() {
        let capacities = worker_queue_capacities(17, 8);

        assert_eq!(capacities.iter().sum::<usize>(), 17);
        assert!(capacities.iter().all(|capacity| *capacity > 0));
    }

    #[test]
    fn worker_liveness_guard_marks_workers_dead_when_worker_exits() {
        let ready = Arc::new(AtomicBool::new(true));

        drop(IngestWorkerLivenessGuard(ready.clone()));

        assert!(!ready.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn worker_drain_releases_persistence_waits() {
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let mut workers = JoinSet::new();
        let completed = Arc::new(AtomicBool::new(false));
        let completed_task = completed.clone();
        workers.spawn(async move {
            stop_rx.changed().await?;
            assert!(*stop_rx.borrow());
            completed_task.store(true, Ordering::Relaxed);
            Ok(())
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            drain_workers(
                &mut workers,
                &stop_tx,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            ),
        )
        .await
        .expect("shutdown must release workers waiting for persistence capacity");
        assert!(workers.is_empty());
        assert!(completed.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn worker_drain_aborts_remaining_work_at_deadline() {
        let (stop_tx, _stop_rx) = watch::channel(false);
        let mut workers = JoinSet::new();
        let worker_alive = Arc::new(AtomicBool::new(true));
        let liveness = IngestWorkerLivenessGuard(worker_alive.clone());
        workers.spawn(async move {
            let _liveness = liveness;
            std::future::pending::<Result<()>>().await
        });

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            drain_workers(&mut workers, &stop_tx, tokio::time::Instant::now()),
        )
        .await
        .expect("shutdown must not wait indefinitely for workers");
        assert!(workers.is_empty());
        assert!(!worker_alive.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn recv_worker_job_after_shutdown_drains_queued_messages_before_stopping() {
        let (tx, mut rx) = mpsc::channel::<IngestJob>(4);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        tx.try_send(IngestJob {
            topic: "smarthome/dev-1/status".to_string(),
            payload: Bytes::from_static(b"{\"device_id\":\"dev-1\"}"),
            received_at_ms: 1,
            receive_sequence: 0,
            metadata: Default::default(),
            rejection: None,
            acknowledgement: None,
        })
        .unwrap();

        shutdown_tx.send(true).unwrap();

        let job = recv_worker_job(&mut rx, &mut shutdown_rx).await;
        assert!(
            job.is_some(),
            "queued message must be drained after shutdown"
        );
    }

    #[tokio::test]
    async fn recv_worker_job_after_shutdown_keeps_draining_until_queue_is_empty() {
        let (tx, mut rx) = mpsc::channel::<IngestJob>(4);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        tx.try_send(IngestJob {
            topic: "smarthome/dev-1/status".to_string(),
            payload: Bytes::from_static(b"{\"device_id\":\"dev-1\"}"),
            received_at_ms: 1,
            receive_sequence: 0,
            metadata: Default::default(),
            rejection: None,
            acknowledgement: None,
        })
        .unwrap();
        tx.try_send(IngestJob {
            topic: "smarthome/dev-2/status".to_string(),
            payload: Bytes::from_static(b"{\"device_id\":\"dev-2\"}"),
            received_at_ms: 2,
            receive_sequence: 0,
            metadata: Default::default(),
            rejection: None,
            acknowledgement: None,
        })
        .unwrap();

        shutdown_tx.send(true).unwrap();

        assert!(recv_worker_job(&mut rx, &mut shutdown_rx).await.is_some());
        assert!(recv_worker_job(&mut rx, &mut shutdown_rx).await.is_some());
        assert!(recv_worker_job(&mut rx, &mut shutdown_rx).await.is_none());
    }
}
