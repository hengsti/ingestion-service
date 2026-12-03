pub mod mqtt;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use anyhow::Result;
use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tracing::warn;

use crate::config::{Config, InputSourceKind};
use crate::infrastructure::operations::Operations;
use crate::pipeline::outcome::PipelineOutcome;

/// A single unit of work dispatched from a [`Source`] into the worker pool.
#[derive(Debug)]
pub struct IngestJob {
    /// Logical topic or stream that delivered the message.
    pub topic: String,
    /// Raw payload bytes.
    pub payload: Bytes,
    /// Receive time captured once at intake, in epoch milliseconds.
    pub received_at_ms: i64,
    /// Monotonic intake order used to distinguish messages received in one millisecond.
    pub receive_sequence: u64,
    /// Optional values captured by the transport for mapping and diagnostic output.
    pub metadata: SourceMetadata,
    /// Rejection chosen by the source's admission policy, to be quarantined by the worker.
    pub rejection: Option<&'static SourceRejection>,
    /// Completion handle for a publication that needs a durable outcome before acknowledgement.
    pub acknowledgement: Option<AckHandle>,
}

/// Metadata a source can supply when the transport provides these values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceMetadata {
    /// Whether the source marked this message as retained.
    pub retained: Option<bool>,
    /// Delivery service level recorded for quarantine diagnostics.
    pub qos: Option<u8>,
}

/// Static reason for an input rejected by a source's admission policy.
#[derive(Debug)]
pub struct SourceRejection(&'static str);

impl SourceRejection {
    /// Returns the reason recorded on durable quarantine.
    pub fn reason(&self) -> &'static str {
        self.0
    }
}

/// Fixed-size correlation data interpreted only by the source that issued it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CompletionToken(pub [u64; 3]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CompletionReceipt {
    pub token: CompletionToken,
    pub outcome: PipelineOutcome,
}

/// Reports a pipeline's durable completion back to its input source.
#[derive(Debug)]
pub struct AckHandle {
    token: CompletionToken,
    tx: mpsc::Sender<CompletionReceipt>,
}

impl AckHandle {
    pub(crate) fn new(token: CompletionToken, tx: mpsc::Sender<CompletionReceipt>) -> Self {
        Self { token, tx }
    }

    /// Sends the pipeline's completion status to the source.
    ///
    /// Returns `false` if the source is no longer receiving completion reports.
    pub async fn complete(self, outcome: PipelineOutcome) -> bool {
        self.tx
            .send(CompletionReceipt {
                token: self.token,
                outcome,
            })
            .await
            .is_ok()
    }
}

/// Round-robins [`IngestJob`]s across a fixed set of per-worker bounded channels.
///
/// Owned by `main` and handed to [`Source::run`] by value so a source never needs
/// to know about worker count or pool internals — it just calls [`dispatch`](Self::dispatch).
#[derive(Clone)]
pub struct IngestDispatcher {
    senders: Arc<[mpsc::Sender<IngestJob>]>,
    next: Arc<AtomicUsize>,
    receive_sequence: Arc<AtomicU64>,
}

impl IngestDispatcher {
    /// Builds a dispatcher over `senders`.
    ///
    /// # Panics
    /// Panics if `senders` is empty — a dispatcher with no destinations is a
    /// programming error at startup, not a runtime condition to recover from.
    pub fn new(senders: Vec<mpsc::Sender<IngestJob>>) -> Self {
        assert!(
            !senders.is_empty(),
            "IngestDispatcher requires at least one worker sender"
        );
        Self {
            senders: senders.into(),
            next: Arc::new(AtomicUsize::new(0)),
            receive_sequence: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Dispatches `job` to an available worker in round-robin order.
    ///
    /// Tries each bounded worker queue without cloning the job. If every queue
    /// is full or closed, returns the original job so the source can retain
    /// ownership and apply transport backpressure.
    ///
    /// # Errors
    /// Returns the original job if no worker queue can accept it.
    pub fn dispatch(&self, mut job: IngestJob) -> Result<(), IngestJob> {
        job.receive_sequence = self.receive_sequence.fetch_add(1, Ordering::Relaxed);
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.senders.len();
        for offset in 0..self.senders.len() {
            let idx = (start + offset) % self.senders.len();
            match self.senders[idx].try_send(job) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Full(returned))
                | Err(mpsc::error::TrySendError::Closed(returned)) => job = returned,
            }
        }

        metrics::counter!("ingest_event_queue_full_total").increment(1);
        warn!(
            workers = self.senders.len(),
            "all worker queues are unavailable; retaining incoming message at source"
        );
        Err(job)
    }

    /// Returns whether any worker queue currently has room for a job.
    #[must_use]
    pub fn has_available_worker(&self) -> bool {
        self.senders
            .iter()
            .any(|sender| !sender.is_closed() && sender.capacity() > 0)
    }

    /// Returns whether every worker receiver is still alive.
    #[must_use]
    pub fn all_workers_open(&self) -> bool {
        self.senders.iter().all(|sender| !sender.is_closed())
    }

    pub(crate) fn queue_handle(&self) -> Weak<[mpsc::Sender<IngestJob>]> {
        Arc::downgrade(&self.senders)
    }
}

/// A transport that produces [`IngestJob`]s (e.g. an MQTT client, a future Kafka consumer).
///
/// `run` takes ownership of `self` (boxed, for object safety) and drives the
/// transport's event loop until `shutdown_rx` signals shutdown or an
/// unrecoverable error occurs.
pub trait Source: Send {
    fn run(
        self: Box<Self>,
        dispatcher: IngestDispatcher,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send>>;
}

/// Publishes a rejected message to a dead-letter destination on the same
/// transport as the active [`Source`] (see [`build_source`]: both come from
/// one factory call so they always match).
pub trait DlqPublisher: Send + Sync {
    /// Publishes a single DLQ envelope built from the given fields.
    ///
    /// # Errors
    /// Returns an error if the publish fails. Callers (the DLQ pipeline stage)
    /// must not propagate this as a pipeline failure — log and continue.
    fn publish<'a>(
        &'a self,
        dlq_topic: &'a str,
        src_topic: &'a str,
        payload: &'a str,
        err: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

/// Builds the configured input source and its matching DLQ publisher.
///
/// # Errors
/// Returns an error if the configured source is unsupported or lacks the MQTT configuration.
pub async fn build_source(
    cfg: &Config,
    routes: &crate::infrastructure::router::RouteSet,
    operations: Arc<Operations>,
) -> Result<(Box<dyn Source>, Arc<dyn DlqPublisher>)> {
    match cfg.input_source {
        InputSourceKind::Mqtt => mqtt::build(cfg, routes, operations).await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::pipeline::outcome::{DeferredReason, PipelineOutcome};

    #[tokio::test]
    async fn ack_handle_reports_deferred_completion() {
        let (tx, mut rx) = mpsc::channel(1);
        let token = CompletionToken([7, 42, 1]);

        let outcome = PipelineOutcome::Deferred(DeferredReason::PersistenceFailure);
        assert!(AckHandle::new(token, tx).complete(outcome).await);
        assert_eq!(rx.recv().await, Some(CompletionReceipt { token, outcome }));
    }

    #[tokio::test]
    async fn source_without_transport_metadata_receives_durable_completion() {
        let (worker_tx, mut worker_rx) = mpsc::channel(1);
        let dispatcher = IngestDispatcher::new(vec![worker_tx]);
        let (completion_tx, mut completion_rx) = mpsc::channel(1);
        let token = CompletionToken([123, 0, 0]);

        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "sample".to_owned(),
                payload: Bytes::from_static(b"{}"),
                received_at_ms: 10,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: Some(AckHandle::new(token, completion_tx)),
            })
            .is_ok());

        let job = worker_rx.recv().await.expect("admitted sample");
        assert_eq!(job.metadata, SourceMetadata::default());
        assert!(
            job.acknowledgement
                .expect("source completion handle")
                .complete(PipelineOutcome::OutputStored)
                .await
        );
        assert_eq!(
            completion_rx.recv().await,
            Some(CompletionReceipt {
                token,
                outcome: PipelineOutcome::OutputStored,
            })
        );
    }

    #[tokio::test]
    async fn ingest_dispatcher_dispatch_round_robins_across_senders() {
        let (tx_a, mut rx_a) = mpsc::channel::<IngestJob>(4);
        let (tx_b, mut rx_b) = mpsc::channel::<IngestJob>(4);
        let dispatcher = IngestDispatcher::new(vec![tx_a, tx_b]);

        for i in 0..4 {
            assert!(dispatcher
                .dispatch(IngestJob {
                    topic: format!("topic/{i}"),
                    payload: Bytes::from_static(b"{}"),
                    received_at_ms: i,
                    receive_sequence: 0,
                    metadata: SourceMetadata {
                        retained: Some(i % 2 == 0),
                        qos: Some(1),
                    },
                    rejection: None,
                    acknowledgement: None,
                })
                .is_ok());
        }

        let mut received_a = Vec::new();
        while let Ok(job) = rx_a.try_recv() {
            received_a.push((
                job.topic,
                job.received_at_ms,
                job.receive_sequence,
                job.metadata.retained,
            ));
        }
        let mut received_b = Vec::new();
        while let Ok(job) = rx_b.try_recv() {
            received_b.push((
                job.topic,
                job.received_at_ms,
                job.receive_sequence,
                job.metadata.retained,
            ));
        }

        assert_eq!(
            received_a,
            vec![
                ("topic/0".to_string(), 0, 0, Some(true)),
                ("topic/2".to_string(), 2, 2, Some(true))
            ]
        );
        assert_eq!(
            received_b,
            vec![
                ("topic/1".to_string(), 1, 1, Some(false)),
                ("topic/3".to_string(), 3, 3, Some(false))
            ]
        );
    }

    #[tokio::test]
    async fn ingest_dispatcher_dispatch_returns_job_and_preserves_ack_when_queues_full() {
        let (tx, mut rx) = mpsc::channel::<IngestJob>(1);
        let dispatcher = IngestDispatcher::new(vec![tx]);
        let (ack_tx, mut ack_rx) = mpsc::channel(1);

        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "topic/first".to_string(),
                payload: Bytes::from_static(b"{}"),
                received_at_ms: 10,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: None,
            })
            .is_ok());
        let token = CompletionToken([7, 42, 1]);
        let rejected = dispatcher
            .dispatch(IngestJob {
                topic: "topic/second".to_string(),
                payload: Bytes::from_static(b"{}"),
                received_at_ms: 11,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: Some(AckHandle::new(token, ack_tx)),
            })
            .expect_err("full queues must return the unadmitted job");
        assert_eq!(rejected.topic, "topic/second");
        assert_eq!(rejected.payload, Bytes::from_static(b"{}"));
        let acknowledgement = rejected
            .acknowledgement
            .expect("unadmitted job must retain its acknowledgement handle");
        assert!(
            acknowledgement
                .complete(PipelineOutcome::OutputStored)
                .await
        );
        assert_eq!(
            ack_rx.recv().await,
            Some(CompletionReceipt {
                token,
                outcome: PipelineOutcome::OutputStored,
            })
        );

        let first = tokio::time::timeout(Duration::from_millis(50), rx.recv())
            .await
            .expect("recv should not time out")
            .expect("channel must yield the first job");
        assert_eq!(first.topic, "topic/first");

        let second = tokio::time::timeout(Duration::from_millis(50), rx.recv()).await;
        assert!(second.is_err(), "no second job should have been queued");
    }

    #[tokio::test]
    async fn ingest_dispatcher_dispatch_tries_another_worker_before_reporting_full() {
        let (tx_a, mut rx_a) = mpsc::channel::<IngestJob>(1);
        let (tx_b, mut rx_b) = mpsc::channel::<IngestJob>(2);
        let dispatcher = IngestDispatcher::new(vec![tx_a, tx_b]);

        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "topic/a".to_string(),
                payload: Bytes::from_static(b"a"),
                received_at_ms: 1,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: None,
            })
            .is_ok());
        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "topic/b".to_string(),
                payload: Bytes::from_static(b"b"),
                received_at_ms: 2,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: None,
            })
            .is_ok());

        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "topic/c".to_string(),
                payload: Bytes::from_static(b"c"),
                received_at_ms: 3,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: None,
            })
            .is_ok());

        assert_eq!(
            rx_a.recv().await.map(|job| job.topic),
            Some("topic/a".to_string())
        );
        assert_eq!(
            rx_b.recv().await.map(|job| job.topic),
            Some("topic/b".to_string())
        );
        assert_eq!(
            rx_b.recv().await.map(|job| job.topic),
            Some("topic/c".to_string())
        );
    }

    #[tokio::test]
    async fn ingest_dispatcher_reports_worker_capacity_changes() {
        let (tx, mut rx) = mpsc::channel::<IngestJob>(1);
        let dispatcher = IngestDispatcher::new(vec![tx]);

        assert!(dispatcher.has_available_worker());
        assert!(dispatcher
            .dispatch(IngestJob {
                topic: "topic".to_string(),
                payload: Bytes::from_static(b"{}"),
                received_at_ms: 0,
                receive_sequence: 0,
                metadata: SourceMetadata::default(),
                rejection: None,
                acknowledgement: None,
            })
            .is_ok());
        assert!(!dispatcher.has_available_worker());
        rx.recv().await.expect("queued job");
        assert!(dispatcher.has_available_worker());
        drop(rx);
        assert!(!dispatcher.has_available_worker());
        assert!(!dispatcher.all_workers_open());
    }

    #[tokio::test]
    #[should_panic(expected = "IngestDispatcher requires at least one worker sender")]
    async fn ingest_dispatcher_new_panics_on_empty_senders() {
        let _ = IngestDispatcher::new(Vec::new());
    }
}
