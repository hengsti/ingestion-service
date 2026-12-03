pub mod influx;
pub mod point;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::config::{Config, OutputSinkKind};
use crate::infrastructure::sink::influx::InfluxSink;
use crate::infrastructure::wal::types::WalEvent;
use crate::model::messages::telemetry::TelemetryRecord;

/// Classifies a sink write failure while keeping transient and operator-repair
/// failures distinguishable.
#[derive(Debug)]
pub enum SinkError {
    /// Transient failure (network error, timeout, HTTP 5xx, 408, 429). The
    /// forwarder must keep the batch and retry without advancing the WAL cursor,
    /// so the WAL buffers across the outage and a crash replays the batch.
    Retryable(anyhow::Error),
    /// Permanent failure (e.g. HTTP 4xx malformed line protocol). The forwarder
    /// keeps the batch and cursor pending until an operator repairs the cause.
    Permanent(anyhow::Error),
}

impl std::fmt::Display for SinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SinkError::Retryable(e) => write!(f, "retryable sink error: {e}"),
            SinkError::Permanent(e) => write!(f, "permanent sink error: {e}"),
        }
    }
}

impl std::error::Error for SinkError {}

/// A terminal destination for WAL events.
///
/// Implementors receive batches of [`WalEvent`]s drained from the WAL and are
/// responsible for persisting them. The forwarder advances the WAL cursor based
/// on the result returned here.
///
/// `write` returns a boxed `Send` future so the trait is object-safe
/// (`Arc<dyn Sink>`) and usable from spawned tasks — mirroring the
/// `PipelineStage` convention.
pub trait Sink: Send + Sync {
    /// Writes consecutive events with one saved sink target to the underlying store.
    ///
    /// # Errors
    /// Returns [`SinkError::Retryable`] for transient failures or
    /// [`SinkError::Permanent`] for failures requiring operator repair. The
    /// forwarder retains and retries the batch for either variant.
    fn write<'a>(
        &'a self,
        batch: &'a [WalEvent],
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>>;
}

/// Turns a canonical telemetry record into the wire-format payload a `WalEvent` carries.
/// Implementations must not block or perform I/O — this runs on the pipeline's
/// hot path, once per message, before the WAL append.
pub trait Encoder: Send + Sync {
    /// Checks the backend-specific constraints on the already validated canonical record.
    ///
    /// # Errors
    /// Returns an error when this backend cannot represent the record.
    fn validate(&self, _record: &TelemetryRecord) -> Result<()> {
        Ok(())
    }

    /// Returns an allocation-free upper bound for the encoded payload size.
    ///
    /// The bound must cover every byte that `encode` appends for this record,
    /// including escaping. Saturate to `usize::MAX` if its size would overflow.
    /// Validation uses this bound before caching or encoding; persistence also
    /// checks the actual encoded size before the WAL append.
    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize;

    /// Appends the encoded payload for `record` to `out`.
    fn encode(&self, record: &TelemetryRecord, out: &mut String);
}

/// Builds the configured output sink and its matching encoder.
///
/// # Errors
/// Returns an error if `Config::output_sink` names an unsupported sink, or if
/// the underlying client cannot be constructed.
pub fn build_output(cfg: &Config) -> Result<(Arc<dyn Encoder>, Arc<dyn Sink>)> {
    match cfg.output_sink {
        OutputSinkKind::Influx => {
            let influx_cfg = cfg
                .influx
                .as_ref()
                .context("influx config missing for OutputSinkKind::Influx")?;
            let sink: Arc<dyn Sink> = Arc::new(InfluxSink::new(
                &influx_cfg.url,
                &influx_cfg.org,
                &influx_cfg.bucket,
                influx_cfg.token.clone(),
            )?);
            Ok((Arc::new(influx::InfluxEncoder), sink))
        }
    }
}
