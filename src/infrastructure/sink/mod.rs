pub mod influx;
pub mod iotdb;
pub mod json;
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod mqtt;
pub mod point;
pub mod redis;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;

use crate::config::sinks::SinkBackend;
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

    /// Validates a record selected by a compiled route before output preparation.
    ///
    /// Encoders may rely on constraints already guaranteed by route compilation while
    /// retaining runtime checks in [`Self::validate`] for direct callers.
    ///
    /// # Errors
    /// Returns an error when the record cannot be represented by this backend.
    fn validate_compiled_route(&self, record: &TelemetryRecord) -> Result<()> {
        self.validate(record)
    }

    /// Validates destination-specific constraints using the saved target and encoded-size bound.
    ///
    /// # Errors
    /// Returns an error when the target and payload cannot be represented by this backend.
    fn validate_output(&self, _target: &str, _encoded_size_upper_bound: usize) -> Result<()> {
        Ok(())
    }

    /// Returns an allocation-free upper bound for the encoded payload size.
    ///
    /// The bound must cover every byte that `encode` appends for this record,
    /// including escaping. Saturate to `usize::MAX` if its size would overflow.
    /// Validation uses this bound before caching or encoding; persistence also
    /// checks the actual encoded size before the WAL append.
    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize;

    /// Returns an allocation-free upper bound for the payload prepared for `target`.
    ///
    /// The default is suitable for encoders whose output is independent of the
    /// saved destination. Destination-aware encoders must include the same
    /// target-dependent metadata in this bound that `encode_output` appends.
    fn encoded_size_upper_bound_for_output(
        &self,
        record: &TelemetryRecord,
        _target: &str,
    ) -> usize {
        self.encoded_size_upper_bound(record)
    }

    /// Appends the encoded payload for `record` to `out`.
    ///
    /// # Errors
    /// Returns an error if the record cannot be serialized.
    fn encode(&self, record: &TelemetryRecord, out: &mut String) -> Result<()>;

    /// Appends the payload prepared for `target`.
    ///
    /// # Errors
    /// Returns an error if the record or target-specific payload cannot be serialized.
    fn encode_output(
        &self,
        record: &TelemetryRecord,
        _target: &str,
        out: &mut String,
    ) -> Result<()> {
        self.encode(record, out)
    }
}

/// Builds the configured output sink and its matching encoder.
///
/// # Errors
/// Returns an error if the underlying client cannot be constructed.
pub fn build_output(backend: &SinkBackend) -> Result<(Arc<dyn Encoder>, Arc<dyn Sink>)> {
    match backend {
        SinkBackend::Influx { url, org, token } => {
            let sink: Arc<dyn Sink> = Arc::new(InfluxSink::new(url.as_str(), org, token.clone())?);
            Ok((Arc::new(influx::InfluxEncoder), sink))
        }
        SinkBackend::Mqtt {
            connection,
            client_id,
        } => Ok((
            Arc::new(mqtt::MqttJsonEncoder),
            Arc::new(mqtt::MqttSink::new(connection, client_id)?),
        )),
        SinkBackend::Redis { connection } => {
            let info = connection.url.as_str().parse()?;
            Ok((
                Arc::new(redis::RedisEncoder),
                Arc::new(redis::RedisSink::from_connection_info(
                    info,
                    connection.username.clone(),
                    connection.password.clone(),
                )?),
            ))
        }
        #[cfg(feature = "kafka")]
        SinkBackend::Kafka {
            connection,
            client_id,
        } => Ok((
            Arc::new(kafka::KafkaJsonEncoder),
            Arc::new(kafka::KafkaSink::new(connection, client_id)?),
        )),
        #[cfg(not(feature = "kafka"))]
        SinkBackend::Kafka { .. } => {
            anyhow::bail!("Kafka output adapter requires building with the 'kafka' feature")
        }
        SinkBackend::Iotdb { connection } => Ok((
            Arc::new(iotdb::IotdbEncoder),
            Arc::new(iotdb::IotdbSink::new(connection)?),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::sinks::{IotdbConnectionConfig, RedisConnectionConfig};

    #[test]
    fn test_build_output_constructs_redis_adapter() -> Result<()> {
        let backend = SinkBackend::Redis {
            connection: RedisConnectionConfig {
                url: reqwest::Url::parse("redis://127.0.0.1:6379/0")?,
                username: None,
                password: None,
            },
        };

        let _ = build_output(&backend)?;
        Ok(())
    }

    #[test]
    fn test_build_output_constructs_iotdb_adapter() -> Result<()> {
        let backend = SinkBackend::Iotdb {
            connection: IotdbConnectionConfig {
                url: reqwest::Url::parse("http://127.0.0.1:6667")?,
                database: "smarthome".to_owned(),
                tls_ca_path: None,
                username: None,
                password: None,
            },
        };

        let _ = build_output(&backend)?;
        Ok(())
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn test_build_output_constructs_kafka_adapter() -> Result<()> {
        let backend = SinkBackend::Kafka {
            connection: crate::config::KafkaConnectionConfig {
                bootstrap_servers: "127.0.0.1:9092".to_owned(),
                security_protocol: crate::config::KafkaSecurityProtocol::Plaintext,
                sasl_mechanism: None,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            client_id: "smarthome-ingest-test".to_owned(),
        };

        let _ = build_output(&backend)?;
        Ok(())
    }
}
