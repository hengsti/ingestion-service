use std::collections::VecDeque;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;

use anyhow::{bail, Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};
use secrecy::ExposeSecret;
use tokio::sync::Mutex;

use crate::config::{sinks::validate_kafka_target, KafkaConnectionConfig};
use crate::infrastructure::{
    sink::{json::JsonEventEncoder, Encoder, Sink, SinkError},
    wal::types::WalEvent,
};
use crate::model::messages::telemetry::TelemetryRecord;

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MESSAGE_OVERHEAD: usize = 512;
const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
const MAX_PENDING_COUNT: usize = 16;
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_BATCH_COUNT: usize = 65_536;
const ENVELOPE_HEADER_BOUND: usize = 64;

/// Encodes Kafka values as canonical versioned JSON events.
pub struct KafkaJsonEncoder;

impl Encoder for KafkaJsonEncoder {
    fn validate(&self, record: &TelemetryRecord) -> Result<()> {
        JsonEventEncoder.validate(record)
    }

    fn validate_output(&self, target: &str, encoded_size_upper_bound: usize) -> Result<()> {
        validate_kafka_target(target)?;
        let bound = encoded_size_upper_bound
            .saturating_add(target.len())
            .saturating_add(MESSAGE_OVERHEAD);
        if bound > MAX_MESSAGE_BYTES {
            bail!("Kafka output exceeds the message size limit");
        }
        Ok(())
    }

    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize {
        JsonEventEncoder
            .encoded_size_upper_bound(record)
            .saturating_add(record.device_id.len())
            .saturating_add(ENVELOPE_HEADER_BOUND)
    }

    fn encoded_size_upper_bound_for_output(&self, record: &TelemetryRecord, target: &str) -> usize {
        self.encoded_size_upper_bound(record)
            .saturating_add(target.len())
    }

    fn encode(&self, _record: &TelemetryRecord, _out: &mut String) -> Result<()> {
        bail!("Kafka output encoding requires a saved target")
    }

    fn encode_output(
        &self,
        record: &TelemetryRecord,
        target: &str,
        out: &mut String,
    ) -> Result<()> {
        self.validate(record)?;
        self.validate_output(
            target,
            self.encoded_size_upper_bound_for_output(record, target),
        )?;
        if record.device_id.is_empty() {
            bail!("Kafka device identity must not be empty");
        }
        write!(out, "KAFKA1:{}:{}:", target.len(), record.device_id.len())?;
        out.push_str(target);
        out.push_str(&record.device_id);
        JsonEventEncoder.encode(record, out)
    }
}

struct SavedEnvelope<'a> {
    topic: &'a str,
    key: &'a str,
    value: &'a str,
}

fn saved_envelope(payload: &str) -> Result<SavedEnvelope<'_>> {
    let rest = payload
        .strip_prefix("KAFKA1:")
        .context("invalid Kafka envelope version")?;
    let (topic_len, rest) = rest.split_once(':').context("missing Kafka topic length")?;
    let (key_len, rest) = rest.split_once(':').context("missing Kafka key length")?;
    let topic_len: usize = topic_len.parse().context("invalid Kafka topic length")?;
    let key_len: usize = key_len.parse().context("invalid Kafka key length")?;
    let topic = rest
        .get(..topic_len)
        .context("invalid Kafka topic boundary")?;
    let rest = rest
        .get(topic_len..)
        .context("invalid Kafka topic boundary")?;
    let key = rest.get(..key_len).context("invalid Kafka key boundary")?;
    let value = rest.get(key_len..).context("invalid Kafka key boundary")?;
    validate_kafka_target(topic)?;
    if key.is_empty() || value.is_empty() {
        bail!("Kafka envelope key and value must not be empty");
    }
    Ok(SavedEnvelope { topic, key, value })
}

struct ActiveBatch {
    target: String,
    payloads: Vec<String>,
    next: usize,
    pending: VecDeque<(DeliveryFuture, usize)>,
    pending_bytes: usize,
    error: Option<SinkError>,
}

impl ActiveBatch {
    fn matches(&self, batch: &[WalEvent]) -> bool {
        self.payloads.len() == batch.len()
            && self.payloads.iter().zip(batch).all(|(payload, event)| {
                event.sink_target.as_deref() == Some(self.target.as_str())
                    && event.payload == *payload
            })
    }
}

/// Kafka output that waits for broker delivery reports before acknowledging a batch.
pub struct KafkaSink {
    producer: FutureProducer,
    active: Mutex<Option<ActiveBatch>>,
}

impl KafkaSink {
    /// Builds a bounded idempotent Kafka producer.
    ///
    /// # Errors
    /// Returns an error when the producer configuration is invalid.
    pub fn new(connection: &KafkaConnectionConfig, client_id: &str) -> Result<Self> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", &connection.bootstrap_servers)
            .set("client.id", client_id)
            .set("security.protocol", connection.security_protocol.as_str())
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("max.in.flight.requests.per.connection", "5")
            .set("message.max.bytes", "1048576")
            .set("queue.buffering.max.messages", "16")
            .set("queue.buffering.max.kbytes", "4096")
            .set("delivery.timeout.ms", "120000");
        if let Some(mechanism) = connection.sasl_mechanism {
            config.set("sasl.mechanism", mechanism.as_str());
        }
        if let Some(username) = &connection.username {
            config.set("sasl.username", username.expose_secret());
        }
        if let Some(password) = &connection.password {
            config.set("sasl.password", password.expose_secret());
        }
        if let Some(path) = &connection.tls_ca_path {
            config.set(
                "ssl.ca.location",
                path.to_str().context("Kafka CA path is not valid UTF-8")?,
            );
        }
        // librdkafka configuration errors can include the configured value.
        let producer = config
            .create()
            .map_err(|_| anyhow::anyhow!("could not construct Kafka producer"))?;
        Ok(Self {
            producer,
            active: Mutex::new(None),
        })
    }

    async fn write_batch(&self, batch: &[WalEvent]) -> Result<(), SinkError> {
        if batch.is_empty() {
            return Ok(());
        }
        let target = batch[0].sink_target.as_deref().ok_or_else(|| {
            SinkError::Permanent(anyhow::anyhow!("Kafka WAL event has no saved target"))
        })?;
        validate_kafka_target(target).map_err(SinkError::Permanent)?;
        let mut batch_bytes = 0usize;
        if batch.len() > MAX_BATCH_COUNT {
            return Err(SinkError::Permanent(anyhow::anyhow!(
                "Kafka WAL batch exceeds the count limit"
            )));
        }
        for event in batch {
            if event.sink_target.as_deref() != Some(target) {
                return Err(SinkError::Permanent(anyhow::anyhow!(
                    "Kafka WAL batch has mixed targets"
                )));
            }
            batch_bytes = batch_bytes
                .saturating_add(event.payload.len())
                .saturating_add(target.len())
                .saturating_add(std::mem::size_of::<WalEvent>());
            if event.payload.len() > MAX_MESSAGE_BYTES || batch_bytes > MAX_BATCH_BYTES {
                return Err(SinkError::Permanent(anyhow::anyhow!(
                    "Kafka WAL batch exceeds the configured size limits"
                )));
            }
            let saved = saved_envelope(&event.payload).map_err(SinkError::Permanent)?;
            if saved.topic != target {
                return Err(SinkError::Permanent(anyhow::anyhow!(
                    "Kafka envelope topic does not match the saved WAL target"
                )));
            }
            let message_bytes = saved
                .value
                .len()
                .saturating_add(saved.key.len())
                .saturating_add(target.len())
                .saturating_add(MESSAGE_OVERHEAD);
            if message_bytes > MAX_MESSAGE_BYTES {
                return Err(SinkError::Permanent(anyhow::anyhow!(
                    "Kafka WAL batch exceeds the configured size limits"
                )));
            }
        }

        let mut guard = self.active.lock().await;
        match guard.as_ref() {
            Some(active) if !active.matches(batch) => {
                return Err(SinkError::Retryable(anyhow::anyhow!(
                    "previous Kafka batch is still awaiting delivery reports"
                )));
            }
            Some(_) => {}
            None => {
                *guard = Some(ActiveBatch {
                    target: target.to_owned(),
                    payloads: batch.iter().map(|event| event.payload.clone()).collect(),
                    next: 0,
                    pending: VecDeque::new(),
                    pending_bytes: 0,
                    error: None,
                });
            }
        }
        let active = guard.as_mut().expect("active Kafka batch exists");
        loop {
            while active.error.is_none()
                && active.next < active.payloads.len()
                && active.pending.len() < MAX_PENDING_COUNT
            {
                let payload = &active.payloads[active.next];
                let saved = saved_envelope(payload).map_err(SinkError::Permanent)?;
                let bytes = saved
                    .value
                    .len()
                    .saturating_add(saved.key.len())
                    .saturating_add(active.target.len())
                    .saturating_add(MESSAGE_OVERHEAD);
                if active.pending_bytes.saturating_add(bytes) > MAX_PENDING_BYTES {
                    break;
                }
                let record = FutureRecord::to(saved.topic)
                    .key(saved.key)
                    .payload(saved.value);
                match self.producer.send_result(record) {
                    Ok(future) => {
                        active.pending.push_back((future, bytes));
                        active.pending_bytes += bytes;
                        active.next += 1;
                    }
                    Err((error, _)) => active.error = Some(classify_error(error)),
                }
            }

            if let Some((future, _)) = active.pending.front_mut() {
                // Keep the delivery future in the sink if the caller is cancelled.
                let result = future.await;
                let (_, bytes) = active
                    .pending
                    .pop_front()
                    .expect("pending Kafka delivery exists");
                active.pending_bytes -= bytes;
                let error = match result {
                    Ok(Ok(_)) => None,
                    Ok(Err((error, _))) => Some(classify_error(error)),
                    Err(_) => Some(SinkError::Retryable(anyhow::anyhow!(
                        "Kafka delivery report was cancelled"
                    ))),
                };
                if active.error.is_none() || matches!(error, Some(SinkError::Permanent(_))) {
                    active.error = error;
                }
                continue;
            }

            let error = active.error.take();
            *guard = None;
            return match error {
                Some(error) => Err(error),
                None => Ok(()),
            };
        }
    }
}

fn classify_error(error: KafkaError) -> SinkError {
    use RDKafkaErrorCode as Code;
    match error {
        KafkaError::MessageProduction(
            Code::InvalidArgument
            | Code::InvalidMessage
            | Code::InvalidMessageSize
            | Code::MessageSizeTooLarge
            | Code::InvalidTopic
            | Code::TopicAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::Authentication
            | Code::SaslAuthenticationFailed
            | Code::UnsupportedSASLMechanism
            | Code::InvalidConfig
            | Code::InvalidRecord
            | Code::Fatal
            | Code::Fenced
            | Code::ProducerFenced
            | Code::InvalidProducerEpoch
            | Code::OutOfOrderSequenceNumber,
        ) => SinkError::Permanent(error.into()),
        _ => SinkError::Retryable(error.into()),
    }
}

impl Sink for KafkaSink {
    fn write<'a>(
        &'a self,
        batch: &'a [WalEvent],
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move { self.write_batch(batch).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;

    use rdkafka::consumer::{Consumer, StreamConsumer};
    use rdkafka::message::Message;
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use rdkafka::{Offset, TopicPartitionList};

    use crate::config::KafkaSecurityProtocol;

    #[test]
    fn test_saved_envelope_validates_version_and_utf8_boundaries() -> Result<()> {
        let payload = "KAFKA1:1:3:té:{\"version\":1}";
        let saved = saved_envelope(payload)?;
        assert_eq!(
            (saved.topic, saved.key, saved.value),
            ("t", "é:", "{\"version\":1}")
        );
        assert!(saved_envelope("KAFKA2:1:1:tk{}").is_err());
        assert!(saved_envelope("KAFKA1:1:1:té{}").is_err());
        assert!(saved_envelope("KAFKA1:1:999999999999999999999999:t").is_err());
        Ok(())
    }

    #[test]
    fn test_output_validation_bounds_topic_and_message_size() {
        let encoder = KafkaJsonEncoder;
        assert!(encoder.validate_output("telemetry", 100).is_ok());
        assert!(encoder.validate_output("bad/topic", 100).is_err());
        assert!(encoder.validate_output("telemetry", usize::MAX).is_err());
        let maximum = MAX_MESSAGE_BYTES - MESSAGE_OVERHEAD - 1;
        assert!(encoder.validate_output("t", maximum).is_ok());
        assert!(encoder.validate_output("t", maximum + 1).is_err());
    }

    #[test]
    fn test_kafka_encoding_freezes_topic_key_and_canonical_value() -> Result<()> {
        let record = TelemetryRecord {
            route_id: "route".to_owned(),
            device_id: "sensor-\"one".to_owned(),
            measurement: "measurement".to_owned(),
            timestamp_ms: 123,
            tags: BTreeMap::new(),
            fields: BTreeMap::new(),
            source_topic: "source".to_owned(),
            retained: None,
        };
        let mut kafka = String::new();
        let mut canonical = String::new();
        KafkaJsonEncoder.encode_output(&record, "topic-a", &mut kafka)?;
        JsonEventEncoder.encode(&record, &mut canonical)?;

        assert_eq!(kafka, format!("KAFKA1:7:11:topic-asensor-\"one{canonical}"));
        let saved = saved_envelope(&kafka)?;
        assert_eq!(
            (saved.topic, saved.key, saved.value),
            ("topic-a", record.device_id.as_str(), canonical.as_str())
        );
        assert!(
            kafka.len() <= KafkaJsonEncoder.encoded_size_upper_bound_for_output(&record, "topic-a")
        );
        Ok(())
    }

    #[test]
    fn test_kafka_errors_distinguish_repairable_from_transient() {
        assert!(matches!(
            classify_error(KafkaError::MessageProduction(
                RDKafkaErrorCode::TopicAuthorizationFailed
            )),
            SinkError::Permanent(_)
        ));
        assert!(matches!(
            classify_error(KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull)),
            SinkError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn test_cancelled_write_resumes_delivery_with_saved_key_and_value() -> Result<()> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("telemetry", 1, 1)?;
        let bootstrap_servers = cluster.bootstrap_servers();
        let sink = KafkaSink::new(
            &KafkaConnectionConfig {
                bootstrap_servers,
                security_protocol: KafkaSecurityProtocol::Plaintext,
                sasl_mechanism: None,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            "kafka-output-test",
        )?;
        let payload = r#"{"version":1,"device_id":"different-in-value","fields":{}}"#;
        let envelope = format!("KAFKA1:9:8:telemetrydevice-1{payload}");
        let batch = vec![
            WalEvent {
                sink_target: Some("telemetry".to_owned()),
                topic: "original-topic".to_owned(),
                ts_ms: 0,
                payload: envelope.clone(),
            };
            MAX_PENDING_COUNT + 2
        ];
        let mut wrong_target = batch.clone();
        wrong_target[0].sink_target = Some("different-topic".to_owned());
        assert!(matches!(
            sink.write(&wrong_target[..1]).await,
            Err(SinkError::Permanent(_))
        ));

        cluster.broker_down(-1)?;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), sink.write(&batch))
                .await
                .is_err()
        );
        assert_eq!(
            sink.active.lock().await.as_ref().map(|a| a.pending.len()),
            Some(MAX_PENDING_COUNT)
        );
        let mut other = batch.clone();
        other[0].payload = format!("KAFKA1:9:5:telemetryother{payload}");
        assert!(matches!(
            sink.write(&other).await,
            Err(SinkError::Retryable(_))
        ));
        cluster.broker_up(-1)?;

        tokio::time::timeout(Duration::from_secs(30), sink.write(&batch)).await??;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "kafka-output-test")
            .create()?;
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition_offset("telemetry", 0, Offset::Beginning)?;
        consumer.assign(&partitions)?;
        for _ in &batch {
            let message = tokio::time::timeout(Duration::from_secs(30), consumer.recv()).await??;
            assert_eq!(message.topic(), "telemetry");
            assert_eq!(message.key(), Some(b"device-1".as_slice()));
            assert_eq!(message.payload(), Some(payload.as_bytes()));
        }
        assert!(sink.active.lock().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_broker_delivery_failure_returns_permanent_error() -> Result<()> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("telemetry", 1, 1)?;
        let sink = KafkaSink::new(
            &KafkaConnectionConfig {
                bootstrap_servers: cluster.bootstrap_servers(),
                security_protocol: KafkaSecurityProtocol::Plaintext,
                sasl_mechanism: None,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            "kafka-output-error-test",
        )?;
        let batch = [WalEvent {
            sink_target: Some("telemetry".to_owned()),
            topic: "original-topic".to_owned(),
            ts_ms: 0,
            payload: r#"KAFKA1:9:8:telemetrydevice-1{"version":1,"device_id":"device-1"}"#
                .to_owned(),
        }];
        cluster.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
        );

        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(30), sink.write(&batch)).await?,
            Err(SinkError::Permanent(_))
        ));
        assert!(sink.active.lock().await.is_none());
        Ok(())
    }
}
