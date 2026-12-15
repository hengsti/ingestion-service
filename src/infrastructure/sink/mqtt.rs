use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::time::Duration;

use anyhow::Result;
use rumqttc::{AsyncClient, Event, EventLoop, Incoming, Outgoing, QoS};
use tokio::sync::Mutex;

use crate::config::{sinks::validate_mqtt_target, MqttConnectionConfig};
use crate::infrastructure::{
    mqtt::connection_options,
    sink::{json::JsonEventEncoder, Encoder, Sink, SinkError},
    wal::types::WalEvent,
};
use crate::model::messages::telemetry::TelemetryRecord;

const MQTT_OUTPUT_MAX_PACKET_BYTES: usize = 1024 * 1024;
const MQTT_OUTPUT_WINDOW: usize = 16;
const MQTT_REQUEST_CAPACITY: usize = MQTT_OUTPUT_WINDOW;
const MQTT_PUBACK_TIMEOUT: Duration = Duration::from_secs(30);
const MQTT_RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// MQTT output encoder for the canonical versioned JSON event.
pub struct MqttJsonEncoder;

impl Encoder for MqttJsonEncoder {
    fn validate(&self, record: &TelemetryRecord) -> Result<()> {
        JsonEventEncoder.validate(record)
    }

    fn validate_output(&self, target: &str, encoded_size_upper_bound: usize) -> Result<()> {
        validate_mqtt_target(target)?;
        if mqtt_publish_packet_size(target.len(), encoded_size_upper_bound)
            .is_none_or(|size| size > MQTT_OUTPUT_MAX_PACKET_BYTES)
        {
            anyhow::bail!("MQTT output packet exceeds the 1 MiB packet limit");
        }
        Ok(())
    }

    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize {
        JsonEventEncoder.encoded_size_upper_bound(record)
    }

    fn encode(&self, record: &TelemetryRecord, out: &mut String) -> Result<()> {
        JsonEventEncoder.encode(record, out)
    }
}

/// Returns the complete MQTT 3.1.1 PUBLISH packet size, including protocol overhead.
fn mqtt_publish_packet_size(topic_bytes: usize, payload_bytes: usize) -> Option<usize> {
    if topic_bytes == 0 || topic_bytes > u16::MAX as usize {
        return None;
    }
    let remaining = 2usize
        .checked_add(topic_bytes)?
        .checked_add(2)?
        .checked_add(payload_bytes)?;
    if remaining > 268_435_455 {
        return None;
    }
    let remaining_length_bytes = match remaining {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    };
    1usize
        .checked_add(remaining_length_bytes)?
        .checked_add(remaining)
}

/// Publishes saved MQTT targets and JSON payloads, retaining an attempt until every PUBACK.
pub struct MqttSink {
    output: Mutex<MqttOutputClient>,
}

struct MqttOutputClient {
    client: AsyncClient,
    eventloop: EventLoop,
    generation: u64,
    active: Option<ActiveAttempt>,
}

struct Publication {
    target: String,
    payload: Vec<u8>,
}

struct ActiveAttempt {
    batch_len: usize,
    batch_fingerprint: u64,
    publications: Vec<Publication>,
    next: usize,
    window: Option<AckWindow>,
}

struct AckWindow {
    count: usize,
    enqueued: usize,
    current_generation_ids: HashSet<u16>,
    acknowledged: HashSet<u16>,
}

impl AckWindow {
    fn new(count: usize) -> Self {
        Self {
            count,
            enqueued: 0,
            current_generation_ids: HashSet::with_capacity(count),
            acknowledged: HashSet::with_capacity(count),
        }
    }

    fn publish_sent(&mut self, packet_id: u16) {
        if packet_id != 0 {
            self.current_generation_ids.insert(packet_id);
        }
    }

    fn puback(&mut self, packet_id: u16) {
        if self.current_generation_ids.contains(&packet_id) {
            self.acknowledged.insert(packet_id);
        }
    }

    fn complete(&self) -> bool {
        self.acknowledged.len() == self.count
    }
}

impl ActiveAttempt {
    fn new(batch: &[WalEvent]) -> Self {
        let mut attempt = Self {
            batch_len: batch.len(),
            batch_fingerprint: batch_fingerprint(batch),
            publications: Vec::with_capacity(MQTT_OUTPUT_WINDOW),
            next: 0,
            window: None,
        };
        attempt.prepare_window(batch);
        attempt
    }

    fn matches(&self, batch: &[WalEvent]) -> bool {
        self.batch_len == batch.len() && self.batch_fingerprint == batch_fingerprint(batch)
    }

    fn prepare_window(&mut self, batch: &[WalEvent]) {
        let count = (batch.len() - self.next).min(MQTT_OUTPUT_WINDOW);
        self.publications.clear();
        self.publications
            .extend(
                batch[self.next..self.next + count]
                    .iter()
                    .map(|event| Publication {
                        target: event.sink_target.as_deref().unwrap_or_default().to_owned(),
                        payload: event.payload.as_bytes().to_vec(),
                    }),
            );
        self.window = Some(AckWindow::new(count));
    }
}

fn batch_fingerprint(batch: &[WalEvent]) -> u64 {
    let mut hasher = DefaultHasher::new();
    batch.len().hash(&mut hasher);
    for event in batch {
        event.sink_target.hash(&mut hasher);
        event.payload.hash(&mut hasher);
    }
    hasher.finish()
}

impl MqttSink {
    /// Builds an independent, persistent-session MQTT output client.
    ///
    /// # Errors
    /// Returns an error when the MQTT client cannot be constructed.
    pub fn new(connection: &MqttConnectionConfig, client_id: &str) -> Result<Self> {
        let mut options = connection_options(connection, client_id, MQTT_OUTPUT_MAX_PACKET_BYTES)?;
        options
            .set_clean_session(false)
            .set_manual_acks(false)
            .set_inflight(MQTT_OUTPUT_WINDOW as u16)
            .set_request_channel_capacity(MQTT_REQUEST_CAPACITY);
        let (client, eventloop) = AsyncClient::new(options, MQTT_REQUEST_CAPACITY);
        Ok(Self {
            output: Mutex::new(MqttOutputClient {
                client,
                eventloop,
                generation: 0,
                active: None,
            }),
        })
    }

    async fn write_batch(&self, batch: &[WalEvent]) -> Result<(), SinkError> {
        if batch.is_empty() {
            return Ok(());
        }
        let target = batch[0].sink_target.as_deref().ok_or_else(|| {
            SinkError::Permanent(anyhow::anyhow!(
                "MQTT output WAL event is missing its saved target"
            ))
        })?;
        if batch
            .iter()
            .any(|event| event.sink_target.as_deref() != Some(target))
        {
            return Err(SinkError::Permanent(anyhow::anyhow!(
                "mixed MQTT output targets in one batch"
            )));
        }
        for event in batch {
            let size = mqtt_publish_packet_size(target.len(), event.payload.len())
                .filter(|size| *size <= MQTT_OUTPUT_MAX_PACKET_BYTES);
            if validate_mqtt_target(target).is_err() || size.is_none() {
                return Err(SinkError::Permanent(anyhow::anyhow!(
                    "saved MQTT output exceeds the configured packet constraints"
                )));
            }
        }

        let mut output = self.output.lock().await;
        match &output.active {
            Some(active) if !active.matches(batch) => {
                return Err(SinkError::Retryable(anyhow::anyhow!(
                    "previous MQTT delivery attempt is still awaiting broker acknowledgements"
                )));
            }
            None => output.active = Some(ActiveAttempt::new(batch)),
            Some(_) => {}
        }

        let deadline = tokio::time::Instant::now() + MQTT_PUBACK_TIMEOUT;
        'attempt: loop {
            if output
                .active
                .as_ref()
                .is_none_or(|active| active.next == active.batch_len)
            {
                output.active = None;
                return Ok(());
            }
            if output
                .active
                .as_ref()
                .is_some_and(|active| active.window.is_none())
            {
                output
                    .active
                    .as_mut()
                    .expect("active attempt exists")
                    .prepare_window(batch);
            }

            loop {
                let (index, window_count, enqueued) = {
                    let active = output.active.as_ref().expect("active attempt exists");
                    let window = active.window.as_ref().expect("window initialized");
                    (window.enqueued, window.count, window.enqueued)
                };
                if enqueued == window_count {
                    break;
                }
                let (topic, payload) = {
                    let active = output.active.as_ref().expect("active attempt exists");
                    let publication = &active.publications[index];
                    (publication.target.clone(), publication.payload.clone())
                };
                match tokio::time::timeout_at(
                    deadline,
                    output
                        .client
                        .publish(topic, QoS::AtLeastOnce, false, payload),
                )
                .await
                {
                    Ok(Ok(())) => {
                        output
                            .active
                            .as_mut()
                            .expect("active attempt exists")
                            .window
                            .as_mut()
                            .expect("window initialized")
                            .enqueued += 1;
                    }
                    Ok(Err(error)) => {
                        return Err(SinkError::Retryable(anyhow::anyhow!(
                            "failed to queue MQTT output: {error}"
                        )));
                    }
                    Err(_) => {
                        return Err(SinkError::Retryable(anyhow::anyhow!(
                            "timed out queuing MQTT output; delivery attempt retained"
                        )));
                    }
                }
            }

            loop {
                if output
                    .active
                    .as_ref()
                    .and_then(|active| active.window.as_ref())
                    .is_some_and(AckWindow::complete)
                {
                    break;
                }
                let event = match tokio::time::timeout_at(deadline, output.eventloop.poll()).await {
                    Ok(Ok(event)) => event,
                    Ok(Err(error)) => {
                        tracing::warn!(error = %error, "MQTT output connection failed; retaining unacknowledged delivery");
                        tokio::time::sleep(MQTT_RECONNECT_DELAY).await;
                        continue;
                    }
                    Err(_) => {
                        return Err(SinkError::Retryable(anyhow::anyhow!(
                            "timed out waiting for MQTT PUBACK; delivery attempt retained"
                        )));
                    }
                };
                match event {
                    Event::Incoming(Incoming::ConnAck(connack)) => {
                        // The first connection still has its requests in the client channel.
                        let replay = output.generation != 0 && !connack.session_present;
                        output.generation = output.generation.wrapping_add(1);
                        let window = output
                            .active
                            .as_mut()
                            .expect("active attempt exists")
                            .window
                            .as_mut()
                            .expect("window initialized");
                        // Resumed sessions can still yield PUBACKs buffered before disconnect.
                        if replay {
                            *window = AckWindow::new(window.count);
                            continue 'attempt;
                        }
                    }
                    Event::Outgoing(Outgoing::Publish(packet_id)) => {
                        output
                            .active
                            .as_mut()
                            .expect("active attempt exists")
                            .window
                            .as_mut()
                            .expect("window initialized")
                            .publish_sent(packet_id);
                    }
                    Event::Incoming(Incoming::PubAck(puback)) => {
                        output
                            .active
                            .as_mut()
                            .expect("active attempt exists")
                            .window
                            .as_mut()
                            .expect("window initialized")
                            .puback(puback.pkid);
                    }
                    _ => {}
                }
            }
            let active = output.active.as_mut().expect("active attempt exists");
            active.next += active.window.as_ref().expect("window initialized").count;
            active.window = None;
            active.publications.clear();
        }
    }
}

impl Sink for MqttSink {
    fn write<'a>(
        &'a self,
        batch: &'a [WalEvent],
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(self.write_batch(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{oneshot, watch};

    use crate::infrastructure::operations::OutputOperation;
    use crate::infrastructure::wal::{
        cursor::read_cursor, forwarder::run_forwarder, types::WalOptions, wal::Wal,
    };

    async fn read_packet(stream: &mut TcpStream) -> Result<(u8, Vec<u8>)> {
        let header = stream.read_u8().await?;
        let mut length = 0usize;
        let mut multiplier = 1;
        loop {
            let byte = stream.read_u8().await?;
            length += usize::from(byte & 127) * multiplier;
            if byte & 128 == 0 {
                break;
            }
            multiplier *= 128;
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        Ok((header, body))
    }

    async fn read_publication(stream: &mut TcpStream) -> Result<(u16, Vec<u8>)> {
        let (header, body) = read_packet(stream).await?;
        anyhow::ensure!(
            header >> 4 == 3 && header & 6 == 2,
            "expected QoS 1 PUBLISH"
        );
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let id_offset = 2 + topic_len;
        let id = u16::from_be_bytes([body[id_offset], body[id_offset + 1]]);
        Ok((id, body[id_offset + 2..].to_vec()))
    }

    async fn acknowledge(stream: &mut TcpStream, id: u16) -> Result<()> {
        let [high, low] = id.to_be_bytes();
        stream.write_all(&[0x40, 2, high, low]).await?;
        Ok(())
    }

    #[tokio::test]
    async fn mqtt_session_loss_replays_window_and_commits_only_after_all_pubacks() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (reconnected_tx, reconnected_rx) = oneshot::channel();
        let (replayed_tx, replayed_rx) = oneshot::channel();
        let (finish_tx, finish_rx) = oneshot::channel();
        let (committed_tx, committed_rx) = oneshot::channel();
        let broker = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await?;
            anyhow::ensure!(read_packet(&mut first).await?.0 == 0x10, "expected CONNECT");
            first.write_all(&[0x20, 2, 0, 0]).await?;
            let (first_id, first_payload) = read_publication(&mut first).await?;
            acknowledge(&mut first, first_id).await?;
            let (_, second_payload) = read_publication(&mut first).await?;
            let (_, third_payload) = read_publication(&mut first).await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(first);

            let (mut second, _) = listener.accept().await?;
            anyhow::ensure!(
                read_packet(&mut second).await?.0 == 0x10,
                "expected CONNECT"
            );
            second.write_all(&[0x20, 2, 0, 0]).await?;
            let _ = reconnected_tx.send(());
            let mut ids = Vec::new();
            let mut payloads = Vec::new();
            for _ in 0..3 {
                let (id, payload) = read_publication(&mut second).await?;
                ids.push(id);
                payloads.push(payload);
            }
            assert_eq!(payloads, [first_payload, second_payload, third_payload]);
            acknowledge(&mut second, ids[0]).await?;
            acknowledge(&mut second, ids[1]).await?;
            let _ = replayed_tx.send(());
            finish_rx.await?;
            acknowledge(&mut second, ids[2]).await?;
            committed_rx.await?;
            anyhow::Ok(())
        });

        let dir = tempfile::tempdir()?;
        let (wal, sub) = Wal::open_output(WalOptions {
            dir: dir.path().to_owned(),
            max_bytes: 128 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 16,
        })
        .await?;
        let output = OutputOperation::new(
            Arc::from("mqtt-test"),
            "mqtt",
            true,
            sub.forwarder_state(),
            wal.capacity_handle(),
        );
        let sink = Arc::new(MqttSink::new(
            &MqttConnectionConfig {
                host: "127.0.0.1".to_owned(),
                port,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            "mqtt-session-loss-test",
        )?);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let forwarder = tokio::spawn(run_forwarder(sub, sink, 3, 60_000, output, shutdown_rx));
        tokio::time::sleep(Duration::from_millis(100)).await;
        for payload in ["first", "second", "third"] {
            wal.append_durable(WalEvent {
                sink_target: Some("events".to_owned()),
                topic: "source".to_owned(),
                ts_ms: 1,
                payload: payload.to_owned(),
            })
            .await
            .map_err(|error| anyhow::anyhow!("WAL append failed: {error:?}"))?;
        }
        tokio::time::timeout(Duration::from_secs(8), reconnected_rx).await??;
        tokio::time::timeout(Duration::from_secs(8), replayed_rx).await??;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(read_cursor(dir.path())?.is_none());
        finish_tx.send(()).expect("broker waits for final ACK");
        tokio::time::timeout(Duration::from_secs(5), async {
            while read_cursor(dir.path())?.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        committed_tx.send(()).expect("broker waits for cursor");
        broker.await??;
        forwarder.abort();
        let _ = forwarder.await;
        drop(wal);
        Ok(())
    }

    #[tokio::test]
    async fn mqtt_resumed_session_accepts_buffered_puback_and_commits() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (ack_sent_tx, ack_sent_rx) = oneshot::channel();
        let (committed_tx, committed_rx) = oneshot::channel();
        let broker = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await?;
            anyhow::ensure!(read_packet(&mut first).await?.0 == 0x10, "expected CONNECT");
            first.write_all(&[0x20, 2, 0, 0]).await?;
            let (id, _) = read_publication(&mut first).await?;
            acknowledge(&mut first, id).await?;
            drop(first);
            let _ = ack_sent_tx.send(id);

            let (mut second, _) = listener.accept().await?;
            anyhow::ensure!(
                read_packet(&mut second).await?.0 == 0x10,
                "expected CONNECT"
            );
            second.write_all(&[0x20, 2, 1, 0]).await?;
            committed_rx.await?;
            anyhow::Ok(())
        });

        let dir = tempfile::tempdir()?;
        let (wal, sub) = Wal::open_output(WalOptions {
            dir: dir.path().to_owned(),
            max_bytes: 128 * 1024 * 1024,
            segment_bytes: 1024 * 1024,
            queue_capacity: 16,
        })
        .await?;
        let event = WalEvent {
            sink_target: Some("events".to_owned()),
            topic: "source".to_owned(),
            ts_ms: 1,
            payload: "saved".to_owned(),
        };
        wal.append_durable(event.clone())
            .await
            .map_err(|error| anyhow::anyhow!("WAL append failed: {error:?}"))?;
        let output = OutputOperation::new(
            Arc::from("mqtt-test"),
            "mqtt",
            true,
            sub.forwarder_state(),
            wal.capacity_handle(),
        );
        let sink = Arc::new(MqttSink::new(
            &MqttConnectionConfig {
                host: "127.0.0.1".to_owned(),
                port,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            "mqtt-resumed-session-test",
        )?);
        {
            let mut client = sink.output.lock().await;
            client.active = Some(ActiveAttempt::new(std::slice::from_ref(&event)));
            client
                .client
                .publish("events", QoS::AtLeastOnce, false, "saved")
                .await?;
            client
                .active
                .as_mut()
                .unwrap()
                .window
                .as_mut()
                .unwrap()
                .enqueued = 1;
            assert!(matches!(
                client.eventloop.poll().await?,
                Event::Incoming(Incoming::ConnAck(_))
            ));
            client.generation = 1;
            let id = match client.eventloop.poll().await? {
                Event::Outgoing(Outgoing::Publish(id)) => id,
                event => anyhow::bail!("expected outgoing publication, got {event:?}"),
            };
            client
                .active
                .as_mut()
                .unwrap()
                .window
                .as_mut()
                .unwrap()
                .publish_sent(id);
            assert_eq!(ack_sent_rx.await?, id);
            // Reproduce rumqttc buffering the PUBACK before a bulk read sees EOF.
            client
                .eventloop
                .state
                .handle_incoming_packet(Incoming::PubAck(rumqttc::PubAck::new(id)))?;
            client.eventloop.clean();
        }

        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let forwarder = tokio::spawn(run_forwarder(sub, sink, 1, 100, output, shutdown_rx));
        tokio::time::timeout(Duration::from_secs(5), async {
            while read_cursor(dir.path())?.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        committed_tx
            .send(())
            .map_err(|_| anyhow::anyhow!("broker stopped before commit"))?;
        broker.await??;
        forwarder.abort();
        let _ = forwarder.await;
        drop(wal);
        Ok(())
    }

    #[test]
    fn mqtt_publish_packet_size_includes_qos1_header_and_remaining_length() {
        assert_eq!(mqtt_publish_packet_size(1, 0), Some(7));
        assert_eq!(mqtt_publish_packet_size(128, 0), Some(135));
        assert_eq!(mqtt_publish_packet_size(0, 0), None);
        assert_eq!(mqtt_publish_packet_size(1, usize::MAX), None);
    }

    #[test]
    fn mqtt_encoder_applies_the_packet_limit_to_the_saved_target_and_payload_bound() {
        let encoder = MqttJsonEncoder;
        let max_payload = MQTT_OUTPUT_MAX_PACKET_BYTES - 9;

        assert!(encoder.validate_output("t", max_payload).is_ok());
        assert!(encoder.validate_output("t", max_payload + 1).is_err());
        assert!(encoder.validate_output("bad/+", 1).is_err());
    }

    #[test]
    fn mqtt_fresh_window_ignores_stale_ack_until_new_publish() {
        let mut window = AckWindow::new(1);
        window.puback(41);
        assert!(!window.complete());

        window.publish_sent(41);
        window.puback(41);
        assert!(window.complete());
    }

    #[test]
    fn mqtt_ack_window_requires_every_windowed_publish_to_be_confirmed() {
        let mut window = AckWindow::new(2);
        window.publish_sent(7);
        window.publish_sent(8);
        window.puback(8);
        assert!(!window.complete());

        window.puback(7);
        assert!(window.complete());
    }

    #[test]
    fn mqtt_attempt_retains_only_one_bounded_window() {
        let batch: Vec<_> = (0..1000)
            .map(|sequence| WalEvent {
                sink_target: Some("events".to_owned()),
                topic: format!("home/device/{sequence}"),
                ts_ms: sequence,
                payload: format!("{{\"sequence\":{sequence}}}"),
            })
            .collect();

        let attempt = ActiveAttempt::new(&batch);

        assert_eq!(attempt.publications.len(), MQTT_OUTPUT_WINDOW);
    }
}
