use std::fmt;
use std::time::Duration;

use anyhow::{Context, Result};
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{Client, ConnectionInfo, ErrorKind, RedisError, RedisResult, RetryMethod};
use secrecy::{ExposeSecret, SecretString};
use tokio::sync::Mutex;

use crate::config::routes::validate_sink_target;
use crate::infrastructure::{
    sink::{json::JsonEventEncoder, Encoder, Sink, SinkError},
    wal::types::WalEvent,
};
use crate::model::messages::telemetry::TelemetryRecord;

const REDIS_CONNECTION_TIMEOUT: Duration = Duration::from_secs(2);
const REDIS_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const REDIS_RECONNECT_ATTEMPTS: usize = 3;
const MAX_PIPELINE_COMMANDS: usize = 64;
const MAX_PIPELINE_BYTES: usize = 1024 * 1024;

/// Encodes versioned JSON events and validates the complete bounded XADD request.
pub struct RedisEncoder;

impl Encoder for RedisEncoder {
    fn validate(&self, record: &TelemetryRecord) -> Result<()> {
        JsonEventEncoder.validate(record)
    }

    fn validate_output(&self, target: &str, encoded_size_upper_bound: usize) -> Result<()> {
        validate_sink_target(target)?;
        if xadd_resp_size(target.len(), encoded_size_upper_bound)
            .is_none_or(|size| size > MAX_PIPELINE_BYTES)
        {
            anyhow::bail!("Redis XADD command exceeds the 1 MiB request limit");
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

/// Writes saved JSON payloads to Redis Streams using bounded XADD pipelines.
///
/// The manager is deliberately not exposed through `Debug`; it contains the
/// connection information, including any separately supplied credentials.
pub struct RedisSink {
    client: Client,
    manager: Mutex<Option<ConnectionManager>>,
}

// Keep the manager out of the shared slot until the write resolves; cancellation then drops it.
struct ManagerLease<'a, T> {
    manager: Option<T>,
    slot: tokio::sync::MutexGuard<'a, Option<T>>,
}

impl<'a, T> ManagerLease<'a, T> {
    async fn take(slot: &'a Mutex<Option<T>>) -> Self {
        let mut slot = slot.lock().await;
        let manager = slot.take();
        Self { manager, slot }
    }

    fn is_none(&self) -> bool {
        self.manager.is_none()
    }

    fn as_mut(&mut self) -> Option<&mut T> {
        self.manager.as_mut()
    }

    fn set(&mut self, manager: T) {
        self.manager = Some(manager);
    }

    fn restore(mut self) {
        *self.slot = self.manager.take();
    }
}

impl fmt::Debug for RedisSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisSink")
            .field("connection", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl RedisSink {
    /// Creates a sink from an already configured Redis client.
    ///
    /// # Errors
    /// This constructor does not connect; connection errors are returned by `write`.
    pub fn new(client: Client) -> Self {
        Self {
            client,
            manager: Mutex::new(None),
        }
    }

    /// Creates a sink from credential-free connection information and separate secrets.
    ///
    /// The connection information carries the address and database selected by the
    /// URL path. Username and password override its Redis settings without embedding
    /// credentials in the URL. Callers should parse and validate the URL before
    /// passing it here.
    ///
    /// ```no_run
    /// use secrecy::SecretString;
    /// use smarthome_ingest::infrastructure::sink::redis::RedisSink;
    ///
    /// let info: redis::ConnectionInfo = "redis://redis.internal:6379/2".parse()?;
    /// let sink = RedisSink::from_connection_info(
    ///     info,
    ///     Some(SecretString::new("ingest-user".to_owned())),
    ///     Some(SecretString::new("secret-from-config".to_owned())),
    /// )?;
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    ///
    /// # Errors
    /// Returns an error if the connection information cannot create a Redis client.
    pub fn from_connection_info(
        info: ConnectionInfo,
        username: Option<SecretString>,
        password: Option<SecretString>,
    ) -> Result<Self> {
        if info.redis_settings().username().is_some() || info.redis_settings().password().is_some()
        {
            anyhow::bail!("Redis credentials must be supplied separately from connection info");
        }
        let mut settings = info.redis_settings().clone();
        if let Some(username) = username.as_ref() {
            settings = settings.set_username(username.expose_secret().as_str());
        }
        if let Some(password) = password.as_ref() {
            settings = settings.set_password(password.expose_secret().as_str());
        }
        let client = Client::open(info.set_redis_settings(settings))
            .context("Failed to build Redis client")?;
        Ok(Self::new(client))
    }

    async fn write_batch(&self, batch: &[WalEvent]) -> Result<(), SinkError> {
        if batch.is_empty() {
            return Ok(());
        }

        let target = batch[0].sink_target.as_deref().ok_or_else(|| {
            SinkError::Permanent(anyhow::anyhow!(
                "Redis output WAL event is missing its saved stream target"
            ))
        })?;
        if let Err(error) = validate_sink_target(target) {
            return Err(SinkError::Permanent(error));
        }
        if batch
            .iter()
            .any(|event| event.sink_target.as_deref() != Some(target))
        {
            return Err(SinkError::Permanent(anyhow::anyhow!(
                "mixed Redis stream targets in one batch"
            )));
        }

        let mut manager = ManagerLease::take(&self.manager).await;
        let mut start = 0;
        while start < batch.len() {
            let end = match bounded_chunk_end(batch, start, target) {
                Ok(end) => end,
                Err(error) => {
                    manager.restore();
                    return Err(error);
                }
            };
            let chunk = &batch[start..end];
            let mut pipeline = redis::Pipeline::with_capacity(chunk.len());
            for event in chunk {
                pipeline
                    .cmd("XADD")
                    .arg(target)
                    .arg("*")
                    .arg("payload")
                    .arg(event.payload.as_bytes());
            }
            pipeline.ignore_errors();

            if manager.is_none() {
                let config = ConnectionManagerConfig::new()
                    .set_connection_timeout(Some(REDIS_CONNECTION_TIMEOUT))
                    .set_response_timeout(Some(REDIS_RESPONSE_TIMEOUT))
                    .set_number_of_retries(REDIS_RECONNECT_ATTEMPTS);
                match self.client.get_connection_manager_with_config(config).await {
                    Ok(connection) => manager.set(connection),
                    Err(error) => return Err(redis_failure(error)),
                }
            }

            let Some(connection) = manager.as_mut() else {
                return Err(SinkError::Retryable(anyhow::anyhow!(
                    "Redis connection manager was not initialized"
                )));
            };
            let replies: Vec<RedisResult<String>> = match pipeline.query_async(connection).await {
                Ok(replies) => replies,
                Err(error) => {
                    if !is_transport_or_timeout(&error) {
                        manager.restore();
                    }
                    return Err(redis_failure(error));
                }
            };

            match classify_replies(&replies, chunk.len()) {
                ReplyClassification::Complete => {}
                ReplyClassification::CommandErrors {
                    first_error,
                    errors,
                } => {
                    let mut retire_manager = false;
                    let mut retryable = false;
                    for error in replies.iter().filter_map(|reply| reply.as_ref().err()) {
                        retire_manager |= is_transport_or_timeout(error);
                        retryable |= redis_error_is_retryable(error);
                    }
                    if !retire_manager {
                        manager.restore();
                    }
                    let failure = anyhow::anyhow!(
                        "Redis XADD pipeline had {errors} failed reply(s); first at index {first_error}"
                    );
                    return Err(if retryable {
                        SinkError::Retryable(failure)
                    } else {
                        SinkError::Permanent(failure)
                    });
                }
                ReplyClassification::CountMismatch { expected, received } => {
                    // A missing reply makes command outcomes ambiguous; the lease is dropped.
                    return Err(SinkError::Retryable(anyhow::anyhow!(
                        "Redis XADD pipeline expected {expected} replies, received {received}"
                    )));
                }
            }
            start = end;
        }

        manager.restore();
        Ok(())
    }
}

impl Sink for RedisSink {
    fn write<'a>(
        &'a self,
        batch: &'a [WalEvent],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), SinkError>> + Send + 'a>>
    {
        Box::pin(self.write_batch(batch))
    }
}

fn bounded_chunk_end(batch: &[WalEvent], start: usize, target: &str) -> Result<usize, SinkError> {
    let mut end = start;
    let mut pipeline_bytes = 0usize;
    while end < batch.len() && end - start < MAX_PIPELINE_COMMANDS {
        let command_bytes = xadd_resp_size(target.len(), batch[end].payload.len())
            .filter(|size| *size <= MAX_PIPELINE_BYTES)
            .ok_or_else(|| {
                SinkError::Permanent(anyhow::anyhow!(
                    "Redis XADD command exceeds the 1 MiB request limit"
                ))
            })?;
        if end > start && pipeline_bytes.saturating_add(command_bytes) > MAX_PIPELINE_BYTES {
            break;
        }
        pipeline_bytes = pipeline_bytes.saturating_add(command_bytes);
        end += 1;
    }
    Ok(end)
}

fn xadd_resp_size(target_bytes: usize, payload_bytes: usize) -> Option<usize> {
    resp_array_size(&[4, target_bytes, 1, 7, payload_bytes])
}

fn resp_array_size(argument_bytes: &[usize]) -> Option<usize> {
    let mut size = 1usize
        .checked_add(decimal_digits(argument_bytes.len()))?
        .checked_add(2)?;
    for argument_bytes in argument_bytes {
        size = size
            .checked_add(1)?
            .checked_add(decimal_digits(*argument_bytes))?
            .checked_add(2)?
            .checked_add(*argument_bytes)?
            .checked_add(2)?;
    }
    Some(size)
}

fn decimal_digits(mut value: usize) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplyClassification {
    Complete,
    CommandErrors { first_error: usize, errors: usize },
    CountMismatch { expected: usize, received: usize },
}

fn classify_replies<T, E>(
    replies: &[std::result::Result<T, E>],
    expected: usize,
) -> ReplyClassification {
    if replies.len() != expected {
        return ReplyClassification::CountMismatch {
            expected,
            received: replies.len(),
        };
    }
    let mut first_error = None;
    let mut errors = 0;
    for (index, reply) in replies.iter().enumerate() {
        if reply.is_err() {
            first_error.get_or_insert(index);
            errors += 1;
        }
    }
    match first_error {
        Some(first_error) => ReplyClassification::CommandErrors {
            first_error,
            errors,
        },
        None => ReplyClassification::Complete,
    }
}

fn is_transport_or_timeout(error: &RedisError) -> bool {
    error.is_io_error() || error.is_timeout()
}

fn redis_error_is_retryable(error: &RedisError) -> bool {
    if matches!(error.kind(), ErrorKind::AuthenticationFailed) {
        return false;
    }
    !matches!(error.retry_method(), RetryMethod::NoRetry)
}

fn redis_failure(error: RedisError) -> SinkError {
    let retryable = is_transport_or_timeout(&error) || redis_error_is_retryable(&error);
    let message = anyhow::anyhow!(
        "Redis request failed: kind={:?}, code={:?}",
        error.kind(),
        error.code()
    );
    if retryable {
        SinkError::Retryable(message)
    } else {
        SinkError::Permanent(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    #[test]
    fn xadd_resp_size_matches_the_encoded_resp_command() {
        let target = "stream-μ";
        let payload = r#"{"value":"quote \" and slash \\"}"#;
        let command = redis::cmd("XADD")
            .arg(target)
            .arg("*")
            .arg("payload")
            .arg(payload)
            .get_packed_command();

        assert_eq!(
            xadd_resp_size(target.len(), payload.len()),
            Some(command.len())
        );
    }

    #[test]
    fn xadd_resp_size_returns_none_on_arithmetic_overflow() {
        assert_eq!(xadd_resp_size(usize::MAX, 0), None);
        assert_eq!(xadd_resp_size(1, usize::MAX), None);
    }

    #[test]
    fn reply_classification_requires_every_expected_reply_to_succeed() {
        assert_eq!(
            classify_replies(&[Ok::<_, ()>(1), Ok(2)], 2),
            ReplyClassification::Complete
        );
        assert_eq!(
            classify_replies(&[Ok::<_, ()>(1), Err(())], 2),
            ReplyClassification::CommandErrors {
                first_error: 1,
                errors: 1
            }
        );
        assert_eq!(
            classify_replies(&[Ok::<_, ()>(1)], 2),
            ReplyClassification::CountMismatch {
                expected: 2,
                received: 1
            }
        );
    }

    #[test]
    fn connection_info_applies_separate_credentials_and_url_database_without_debug_leaks(
    ) -> Result<()> {
        let info: ConnectionInfo = "redis://127.0.0.1:6379/4".parse()?;
        let password = SecretString::new("test-password".to_owned());
        let sink = RedisSink::from_connection_info(
            info,
            Some(SecretString::new("test-user".to_owned())),
            Some(password),
        )?;
        let settings = sink.client.get_connection_info().redis_settings();

        assert_eq!(settings.db(), 4);
        assert_eq!(settings.username(), Some("test-user"));
        assert_eq!(settings.password(), Some("test-password"));
        let debug = format!("{sink:?}");
        assert!(!debug.contains("test-user"));
        assert!(!debug.contains("test-password"));
        Ok(())
    }

    #[test]
    fn connection_info_rejects_embedded_credentials() -> Result<()> {
        let info: ConnectionInfo =
            "redis://embedded-user:embedded-password@127.0.0.1:6379/4".parse()?;
        assert!(RedisSink::from_connection_info(info, None, None).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_pipeline_attempt_drops_its_manager_generation() {
        struct DropProbe(Arc<AtomicUsize>);

        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(Mutex::new(Some(DropProbe(drops.clone()))));
        let task_slot = slot.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let attempt = tokio::spawn(async move {
            let _manager = ManagerLease::take(&task_slot).await;
            started_tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });

        started_rx.await.unwrap();
        attempt.abort();
        let _ = attempt.await;

        assert!(slot.lock().await.is_none());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn timed_out_xadd_attempts_use_new_connections_and_ignore_old_replies() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let client = Client::open(format!("redis://{}/", listener.local_addr()?))?;
        let sink = Arc::new(RedisSink::new(client));
        let (requests_tx, mut requests_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut connection_id = 0;
            while let Ok((stream, _)) = listener.accept().await {
                connection_id += 1;
                let requests_tx = requests_tx.clone();
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.into_split();
                    let mut reader = BufReader::new(reader);
                    loop {
                        let mut line = String::new();
                        if reader
                            .read_line(&mut line)
                            .await
                            .ok()
                            .filter(|n| *n > 0)
                            .is_none()
                        {
                            break;
                        }
                        let Some(count) = line
                            .trim_end()
                            .strip_prefix('*')
                            .and_then(|n| n.parse::<usize>().ok())
                        else {
                            break;
                        };
                        let mut args = Vec::with_capacity(count);
                        for _ in 0..count {
                            line.clear();
                            if reader.read_line(&mut line).await.is_err() {
                                return;
                            }
                            let Some(len) = line
                                .trim_end()
                                .strip_prefix('$')
                                .and_then(|n| n.parse::<usize>().ok())
                            else {
                                return;
                            };
                            let mut bytes = vec![0; len + 2];
                            if reader.read_exact(&mut bytes).await.is_err() {
                                return;
                            }
                            bytes.truncate(len);
                            args.push(bytes);
                        }
                        if args
                            .first()
                            .is_some_and(|arg| arg.eq_ignore_ascii_case(b"XADD"))
                        {
                            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
                            let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
                            if requests_tx
                                .send((connection_id, reply_tx, closed_rx))
                                .is_err()
                            {
                                return;
                            }
                            let mut extra = [0; 1];
                            tokio::select! {
                                result = reader.read(&mut extra) => {
                                    let _ = closed_tx.send(matches!(result, Ok(0)));
                                    return;
                                }
                                result = reply_rx => {
                                    if result.is_err() || writer.write_all(b"$3\r\n1-0\r\n").await.is_err() {
                                        return;
                                    }
                                }
                            }
                        } else if writer.write_all(b"+OK\r\n").await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let event = WalEvent {
            sink_target: Some("stream".into()),
            topic: "topic".into(),
            ts_ms: 0,
            payload: "{}".into(),
        };
        let mut old_replies = Vec::new();
        let mut connections = Vec::new();
        for _ in 0..2 {
            let sink = sink.clone();
            let event = event.clone();
            let attempt = tokio::spawn(async move { sink.write(&[event]).await });
            let (id, reply, closed) =
                tokio::time::timeout(Duration::from_secs(3), requests_rx.recv())
                    .await?
                    .context("missing XADD")?;
            connections.push(id);
            old_replies.push(reply);
            assert!(matches!(attempt.await?, Err(SinkError::Retryable(_))));
            assert!(tokio::time::timeout(Duration::from_secs(3), closed).await??);
        }
        let attempt = tokio::spawn(async move { sink.write(&[event]).await });
        let (id, reply, _closed) = tokio::time::timeout(Duration::from_secs(3), requests_rx.recv())
            .await?
            .context("missing active XADD")?;
        connections.push(id);
        assert!(connections.windows(2).all(|pair| pair[0] != pair[1]));
        for old_reply in old_replies {
            assert!(
                old_reply.send(()).is_err(),
                "retired connection still active"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !attempt.is_finished(),
            "stale replies confirmed the active attempt"
        );
        reply
            .send(())
            .map_err(|_| anyhow::anyhow!("active connection closed"))?;
        attempt.await??;
        assert!(requests_rx.try_recv().is_err(), "unexpected queued XADD");
        server.abort();
        Ok(())
    }
}
