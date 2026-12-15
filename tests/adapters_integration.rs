use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process,
    process::Command,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, ensure, Context, Result};
use serde_json::{json, Value};
use smarthome_ingest::{
    config::sinks::{IotdbConnectionConfig, RedisConnectionConfig, SinkBackend},
    infrastructure::{
        operations::OutputOperation,
        sink::{build_output, Encoder, Sink},
        wal::{
            cursor::read_cursor,
            forwarder::run_forwarder,
            segment::{list_segments, segment_path},
            types::{WalEvent, WalOptions},
            wal::Wal,
        },
    },
    model::messages::telemetry::{TelemetryRecord, TelemetryValue},
};
use tokio::{sync::watch, task::JoinHandle};

#[cfg(feature = "kafka")]
use smarthome_ingest::{
    config::{KafkaConnectionConfig, KafkaSecurityProtocol},
    infrastructure::sink::json::JsonEventEncoder,
};

#[cfg(feature = "kafka")]
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{Consumer, StreamConsumer},
    message::{BorrowedMessage, Message},
    ClientConfig,
};

const IOTDB_USERNAME: &str = "root";
const IOTDB_PASSWORD: &str = "root";
const REDIS_PASSWORD: &str = "synthetic-redis-it-password";

#[test]
#[ignore = "requires the Docker Compose CLI"]
fn test_adapter_compose_services_are_opt_in_and_have_healthchecks() -> Result<()> {
    let default = render_adapter_compose(None)?;
    ensure!(
        default["services"]
            .as_object()
            .context("default services")?
            .is_empty(),
        "adapter services must not start without an explicit profile"
    );
    for (service, profile) in [("redis", "redis"), ("kafka", "kafka"), ("iotdb", "iotdb")] {
        let compose = render_adapter_compose(Some(profile))?;
        let services = compose["services"]
            .as_object()
            .context("profile services")?;
        ensure!(
            services.len() == 1 && services.contains_key(service),
            "{profile} must select only {service}"
        );
        let config = &compose["services"][service];
        ensure!(
            config["profiles"] == json!([profile]),
            "{service} must be isolated behind its own optional profile"
        );
        ensure!(
            config["healthcheck"].is_object(),
            "{service} must declare a Compose readiness probe"
        );
    }
    Ok(())
}

fn render_adapter_compose(profile: Option<&str>) -> Result<Value> {
    let compose_file =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compose.adapters.yaml");
    let mut command = Command::new("docker");
    command
        .args(["compose", "-f"])
        .arg(compose_file)
        .args(["-p", "ingest-adapters-profile-test"]);
    if let Some(profile) = profile {
        command.args(["--profile", profile]);
    }
    command
        .args(["config", "--format", "json"])
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    let output = command.output()?;
    ensure!(
        output.stdout.len() <= 64 * 1024 && output.stderr.len() <= 64 * 1024,
        "Compose render output exceeded its bound"
    );
    ensure!(
        output.status.success(),
        "Compose render failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn unique_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    format!("{}-{nanos}", process::id())
}

fn telemetry_record(device_id: &str) -> TelemetryRecord {
    TelemetryRecord {
        route_id: "adapter-integration".to_owned(),
        device_id: device_id.to_owned(),
        measurement: "telemetry".to_owned(),
        timestamp_ms: 1_700_000_000_123,
        tags: BTreeMap::from([
            ("device_id".to_owned(), device_id.to_owned()),
            ("house".to_owned(), "integration".to_owned()),
            ("room".to_owned(), "lab".to_owned()),
        ]),
        fields: BTreeMap::from([("temperature_c".to_owned(), TelemetryValue::Float(21.5))]),
        source_topic: "integration/telemetry".to_owned(),
        retained: None,
    }
}

fn prepare_event(
    encoder: &dyn Encoder,
    record: &TelemetryRecord,
    target: &str,
) -> Result<WalEvent> {
    encoder.validate(record)?;
    let size_bound = encoder.encoded_size_upper_bound_for_output(record, target);
    encoder.validate_output(target, size_bound)?;

    let mut payload = String::new();
    encoder.encode_output(record, target, &mut payload)?;
    ensure!(
        payload.len() <= size_bound,
        "prepared payload exceeded encoder size bound"
    );

    Ok(WalEvent {
        sink_target: Some(target.to_owned()),
        topic: record.source_topic.clone(),
        ts_ms: record.timestamp_ms,
        payload,
    })
}

fn assert_json_record(payload: &str, record: &TelemetryRecord) -> Result<()> {
    let saved: Value = serde_json::from_str(payload)?;
    ensure!(saved["version"] == 1, "unexpected JSON event version");
    ensure!(saved["route_id"] == record.route_id, "route ID changed");
    ensure!(saved["device_id"] == record.device_id, "device ID changed");
    ensure!(
        saved["measurement"] == record.measurement,
        "measurement changed"
    );
    ensure!(
        saved["timestamp_ms"] == record.timestamp_ms,
        "timestamp changed"
    );
    ensure!(
        saved["tags"] == serde_json::to_value(&record.tags)?,
        "telemetry tags changed"
    );
    ensure!(
        saved["fields"]["temperature_c"] == json!({"type": "float", "value": 21.5}),
        "telemetry fields changed"
    );
    ensure!(
        saved["source_topic"] == record.source_topic,
        "source topic changed"
    );
    Ok(())
}

fn pending_wal_bytes(dir: &Path) -> Result<u64> {
    let cursor = read_cursor(dir)?;
    let segments = list_segments(dir)?;
    if let Some(cursor) = cursor {
        ensure!(
            segments.binary_search(&cursor.segment_id).is_ok(),
            "WAL cursor points to a missing segment"
        );
    }

    segments.into_iter().try_fold(0u64, |pending, id| {
        let length = fs::metadata(segment_path(dir, id))?.len();
        let committed = match cursor {
            Some(cursor) if id < cursor.segment_id => length,
            Some(cursor) if id == cursor.segment_id => cursor.byte_offset,
            _ => 0,
        };
        ensure!(committed <= length, "WAL cursor exceeds its segment");
        pending
            .checked_add(length - committed)
            .context("pending WAL byte count overflow")
    })
}

async fn start_wal_forwarder(
    dir: &Path,
    backend: &'static str,
    sink: Arc<dyn Sink>,
    event: WalEvent,
) -> Result<(Wal, watch::Sender<bool>, JoinHandle<Result<()>>)> {
    let (wal, subscription) = Wal::open_output(WalOptions {
        dir: dir.to_path_buf(),
        max_bytes: 128 * 1024 * 1024,
        segment_bytes: 1024 * 1024,
        queue_capacity: 16,
    })
    .await?;
    wal.append_durable(event)
        .await
        .map_err(|error| anyhow!("WAL append failed: {error:?}"))?;

    let output = OutputOperation::new(
        Arc::from("adapter-integration"),
        backend,
        true,
        subscription.forwarder_state(),
        wal.capacity_handle(),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let forwarder = tokio::spawn(run_forwarder(
        subscription,
        sink,
        1,
        100,
        output,
        shutdown_rx,
    ));
    Ok((wal, shutdown_tx, forwarder))
}

async fn wait_for_wal_commit(dir: &Path, timeout: Duration) -> Result<()> {
    tokio::time::timeout(timeout, async {
        loop {
            if read_cursor(dir)?.is_some() && pending_wal_bytes(dir)? == 0 {
                return Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("output WAL cursor did not reach the durable head")??;
    Ok(())
}

async fn stop_wal_forwarder(
    wal: Wal,
    shutdown_tx: watch::Sender<bool>,
    forwarder: JoinHandle<Result<()>>,
) -> Result<()> {
    shutdown_tx
        .send(true)
        .map_err(|error| anyhow!("forwarder shutdown channel closed: {error}"))?;
    drop(wal);
    tokio::time::timeout(Duration::from_secs(5), forwarder)
        .await
        .context("output WAL forwarder did not stop")???;
    Ok(())
}

fn host_port(variable: &str, default: &str) -> String {
    std::env::var(variable).unwrap_or_else(|_| default.to_owned())
}

fn host_name(variable: &str) -> String {
    std::env::var(variable).unwrap_or_else(|_| "127.0.0.1".to_owned())
}

fn adapter_compose_action(args: &[&str]) -> Result<()> {
    let project = std::env::var("INGEST_ADAPTERS_PROJECT")
        .context("INGEST_ADAPTERS_PROJECT must select the isolated adapter stack")?;
    let compose_file =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compose.adapters.yaml");
    let status = Command::new("docker")
        .args(["compose", "-f"])
        .arg(compose_file)
        .arg("-p")
        .arg(project)
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()?;
    ensure!(status.success(), "docker compose adapter action failed");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis from tests/compose.adapters.yaml"]
async fn redis_streams_store_prepared_wal_event() -> Result<()> {
    let port = host_port("INGEST_IT_REDIS_PORT", "16379");
    let host = host_name("INGEST_IT_REDIS_HOST");
    let url = reqwest::Url::parse(&format!("redis://{host}:{port}/0"))?;
    let (encoder, sink) = build_output(&SinkBackend::Redis {
        connection: RedisConnectionConfig {
            url: url.clone(),
            username: None,
            password: Some(REDIS_PASSWORD.to_owned().into()),
        },
    })?;
    let target = format!("ingest-it:{}", unique_id());
    let record = telemetry_record(&format!("sensor-{}", unique_id()));
    let event = prepare_event(encoder.as_ref(), &record, &target)?;
    let dir = tempfile::tempdir()?;
    let (wal, shutdown, forwarder) =
        start_wal_forwarder(dir.path(), "redis", sink, event.clone()).await?;
    ensure!(pending_wal_bytes(dir.path())? > 0, "append must be pending");
    wait_for_wal_commit(dir.path(), Duration::from_secs(30)).await?;
    ensure!(
        read_cursor(dir.path())?.is_some(),
        "Redis write did not advance the WAL cursor"
    );
    ensure!(
        pending_wal_bytes(dir.path())? == 0,
        "Redis commit left pending WAL bytes"
    );

    let client = redis::Client::open(format!("redis://:{REDIS_PASSWORD}@{host}:{port}/0"))?;
    let mut connection = client.get_multiplexed_async_connection().await?;
    let entries: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE")
        .arg(&target)
        .arg("-")
        .arg("+")
        .query_async(&mut connection)
        .await?;
    ensure!(entries.len() == 1, "expected one Redis stream entry");
    let saved_payload = entries[0]
        .1
        .iter()
        .find(|(key, _)| key == "payload")
        .map(|(_, value)| value)
        .context("Redis stream entry did not contain its payload")?;
    ensure!(saved_payload == &event.payload, "Redis payload changed");
    assert_json_record(saved_payload, &record)?;

    stop_wal_forwarder(wal, shutdown, forwarder).await?;
    let _: u64 = redis::cmd("DEL")
        .arg(&target)
        .query_async(&mut connection)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis from tests/compose.adapters.yaml"]
async fn redis_wrong_type_retains_the_prepared_event_for_replay() -> Result<()> {
    let port = host_port("INGEST_IT_REDIS_PORT", "16379");
    let host = host_name("INGEST_IT_REDIS_HOST");
    let url = reqwest::Url::parse(&format!("redis://{host}:{port}/0"))?;
    let (encoder, sink) = build_output(&SinkBackend::Redis {
        connection: RedisConnectionConfig {
            url: url.clone(),
            username: None,
            password: Some(REDIS_PASSWORD.to_owned().into()),
        },
    })?;
    let target = format!("ingest-it:{}", unique_id());
    let record = telemetry_record(&format!("sensor-{}", unique_id()));
    let event = prepare_event(encoder.as_ref(), &record, &target)?;
    let client = redis::Client::open(format!("redis://:{REDIS_PASSWORD}@{host}:{port}/0"))?;
    let mut connection = client.get_multiplexed_async_connection().await?;
    let _: String = redis::cmd("SET")
        .arg(&target)
        .arg("not-a-stream")
        .query_async(&mut connection)
        .await?;

    let dir = tempfile::tempdir()?;
    let (wal, shutdown, forwarder) =
        start_wal_forwarder(dir.path(), "redis", sink, event.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure!(
        read_cursor(dir.path())?.is_none(),
        "Redis wrong-key-type error advanced the WAL cursor"
    );
    ensure!(
        pending_wal_bytes(dir.path())? > 0,
        "Redis wrong-key-type error lost pending WAL bytes"
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&target)
        .query_async(&mut connection)
        .await?;
    wait_for_wal_commit(dir.path(), Duration::from_secs(30)).await?;

    let entries: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE")
        .arg(&target)
        .arg("-")
        .arg("+")
        .query_async(&mut connection)
        .await?;
    ensure!(
        entries.len() == 1,
        "expected one recovered Redis stream entry"
    );
    let saved_payload = entries[0]
        .1
        .iter()
        .find(|(key, _)| key == "payload")
        .map(|(_, value)| value)
        .context("Redis replay did not contain its payload")?;
    ensure!(
        saved_payload == &event.payload,
        "Redis replay changed the payload"
    );
    assert_json_record(saved_payload, &record)?;

    stop_wal_forwarder(wal, shutdown, forwarder).await?;
    let _: u64 = redis::cmd("DEL")
        .arg(&target)
        .query_async(&mut connection)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Redis from tests/compose.adapters.yaml"]
async fn redis_broker_outage_retains_the_batch_until_recovery() -> Result<()> {
    let port = host_port("INGEST_IT_REDIS_PORT", "16379");
    let host = host_name("INGEST_IT_REDIS_HOST");
    let url = reqwest::Url::parse(&format!("redis://{host}:{port}/0"))?;
    let (encoder, sink) = build_output(&SinkBackend::Redis {
        connection: RedisConnectionConfig {
            url: url.clone(),
            username: None,
            password: Some(REDIS_PASSWORD.to_owned().into()),
        },
    })?;
    let target = format!("ingest-it:{}", unique_id());
    let record = telemetry_record(&format!("sensor-{}", unique_id()));
    let event = prepare_event(encoder.as_ref(), &record, &target)?;

    adapter_compose_action(&["stop", "redis"])?;
    let dir = tempfile::tempdir()?;
    let (wal, shutdown, forwarder) =
        start_wal_forwarder(dir.path(), "redis", sink, event.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure!(
        read_cursor(dir.path())?.is_none(),
        "Redis outage advanced the WAL cursor"
    );
    ensure!(
        pending_wal_bytes(dir.path())? > 0,
        "Redis outage lost pending WAL bytes"
    );
    ensure!(
        !forwarder.is_finished(),
        "Redis forwarder exited during outage"
    );
    adapter_compose_action(&["up", "-d", "--wait", "--wait-timeout", "240", "redis"])?;
    wait_for_wal_commit(dir.path(), Duration::from_secs(60)).await?;

    let client = redis::Client::open(format!("redis://:{REDIS_PASSWORD}@{host}:{port}/0"))?;
    let mut connection = client.get_multiplexed_async_connection().await?;
    let entries: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE")
        .arg(&target)
        .arg("-")
        .arg("+")
        .query_async(&mut connection)
        .await?;
    ensure!(
        entries.len() == 1,
        "expected one recovered Redis stream entry"
    );
    let saved_payload = entries[0]
        .1
        .iter()
        .find(|(key, _)| key == "payload")
        .map(|(_, value)| value)
        .context("Redis recovery did not contain its payload")?;
    ensure!(
        saved_payload == &event.payload,
        "Redis recovery changed the payload"
    );
    assert_json_record(saved_payload, &record)?;

    stop_wal_forwarder(wal, shutdown, forwarder).await?;
    let _: u64 = redis::cmd("DEL")
        .arg(&target)
        .query_async(&mut connection)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires IoTDB from tests/compose.adapters.yaml"]
async fn iotdb_table_rest_stores_prepared_wal_event() -> Result<()> {
    let port = host_port("INGEST_IT_IOTDB_PORT", "18080");
    let host = host_name("INGEST_IT_IOTDB_HOST");
    let base_url = format!("https://{host}:{port}");
    let tls_ca_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/broker/tls-ca.pem");
    let ca_pem = std::fs::read(&tls_ca_path)?;
    let ca = reqwest::Certificate::from_pem(&ca_pem)?;
    let client = reqwest::Client::builder()
        .add_root_certificate(ca)
        .build()?;
    wait_for_iotdb(&client, &base_url).await?;

    let id = unique_id().replace('-', "_");
    let database = format!("ingest_it_{id}");
    let device_id = format!("sensor_{id}");
    iotdb_non_query(
        &client,
        &base_url,
        "",
        &format!("CREATE DATABASE {database}"),
    )
    .await?;
    iotdb_non_query(
        &client,
        &base_url,
        &database,
        "CREATE TABLE telemetry (time TIMESTAMP TIME, device_id STRING TAG, house STRING TAG, room STRING TAG, temperature_c DOUBLE FIELD)",
    )
    .await?;

    let (encoder, sink) = build_output(&SinkBackend::Iotdb {
        connection: IotdbConnectionConfig {
            url: reqwest::Url::parse(&base_url)?,
            database: database.clone(),
            tls_ca_path: Some(tls_ca_path),
            username: Some(IOTDB_USERNAME.to_owned().into()),
            password: Some(IOTDB_PASSWORD.to_owned().into()),
        },
    })?;
    let target = "telemetry";
    let record = telemetry_record(&device_id);
    let event = prepare_event(encoder.as_ref(), &record, target)?;

    adapter_compose_action(&["stop", "iotdb"])?;
    let dir = tempfile::tempdir()?;
    let (wal, shutdown, forwarder) = start_wal_forwarder(dir.path(), "iotdb", sink, event).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure!(
        read_cursor(dir.path())?.is_none(),
        "IoTDB outage advanced the WAL cursor"
    );
    ensure!(
        pending_wal_bytes(dir.path())? > 0,
        "IoTDB outage lost pending WAL bytes"
    );
    ensure!(
        !forwarder.is_finished(),
        "IoTDB forwarder exited during outage"
    );
    adapter_compose_action(&["up", "-d", "--wait", "--wait-timeout", "240", "iotdb"])?;
    wait_for_iotdb(&client, &base_url).await?;
    wait_for_wal_commit(dir.path(), Duration::from_secs(60)).await?;

    let response: Value = client
        .post(format!("{base_url}/rest/table/v1/query"))
        .basic_auth(IOTDB_USERNAME, Some(IOTDB_PASSWORD))
        .json(&json!({
            "database": database,
            "sql": format!("SELECT time, device_id, house, room, temperature_c FROM telemetry WHERE device_id = '{device_id}'"),
            "row_limit": 10
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let values = response["values"]
        .as_array()
        .context("IoTDB query response did not contain rows")?;
    ensure!(
        values.len() == 1,
        "expected one IoTDB row for the prepared record"
    );
    let columns = values[0]
        .as_array()
        .context("IoTDB query row is not an array")?;
    ensure!(
        columns.first() == Some(&json!(record.timestamp_ms))
            && columns.get(1) == Some(&Value::String(device_id))
            && columns.get(2) == Some(&Value::String("integration".to_owned()))
            && columns.get(3) == Some(&Value::String("lab".to_owned()))
            && columns.get(4) == Some(&json!(21.5)),
        "IoTDB row fields or timestamp differ from the prepared record"
    );
    ensure!(
        read_cursor(dir.path())?.is_some() && pending_wal_bytes(dir.path())? == 0,
        "IoTDB acceptance did not settle the output WAL"
    );

    stop_wal_forwarder(wal, shutdown, forwarder).await?;
    iotdb_non_query(&client, &base_url, "", &format!("DROP DATABASE {database}")).await?;
    Ok(())
}

async fn wait_for_iotdb(client: &reqwest::Client, base_url: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let last_error = match client.get(format!("{base_url}/ping")).send().await {
            Ok(response) if response.status().is_success() => {
                match response.json::<Value>().await {
                    Ok(body) if body["code"] == 200 => return Ok(()),
                    Ok(body) => anyhow!("IoTDB ping returned {body}"),
                    Err(error) => error.into(),
                }
            }
            Ok(response) => anyhow!("IoTDB ping returned HTTP {}", response.status()),
            Err(error) => error.into(),
        };
        if Instant::now() >= deadline {
            return Err(last_error);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn iotdb_non_query(
    client: &reqwest::Client,
    base_url: &str,
    database: &str,
    sql: &str,
) -> Result<()> {
    let response: Value = client
        .post(format!("{base_url}/rest/table/v1/nonQuery"))
        .basic_auth(IOTDB_USERNAME, Some(IOTDB_PASSWORD))
        .json(&json!({"database": database, "sql": sql}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        response["code"] == 200,
        "IoTDB rejected test setup statement: {response}"
    );
    Ok(())
}

#[cfg(feature = "kafka")]
async fn create_kafka_topic(bootstrap_servers: &str, topic: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .create()?;
    for result in admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await?
    {
        result.map_err(|(topic, error)| anyhow!("creating Kafka topic {topic}: {error}"))?;
    }
    Ok(())
}

#[cfg(feature = "kafka")]
async fn receive_kafka(consumer: &StreamConsumer) -> Result<BorrowedMessage<'_>> {
    Ok(tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match consumer.recv().await {
                Err(rdkafka::error::KafkaError::MessageConsumption(
                    rdkafka::error::RDKafkaErrorCode::BrokerTransportFailure
                    | rdkafka::error::RDKafkaErrorCode::AllBrokersDown,
                )) => continue,
                result => break result,
            }
        }
    })
    .await??)
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn kafka_receive_waits_for_broker_recovery() -> Result<()> {
    use rdkafka::{
        mocking::MockCluster,
        producer::{FutureProducer, FutureRecord},
        Offset, TopicPartitionList,
    };

    let cluster = MockCluster::new(1)?;
    cluster.create_topic("recovery", 1, 1)?;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .create()?;
    producer
        .send(
            FutureRecord::to("recovery").payload("saved").key("device"),
            Duration::from_secs(5),
        )
        .await
        .map_err(|(error, _)| error)?;
    cluster.broker_down(-1)?;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "recovery-test")
        .create()?;
    let mut partitions = TopicPartitionList::new();
    partitions.add_partition_offset("recovery", 0, Offset::Beginning)?;
    consumer.assign(&partitions)?;

    let recovery = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        cluster.broker_up(-1)
    };
    let (message, restored) = tokio::join!(receive_kafka(&consumer), recovery);
    restored?;
    assert_eq!(message?.payload(), Some(b"saved".as_slice()));
    Ok(())
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires Kafka from tests/compose.adapters.yaml"]
async fn kafka_publishes_prepared_wal_event_and_delivery_key() -> Result<()> {
    let port = host_port("INGEST_IT_KAFKA_PORT", "19092");
    let host = host_name("INGEST_IT_KAFKA_HOST");
    let bootstrap_servers = format!("{host}:{port}");
    let id = unique_id();
    let target = format!("ingest-it-{id}");
    let record = telemetry_record(&format!("sensor-{id}"));
    let (encoder, sink) = build_output(&SinkBackend::Kafka {
        connection: KafkaConnectionConfig {
            bootstrap_servers: bootstrap_servers.clone(),
            security_protocol: KafkaSecurityProtocol::Plaintext,
            sasl_mechanism: None,
            username: None,
            password: None,
            tls_ca_path: None,
        },
        client_id: format!("ingest-it-{id}"),
    })?;
    let event = prepare_event(encoder.as_ref(), &record, &target)?;
    let mut expected_value = String::new();
    JsonEventEncoder.encode(&record, &mut expected_value)?;
    create_kafka_topic(&bootstrap_servers, &target).await?;

    adapter_compose_action(&["stop", "kafka"])?;
    let dir = tempfile::tempdir()?;
    let (wal, shutdown, forwarder) =
        start_wal_forwarder(dir.path(), "kafka", sink, event.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure!(
        read_cursor(dir.path())?.is_none(),
        "Kafka outage advanced the WAL cursor"
    );
    ensure!(
        pending_wal_bytes(dir.path())? > 0,
        "Kafka outage lost pending WAL bytes"
    );
    ensure!(
        !forwarder.is_finished(),
        "Kafka forwarder exited during outage"
    );
    adapter_compose_action(&["up", "-d", "--wait", "--wait-timeout", "240", "kafka"])?;
    wait_for_wal_commit(dir.path(), Duration::from_secs(180)).await?;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("group.id", format!("ingest-it-{id}"))
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&[&target])?;

    let message = receive_kafka(&consumer).await?;
    ensure!(
        message.topic() == target,
        "Kafka delivered to the wrong topic"
    );
    ensure!(
        message.key() == Some(record.device_id.as_bytes()),
        "Kafka message key did not match the saved device identity"
    );
    ensure!(
        message.payload() == Some(expected_value.as_bytes()),
        "Kafka message did not match the prepared WAL payload"
    );
    assert_json_record(
        std::str::from_utf8(message.payload().context("Kafka payload missing")?)?,
        &record,
    )?;
    ensure!(
        pending_wal_bytes(dir.path())? == 0,
        "Kafka delivery left pending WAL bytes"
    );

    stop_wal_forwarder(wal, shutdown, forwarder).await?;
    // librdkafka's destroy waits for every fetched message to be released.
    drop(message);
    drop(consumer);
    Ok(())
}
