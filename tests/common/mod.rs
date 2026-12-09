#![allow(dead_code)]

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use rumqttc::{AsyncClient, MqttOptions};
use tempfile::TempDir;

use smarthome_ingest::{
    config::{
        routes,
        sinks::{NamedSink, SinkBackend},
    },
    infrastructure::{
        cache::state::CacheState,
        operations::{ForwarderState, Operations, OutputOperation},
        quarantine::Quarantine,
        router::RouteSet,
        sink::{influx::InfluxEncoder, Encoder, Sink},
        source::{mqtt::MqttDlqPublisher, DlqPublisher},
        wal::{
            forwarder::run_forwarder,
            subscription::WalSubscription,
            types::{WalEvent, WalOptions},
            wal::Wal,
        },
    },
    pipeline::{
        runner::PipelineRunner,
        stages::{
            cache_update::CacheUpdateStage, decode::DecodeStage, dlq::DlqPublishStage,
            observe::ObserveStage, persist::PersistStage, telemetry_mapping::TelemetryMappingStage,
            validate_output::ValidateOutputStage, validate_raw::ValidateRawStage,
        },
    },
};

/// Builds operational snapshots for HTTP fixtures without starting external services.
pub fn http_operations(
    ready: Arc<std::sync::atomic::AtomicBool>,
    forwarder_alive: bool,
    wal: Arc<smarthome_ingest::infrastructure::wal::capacity::Capacity>,
    quarantine: Arc<smarthome_ingest::infrastructure::wal::capacity::Capacity>,
) -> Arc<Operations> {
    let forwarder = Arc::new(ForwarderState::default());
    forwarder
        .liveness_handle()
        .store(forwarder_alive, std::sync::atomic::Ordering::Relaxed);
    let operations = Arc::new(Operations::new(
        ready,
        vec![OutputOperation::new(
            Arc::from("history"),
            "influx",
            true,
            forwarder,
            wal,
        )],
        quarantine,
    ));
    operations.update_admission(1, 1, 0);
    operations
}

/// A client whose internal eventloop is dropped so that publish fails gracefully.
/// The DLQ stage handles the send error with a warning log and returns Ok(Stop).
pub fn dlq_client() -> AsyncClient {
    let opts = MqttOptions::new("test-ingest-dlq", "localhost", 1883);
    let (client, _ev) = AsyncClient::new(opts, 10);
    client
}

/// An `Arc<dyn DlqPublisher>` wrapping [`dlq_client`], for building pipelines
/// against the trait-based DLQ seam instead of a raw MQTT client.
pub fn dlq_publisher() -> Arc<dyn DlqPublisher> {
    Arc::new(MqttDlqPublisher::new(dlq_client()))
}

/// Opens a fresh WAL backed by a temporary directory.
///
/// The returned `TempDir` must be kept alive for the lifetime of the test —
/// dropping it deletes the WAL segments on disk.
pub async fn open_temp_wal() -> (Arc<Wal>, WalSubscription, TempDir) {
    let tmp = tempfile::tempdir().expect("create temp WAL dir");
    let (wal, sub) = Wal::open(WalOptions {
        dir: tmp.path().to_path_buf(),
        max_bytes: 128 * 1024 * 1024,
        segment_bytes: 1024 * 1024,
        queue_capacity: 1_000,
    })
    .await
    .expect("open WAL");
    (Arc::new(wal), sub, tmp)
}

/// An `Arc<dyn Encoder>` wrapping [`InfluxEncoder`], for building pipelines
/// against the trait-based encoding seam instead of a raw sink-specific call.
pub fn influx_encoder() -> Arc<dyn Encoder> {
    Arc::new(InfluxEncoder)
}

pub fn compile_routes(bundle: routes::RouteBundle, dlq_topic: &str) -> anyhow::Result<RouteSet> {
    let sink_ids: BTreeSet<_> = bundle
        .routes
        .iter()
        .flat_map(|route| route.outputs.iter().map(|output| output.sink.clone()))
        .collect();
    let url = reqwest::Url::parse("http://localhost:8086")?;
    let sinks: Vec<_> = sink_ids
        .into_iter()
        .map(|id| NamedSink {
            id,
            wal_max_bytes: 16 * 1024 * 1024,
            backend: SinkBackend::Influx {
                url: url.clone(),
                org: "fixture".to_owned(),
                token: "fixture-token".to_owned().into(),
            },
        })
        .collect();
    RouteSet::compile(bundle, dlq_topic, &sinks)
}

pub fn run_forwarder_for_test(
    sub: WalSubscription,
    sink: Arc<dyn Sink>,
    batch_size: usize,
    flush_interval_ms: u64,
    wal: &Wal,
) -> impl Future<Output = anyhow::Result<()>> + Send + 'static {
    let output = OutputOperation::new(
        Arc::from("test"),
        "influx",
        true,
        sub.forwarder_state(),
        wal.capacity_handle(),
    );
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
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

/// Builds the full ingest pipeline persisting to a temporary WAL.
///
/// Returns the runner, the WAL subscription (to assert on persisted events),
/// the cache state, and the backing `TempDir` (keep alive for the test).
pub async fn build_pipeline() -> (PipelineRunner, WalSubscription, CacheState, TempDir) {
    let routes_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/routes.json");
    let routes = Arc::new(
        compile_routes(
            routes::load(routes_path).expect("load configured routes"),
            "smarthome/_dlq/ingest",
        )
        .expect("compile configured routes"),
    );
    build_pipeline_with_routes(routes).await
}

pub async fn build_pipeline_with_routes(
    routes: Arc<RouteSet>,
) -> (PipelineRunner, WalSubscription, CacheState, TempDir) {
    build_pipeline_with_routes_and_encoder(routes, influx_encoder()).await
}

pub async fn build_pipeline_with_routes_and_encoder(
    routes: Arc<RouteSet>,
    encoder: Arc<dyn Encoder>,
) -> (PipelineRunner, WalSubscription, CacheState, TempDir) {
    let cache = CacheState::new(60_000, 64);
    let (wal, sub, tmp) = open_temp_wal().await;
    let (quarantine, quarantine_subscription) = Quarantine::open(WalOptions {
        dir: tmp.path().join("quarantine"),
        max_bytes: 16 * 1024 * 1024,
        segment_bytes: 1024 * 1024,
        queue_capacity: 1_000,
    })
    .await
    .expect("open quarantine journal");
    drop(quarantine_subscription);

    let pipeline = PipelineRunner::new()
        .add_stage(DecodeStage::new())
        .add_stage(ValidateRawStage::new(routes))
        .add_stage(TelemetryMappingStage::new())
        .add_stage(ValidateOutputStage::new(vec![encoder]))
        .add_stage(CacheUpdateStage::new(cache.clone()))
        .add_stage(PersistStage::new(vec![wal]))
        .add_stage(ObserveStage::new())
        .with_failure_stage(DlqPublishStage::new(
            dlq_publisher(),
            "smarthome/_dlq/ingest",
            Arc::new(quarantine),
        ));

    (pipeline, sub, cache, tmp)
}

/// Pulls the next persisted event from the WAL, returning `None` if none
/// arrives within `ms` milliseconds (used to assert "nothing was persisted").
pub async fn recv_event(sub: &mut WalSubscription, ms: u64) -> Option<WalEvent> {
    match tokio::time::timeout(Duration::from_millis(ms), sub.next()).await {
        Ok(Ok(Some(entry))) => Some(entry.event),
        Ok(Ok(None)) | Err(_) => None,
        Ok(Err(error)) => panic!("WAL subscription failed: {error:#}"),
    }
}

pub fn valid_sensor_payload(device_id: &str) -> Vec<u8> {
    serde_json::json!({
        "device_id": device_id,
        "device_class": "esp32p4-bme680",
        "fw_version": "1.0.0",
        "time_ms": 1_700_000_000_000_i64,
        "time_iso": "2023-11-14T22:13:20Z",
        "time_valid": true,
        "data": {
            "temp_c": 22.5,
            "rel_hum_perc": 45.0,
            "pressure_hpa": 1013.25,
            "gas_ohm": 50_000.0,
            "altitude_m": 500.0
        }
    })
    .to_string()
    .into_bytes()
}

pub fn valid_shelly_payload() -> Vec<u8> {
    serde_json::json!({
        "id": 0, "output": true, "apower": 92.0, "voltage": 230.0,
        "freq": 50.0, "current": 0.5, "aenergy": {"total": 1234.5},
        "ret_aenergy": {"total": 12.5}, "temperature": {"tC": 35.0}
    })
    .to_string()
    .into_bytes()
}

pub fn valid_status_payload(device_id: &str) -> Vec<u8> {
    serde_json::json!({
        "device_id": device_id,
        "device_class": "esp32p4-bme680",
        "fw_version": "1.0.0",
        "ip": "192.168.1.42",
        "rssi": -65_i64,
        "time_ms": 1_700_000_000_000_i64,
        "time_iso": "2023-11-14T22:13:20Z",
        "time_valid": true,
        "uptime": 3600_i64,
        "free_mem": 200_000_i64,
        "ssid": "HomeNet"
    })
    .to_string()
    .into_bytes()
}
