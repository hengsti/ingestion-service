# Tutorial: First Local Run

This tutorial starts the service locally with explicit environment variables and the shipped
route bundle. It follows one firmware sensor payload through the configured ingest path.

## Prerequisites

- Rust toolchain compatible with edition `2021`. CI uses Rust `1.87.0`.
- An MQTT broker reachable from the service.
- An InfluxDB v2 instance with an organization, the `sensors` bucket, and a write token.
  The shipped bridge-health route also targets `metrics` if you publish to that topic.
- Separate writable local storage for the named output WALs and quarantine journal.

## 1. Build and Test

From the repository root:

```bash
cargo test --all-features --locked
cargo build --release
```

## 2. Prepare Runtime Configuration

`config/routes.json` is the required v3 route manifest. It subscribes to
`smarthome/+/bme680` and `smarthome/+/status`; its bindings select explicit named outputs
and targets. Schema paths are relative to the manifest directory.

Create `./data/sinks.local.json` for a local InfluxDB endpoint. This example uses the
`history` sink referenced by the shipped routes. Create each bucket named by the route
targets and grant the configured token write access:

```json
{
  "version": 1,
  "sinks": [
    {
      "id": "history",
      "type": "influx",
      "url": "http://localhost:8086",
      "org": "smarthome",
      "token_env": "INGEST_HISTORY_TOKEN",
      "wal_max_bytes": 268435456
    }
  ]
}
```

PowerShell example:

```powershell
$env:INPUT_SOURCE="mqtt"
$env:MQTT_HOST="localhost"
$env:MQTT_PORT="1883"
$env:MQTT_CLIENT_ID="smarthome-ingest"
$env:MQTT_TOPIC_DLQ="smarthome/_dlq/ingest"
$env:INGEST_ROUTES_FILE="./config/routes.json"
$env:INGEST_SINKS_FILE="./data/sinks.local.json"
$env:INGEST_HISTORY_TOKEN="change-me"
$env:BATCH_SIZE="500"
$env:FLUSH_INTERVAL_MS="1000"
$env:WAL_DIR="./data/wal"
$env:QUARANTINE_DIR="./data/quarantine"
$env:QUARANTINE_MAX_BYTES="268435456"
$env:METRICS_BIND="0.0.0.0:9090"
$env:CACHE_BIND="0.0.0.0:8085"
$env:CACHE_TTL_MS="60000"
$env:CACHE_BUFFER="1024"
```

POSIX shell example:

```bash
export INPUT_SOURCE=mqtt
export MQTT_HOST=localhost
export MQTT_PORT=1883
export MQTT_CLIENT_ID=smarthome-ingest
export MQTT_TOPIC_DLQ='smarthome/_dlq/ingest'
export INGEST_ROUTES_FILE=./config/routes.json
export INGEST_SINKS_FILE=./data/sinks.local.json
export INGEST_HISTORY_TOKEN=change-me
export BATCH_SIZE=500
export FLUSH_INTERVAL_MS=1000
export WAL_DIR=./data/wal
export QUARANTINE_DIR=./data/quarantine
export QUARANTINE_MAX_BYTES=268435456
export METRICS_BIND=0.0.0.0:9090
export CACHE_BIND=0.0.0.0:8085
export CACHE_TTL_MS=60000
export CACHE_BUFFER=1024
```

## 3. Run the Service

```bash
cargo run --release
```

The service starts:

- The cache HTTP API on `CACHE_BIND`.
- The Prometheus endpoint on `METRICS_BIND`.
- The MQTT connection and subscriptions configured in `config/routes.json`.
- Independent output WAL writers and forwarders for the configured sinks.
- A worker pool with 2 to 8 workers, based on available CPU parallelism.

## 4. Publish a Sensor Payload

Publish this JSON at MQTT QoS 1 to `smarthome/esp32-1/bme680` (for example, use `mosquitto_pub -q 1`):

```json
{
  "device_id": "esp32-1",
  "device_class": "esp32p4-bme680",
  "fw_version": "1.0.0",
  "time_ms": 1700000000000,
  "time_iso": "2023-11-14T22:13:20Z",
  "time_valid": true,
  "data": {
    "temp_c": 22.5,
    "rel_hum_perc": 45.0,
    "pressure_hpa": 1013.25,
    "gas_ohm": 50000.0,
    "altitude_m": 500.0
  }
}
```

Expected results:

- The configured sensor route validates the raw schema, maps fields, and calculates derived values.
- The latest sensor state appears in the cache API.
- The typed encoder renders a `bme680` line-protocol record with the mapped timestamp in
  milliseconds and durably appends it to every selected output WAL.
- The corresponding output forwarder eventually writes its batch to the configured sink.

## 5. Query the Cache

```bash
curl http://localhost:8085/v1/state
curl http://localhost:8085/v1/state/esp32-1
```

Expected shape:

```json
{
  "ttl_ms": 60000,
  "sensors": [
    {
      "device_id": "esp32-1",
      "stale": false,
      "last_seen_ms": 1700000000000,
      "value": {
        "temp_c": 22.5,
        "rel_hum_perc": 45.0,
        "pressure_hpa": 1013.25,
        "gas_ohm": 50000.0,
        "iaq_score": 85.0,
        "iaq_text": "Air quality is Good",
        "dew_point_c": 9.5,
        "heat_index_c": 22.0,
        "altitude_m": 500.0
      }
    }
  ]
}
```

`last_seen_ms` is the frozen MQTT receive time. Numeric derived values depend on the
calculations configured for the selected route.

## 6. Check Readiness and Metrics

```bash
curl -i http://localhost:8085/healthz
curl -i http://localhost:8085/readyz
curl http://localhost:9090/metrics
```

`/healthz` returns `200` when the HTTP server is alive. `/readyz` returns `200` after the
broker has acknowledged the current MQTT topic subscriptions and all required output WALs
and forwarders can accept work; it returns `503` while those conditions are not met.
