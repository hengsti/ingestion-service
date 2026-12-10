# smarthome-ingest

Performance-focused Rust service for ingesting smart-home telemetry from MQTT, validating and mapping it through a configured route, durably staging each selected output in its own write-ahead log (WAL), and forwarding batches independently to named InfluxDB v2, MQTT, Redis Streams, Kafka, or IoTDB table-model outputs.

Deterministically invalid messages are durably quarantined before a supplementary DLQ
publication on the active input source (MQTT today). Cache-enabled route state is exposed
through HTTP and Server-Sent Events (SSE), and Prometheus metrics are available for scraping.

![CI](https://github.com/hengsti/ingestion-service/actions/workflows/ci.yaml/badge.svg)
![CD](https://github.com/hengsti/ingestion-service/actions/workflows/cd.yaml/badge.svg)
![Rust](https://img.shields.io/badge/rust-1.87.0-orange)

## What It Does

- Consumes configured telemetry routes via a swappable input source (only MQTT is implemented today, selected with `INPUT_SOURCE`).
- Validates raw JSON and normalized records with schemas loaded from the route bundle.
- Maps publisher payloads into typed telemetry records and applies configured calculations.
- Writes each selected output's pre-rendered payload to its independent local WAL; named output instances are configured in `INGEST_SINKS_FILE`.
- Retries sink failures without advancing that output's WAL cursor; MQTT waits for PUBACK and Kafka waits for delivery reports.
- Quarantines deterministic rejection before supplementary DLQ publication; operational
  failures remain unacknowledged for retry instead of being called invalid input.
- Serves latest state for cache-enabled routes over HTTP and SSE.
- Exposes Prometheus metrics and structured JSON logs.

## Architecture

```mermaid
graph LR
    CFG[Route bundle + named sinks] --> MQTT[Subscriptions + route selection]
    MQTT --> Q[Bounded worker queues]
    Q --> W[Worker pool]
    W --> P[Pipeline stages]
    P -->|valid| FAN[Fan out to selected outputs]
    FAN --> WAL1[Output WAL]
    P -->|rejected| QJ[Quarantine journal]
    QJ --> DLQ[Supplementary DLQ publish]
    WAL1 --> F[Independent WAL forwarders]
    F -->|line protocol batches| IDB[(Named InfluxDB outputs)]
    F -->|ordered QoS 1, PUBACK-confirmed| OUT[Named MQTT outputs]
    F -->|bounded XADD| REDIS[(Redis Streams)]
    F -->|delivery reports| KAFKA[(Kafka topics)]
    F -->|bounded insertTablet| IOTDB[(IoTDB tables)]
    P --> CACHE[Latest-state cache]
    CACHE --> HTTP[HTTP + SSE API]
    P --> METRICS[Prometheus metrics]
```

For the full design, see [docs/architecture.md](docs/architecture.md) and [docs/wal-and-reliability.md](docs/wal-and-reliability.md).

## Quick Start

The service requires MQTT, at least one named output, a writable output-WAL root, and a
separate writable quarantine directory. Each output gets its own WAL and byte budget.

For a local process, copy `config/sinks.json` to `./data/sinks.local.json`, set its InfluxDB
URL to the reachable local endpoint, and provide the token environment variable named by
`token_env`. Then set the required environment:

```bash
INPUT_SOURCE=mqtt
MQTT_HOST=localhost
MQTT_PORT=1883
MQTT_CLIENT_ID=smarthome-ingest
MQTT_TOPIC_DLQ=smarthome/_dlq/ingest
INGEST_ROUTES_FILE=./config/routes.json
INGEST_SINKS_FILE=./data/sinks.local.json
INGEST_HISTORY_TOKEN=change-me
BATCH_SIZE=500
FLUSH_INTERVAL_MS=1000
WAL_DIR=./data/wal
QUARANTINE_DIR=./data/quarantine
QUARANTINE_MAX_BYTES=268435456
METRICS_BIND=0.0.0.0:9090
CACHE_BIND=0.0.0.0:8085
CACHE_TTL_MS=60000
CACHE_BUFFER=1024
```

The shipped `config/sinks.json` points to the Compose hostname `influxdb`. For a local
process, use a local sinks file with the correct InfluxDB URL, organization, token environment
variable, and per-output `wal_max_bytes`. MQTT, Redis, Kafka, and IoTDB outputs can be
configured in the same file; see [Configuration Reference](docs/configuration.md#named-output-configuration).
Routes must declare explicit sink IDs and targets.

Run locally:

```bash
cargo run --release
```

Then check:

```bash
curl -i http://localhost:8085/healthz
curl -i http://localhost:8085/readyz
curl http://localhost:8085/v1/state
curl http://localhost:9090/metrics
```

A complete walkthrough is available in [docs/tutorial.md](docs/tutorial.md).

## Docker

For Docker Compose (standalone or in the Server stack), use [`compose.yaml`](compose.yaml). See [docs/operations.md](docs/operations.md#run-with-docker-compose).

The Docker image healthcheck probes `http://localhost:8085/healthz`, so set `CACHE_BIND=0.0.0.0:8085` when running the container.
The image includes the v3 route manifest, named sinks file, route-family files and schemas
under `/app/config`. Older v1 and v2 route bundles and global `OUTPUT_SINK`/`INFLUX_*`
settings are not supported. See [bundle structure and migration](docs/messages-and-routing.md#bundle-files).

```bash
docker build -t smarthome-ingest .
```

```bash
docker run --rm \
  --env-file ./.env \
  -p 8085:8085 \
  -p 9090:9090 \
  -e INPUT_SOURCE=mqtt \
  -e MQTT_HOST=host.docker.internal \
  -e MQTT_PORT=1883 \
  -e MQTT_CLIENT_ID=smarthome-ingest \
  -e MQTT_TOPIC_DLQ=smarthome/_dlq/ingest \
  -e INGEST_ROUTES_FILE=/app/config/routes.json \
  -e INGEST_SINKS_FILE=/app/config/sinks.json \
  -e BATCH_SIZE=500 \
  -e FLUSH_INTERVAL_MS=1000 \
  -e WAL_DIR=/data/wal \
  -e QUARANTINE_DIR=/data/quarantine \
  -e QUARANTINE_MAX_BYTES=268435456 \
  -e METRICS_BIND=0.0.0.0:9090 \
  -e CACHE_BIND=0.0.0.0:8085 \
  -e CACHE_TTL_MS=60000 \
  -e CACHE_BUFFER=1024 \
  -v smarthome-ingest-wal:/data/wal \
  -v smarthome-ingest-quarantine:/data/quarantine \
  -v "$PWD/config:/app/config:ro" \
  smarthome-ingest
```

For direct Docker runs, configure the sinks file's endpoint for the container's network
(for example, `host.docker.internal`) and put its `token_env` value in the protected `.env`
file. Do not put credentials in the sinks or route files.

## Documentation

Start with [docs/README.md](docs/README.md).

| Need | Document |
|---|---|
| Run the service locally | [docs/tutorial.md](docs/tutorial.md) |
| Configure runtime environment | [docs/configuration.md](docs/configuration.md) |
| Copy a synthetic route or inspect firmware routes | [Climate example](config/examples/climate/README.md); [Firmware bundle](config/routes.json) |
| Publish compatible MQTT payloads | [docs/messages-and-routing.md](docs/messages-and-routing.md) |
| Use HTTP, SSE, and metrics | [docs/http-and-metrics.md](docs/http-and-metrics.md) |
| Understand WAL behavior | [docs/wal-and-reliability.md](docs/wal-and-reliability.md) |
| Operate the service | [docs/operations.md](docs/operations.md) |
| Develop or extend the service | [docs/development.md](docs/development.md) |
| Release and deploy | [docs/releasing.md](docs/releasing.md) |

The route model and delivery assumptions are tracked in the remotely accessible
[Epic #23](https://github.com/hengsti/ingestion-service/issues/23) and
[issue #19](https://github.com/hengsti/ingestion-service/issues/19). QoS 1 intake
and local sync are bounded by broker/session and storage capacity; duplicates are
possible, and the service does not promise exactly-once delivery.

## Development

```bash
cargo build
cargo test --all-features --locked
cargo fmt --all --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

Generate local Rust API docs:

```bash
cargo doc --all-features --no-deps
```

CI runs formatting, clippy, and tests on Rust `1.87.0`. The Docker image builds with the same toolchain (`rust:1.87.0-bookworm`) and `--locked`.

## License

This project is dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

You may choose either license when using, modifying, or distributing this software.
