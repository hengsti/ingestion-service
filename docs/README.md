# smarthome-ingest Documentation

`smarthome-ingest` consumes smart-home telemetry from MQTT, validates and normalizes it, fans each record out to its configured named outputs, and forwards each output's pre-rendered payload from an independent WAL. Implemented outputs are InfluxDB v2, MQTT, Redis Streams, Kafka, and IoTDB table REST. Deterministic invalid messages are durably quarantined before supplementary DLQ publication on the active input source. The latest sensor values are also exposed through HTTP and Server-Sent Events (SSE).

This documentation follows the Diataxis model:

| Need | Document |
|---|---|
| Learn the service by running it | [Tutorial: First Local Run](tutorial.md) |
| Understand the design | [Architecture](architecture.md) and [WAL and Reliability](wal-and-reliability.md) |
| Configure or operate the service | [Configuration Reference](configuration.md), [Operations Guide](operations.md), and [Releasing and Deploying](releasing.md) |
| Integrate publishers or consumers | [Messages and Routing](messages-and-routing.md) and [HTTP API and Metrics](http-and-metrics.md) |
| Change the Rust code safely | [Development Guide](development.md) |

## Audience

These docs are written for:

- Rust developers maintaining the service.
- Operators deploying the service next to MQTT, InfluxDB, Redis, Kafka, IoTDB, Prometheus, or Telegraf.
- Firmware or integration developers publishing compatible MQTT payloads.

## Project Map

| Path | Purpose |
|---|---|
| `src/main.rs` | Runtime wiring: config, input source, workers, pipeline, WAL, output sink, HTTP, metrics, shutdown |
| `src/config.rs` | Environment variable parsing and validation |
| `src/model/` | MQTT topic matching and typed telemetry records |
| `src/pipeline/` | Sequential processing pipeline and stages |
| `src/infrastructure/source/` | `Source`/`DlqPublisher` traits and the MQTT implementation |
| `src/infrastructure/router.rs` | Route bundle compilation, topic filters, schemas, mapping, and calculations |
| `src/infrastructure/schema.rs` | JSON Schema loading and validation from the configured route bundle |
| `src/infrastructure/cache/` | Latest sensor state cache and HTTP/SSE API |
| `src/infrastructure/sink/` | `Sink`/`Encoder` traits, named InfluxDB/MQTT/Redis/Kafka/IoTDB outputs, prepared wire formats, and the line protocol point builder |
| `src/infrastructure/output.rs` | Named output journal ownership, replay identity, and output WAL startup |
| `src/infrastructure/wal/` | Independent WAL writers, reader subscriptions, cursors, recovery, and forwarders |
| `config/routes.json`, `config/routes/`, `config/schemas/`, `config/sinks.json` | Shipped v3 route manifest, route families, schemas, and named output configuration |
| `config/examples/climate/` | Synthetic copyable route, schemas, and environment reference |
| `config/examples/families/` | V3 manifest with shared mappings, multiple bindings, and explicit outputs |
| `tests/` | Integration tests for pipeline, cache API, batching, sink forwarding, and isolated output adapters |
| `.github/workflows/` | CI and CD workflows |

## Runtime Flow

```text
Input source (MQTT today)
  -> bounded worker queues
  -> decode
  -> raw validation
  -> typed mapping/calculations
  -> output validation
  -> optional cache update
  -> fan-out to each selected named output
  -> synced append to each independent output WAL
  -> metrics observation
  -> independently supervised WAL forwarders
  -> named output instances (InfluxDB v2, MQTT, Redis, Kafka, or IoTDB)
```

Deterministic invalid input is durably quarantined before a supplementary DLQ publication.
Operational failures are deferred, not rejected. When a worker queue is full, admission is
backpressured and the MQTT source withholds the acknowledgement; this is not a drop counter.
QoS 1 redelivery remains bounded by broker persistence, expiry, queue capacity, and local
journal capacity.

## Route examples and roadmap

- [Synthetic climate route walkthrough](../config/examples/climate/README.md)
- [Shipped firmware routes](../config/routes.json)
- [Epic #23](https://github.com/hengsti/ingestion-service/issues/23) and its
  [unified route contract #19](https://github.com/hengsti/ingestion-service/issues/19)

## Rust Compatibility

The project uses Rust edition `2021`. CI currently validates the code with Rust `1.87.0`, `rustfmt`, `clippy`, and the locked dependency graph.

Use these commands before submitting changes:

```bash
cargo fmt --all --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```

Generate Rust API documentation locally with:

```bash
cargo doc --all-features --no-deps
```
