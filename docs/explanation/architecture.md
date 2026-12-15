# Architecture

smarthome-ingest sits between your MQTT broker and your databases. It checks every
message, turns it into a clean record, stores it on local disk, and then delivers it to
each configured output.

```mermaid
flowchart LR
    D[Devices] -->|MQTT QoS 1| B[(Broker)]
    B --> S[MQTT source]
    S --> Q[Bounded queues<br/>2–8 workers]
    Q --> P{Pipeline}
    P -->|valid| W1[(Buffer: history)]
    P -->|valid| W2[(Buffer: other output)]
    P -->|invalid| QJ[(Quarantine)]
    QJ -.copy.-> DLQ[DLQ topic]
    W1 --> F1[Forwarder] --> O1[(InfluxDB)]
    W2 --> F2[Forwarder] --> O2[(MQTT / Redis / Kafka / IoTDB)]
    P -. cache: true .-> C[Latest-state cache<br/>/v1/state · /v1/stream]
```

## The pipeline

Each message goes through these steps in order. The first failure stops it.

| Step | Does | On bad input |
|---|---|---|
| Decode | Size check (≤ 64 KiB), UTF-8, JSON parse | Rejected |
| Validate raw | Finds the route for the topic, checks the route's `schema` | Rejected |
| Map | Builds the record: device ID, measurement, tags, fields, timestamp, [calculations](../reference/calculations.md) | Rejected |
| Validate output | Checks the record against `output_schema` and each output's size limit | Rejected |
| Cache | Updates the latest-state cache (only `"cache": true` routes) | – |
| Persist | Writes the encoded record to the disk buffer of **every** selected output | Retried later |
| Observe | Updates metrics | – |

**Rejected** messages are written to the quarantine journal, then copied to the DLQ topic.
**Operational errors** (for example a full disk buffer) are not rejections: the message is
not acknowledged, so the broker delivers it again later.

## Key ideas

- **Configuration, not code.** Topics, mappings and outputs come from JSON
  [route files](../reference/routes.md) and a [sinks file](../reference/configuration.md#sinks-file).
  Adding a device needs no rebuild.
- **One disk buffer per output.** Each output has its own write-ahead log (WAL), budget and
  forwarder. A broken database only stops its own output; the others keep flowing.
- **Acknowledge after disk.** The broker gets its acknowledgement only after the message is
  safely on disk. Details: [Reliability](reliability.md).
- **Bounded memory.** Queues, batches and buffers all have fixed limits. When they fill up,
  intake pauses instead of using more memory.
- **Order.** Workers run in parallel, so messages from one device can be stored slightly out
  of order. Each record keeps its own timestamp.

## Where to find it in the code

| Area | Path |
|---|---|
| Startup, workers, shutdown | `src/main.rs` |
| Environment config, sinks file | `src/config.rs`, `src/config/sinks.rs` |
| MQTT input and DLQ | `src/infrastructure/source/` |
| Pipeline steps | `src/pipeline/stages/` |
| Route loading and compilation | `src/infrastructure/router.rs`, `src/model/` |
| Disk buffer (WAL) and forwarder | `src/infrastructure/wal/` |
| Outputs and encoders | `src/infrastructure/sink/` |
| HTTP API, cache, metrics | `src/infrastructure/cache/`, `src/infrastructure/prometheus.rs` |
