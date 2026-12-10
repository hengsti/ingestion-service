# Architecture

`smarthome-ingest` receives telemetry from MQTT, validates and maps it using a configured
route, durably fans it out to independent named-output WALs, and forwards each WAL to its
configured sink.

## Runtime flow

```text
Config + v3 route bundle + named sinks
  -> compile routes and outputs once
  -> MQTT subscriptions and pipeline route selection
  -> bounded worker queues
  -> decode -> raw schema -> map/calculations -> output validation
  -> validate selected outputs -> optional cache
  -> encode and durably append to each selected output WAL
  -> independent WAL forwarders -> named sinks
```

The loader expands the v3 manifest's explicitly listed family files. Each binding declares
its selected sink IDs and explicit targets; a family shares its mapping among short topic
bindings. The required sinks file defines named output instances and their independent WAL
budgets. All files and bindings are validated before activation, with no runtime configuration
lookup or file access. MQTT subscriptions come from the compiled set,
and each message selects a route by its configured topic filter. The route's schemas,
identity mapping, field mappings, calculations, measurement, output targets, output validation, and cache
opt-in determine processing. There is no message-type inference from topic suffixes or
publisher origins.

## Pipeline and record

Each worker carries the raw payload, frozen MQTT receive timestamp and retain flag, selected
route, and mapped record in a `PipelineContext`. The pipeline stages are:

1. **decode** — reject inputs over 64 KiB before UTF-8/JSON decoding.
2. **validate_raw** — select the configured route and validate its raw JSON schema.
3. **transform** — map configured JSON pointers, apply configured defaults, and run the
   route's resolved calculations into a typed `TelemetryRecord`. Mapping bounds copied
   data so repeated pointers cannot amplify one input without limit.
4. **validate_output** — enforce the selected route's tags and field types, timestamps,
   values and control-character rules, optional output schema, and every selected
   encoder's target-aware conservative size bound before caching or encoding. MQTT
   output checks the complete QoS 1 packet, including its saved target and protocol
   framing, against a 1 MiB limit.
5. **cache_update** — update latest state only when the route enables caching.
6. **persist** — synchronously encode each selected output, check its actual WAL size,
   append to the independent output WALs, and await durable completion from all selected
   outputs before the input is acknowledged.
7. **observe** — record success metrics labeled with configured route ID.
8. **dlq_publish** — publish rejected input through the active source's DLQ publisher.

Deterministic invalid input calls `ctx.mark_rejection(reason)` and reaches the durable
quarantine failure stage. Operational stage errors and `ctx.mark_deferred(reason)` defer
the input; they are not converted into rejection. `StageFlow::Stop` only stops remaining
stages, and an unmarked stop is deferred. A supplementary DLQ publication failure after
quarantine is logged, not recursively republished.

The canonical record contains a configured measurement, typed tags and fields, device ID,
source topic, frozen timestamp in epoch milliseconds, and optional source retained metadata.
The reserved `device_id` tag is added for every route; source metadata is not injected as a field.
Calculations are resolved during route compilation; there are no firmware-only transform
branches. Static output names, control characters, and tag/field/calculation collisions
are checked when routes compile.

## Route configuration

`INGEST_ROUTES_FILE` is required. The versioned JSON bundle and its schema resources are
ordinary runtime configuration under `config/`; relative schema paths are resolved from
the bundle's directory. The shipped bundle preserves the firmware filters and the
`bme680` / `device_status` Influx measurements while allowing additional formats and topic
layouts through configuration.

The old `MQTT_TOPIC_SENSOR`, `MQTT_TOPIC_STATUS`, other non-DLQ topic variables, and
`ENFORCE_TOPIC_DEVICE_MATCH` are rejected with a migration hint. `MQTT_TOPIC_DLQ` remains
the publish-only destination for rejected messages.

## Input and output boundaries

Input transports implement `Source` and `DlqPublisher`; `build_source()` constructs the
matching pair. The MQTT source preserves bounded dispatch, QoS 1, reconnect behavior, and
readiness tracking while subscribing to the route set.

Named output destinations implement `Sink` and `Encoder`; startup constructs one matching
pair and one independent WAL forwarder per configured output. The synchronous encoder
receives a validated `TelemetryRecord` and performs no I/O.
Its allocation-free size bound must cover every byte it will append and saturate on
overflow; an underestimate can cause excessive allocation or a cache update before
persistence rejects the actual output. The Influx encoder uses the existing point builder
for sorting and escaping, handles every configured scalar type, and always writes the
record timestamp with `precision=ms`. MQTT and Redis use the versioned canonical JSON event
described in [Messages and Routing](messages-and-routing.md). Kafka freezes its topic, key,
and canonical value in the WAL before sending and waits for delivery reports. IoTDB freezes
the checked typed row layout before append, then groups compatible rows into bounded tablet
requests.

MQTT output owns a separate persistent-session client and event loop for each configured
sink. It publishes the saved target and payload at QoS 1 with `retain=false`, submits at
most 16 messages per window in WAL order, and reports success only after every matching
broker PUBACK. A timeout keeps that attempt and its packet-ID state; the WAL forwarder
cannot overlap a retry or advance its cursor before confirmation. A crash after broker
receipt but before cursor commit can still replay a publication; this is at-least-once,
not exactly-once delivery.

Redis writes each saved event to its target Stream with bounded XADD pipelines. Kafka uses
an idempotent producer and acknowledges only after delivery reports, but WAL replay after a
crash can still duplicate a broker-accepted message. IoTDB uses its table-model
`insertTablet` REST endpoint and bounded, schema-compatible batches. The IoTDB database and
tables are provisioned outside this service; a successful REST response is not a guarantee
of server-side persistence beyond the configured IoTDB durability policy.

The forwarders maintain independent bounded batches and cursors. Within each output, a
failed write blocks later writes to that output without preventing other outputs from
draining. A WAL append receipt follows a buffer flush and file sync; segment creation and
cursor replacement also sync directory metadata. These guarantees depend on the filesystem
and storage honoring sync. For QoS 1 input, PUBACK is eligible only after every selected
output WAL or the quarantine append is durable. WAL readers consume only published synced
heads and fail closed at read/corruption faults; readiness remains false while a required
output has an active reader or cursor-commit fault. Broker session expiry/capacity and each
journal's byte budget bound the delivery guarantee. This is not a promise of lossless
delivery or power-loss durability on storage that does not honor sync. See [WAL and Reliability](wal-and-reliability.md).

## Cache and HTTP

Routes may opt into the bounded latest-state cache. It stores typed record field maps by
normalized device ID, uses frozen intake time for freshness, and preserves the existing
`/v1/state`, `/v1/state/{device_id}`, and SSE envelopes. Cache state is not a delivery
receipt. See [HTTP API and Metrics](http-and-metrics.md).

## WAL forwarding and delivery

Each forwarder batches entries by `BATCH_SIZE` or `FLUSH_INTERVAL_MS`, and attempts a final
partial batch during shutdown. It advances only its own commit cursor after a successful
write. Both retryable and permanent failures retain that output's batch without advancing
its cursor. Forwarders are supervised independently.
A crash after a successful sink write but before cursor commit can replay the write; this is
not exactly-once delivery. MQTT replay uses the same saved topic and payload, and broker
PUBACK confirms broker receipt rather than downstream processing. InfluxDB identifies points by measurement, tag set, and
timestamp, so same-identity writes merge fields and may overwrite matching fields. The
route cutover does not change delivery-outcome behavior tracked separately in #32.

## Shutdown

On a stop signal or fatal task failure, the service stops accepting work and joins the source.
It releases persistence pressure waits and attempts to drain queued worker jobs and every
forwarder's final partial batch within a shared five-second deadline. Workers still attempt
durable appends when capacity is available; unfinished workers are aborted at the deadline.
Dropping WAL senders closes the writer. Unfinished input stays unacknowledged, and uncommitted
WAL entries remain available for replay if the service is restarted with the WAL files preserved.
