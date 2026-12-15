# HTTP API and metrics reference

| Port (variable) | Serves |
|---|---|
| `CACHE_BIND` (8085 in Compose) | Health, readiness, operations, latest device state, live stream |
| `METRICS_BIND` (9090 in Compose) | Prometheus `/metrics` |

The API has no authentication. Keep both ports on a trusted network.

## Endpoints

| Method & path | Returns |
|---|---|
| `GET /healthz` | `200` while the process runs (liveness; Docker healthcheck). |
| `GET /readyz` | `200` when data can be accepted durably, else `503`. Empty body. |
| `GET /v1/operations` | JSON status of intake and every output. See [below](#v1operations). |
| `GET /v1/state` | Latest values of all cached devices. |
| `GET /v1/state/{device_id}` | Latest values of one device. Always `200`; `sensor` is `null` if unknown. |
| `GET /v1/stream` | Server-sent events with every cache update. |

Only routes with `"cache": true` fill the state endpoints. Device IDs are matched in
lowercase.

### `/readyz`

Ready means **all** of: connected and subscribed to the broker, workers running, input queue
has room, quarantine writable with room, and every output used by a route is writable, has
buffer room and a running forwarder without read/commit faults.

An unreachable database alone does **not** make the service unready: data is buffered on
disk until the output's `wal_max_bytes` is full. During shutdown, readiness turns off first.

### `/v1/state`

```json
{
  "ttl_ms": 30000,
  "sensors": [
    {
      "device_id": "esp32-1",
      "stale": false,
      "last_seen_ms": 1714564800000,
      "value": { "temp_c": 21.4, "rel_hum_perc": 48.2, "dew_point_c": 9.96, "iaq_text": "Air quality is Good" }
    }
  ]
}
```

`/v1/state/esp32-1` returns `{ "ttl_ms", "device_id", "sensor": { "stale", "last_seen_ms", "value" } }`.

- `value` holds the record's **fields** (not tags).
- `stale` is `true` when the last update is older than `CACHE_TTL_MS`. Stale entries stay
  until evicted.
- At most `CACHE_BUFFER` devices; the least recently updated one is evicted.
- The cache is updated **before** the data is stored. It shows what arrived, not what
  reached the database.

### `/v1/stream`

```bash
curl -N http://localhost:8085/v1/stream
```

| Event | Data |
|---|---|
| `sensor` | `{"kind":"sensor","device_id":"esp32-1","last_seen_ms":…,"value":{…}}` |
| `lagged` | `{"hint":"poll /v1/state"}`: the client was too slow and missed updates. |

A keep-alive comment is sent every 15 s.

### `/v1/operations`

```json
{
  "ready": true, "source_ready": true, "workers_alive": true,
  "accepting": true, "admission_available": true,
  "wal_writable": true, "quarantine_writable": true,
  "forwarder_alive": true, "read_failed": false, "commit_retrying": false,
  "sink": "healthy",
  "wal_bytes": 4096, "wal_budget_bytes": 536870912,
  "quarantine_bytes": 0, "quarantine_budget_bytes": 268435456,
  "pending_acks": 0, "queue_available": 16384, "queue_capacity": 16384,
  "oldest_pending_output_age_seconds": 0,
  "sinks": [
    {
      "id": "history", "backend": "influx", "required": true,
      "sink": "healthy",
      "wal_bytes": 4096, "wal_budget_bytes": 536870912, "has_wal_headroom": true,
      "wal_writable": true, "forwarder_alive": true,
      "read_failed": false, "commit_retrying": false,
      "oldest_pending_output_age_seconds": 0
    }
  ]
}
```

| Field | Meaning |
|---|---|
| `ready` | Same as `/readyz`. |
| `source_ready` | Connected to the broker, subscriptions confirmed. |
| `sink` | `healthy`, `retrying` (temporary error, e.g. DB down) or `blocked` (DB refuses data, needs a fix). Top level = worst output. |
| `oldest_pending_output_age_seconds` | Age of the oldest record not yet written. `0` when drained. Top level = maximum. |
| `wal_bytes` / `wal_budget_bytes` | Disk buffer used / allowed. Top level = sum. |
| `has_wal_headroom` | `false` = this output's buffer is full. |
| `required` | Used by at least one route. Unused outputs still drain but don't affect readiness. |
| `pending_acks` | Messages received but not yet acknowledged to the broker. |
| `queue_available` / `queue_capacity` | Free / total in-memory queue slots. |

## Messages

### DLQ message

Published to `MQTT_TOPIC_DLQ` for every rejected message (best effort; the
[quarantine](../how-to/deploy-and-upgrade.md#rejected-messages-quarantine) copy is the durable one):

```json
{
  "received_at": "2024-05-01T12:00:00.123456789+00:00",
  "src_topic": "smarthome/esp32-1/bme680",
  "error": "raw validation failed: …",
  "payload_raw": "{\"device_id\":\"esp32-1\", …}"
}
```

`payload_raw` is `"<non-utf8>"` for binary payloads. Possible `error` values:

| `error` starts with | Cause |
|---|---|
| `payload too large`, `payload not utf8`, `payload not valid JSON` | Not a usable JSON message |
| `raw validation failed` | Doesn't match the route's `schema` |
| `telemetry mapping failed` | Missing/wrong-typed field, bad timestamp or calculation input ([Routes](routes.md#fields)) |
| `normalized output validation failed` | Doesn't match the route's `output_schema`, or the encoded record is too large |
| `QoS 0 is not recoverable` | Device published with QoS 0 |

### Output payloads

What each output type writes: [Add an output → Payload formats](../how-to/add-an-output.md#payload-formats).

## Metrics

All metrics are on `http://<METRICS_BIND>/metrics`. Labels are listed exactly; a metric
without labels is global.

### Start here

| Metric | Labels | Alert when |
|---|---|---|
| `ingest_ready` | – | `== 0` for > 2 min |
| `ingest_output_state` | `sink`, `backend`, `state` | `{state="blocked"} == 1` |
| `ingest_output_oldest_pending_age_seconds` | `sink`, `backend` | Above your tolerated delay |
| `ingest_output_wal_headroom` | `sink`, `backend` | `== 0` |
| `quarantine_accounted_bytes` / `quarantine_capacity_bytes` | – | Ratio > 0.8 |
| `ingest_pipeline_outcomes_total` | `route`, `outcome` | `rate({outcome="rejection_stored"})` rises |
| `mqtt_qos0_policy_violations_total` | – | `increase() > 0` |

<details>
<summary><b>Intake and pipeline</b></summary>

| Metric | Type | Labels |
|---|---|---|
| `mqtt_messages_received_total` | counter | – |
| `mqtt_qos0_policy_violations_total`, `mqtt_unsupported_qos2_total` | counter | – |
| `mqtt_pending_acks` | gauge | – |
| `ingest_source_ready`, `ingest_workers_alive`, `ingest_admission_pressure` | gauge | – |
| `ingest_queue_available`, `ingest_queue_capacity` | gauge | – |
| `ingest_event_queue_full_total` | counter | – |
| `ingest_messages_enqueued_total`, `ingest_queue_full_total`, `ingest_queue_closed_total` | counter | `route` |
| `ingest_durability_ack_failed_total`, `ingest_cache_updates_total` | counter | `route` |
| `ingest_pipeline_outcomes_total` | counter | `route`, `outcome` = `output_stored` / `rejection_stored` / `deferred` |
| `ingest_stage_outcomes_total` | counter | `route`, `stage`, `outcome` |
| `ingest_pipeline_duration_seconds` | histogram | `route` |
| `ingest_incoming_oversized_total`, `ingest_incoming_non_utf8_total`, `ingest_incoming_invalid_json_total` | counter | – |
| `ingest_decode_success_total`, `ingest_validate_raw_success_total`, `ingest_validate_raw_failed_total`, `ingest_transform_success_total` | counter | – |
| `ingest_decode_duration_seconds`, `ingest_validate_raw_duration_seconds` | histogram | `result` |
| `ingest_decode_payload_bytes` | histogram | – |
| `ingest_cache_update_duration_seconds` | histogram | `route` |
| `ingest_persist_duration_seconds` | histogram | `route`, `result` |

`route` is the route `id`. Messages that match no route use `route=""`.

</details>

<details>
<summary><b>Outputs (per sink)</b></summary>

All have labels `sink` (the sink `id`) and `backend` (`influx`, `mqtt`, `redis`, `kafka`, `iotdb`).

| Metric | Type | Meaning |
|---|---|---|
| `ingest_output_state` | gauge | 1 for the current `state` (`healthy`/`retrying`/`blocked`), else 0 |
| `ingest_output_required` | gauge | 1 if a route uses this output |
| `ingest_output_wal_accounted_bytes`, `ingest_output_wal_capacity_bytes` | gauge | Buffer used / budget |
| `ingest_output_wal_headroom`, `ingest_output_wal_writable` | gauge | 1 = OK |
| `ingest_output_forwarder_alive`, `ingest_output_read_failed`, `ingest_output_commit_retrying` | gauge | Forwarder health |
| `ingest_output_oldest_pending_age_seconds` | gauge | Delivery delay; 0 when drained |
| `ingest_output_delivered_total`, `ingest_output_committed_total` | counter | Records written / confirmed |
| `ingest_output_retry_total`, `ingest_output_commit_retry_total` | counter | Failed write / commit attempts |

</details>

<details>
<summary><b>Totals across outputs, quarantine and DLQ</b></summary>

These have **no `sink` label**: they sum or summarize all outputs. Use the `ingest_output_*`
metrics to find which output is affected.

| Metric | Type | Labels |
|---|---|---|
| `ingest_ready` | gauge | – |
| `ingest_sink_state` | gauge | `state` (worst output) |
| `wal_writable`, `wal_forwarder_alive`, `wal_forwarder_read_failed`, `wal_forwarder_commit_retrying`, `wal_forwarder_retry_outage_active` | gauge | – |
| `wal_accounted_bytes`, `wal_capacity_bytes`, `wal_oldest_pending_output_age_seconds` | gauge | – |
| `wal_forwarder_delivered_total`, `wal_forwarder_committed_total`, `wal_forwarder_retry_total`, `wal_forwarder_commit_retry_total` | counter | – |
| `wal_capacity_full_total`, `wal_segment_rotations_total` | counter | – |
| `wal_writer_fatal_total` | counter | `reason` |
| `influx_write_success_total`, `influx_write_errors_total`, `influx_lines_written_total` | counter | – (all Influx outputs) |
| `influx_write_duration_seconds` | histogram | – |
| `quarantine_appends_total` | counter | – |
| `quarantine_writable`, `quarantine_accounted_bytes`, `quarantine_capacity_bytes` | gauge | – |
| `dlq_messages_published_total`, `dlq_publish_errors_total` | counter | – |
| `ingest_dlq_publish_duration_seconds` | histogram | `result` |

</details>
