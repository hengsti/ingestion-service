# Troubleshooting

Start with these three commands. They answer most questions:

```bash
docker compose logs --tail 100 ingest                 # errors and warnings
curl -s http://localhost:8085/v1/operations | jq      # live status of intake and every output
docker compose exec mosquitto mosquitto_sub -t smarthome/_dlq/ingest -v   # rejected messages
```

(Use your broker's client if it isn't Mosquitto. `/v1/operations` needs the API port
published; see [Deploy → Expose ports](deploy-and-upgrade.md#expose-ports-or-change-settings).)

## Data doesn't reach the database

Follow the message through the pipeline:

| Check | Looks wrong when | Cause → fix |
|---|---|---|
| `mqtt_messages_received_total` rises | It stays flat | No route subscribes to the topic. Compare the device topic with `topic` in your route files (case-sensitive, `+` = one level). |
| DLQ topic is quiet | Messages appear there | The message was rejected. The `error` field says why, e.g. a schema mismatch or a wrong type. Fix the device or the schema. |
| DLQ `error` is `QoS 0 is not recoverable` | — | The device publishes with QoS 0. Set QoS 1 (Zigbee2MQTT: `qos: 1` per device). |
| `sinks[].sink` in `/v1/operations` is `healthy` | `retrying` | The database is unreachable. Data waits on disk and is sent automatically when it's back. |
| | `blocked` | The database refuses the data: wrong token, missing bucket/topic/table, wrong column type. Log line: `permanent sink failure`. Fix the cause; delivery resumes on its own. |

> [!IMPORTANT]
> A blocked output stops **all** data for that output, not just the bad message. Example: if
> a route targets an InfluxDB bucket that doesn't exist, no other bucket on that output gets
> data either until you create it.

## `/readyz` returns 503

Look at `/v1/operations`:

| Field | Meaning | Fix |
|---|---|---|
| `source_ready: false` | Not connected to the broker, or subscriptions not confirmed yet | Check `MQTT_HOST`/`MQTT_PORT` and the broker logs. Setting `MQTT_USERNAME`/`MQTT_PASSWORD` turns on TLS, so the port must be a TLS port. Look for `subscription was rejected` in the logs: the broker must allow QoS 1 subscriptions. |
| `sinks[].has_wal_headroom: false` | An output's disk buffer is full: the database has been down too long | Bring the database back; it drains automatically. Raise `wal_max_bytes` for longer outages. |
| `quarantine_bytes` ≈ `quarantine_budget_bytes` | Quarantine is full of rejected messages | [Export and resolve it](deploy-and-upgrade.md#rejected-messages-quarantine), then fix the device sending bad data. |
| `queue_available: 0` | Workers can't keep up | Usually a symptom of one of the above. |
| `read_failed` or `commit_retrying: true` | Disk problem on the buffer volume | Check disk space and permissions; see logs. |
| `workers_alive: false` | Internal failure | Check the logs, restart. |

A sink that is only `retrying` never makes `/readyz` fail; the disk buffer absorbs the outage.

## The service doesn't start

| Log message contains | Fix |
|---|---|
| `configuration check failed` / `must be set` | Missing or invalid variable. Run `--check-config` and see [Configuration](../reference/configuration.md). |
| Starts with `Removed …` (e.g. `OUTPUT_SINK`, `INFLUX_URL`, `MQTT_TOPIC_SENSOR`) | Settings from older versions. Move outputs to `sinks.json` and topics to route files. |
| `replay identity changed for sink` | You changed an output's endpoint under the same `id`. Revert it, or use a new `id` ([details](add-an-output.md#changing-or-removing-an-output)). |
| `cannot remove sink … with pending output` | You removed an output that still has buffered data. Add it back until it has drained. |
| `MQTT_CLEAN_SESSION=true is unsupported` | Remove it. A persistent session is required. |
| `WAL_DIR and QUARANTINE_DIR must be separate` | Use two different, non-nested directories. |
| `subscription manifest identity does not match` | `MQTT_HOST`, `MQTT_PORT` or `MQTT_CLIENT_ID` changed while keeping the same `WAL_DIR`. Revert them. To really move brokers, see [Reliability](../explanation/reliability.md#broker-session-and-subscriptions). |
| `resumed a persistent session without a trusted subscription manifest` | The broker has an old session for this client ID, but `WAL_DIR` doesn't know its topics (new volume or old version). [Fix](../explanation/reliability.md#broker-session-and-subscriptions). |
| `pre-cutover flat output WAL` | `WAL_DIR` holds a buffer from a single-output version. [Upgrade steps](../explanation/reliability.md#upgrading-from-a-single-output-version). |
| Permission denied on `/data/…` | The container runs as `appuser` (first regular user on Debian, normally UID 1000). Named volumes work as-is; bind mounts must be writable for that UID. |

## Other questions

| Question | Answer |
|---|---|
| `/v1/state` is empty | Only routes with `"cache": true` are cached. Device IDs are lowercased. |
| `/v1/state` shows `"stale": true` | No message for longer than `CACHE_TTL_MS`. The last value is still shown. |
| A device disappeared from `/v1/state` | The cache holds at most `CACHE_BUFFER` devices (10 in the shipped `compose.yaml`); the oldest is evicted. Raise it. |
| Tags `house`/`room` are `"undefined"` | Set them in the route's `tags`. |
| Duplicate points after a crash | Expected: delivery is at-least-once. InfluxDB overwrites identical points. |

Still stuck? Run with `RUST_LOG=debug` and open an issue with the log lines (remove secrets).
