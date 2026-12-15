# Reliability

What smarthome-ingest promises, what it doesn't, and how to size its disk buffers.

## Guarantees

| | |
|---|---|
| **No silent loss after ACK** | The broker gets its MQTT acknowledgement only after the message is synced to disk, either in the buffer of *every* selected output or in quarantine. |
| **Survives restarts and outages** | Buffered data stays on disk and is delivered after a restart or when the database is back. |
| **At-least-once delivery** | A crash between "written to DB" and "marked as delivered" sends that batch again. InfluxDB and IoTDB overwrite identical points; MQTT, Redis and Kafka consumers may see duplicates. |
| **Outputs are independent** | Each output has its own buffer and forwarder. One failing database never blocks another. |
| **Bounded resources** | When a buffer or queue is full, intake pauses and the broker keeps the messages. Nothing grows without limit. |

## What you must provide

- **QoS 1 from devices.** QoS 0 messages can't be redelivered, so they are rejected.
  QoS 2 is not supported.
- **A persistent broker session.** Keep `MQTT_CLIENT_ID` stable. While ingest is down, the
  broker holds the messages; its queue limits decide how long an outage it can bridge.
- **Persistent volumes** for `WAL_DIR` and `QUARANTINE_DIR`, on storage that honours `fsync`.
- **Enough disk** for every output's `wal_max_bytes` plus `QUARANTINE_MAX_BYTES`.

## When a database fails

| Failure | Output state | What happens |
|---|---|---|
| Temporary: unreachable, timeout, overload (HTTP 5xx/408/429) | `retrying` | Retried with backoff (up to 5 s apart). Recovers on its own. |
| Permanent: bad credentials, missing bucket/table, data refused (other HTTP 4xx) | `blocked` | The batch is kept and retried. Nothing later in this output is written until you fix the cause. |

Either way, the output's buffer fills up. Once it is full, `/readyz` turns `503` and intake
pauses. Fix steps: [Troubleshooting](../how-to/troubleshoot.md#data-doesnt-reach-the-database).

## Sizing

Each output's `wal_max_bytes` decides how long it can buffer during a database outage:

```text
wal_max_bytes ≈ messages per second × outage seconds × bytes per record
```

**Example:** 20 sensors every 10 s = 2 msg/s. To survive a 7-day outage with ~500-byte records:
`2 × 604 800 × 500 ≈ 605 MB` → set `wal_max_bytes` to `1073741824` (1 GiB).

- ~500 bytes is a rough value for an InfluxDB line with a few tags and fields. To measure
  yours, watch `ingest_output_wal_accounted_bytes` grow while an output is stopped.
- Every budget must be at least the [minimum](../reference/configuration.md#disk-budget-minimum)
  (about 128 MiB with default segment size).
- Size `QUARANTINE_MAX_BYTES` for the invalid messages you expect before someone reviews them.
  When quarantine is full, intake pauses too.

## Rules for operators

> [!CAUTION]
> **Never delete or edit files in the `wal` or `quarantine` volumes.** They hold data the
> broker already considers delivered. The only exception is the subscription file procedure
> [below](#broker-session-and-subscriptions).

- **Shutdown** waits up to 5 s for queued messages and final batches. Anything unfinished
  stays unacknowledged (broker redelivers) or stays in the buffer (delivered after restart).
- **Don't change where an output points** (URL, org, database, broker) while it has
  buffered data; startup refuses with `replay identity changed`. Let it drain first.
  Credentials can change any time.
- **Don't remove an output** that still has buffered data; startup refuses with
  `cannot remove sink`. Leave it configured until it is drained.
- The cache and `/v1/state` show what *arrived*, not what reached the database.

## Broker session and subscriptions

The broker keeps a session for `MQTT_CLIENT_ID` and queues messages while ingest is down.
Ingest remembers which topics that session is subscribed to in `WAL_DIR`
(`.mqtt-subscriptions.0.json` / `.1.json`), tied to `MQTT_HOST`, `MQTT_PORT` and
`MQTT_CLIENT_ID`. On every start it subscribes new route topics and unsubscribes removed
ones; `/readyz` stays `503` until the broker confirms.

So: **keep `WAL_DIR` and the broker identity together.** Two startup errors protect this:

**`resumed a persistent session without a trusted subscription manifest`**: the broker has a
session, but `WAL_DIR` doesn't know its topics (new volume, or a version from before this
file existed). Fix while ingest is stopped:

1. Find every topic filter the old session subscribed to: broker admin UI, or the old
   config (e.g. `MQTT_TOPIC_SENSOR`, `MQTT_TOPIC_STATUS`). Never include the DLQ topic.
2. Create `.mqtt-subscriptions.1.json` in the root of `WAL_DIR`, readable by the container:

   ```json
   {
     "generation": 1,
     "trusted": true,
     "identity": { "host": "mosquitto", "port": 1883, "client_id": "smarthome-ingest" },
     "filters": ["smarthome/+/sensor", "smarthome/+/status"]
   }
   ```

   `identity` must equal your `MQTT_HOST`, `MQTT_PORT` and `MQTT_CLIENT_ID` exactly.
3. Start ingest and check `/readyz`.

**`subscription manifest identity does not match`**: you changed host, port or client ID.
Revert. To really move to a new broker or client ID: stop publishers, let ingest drain the
old session (`pending_acks` 0, broker queue empty), stop ingest, delete only the two
`.mqtt-subscriptions.*.json` files, change the settings and start. Messages still queued in
the old session are not picked up.

## Upgrading from a single-output version

Versions before named outputs used one flat buffer, `OUTPUT_SINK` and `INFLUX_*`
variables. The new version refuses that buffer (`pre-cutover flat output WAL`) and those
variables.

1. Write the new route manifest and sinks file; check them with `--check-config`
   ([Configuration](../reference/configuration.md)).
2. Stop publishers (keep the broker session), let the old version drain its buffer, then
   stop it.
3. Start the new version with a **new, empty** `WAL_DIR` volume and the same broker
   settings. Because the broker still has the session, add the subscription file first
   ([above](#broker-session-and-subscriptions)).
4. Check `/readyz`, then restart publishers. Keep the old volume and old config until
   you're sure you won't roll back.
