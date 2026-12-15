# Configuration reference

Everything is configured with environment variables plus two JSON files: **routes**
(what to read) and **sinks** (where to write). The binary doesn't read `.env` files itself;
Docker Compose or your shell provides the variables. Empty values count as unset.

Check a configuration without starting anything:

```bash
docker compose run --rm ingest /app/smarthome-ingest --check-config
```

## Environment variables

### Required

| Variable | Example | Description |
|---|---|---|
| `INPUT_SOURCE` | `mqtt` | Input transport. Only `mqtt` exists. |
| `MQTT_HOST` | `mosquitto` | Broker hostname. |
| `MQTT_PORT` | `1883` | Broker port. |
| `MQTT_CLIENT_ID` | `smarthome-ingest` | Must be unique and stable. The broker keeps a persistent session under this ID. |
| `MQTT_TOPIC_DLQ` | `smarthome/_dlq/ingest` | Where rejected messages are published. Must not overlap with a route topic. |
| `INGEST_ROUTES_FILE` | `/app/config/routes.json` | Route manifest. See [Routes](routes.md). |
| `INGEST_SINKS_FILE` | `/app/config/sinks.json` | Output definitions. See [Sinks file](#sinks-file). |
| `BATCH_SIZE` | `500` | Max records per database write. > 0. |
| `FLUSH_INTERVAL_MS` | `10000` | Max wait before a partial batch is written. > 0. |
| `WAL_DIR` | `/data/wal` | Disk buffer for all outputs. Must be persistent. |
| `QUARANTINE_DIR` | `/data/quarantine` | Store for rejected messages. Must be separate from (and not inside) `WAL_DIR`. |
| `QUARANTINE_MAX_BYTES` | `268435456` | Quarantine disk budget. [Minimum](#disk-budget-minimum): 134295552. |
| `CACHE_BIND` | `0.0.0.0:8085` | HTTP API address (state, health, operations). |
| `CACHE_TTL_MS` | `30000` | A device is marked `stale` after this long without data. |
| `CACHE_BUFFER` | `100` | Max devices in the state cache. The oldest is evicted when full. > 0. |
| `METRICS_BIND` | `0.0.0.0:9090` | Prometheus `/metrics` address (IP:port). |
| *Token variables* | `INGEST_HISTORY_TOKEN` | Every `token_env` / `*_env` name used in the sinks file. |

### Optional

| Variable | Default | Description |
|---|---|---|
| `MQTT_USERNAME` / `MQTT_PASSWORD` | – | Broker login. Set both or neither. **Turns on TLS**: the broker port must speak TLS (usually 8883). |
| `MQTT_TLS_CA_PATH` | – | CA certificate file for TLS. Without it, TLS uses the system CAs. Setting it alone also turns on TLS. |
| `MQTT_CLEAN_SESSION` | `false` | `true` is rejected: a persistent session is required. |
| `INPUT_QUEUE_CAPACITY` | `16384` | Messages buffered in memory before the broker connection is paused. |
| `WAL_QUEUE_CAPACITY` | `16384` | Records queued for the disk writer. |
| `WAL_SEGMENT_BYTES` | `67108864` | Size of one buffer file (64 MiB). Changes the disk-budget minimum. |
| `RUST_LOG` | – | Log level: `error`, `warn`, `info`, `debug`. The image sets `info`. |

### Removed (startup fails if set)

| Variable | Replacement |
|---|---|
| `OUTPUT_SINK`, `INFLUX_URL`, `INFLUX_ORG`, `INFLUX_BUCKET`, `INFLUX_TOKEN` | An entry in the [sinks file](#sinks-file) and route `outputs`. |
| `WAL_MAX_BYTES` | `wal_max_bytes` per sink. |
| `MQTT_TOPIC_*` (except `MQTT_TOPIC_DLQ`), `ENFORCE_TOPIC_DEVICE_MATCH` | `topic` in a [route](routes.md). |

### Disk budget minimum

`QUARANTINE_MAX_BYTES` and every `wal_max_bytes` must be at least about **2 ×
`WAL_SEGMENT_BYTES`** plus a small reserve: **134295552 bytes** with the default segment size.
The startup error names the exact minimum. For realistic values, see
[Reliability → Sizing](../explanation/reliability.md#sizing).

## Sinks file

```json
{
  "version": 1,
  "sinks": [
    {
      "id": "history",
      "type": "influx",
      "url": "http://influxdb:8086",
      "org": "smarthome",
      "token_env": "INGEST_HISTORY_TOKEN",
      "wal_max_bytes": 536870912
    }
  ]
}
```

- `version` must be `1`. One to **4** sinks. Unknown keys are rejected.
- `id`: lowercase, `[a-z][a-z0-9_-]`, max 64 chars, unique. Routes refer to it.
- `*_env` keys hold the **name** of an environment variable, never the secret itself.
  `username_env` and `password_env` come in pairs.
- `tls_ca_path` points to a CA file inside the container.

| `type` | Required keys | Optional keys | Route `target` means |
|---|---|---|---|
| `influx` | `url`, `org`, `token_env` | – | Bucket |
| `mqtt` | `host`, `port`, `client_id` | `username_env`, `password_env`, `tls_ca_path` | Topic |
| `redis` | `url` (`redis://` or `rediss://`, optional `/db`) | `username_env`, `password_env` | Stream key |
| `kafka` | `bootstrap_servers`, `client_id`, `security_protocol` | `sasl_mechanism`, `username_env`, `password_env`, `tls_ca_path` | Topic |
| `iotdb` | `url` (base URL, no path), `database` | `username_env`, `password_env`, `tls_ca_path` | Table |

All types also require `id` and `wal_max_bytes`.

- **kafka** requires an image built with the `kafka` feature (the published image is).
  `security_protocol`: `plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl`.
  `sasl_mechanism`: `plain`, `scram-sha-256`, `scram-sha-512` (lowercase).
- **iotdb** credentials and `tls_ca_path` require an `https://` URL.
- **mqtt** must not reuse the input client ID or publish to an input or DLQ topic on the
  same broker.

Changing an output's endpoint under the same `id` is refused while data is buffered; see
[Add an output → Changing or removing](../how-to/add-an-output.md#changing-or-removing-an-output).

## Command-line flags

| Command | Does |
|---|---|
| `smarthome-ingest` | Runs the service. |
| `smarthome-ingest --check-config` | Validates env, routes, schemas and sinks, then exits. Prints `Configuration is valid (N routes, M sinks)`. |
| `smarthome-ingest --check-wal-settled` | Rollback gate. With the service stopped, exits 0 and prints `No pending candidate WAL` only if every named output journal under `WAL_DIR` is fully committed. Active, pending, torn, legacy flat or otherwise unknown state fails. See [Deploy → CD](../how-to/deploy-and-upgrade.md). |
| `smarthome-ingest --quarantine-export FILE` | Writes all unresolved rejected messages to `FILE`. Service must be stopped. |
| `smarthome-ingest --quarantine-resolve SEGMENT:OFFSET --export FILE` | Deletes rejected messages up to a reviewed export record. See [Deploy → Quarantine](../how-to/deploy-and-upgrade.md#rejected-messages-quarantine). |

## Shipped `compose.yaml`

The root `compose.yaml` hardcodes most settings and reads only these from your `.env`:

| Variable | Required | Purpose |
|---|---|---|
| `INGEST_IMAGE` | Yes | Image, e.g. `ghcr.io/hengsti/ingestion-service:v3.0.5`. |
| `INGEST_SINK_ENV_FILE` | Yes | File with the sink token variables. |
| `INGEST_OUTPUT_VOLUME` | Yes | Name of the disk-buffer volume. Never change it with data inside. |
| `MQTT_HOST`, `MQTT_PORT` | Yes | Broker. |
| `QUARANTINE_MAX_BYTES` | Yes | Quarantine budget. |
| `RUST_LOG` | Yes | Log level. |
| `INGEST_CONFIG_DIR` | No (`./config`) | Folder mounted to `/app/config`. |
| `MQTT_USERNAME`, `MQTT_PASSWORD`, `MQTT_TLS_CA_PATH` | No | Must be in `.env` or the shell, **not** in the sink env file (Compose blanks them otherwise). |

Hardcoded values worth knowing: `CACHE_BUFFER=10`, `CACHE_TTL_MS=30000`,
`FLUSH_INTERVAL_MS=10000`, `BATCH_SIZE=500`, `INPUT_QUEUE_CAPACITY=1000000`, and port 8085
exposed only inside the Compose network. Change them with a
[`compose.override.yaml`](../how-to/deploy-and-upgrade.md#expose-ports-or-change-settings).
