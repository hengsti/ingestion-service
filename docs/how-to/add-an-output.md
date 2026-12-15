# Add an output

An **output** (sink) is a destination such as InfluxDB. Outputs are defined once in
`config/sinks.json`; routes then pick an output and a **target** (bucket, topic, stream…).

Each output has its own disk buffer (WAL). If one database is down, the others keep receiving
data and the failed one catches up later.

## 1. Add the output to `sinks.json`

Pick the snippet for your database and add it to the `sinks` array (max. 4 outputs).

**InfluxDB v2**: target = bucket

```json
{ "id": "history", "type": "influx", "url": "http://influxdb:8086", "org": "smarthome",
  "token_env": "INGEST_HISTORY_TOKEN", "wal_max_bytes": 536870912 }
```

**MQTT**: target = topic (no wildcards). Published as canonical JSON, QoS 1, not retained.

```json
{ "id": "events", "type": "mqtt", "host": "mqtt.example.net", "port": 8883,
  "client_id": "smarthome-ingest-events",
  "username_env": "EVENTS_MQTT_USERNAME", "password_env": "EVENTS_MQTT_PASSWORD",
  "wal_max_bytes": 268435456 }
```

**Redis Streams**: target = stream key. Each record is `XADD <key> * payload <json>`.

```json
{ "id": "stream", "type": "redis", "url": "redis://redis:6379/0",
  "wal_max_bytes": 268435456 }
```

**Kafka**: target = topic (must already exist). Key = device ID, value = canonical JSON.

```json
{ "id": "kafka", "type": "kafka", "bootstrap_servers": "kafka:9092",
  "client_id": "smarthome-ingest", "security_protocol": "plaintext",
  "wal_max_bytes": 268435456 }
```

**Apache IoTDB** (table model, REST): target = table (must already exist).

```json
{ "id": "iotdb", "type": "iotdb", "url": "http://iotdb:18080", "database": "smarthome",
  "wal_max_bytes": 268435456 }
```

| Field | Rule |
|---|---|
| `id` | Lowercase, starts with a letter: `[a-z][a-z0-9_-]{0,63}` |
| `wal_max_bytes` | Disk budget for this output's buffer. Minimum 134295552 (≈128 MiB) with default settings. See [Reliability → Sizing](../explanation/reliability.md#sizing). |
| `*_env` | **Name** of an environment variable holding the secret, never the secret itself |

Optional security settings:

| Output | Credentials | TLS |
|---|---|---|
| MQTT | `username_env` + `password_env` (credentials turn TLS on) | `tls_ca_path` for a private CA |
| Redis | `username_env` + `password_env` | Use a `rediss://` URL |
| Kafka | `security_protocol` `sasl_plaintext` or `sasl_ssl` + `sasl_mechanism` (`plain`, `scram-sha-256`, `scram-sha-512`) + `username_env` + `password_env` | `security_protocol` `ssl` or `sasl_ssl`; optional `tls_ca_path` |
| IoTDB | `username_env` + `password_env` (requires an `https://` URL) | `tls_ca_path` |

Credentials always come in pairs. All keys: [Configuration → Sinks file](../reference/configuration.md#sinks-file).

## 2. Prepare the destination

| Output | Prepare |
|---|---|
| InfluxDB | Create the bucket(s). Give the token write access to them. |
| Kafka | Create the topic(s). The service never auto-creates topics. |
| IoTDB | Create the database and table. Columns: every tag (incl. `device_id`, `house`, `room`) as `STRING TAG`; fields as `DOUBLE` (float), `INT64` (integer/unsigned), `BOOLEAN` or `STRING`. |
| MQTT, Redis | Nothing |

## 3. Provide the secrets

Add each `*_env` variable to the container environment. With the repository's
`compose.yaml`, put them in the file named by `INGEST_SINK_ENV_FILE`:

```text
INGEST_HISTORY_TOKEN=<influx-token>
EVENTS_MQTT_USERNAME=ingest
EVENTS_MQTT_PASSWORD=<password>
```

## 4. Point routes at it

In a route file, add an entry to `outputs`. One route can write to several outputs:

```json
"outputs": [
  { "sink": "history", "target": "sensors" },
  { "sink": "events",  "target": "home/telemetry/climate" }
]
```

## 5. Validate and restart

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
docker compose up -d --force-recreate ingest   # recreate so the updated env file is applied
curl -s http://localhost:8085/v1/operations   # each output appears under "sinks"
```

## Changing or removing an output

> [!WARNING]
> An output's endpoint (`url`, `org`, `host`, `port`, `client_id`, `bootstrap_servers`,
> `database`…) is locked to its `id`, because buffered data must be replayed to the same place.
> Changing it under the same `id` stops the service from starting.

To move an output to a new endpoint:

1. Add a new output with a **new `id`** and switch your routes to it.
2. Keep the old output in `sinks.json` until it has delivered everything
   (`oldest_pending_output_age_seconds` is `0` for it in `/v1/operations`).
3. Remove the old output and restart.

Removing an output that still has buffered data is refused at startup. `wal_max_bytes` and
credentials can be changed at any time.

## Payload formats

InfluxDB receives line protocol (millisecond precision). MQTT, Redis and Kafka receive this
JSON:

```json
{
  "version": 1,
  "route_id": "firmware-sensor",
  "device_id": "esp32-1",
  "measurement": "bme680",
  "timestamp_ms": 1767225600000,
  "tags": { "device_class": "esp32-bme680", "device_id": "esp32-1", "house": "undefined", "room": "undefined" },
  "fields": { "temp_c": { "type": "float", "value": 22.5 } },
  "source_topic": "smarthome/esp32-1/bme680",
  "source_metadata": { "retained": false }
}
```
