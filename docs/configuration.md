# Configuration Reference

Runtime settings are supplied through environment variables. Empty strings are treated as unset.
`INGEST_ROUTES_FILE` points to the required v3 route manifest and `INGEST_SINKS_FILE` points
to the required named-output configuration. Route-family and schema paths are resolved relative
to the route manifest.

## Input source

| Variable | Required | Default | Description |
|---|---:|---|---|
| `INPUT_SOURCE` | Yes | None | Selects the input transport. Only `mqtt` is implemented today (case-insensitive) |

The service ingests messages through a swappable `Source` abstraction (see `docs/architecture.md`). `INPUT_SOURCE` selects which implementation `build_source()` constructs at startup. Adding a new transport (e.g. Kafka) means adding a new `InputSourceKind` variant and a matching `Source`/`DlqPublisher` pair — no changes to `main.rs`'s wiring are required beyond that.

## Route bundle

| Variable | Required | Default | Description |
|---|---:|---|---|
| `INGEST_ROUTES_FILE` | Yes | None | Path to a v3 manifest listing route-family files. Each binding selects named outputs and explicit targets; schemas, mappings, calculations, measurements, and cache policy are loaded from the bundle. |

The shipped v3 manifest is [`config/routes.json`](../config/routes.json), with family files in
[`config/routes/`](../config/routes/). It is compiled once at startup;
an empty route list or invalid route/schema fails startup. Schema-resource paths are relative to the
bundle's directory, including paths in nested family files. Keep the manifest, listed family files
and every referenced schema file together when deploying; the
repository's firmware bundle stores its schemas under `config/schemas/`. The image includes the
repository bundle at `/app/config`; Compose can override it with a complete read-only bind mount.

Every subscribed topic, including firmware sensor and status traffic, must be represented by one
route in this bundle. The firmware sensor filter is `smarthome/+/bme680`; the status filter is
`smarthome/+/status`. Their measurements, schemas, mappings, calculations, and cache policy are in
[`config/routes/`](../config/routes/). For complete synthetic routes and payloads, see the
[climate example](../config/examples/climate/README.md) and
[family example](../config/examples/families/README.md). V1 inline bundles and v2 family
manifests are no longer accepted; see [file structure and migration](messages-and-routing.md#bundle-files).

The former `MQTT_TOPIC_SENSOR`, `MQTT_TOPIC_STATUS`, other non-DLQ `MQTT_TOPIC_*` variables, and
`ENFORCE_TOPIC_DEVICE_MATCH` are rejected at startup with a migration hint to use the route bundle.
Do not set them alongside `INGEST_ROUTES_FILE`; use the
[stopped-ingest filter/session migration procedure](operations.md#route-changes-and-subscription-migration)
when adopting the unified route bundle with a resumed persistent broker session.

### Static preflight

Run the same required-environment, journal-budget, route, schema, calculation, and output-type
checks as startup without connecting to MQTT or InfluxDB, opening journal directories, or binding
HTTP listeners:

```bash
./target/release/smarthome-ingest --check-config
```

For the deployed Compose environment and its read-only `config/` mount:

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
```

Both commands require the normal runtime environment variables to be set. To validate the
synthetic route example instead, set `INGEST_ROUTES_FILE` to
`config/examples/climate/routes.json` (or `/app/config/examples/climate/routes.json` in the
container). The example's route-bundle version and environment-variable reference are in
[`config/examples/climate/README.md`](../config/examples/climate/README.md).

This is static validation only. It does not prove that credentials work, the broker's
persistence/expiry/queue settings are correct, journal storage is writable, or target hardware
has sufficient capacity. Runtime storage preflight and operational evidence are still required.
This boundary follows the [side-effect-free preflight contract in issue #41](https://github.com/hengsti/ingestion-service/issues/41).

### Candidate output WAL settlement

After stopping a candidate and before restoring an older image, run the candidate image with
the same runtime environment and WAL mount:

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-wal-settled
```

The check acquires existing journal locks and reads the output inventory, cursors, and WALs
without creating or modifying journal data. It succeeds only when every owned output journal
is recognized and has no pending records. Missing, active, corrupt, or otherwise ambiguous
state fails closed; a missing output root is treated as no candidate WAL. Success prints
`No pending candidate WAL; settlement is proven.` This checks output WALs only, not quarantine
or source acknowledgement.

### Named output configuration

The runtime requires a version 3 route manifest and a version 1 sinks file. Both are loaded
and compiled together at startup and by `--check-config`.

The sinks file selected by `INGEST_SINKS_FILE` declares one to four instances, including
instances retained to drain existing output. Each entry supplies an `id`, backend-specific
settings, and `wal_max_bytes`. Give each instance a unique lowercase ID matching
`[a-z][a-z0-9_-]{0,63}`. The per-sink byte budget must cover the configured segment size and
journal headroom. Keep credentials out of JSON; credential fields name environment variables
that the candidate process must receive.

Example:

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

Influx entries require `url`, `org`, and `token_env`. MQTT entries require `host`, `port`,
and a stable, output-specific `client_id`; optional `username_env` and `password_env` must
be supplied together. Redis entries require a credential-free `redis://` or `rediss://` URL;
optional ACL username and password environment-variable names must be supplied together.
The route target is the Redis Stream key. Kafka entries require `bootstrap_servers`,
`client_id`, and `security_protocol`; the route target is a concrete topic. IoTDB entries
require an HTTP(S) base `url` and an existing table-model `database`; the route target is a
table name. MQTT, IoTDB, and Kafka credentials, when used, are supplied by paired environment
variables. MQTT credentials automatically enable verified TLS; private broker CAs can be
configured with `MQTT_TLS_CA_PATH` for the source or `tls_ca_path` for an MQTT output.
Credentialed IoTDB connections require HTTPS; a private PEM IoTDB CA can be supplied with
`tls_ca_path`. Kafka TLS can also use `tls_ca_path`. For example:

```json
{
  "id": "events",
  "type": "mqtt",
  "host": "mqtt.example.net",
  "port": 8883,
  "client_id": "smarthome-events-output",
  "username_env": "MQTT_EVENTS_USERNAME",
  "password_env": "MQTT_EVENTS_PASSWORD",
  "tls_ca_path": "/etc/ssl/certs/mqtt-ca.pem",
  "wal_max_bytes": 268435456
}
```

Redis example:

```json
{
  "id": "events",
  "type": "redis",
  "url": "rediss://redis.example.net:6379/0",
  "username_env": "REDIS_EVENTS_USERNAME",
  "password_env": "REDIS_EVENTS_PASSWORD",
  "wal_max_bytes": 268435456
}
```

Kafka and IoTDB examples:

```json
[
  {
    "id": "kafka-events",
    "type": "kafka",
    "bootstrap_servers": "kafka-1.example.net:9092,kafka-2.example.net:9092",
    "client_id": "smarthome-ingest-events",
    "security_protocol": "sasl_ssl",
    "sasl_mechanism": "scram-sha-512",
    "username_env": "KAFKA_EVENTS_USERNAME",
    "password_env": "KAFKA_EVENTS_PASSWORD",
    "tls_ca_path": "/etc/ssl/certs/kafka-ca.pem",
    "wal_max_bytes": 268435456
  },
  {
    "id": "iotdb-history",
    "type": "iotdb",
    "url": "https://iotdb.example.net:18080",
    "database": "smarthome",
    "username_env": "IOTDB_USERNAME",
    "password_env": "IOTDB_PASSWORD",
    "tls_ca_path": "/etc/ssl/certs/iotdb-ca.pem",
    "wal_max_bytes": 268435456
  }
]
```

Kafka output is feature-gated: build the binary with `--features kafka` (the Docker image
includes it by default). Build a minimal image without Kafka using
`docker build --build-arg ENABLE_KAFKA=false`. Kafka supports `plaintext`, `ssl`, `sasl_plaintext`, and
`sasl_ssl`; SASL protocols require `sasl_mechanism` and both credential variables. Supported
mechanisms are `plain`, `scram-sha-256`, and `scram-sha-512`. `tls_ca_path` is valid only for
TLS protocols. A binary without the Kafka feature rejects Kafka sink configuration at startup.
The Kafka encoder saves the target topic, device-ID key, and canonical JSON value before WAL
append; the sink waits for broker delivery reports. Provision the target topic before sending
data: the producer does not automatically create topics. A crash before cursor commit can
still replay a delivered message.

Redis appends the saved canonical JSON event to the configured Stream target. Successful
`XADD` replies permit WAL cursor advancement, but Redis persistence and replication settings
remain operator responsibilities. IoTDB targets an existing table in the configured
table-model database; create its schema before routing data. Tag columns must be STRING,
and field columns must match the prepared value types. IoTDB table and column names are
case-insensitive; columns within a route must be unique regardless of case, including the
injected `device_id`, and `time` is reserved. The adapter sends bounded tablet
requests and retains the WAL batch on errors. As with other outputs, a successful server
response followed by a crash before cursor commit can cause replay; these adapters do not
provide exactly-once delivery.

For a host preflight, export each referenced credential variable into the candidate's process
environment. For Compose, provide those variables using the required
`INGEST_SINK_ENV_FILE` or explicit service environment entries. The project `.env` supplies
Compose interpolation values; secret values must also be explicitly injected into the
container, including for a one-off `docker compose run`.

## MQTT

The broker variables below are required only when `INPUT_SOURCE=mqtt`. MQTT subscriptions come
exclusively from the compiled route bundle. `MQTT_TOPIC_DLQ` remains required and is only used as
the publish destination for rejected messages; it is not a subscription.

| Variable | Required | Default | Description |
|---|---:|---|---|
| `MQTT_HOST` | Only if `INPUT_SOURCE=mqtt` | None | MQTT broker host |
| `MQTT_PORT` | Only if `INPUT_SOURCE=mqtt` | None | MQTT broker port as `u16` |
| `MQTT_CLIENT_ID` | Only if `INPUT_SOURCE=mqtt` | None | Stable client id used verbatim for the required persistent MQTT session |
| `MQTT_CLEAN_SESSION` | No | `false` | Boolean. `true` is rejected; durable intake requires a persistent session so the broker can queue QoS 1 messages while ingest is offline |
| `MQTT_USERNAME` | No | None | Optional MQTT username |
| `MQTT_PASSWORD` | No | None | Optional MQTT password |
| `MQTT_TLS_CA_PATH` | No | None | Optional PEM CA certificate for MQTT TLS; credentials enable TLS automatically |
| `MQTT_TOPIC_DLQ` | Yes at runtime | None | DLQ publish topic |

The MQTT client enforces a fixed 128 KiB maximum wire-packet size, including packet headers,
topic, and payload. The application rejects payloads larger than 64 KiB before JSON decoding;
messages between these limits can be received and durably quarantined as oversized. Packets
above the MQTT wire limit are outside the local quarantine guarantee. Rejection reasons are
bounded to 4,096 UTF-8 bytes; quarantine journal capacity is separately bounded by
`QUARANTINE_MAX_BYTES`.

MQTT sink clients are independent from source/DLQ clients and from other named outputs. They
use a persistent session and must have client IDs distinct from every other configured MQTT
client on the same host/port. A route's MQTT output target is a concrete topic name (no `+`
or `#`), and the complete QoS 1 PUBLISH packet—including topic, packet identifier, fixed
header and encoded JSON payload—must fit within the output-specific 1 MiB limit before any
WAL fan-out occurs. Output uses `retain=false`. It submits up to 16 WAL records in order and
waits for every broker PUBACK before the forwarder commits the batch. A timeout retains that
single attempt and does not enqueue a duplicate while its packet IDs remain outstanding.
Broker PUBACK confirms receipt by the broker only; a crash before cursor commit can replay it.

Preflight rejects direct output-to-input-filter or output-to-DLQ loops when both roles use
the same configured MQTT host and port, and rejects same-broker client-ID collisions. Topic
names may be identical on different configured brokers. Host aliases and external broker
bridges are not discovered, so operators must still avoid loops across aliases or bridged
brokers.

With `MQTT_CLEAN_SESSION=false`, a client id must be used by only one ingest instance at a time. A second instance with the same id takes over the session from the first.

The source reconciles the route bundle's filters at startup and after reconnect. A synced,
two-slot subscription manifest in `WAL_DIR` records the broker/client identity and known filters;
each slot is limited to 16 KiB within the WAL metadata reserve. The
service persists the union of known and desired filters before changing the broker session, then
reports ready only after the current filters receive QoS 1 grants and obsolete filters are
acknowledged as unsubscribed. Messages already queued or in flight for removed filters can still
arrive; unmatched messages are durably rejected and may also be published to the DLQ.

MQTT 3.1.1 cannot enumerate subscriptions in a resumed session. If a persistent session predates
the manifest, startup fails closed until an operator verifies and supplies the old filters. See
[route changes and subscription migration](operations.md#route-changes-and-subscription-migration).
Do not delete the manifest or replace the broker session as a shortcut; either can hide queued
work.

The durable intake contract requires publisher QoS 1, the stable unique client ID, a persistent
broker session, retained broker state, and explicitly sized broker session expiry and per-client
queue/storage limits. PUBACK is eligible only after the output WAL or quarantine record is synced;
queue or journal pressure leaves input unacknowledged. If broker expiry or capacity is exceeded,
the broker may discard messages and replay is no longer guaranteed. A persistent session is
bounded storage, not a lossless-delivery guarantee. See the
[broker deployment prerequisites](../config/examples/deployment/README.md).

## InfluxDB named outputs

InfluxDB connection settings are stored per output in `INGEST_SINKS_FILE`, not in global
`INFLUX_*` environment variables. The `token_env` field names the environment variable
that supplies the write token; the token is loaded as a `SecretString` and is never stored
in the JSON file.

The write endpoint is built as:

```text
<sink.url>/api/v2/write?org=<urlencoded org>&bucket=<urlencoded bucket>&precision=ms
```

Each route-family binding uses an explicit output such as
`{"sink":"history","target":"example-metrics"}` to select a configured sink and literal
bucket name. Targets are required; there is no fallback bucket or environment expansion.
Bucket names must contain 1..255 UTF-8 bytes,
without control characters or surrounding whitespace. Invalid names fail startup and
`--check-config` with value-free diagnostics. Names are literal buckets, with no aliases
or environment expansion. Preflight is offline: it does not check bucket existence or
token permissions. Missing buckets and denied writes retain that sink's pending output
for retry.

Different named outputs may use independent endpoints, organizations, tokens, targets,
WALs, and byte budgets. Keep credentials out of route and sink JSON; provision each bucket
and grant the corresponding token write access. See the [synthetic output example](../config/examples/sink-targets/README.md)
and the [single-output migration procedure](wal-and-reliability.md#single-output-to-named-output-migration).

## Batching

| Variable | Required | Default | Description |
|---|---:|---|---|
| `BATCH_SIZE` | Yes | None | Maximum WAL entries per sink write |
| `FLUSH_INTERVAL_MS` | Yes | None | Positive time trigger for partial WAL batches |

Use a larger `BATCH_SIZE` for higher throughput and fewer HTTP writes. Use a smaller `FLUSH_INTERVAL_MS` for lower end-to-end latency.

## WAL

| Variable | Required | Default | Description |
|---|---:|---|---|
| `WAL_DIR` | Yes | None | Root for named output journal directories, output inventory, and the MQTT subscription manifest |
| `WAL_SEGMENT_BYTES` | No | `67108864` | Segment rotation threshold in bytes |
| `WAL_QUEUE_CAPACITY` | No | `16384` | Capacity of the bounded channel into the WAL writer; must be greater than zero |
| `QUARANTINE_DIR` | Yes | None | Separate, exclusively owned journal for rejected input |
| `QUARANTINE_MAX_BYTES` | Yes | None | Maximum accounted bytes for the quarantine journal |

Use separate writable, persistent local directories for `WAL_DIR` and `QUARANTINE_DIR`.
The service acquires an OS-backed exclusive lock and checks file creation, writing, syncing,
renaming, and reading in each directory before starting MQTT. Rejected messages are synced to
the quarantine journal before the supplementary MQTT DLQ publish. Locks are advisory and require
a filesystem that supports them; all journal users must honor the same lock file. Do not remove
`.journal.lock` while a process may still own the directory.

Both byte limits must be positive and at least:

```text
65536 + 2 * (max(WAL_SEGMENT_BYTES, 1048580) + 4096) + 4096
```

The minimum provides room for a retained segment, an empty post-rotation segment, one maximum
1 MiB record plus its four-byte frame header, and metadata. With the default segment size it is
134295552 bytes. Existing journal metadata or a recovered retained segment larger than the
configured segment size can require a larger WAL limit; startup reports the computed minimum.

Accounting covers segment file lengths, existing journal lock/cursor/probe file lengths, a
4096-byte allowance per segment, a 65536-byte fixed metadata reserve, and reservations for queued
appends. The reserve covers up to 32768 bytes of existing metadata while keeping at least 32768
bytes for future housekeeping; existing metadata above that amount is charged on top,
conservatively until restart. These are logical accounting limits, not filesystem quotas: other
processes, filesystem allocation overhead, or a shared disk can still exhaust free space. Provision
and monitor the underlying storage separately.

When WAL capacity is exhausted, a pipeline worker keeps its current event and waits for committed
segments to be reclaimed. Shutdown releases these pressure waits and gives workers and the
forwarder a shared five-second drain deadline; unfinished input remains unacknowledged and
uncommitted WAL entries remain available for replay.
For QoS 1 messages, MQTT acknowledgement is deferred until the output WAL or quarantine append is
durable. A full input queue leaves the message unacknowledged; persistent broker sessions are
required for redelivery after a disconnect. QoS 0 and clean-session operation do not provide
crash-safe broker redelivery, so these limits do not provide end-to-end delivery guarantees.

## Input Queue

| Variable | Required | Default | Description |
|---|---:|---|---|
| `INPUT_QUEUE_CAPACITY` | No | `16384` | Total ingest queue capacity distributed across workers |

The service divides `INPUT_QUEUE_CAPACITY` by worker count to create one bounded queue per worker. Keep this value at least as large as the maximum worker count, which is 8, so every worker receives a non-zero channel capacity.

## HTTP, Cache, and Metrics

| Variable | Required | Default | Description |
|---|---:|---|---|
| `CACHE_BIND` | Yes | None | Cache API bind address, for example `0.0.0.0:8085` or `localhost:8085` |
| `CACHE_TTL_MS` | Yes | None | Age threshold used to mark cached device states as stale |
| `CACHE_BUFFER` | Yes | None | Positive maximum cached devices and SSE broadcast buffer size |
| `METRICS_BIND` | Yes | None | Prometheus socket address with a numeric IP, for example `0.0.0.0:9090` |

`CACHE_BUFFER` is used for two limits:

- Maximum number of devices retained in the latest-state cache.
- Number of events retained in the SSE broadcast channel.

Only routes with `cache: true` update the cache. When it is full, a new device replaces the
least recently received entry only if its receive sequence is newer; older delayed records
are ignored by the cache but continue through the pipeline.

## Docker Compose

[`compose.yaml`](../compose.yaml) in the repository root defines the `ingest` service with the full environment contract above. Only the variables below are read from the Compose environment (shell or the project root `.env`, which is git-ignored); change other values with an override file. The file has no fallback values: `docker compose` fails with an error naming the variable if a required one is missing.

| Variable | Required | Used for |
|---|---:|---|
| `INGEST_IMAGE` | Yes | Immutable image reference; deployment uses a registry digest |
| `INGEST_CONFIG_DIR` | No | Existing Server-owned route/schema/sinks directory mounted read-only at `/app/config`; defaults to `./config` |
| `INGEST_SINK_ENV_FILE` | Yes | Host file containing the token environment variables referenced by the sinks file |
| `INGEST_OUTPUT_VOLUME` | Yes | Named volume mounted at `WAL_DIR` |
| `MQTT_HOST` | Yes | Broker hostname |
| `MQTT_PORT` | Yes | Broker port |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | No | Passed to the container only when set |
| `MQTT_TLS_CA_PATH` | No | Passed to the container only when set; mount the CA file at this container path |
| `QUARANTINE_MAX_BYTES` | Yes | Quarantine journal byte limit; each output has its own `wal_max_bytes` in the sinks file |
| `RUST_LOG` | Yes | Log filter, e.g. `info` |

`WAL_DIR` is `/data/wal` and `QUARANTINE_DIR` is `/data/quarantine`; each has a matching named
volume. Keep paths and mounts aligned. `WAL_SEGMENT_BYTES` and `WAL_QUEUE_CAPACITY` are not set,
so the code defaults apply. The image `HEALTHCHECK` is used as-is.

Compose mounts the complete `INGEST_CONFIG_DIR` read-only at `/app/config` and sets
`INGEST_ROUTES_FILE=/app/config/routes.json` and
`INGEST_SINKS_FILE=/app/config/sinks.json`. For deployment, keep the full bundle under
`/opt/smarthome-stack/smarthome-ingest/config` as described in
[Releasing and Deploying](releasing.md); all referenced schema files must be present in that
bundle. CD honors this selection, preflights the actual directory against the candidate image
on every deployment, and saves recovery copies without mounting them as runtime configuration.
The workflow never installs repository examples over operator files. Missing directories fail
instead of being silently created by Docker.

CI renders the file with `docker compose config` and compares its `environment` keys with the variables read in `src/config.rs`. A variable that the code does not read, or a missing required variable, fails the build. Update `compose.yaml`, `src/config.rs`, and this page together.

See [Operations](operations.md#run-with-docker-compose) for standalone use.

## Logging

The Docker image sets:

```text
RUST_LOG=info
```

The binary initializes JSON structured tracing using `tracing_subscriber` and reads `RUST_LOG` through the default environment filter.

Useful examples:

```bash
RUST_LOG=info cargo run --release
RUST_LOG=smarthome_ingest=debug cargo run --release
```

## Minimal Local Configuration

Use a sinks file whose endpoint is reachable from the local process; the shipped file is
configured for the Compose network.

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
