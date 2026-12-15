# Deploy and upgrade

Run smarthome-ingest next to your existing MQTT broker and database with Docker Compose.

## Before you start

| Check | Why |
|---|---|
| Devices publish with **QoS 1** | QoS 0 messages are rejected. In Zigbee2MQTT set `qos: 1` per device. |
| Broker has **persistence** and a **session expiry** (e.g. 1 h+) | The broker holds messages while ingest restarts. |
| InfluxDB bucket(s) and a write token exist | The service does not create buckets. |
| ~1 GiB free disk for the volumes | Each output's buffer plus the quarantine (budgets below). |

Broker details: [`config/examples/deployment`](../../config/examples/deployment/README.md).

## Install

**1. Get the files.** You need [`compose.yaml`](../../compose.yaml) and a `config/` folder with
`routes.json`, `sinks.json`, route files and schemas. Start from the repository's
[`config/`](../../config) and adapt it ([Add a device](add-a-device.md),
[Add an output](add-an-output.md)).

**2. Pick an image.** Release images are **ARM64 only**:

```text
ghcr.io/hengsti/ingestion-service:v<version>
```

On x86 build your own: `docker build -t smarthome-ingest:local .` (from the repository root).

**3. Create `.env`** next to `compose.yaml` (keep it private, `chmod 600 .env`):

```bash
INGEST_IMAGE=ghcr.io/hengsti/ingestion-service:v3.0.5
INGEST_CONFIG_DIR=./config
INGEST_SINK_ENV_FILE=./sink-secrets.env
INGEST_OUTPUT_VOLUME=smarthome-ingest-output
RUST_LOG=info
MQTT_HOST=192.168.1.10
MQTT_PORT=1883
QUARANTINE_MAX_BYTES=268435456
# Only if the broker needs a login. This turns on TLS, so also use the TLS port (e.g. 8883):
# MQTT_PORT=8883
# MQTT_USERNAME=ingest
# MQTT_PASSWORD=change-me
# MQTT_TLS_CA_PATH=/app/config/ca.pem
```

> [!NOTE]
> Put broker credentials in `.env`. Values for `MQTT_USERNAME`/`MQTT_PASSWORD` in the sink
> secrets file are ignored by this `compose.yaml`.

**4. Create the sink secrets file** (`sink-secrets.env`, `chmod 600`). One line per `*_env`
name used in `sinks.json`:

```bash
INGEST_HISTORY_TOKEN=<influxdb-write-token>
```

**5. Validate, start, check.**

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
docker compose up -d
docker compose exec ingest wget -q --spider http://localhost:8085/readyz && echo ready
```

### Expose ports or change settings

`compose.yaml` publishes no host ports and fixes some tuning values. Override them in
`compose.override.yaml`, which Compose picks up automatically:

```yaml
services:
  ingest:
    ports:
      - "8085:8085"   # HTTP API
      - "9090:9090"   # Prometheus metrics
    environment:
      CACHE_BUFFER: "200"   # default in compose.yaml is 10 cached devices
```

All settings: [Configuration](../reference/configuration.md).

## Change routes or outputs

No new image needed. Edit the JSON files, then:

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
docker compose up -d --force-recreate ingest   # recreate so env file changes are applied
```

If validation fails, nothing changes; the running service keeps its old config.
MQTT subscriptions are updated automatically on restart.

## Upgrade

1. Read the release notes for breaking changes.
2. Set the new `INGEST_IMAGE` in `.env`.
3. Validate and switch:

   ```bash
   docker compose pull
   docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
   docker compose up -d
   ```

Buffered data in the volumes is kept and delivered by the new version.

> [!CAUTION]
> **Never delete the `wal` or `quarantine` volumes** to "fix" a start problem: they contain
> data that was acknowledged to the broker but not yet delivered.
> Older versions cannot read newer config or buffer formats, so to roll back across a breaking
> release you also need the old config and a fully delivered buffer.

## Rejected messages (quarantine)

Invalid messages are stored in the quarantine volume and, best effort, published to
`smarthome/_dlq/ingest`. The quarantine is never deleted automatically. When it fills up,
the service stops accepting new messages (`/readyz` → 503).

Export it, review, then mark the reviewed part as resolved to free space:

```bash
docker compose stop ingest
mkdir -p export && sudo chown 1000 export      # container runs as UID 1000
docker compose run --rm --no-deps -v "$PWD/export:/export" ingest \
  /app/smarthome-ingest --quarantine-export /export/rejections.jsonl

# Pick the "offset_after" of the last record you reviewed, e.g. 1:12345
docker compose run --rm --no-deps -v "$PWD/export:/export" ingest \
  /app/smarthome-ingest --quarantine-resolve 1:12345 --export /export/rejections.jsonl
docker compose start ingest
```

Resolution only succeeds if the export file is complete and unchanged.

## Automated deployment (CD)

Maintainers release with a tag. The pipeline builds the ARM64 image, deploys it to the
self-hosted runner and rolls back if `/readyz` fails.

| Task | How |
|---|---|
| Release | Bump `version` in `Cargo.toml` + `Cargo.lock`, merge, then `git tag vX.Y.Z && git push origin vX.Y.Z` |
| Deploy a branch build | **Actions → CD → Run workflow**, leave `image_tag` empty |
| Redeploy / roll back | **Actions → CD → Run workflow**, `image_tag` = `vX.Y.Z` or `sha-<40-char-sha>` |

<details>
<summary>How CD works in detail</summary>

- Deploys to `/opt/smarthome-stack/smarthome-ingest` by image **digest**, never `latest`.
- Runs `--check-config` with the new image against the host's config before switching.
- Waits up to 3 minutes for `/readyz`. On failure it rolls back automatically **only** if
  `--check-wal-settled` proves the new version left no undelivered data; otherwise the new
  container stays stopped for manual recovery.
- Each release's resolved Compose file and `.env` are saved in `.deploy-state/` (mode 700,
  contains secrets, never pruned automatically).
- Config files on the host are never overwritten by CD.

</details>

<details>
<summary>Upgrading a broker session from versions before the subscription manifest</summary>

Very old versions did not record their MQTT subscriptions. If startup reports an unknown
resumed session:

1. Stop every instance using the client ID.
2. Collect the full list of topic filters that old installation subscribed to (old
   `MQTT_TOPIC_SENSOR`/`MQTT_TOPIC_STATUS` values etc., never the DLQ topic).
3. In the WAL volume, write `.mqtt-subscriptions.1.json` (max. 16 KiB):

   ```json
   {
     "generation": 1,
     "trusted": true,
     "identity": { "host": "<MQTT_HOST>", "port": 1883, "client_id": "<MQTT_CLIENT_ID>" },
     "filters": ["smarthome/+/sensor", "smarthome/+/status"]
   }
   ```

4. Start one instance and wait for `/readyz` = 200.

Never clear the broker session or change the client ID to get around this. Queued messages
would be lost.

</details>
