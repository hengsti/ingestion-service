# Getting started

Run a local demo with an MQTT broker, InfluxDB and smarthome-ingest, then send one sensor
reading through the whole pipeline. Time: about 5 minutes.

**You need:** Docker with Compose v2 and `curl`.

> [!WARNING]
> The demo stack uses fixed demo passwords and an open MQTT broker. Use it only on your own
> machine. For real installations see [Deploy and upgrade](how-to/deploy-and-upgrade.md).

## 1. Start the stack

```bash
git clone https://github.com/hengsti/ingestion-service.git
cd ingestion-service/config/examples/quickstart
docker compose up -d --build
```

The first build compiles the service and takes a few minutes. It starts:

| Service | Address | Purpose |
|---|---|---|
| `mosquitto` | `localhost:1883` | MQTT broker |
| `influxdb` | <http://localhost:8086> (user `admin`, password `quickstart-password`) | Database |
| `ingest` | <http://localhost:8085> (API), <http://localhost:9090/metrics> | This service |

The service loads the shipped example config from [`config/`](../config): routes for an
ESP32 BME680 sensor, Shelly plugs and Aqara sensors, written to InfluxDB.

## 2. Check that it is ready

```bash
curl -i http://localhost:8085/readyz
```

You should see `HTTP/1.1 200 OK`. If you get `503`, wait a few seconds and retry; the
service waits until its MQTT subscriptions are confirmed.

## 3. Send a sensor reading

```bash
docker compose exec mosquitto mosquitto_pub -q 1 -t smarthome/esp32-1/bme680 -m \
  '{"device_id":"esp32-1","device_class":"esp32-bme680","fw_version":"1.0.0","time_ms":0,"time_iso":"2026-01-01T00:00:00Z","time_valid":false,"data":{"temp_c":22.5,"rel_hum_perc":45,"pressure_hpa":1013.25,"gas_ohm":50000,"altitude_m":500}}'
```

> [!IMPORTANT]
> Always publish with **QoS 1** (`-q 1`). QoS 0 messages are rejected because they cannot be
> delivered reliably.

`time_valid: false` tells the route to use the time the message was received, so the point
shows up as "now" in InfluxDB.

## 4. See the result

**Latest value** from the built-in cache:

```bash
curl http://localhost:8085/v1/state/esp32-1
```

```jsonc
{
  "ttl_ms": 60000,
  "device_id": "esp32-1",
  "sensor": {
    "stale": false,
    "last_seen_ms": 1767225600000,
    "value": {
      "temp_c": 22.5,
      "rel_hum_perc": 45.0,
      "dew_point_c": 9.96,
      "iaq_score": 97.92,
      "iaq_text": "Air quality is Good"
      // … more fields
    }
  }
}
```

The service added derived values such as dew point and air quality. See
[Calculations](reference/calculations.md).

**History in InfluxDB:** open <http://localhost:8086>, log in, go to **Data Explorer**, select
bucket `sensors` → measurement `bme680` → field `temp_c`, then **Submit**.

**Live updates:** `curl -N http://localhost:8085/v1/stream` prints every new reading.

## 5. Send an invalid message

In a second terminal, watch the dead-letter topic:

```bash
docker compose exec mosquitto mosquitto_sub -t smarthome/_dlq/ingest -v
```

Then publish a reading with a missing field:

```bash
docker compose exec mosquitto mosquitto_pub -q 1 -t smarthome/esp32-1/bme680 -m '{"device_id":"esp32-1"}'
```

The DLQ topic shows the original payload and the validation error. The message is also kept
in the local quarantine journal, so nothing is lost silently.

## 6. Clean up

```bash
docker compose down -v
```

## Next steps

- Ingest your own devices: [Add a device](how-to/add-a-device.md)
- Write to another database: [Add an output](how-to/add-an-output.md)
- Run it for real: [Deploy and upgrade](how-to/deploy-and-upgrade.md)
