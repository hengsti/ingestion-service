# Add a device

Teach smarthome-ingest a new device type with one route file and one JSON Schema. No code
changes, no rebuild. Only a restart.

This guide adds a Zigbee2MQTT temperature sensor that publishes:

```text
topic:   zigbee2mqtt/livingroom-climate
payload: {"temperature":21.3,"humidity":48.2,"battery":97,"linkquality":120}
```

> [!IMPORTANT]
> The device must publish with **QoS 1**. In Zigbee2MQTT set `qos: 1` for the device in
> `configuration.yaml`. QoS 0 messages are rejected.

## 1. Describe the payload (raw schema)

Create `config/schemas/climate/zigbee-climate.schema.json`. Messages that don't match are
quarantined instead of written to your database.

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "required": ["temperature", "humidity"],
  "properties": {
    "temperature": { "type": "number", "minimum": -40, "maximum": 85 },
    "humidity":    { "type": "number", "exclusiveMinimum": 0, "maximum": 100 },
    "battery":     { "type": "number", "minimum": 0, "maximum": 100 },
    "linkquality": { "type": "integer", "minimum": 0, "maximum": 255 }
  }
}
```

## 2. Write the route file

Create `config/routes/zigbee-climate.json`:

```json
{
  "routes": [
    {
      "id": "livingroom-climate",
      "topic": "zigbee2mqtt/livingroom-climate",
      "outputs": [{ "sink": "history", "target": "sensors" }]
    }
  ],
  "mapping": {
    "schema": "schemas/climate/zigbee-climate.schema.json",
    "device_id": { "topic_segment": 1 },
    "measurement": "climate",
    "tags": { "room": "livingroom" },
    "fields": {
      "temp_c":       { "pointer": "/temperature", "type": "float" },
      "rel_hum_perc": { "pointer": "/humidity",    "type": "float" },
      "battery_perc": { "pointer": "/battery",     "type": "float",   "optional": true },
      "linkquality":  { "pointer": "/linkquality", "type": "integer", "optional": true }
    },
    "timestamp": { "source": "received_at" },
    "calculations": ["dew_point", "absolute_humidity"],
    "cache": true
  }
}
```

What each part does:

| Key | Meaning |
|---|---|
| `routes[].topic` | MQTT topic to subscribe to. `+` and `#` wildcards are allowed. |
| `routes[].outputs` | Where to write: a sink ID from `sinks.json` plus a target (the InfluxDB bucket here). |
| `device_id` | `topic_segment: 1` takes the 2nd topic level (`livingroom-climate`), counting from 0. |
| `measurement` | InfluxDB measurement name. |
| `tags` | Indexed labels. `house` and `room` default to `"undefined"` when not set. |
| `fields` | Values to store: JSON pointer into the payload plus a type. |
| `calculations` | Derived values. They need fields named `temp_c` / `rel_hum_perc`; see [Calculations](../reference/calculations.md). |
| `cache: true` | Show the latest value under `/v1/state`. |

> [!TIP]
> Several devices with the same payload can share one file: add more entries to `routes`.
> They all use the same `mapping`.

## 3. Register the file

Add the file to `route_files` in `config/routes.json`:

```json
"route_files": [
  "routes/firmware-sensor.json",
  "routes/zigbee-climate.json"
]
```

## 4. Validate and restart

```bash
docker compose run --rm --no-deps ingest /app/smarthome-ingest --check-config
# Configuration is valid (10 routes, 1 sinks).
docker compose restart ingest
```

If validation fails, the error names the file and field. The running service keeps its old
config until you restart.

## 5. Check it

```bash
curl http://localhost:8085/v1/state/livingroom-climate
```

Nothing arrives? See [Troubleshooting](troubleshoot.md).

## More options

- **Use the device's own timestamp:** `"timestamp": {"source": "payload", "pointer": "/ts", "format": "epoch_ms"}`
- **Take a tag from the payload or topic:** `"room": {"pointer": "/room"}` or `{"topic_segment": 2}`
- **Default for a missing field:** `{"pointer": "/battery", "type": "float", "default": 100}`
- **Check the output too:** add `"output_schema"` to validate the record before it is stored.

All keys and rules: [Routes reference](../reference/routes.md). More example bundles:
[`config/examples`](../../config/examples).
