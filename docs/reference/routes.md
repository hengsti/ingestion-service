# Routes reference

A route says: *"messages on this topic are validated against this schema, turned into this
record, and written to these outputs."* Step-by-step example: [Add a device](../how-to/add-a-device.md).

Routes live in three kinds of files, all inside the folder that holds the manifest:

```text
config/
├── routes.json          ← manifest (INGEST_ROUTES_FILE)
├── routes/*.json        ← route families
└── schemas/**/*.json    ← JSON Schemas
```

All paths are relative to the manifest's folder and must not leave it.

## Manifest

```json
{
  "version": 3,
  "route_files": ["routes/firmware-sensor.json", "routes/shelly-plug.json"],
  "schema_resources": {
    "https://smarthome-ingest/base.schema.json": "schemas/esp32-bme680/base.schema.json"
  }
}
```

| Key | Required | Description |
|---|---|---|
| `version` | Yes | Must be `3`. |
| `route_files` | Yes | Family files to load. No duplicates, no globs. |
| `schema_resources` | No | Map of `$id` URI → file, for schemas that `$ref` shared schemas. |

## Route family

One file = one `mapping` shared by one or more devices (`routes`).

```json
{
  "routes": [
    { "id": "plug-office", "topic": "shellies/plug-office/status/switch:0",
      "outputs": [{ "sink": "history", "target": "sensors" }] }
  ],
  "mapping": { "schema": "…", "device_id": { "topic_segment": 1 }, "measurement": "…",
               "fields": { … }, "timestamp": { "source": "received_at" } }
}
```

### `routes[]`

| Key | Description |
|---|---|
| `id` | Unique across all files. Used as the `route` label in metrics. |
| `topic` | MQTT topic filter. `+` = one level, `#` = rest. Filters of different routes **must not overlap**, and none may match the DLQ topic. |
| `outputs` | One or more `{ "sink": "<sink id>", "target": "<bucket/topic/stream/table>" }`. Each sink at most once. Target: 1–255 chars, no surrounding spaces. |

### `mapping`

| Key | Required | Description |
|---|---|---|
| `schema` | Yes | JSON Schema for the raw payload. Failing messages are rejected. |
| `output_schema` | No | JSON Schema checked against the finished record: `route_id`, `device_id`, `measurement`, `timestamp_ms`, `tags`, `fields`, `source_topic`, `retained`. If it limits tag names, it must allow `house` and `room`. |
| `device_id` | Yes | Where the device ID comes from. See [Device ID](#device-id). |
| `measurement` | Yes | Record name (InfluxDB measurement). Must not start with `#`. |
| `tags` | No | Labels: `"name": <source>`. See [Tags](#tags). |
| `fields` | Yes | Values to store. At least one. See [Fields](#fields). |
| `timestamp` | Yes | See [Timestamp](#timestamp). |
| `calculations` | No | Derived fields. See [Calculations](calculations.md). |
| `cache` | No (`false`) | `true` shows the latest record under `/v1/state`. |

Unknown keys are rejected everywhere.

## Device ID

| Form | Example | Takes the ID from |
|---|---|---|
| Fixed string | `"zigbee2mqtt-bridge"` | The config. |
| Topic level | `{ "topic_segment": 1 }` | Topic level 1 (counting from 0): `smarthome/`**`esp32-1`**`/bme680`. |
| Payload | `{ "pointer": "/device_id" }` | The payload. Must be a non-empty string. |
| Both, must match | `{ "pointer": "/device_id", "topic_segment": 1 }` | The payload, rejected if it differs from the topic level. |

`topic_segment` must point at a fixed level, not at `+` or `#`.

## Tags

Tags are string labels (indexed in InfluxDB). Each value is one of:

| Form | Example |
|---|---|
| Fixed string | `"room": "kitchen"` |
| Topic level | `"room": { "topic_segment": 2 }` (must be a fixed level) |
| Payload string | `"room": { "pointer": "/room" }` (missing or not a string → rejected) |

- `house` and `room` are always present. If you don't set them, they are `"undefined"`.
- `device_id` is added automatically and is reserved.
- A tag can't have the same name as a field.

## Fields

```json
"temp_c":  { "pointer": "/data/temp_c", "type": "float" },
"battery": { "pointer": "/battery", "type": "float", "optional": true },
"mode":    { "pointer": "/mode", "type": "string", "default": "auto" }
```

| Key | Description |
|---|---|
| `pointer` | [JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) into the payload, e.g. `/data/temp_c`. |
| `type` | `float`, `integer` (signed 64-bit), `unsigned` (64-bit), `boolean`, `string`. |
| `optional` | `true`: skip the field if the pointer is missing. |
| `default` | Value to use if the pointer is missing. Must match `type`. Not combinable with `optional`. |

If a required value is missing, or has the wrong type (including `null`), the whole message
is rejected with `telemetry mapping failed`. `float` accepts integers; `integer` doesn't
accept `1.5`.

Reserved names: `device_id`; for InfluxDB also `time`, `_field`, `_measurement`; for IoTDB
`time`, and names must be ASCII identifiers (`[A-Za-z_][A-Za-z0-9_]*`).

Routes writing the same field into the same measurement and target must use the same type.

## Timestamp

| Config | Uses |
|---|---|
| `{ "source": "received_at" }` | The time the service received the message. |
| `{ "source": "payload", "pointer": "/ts", "format": "epoch_ms" }` | Milliseconds since 1970 (integer) from the payload. |
| `{ "source": "payload", "pointer": "/time", "format": "rfc3339" }` | A string like `2024-05-01T12:00:00Z`. |
| `… "valid_flag": "/time_valid", "fallback": "received_at"` | Payload time when the boolean at `valid_flag` is `true`, otherwise receive time. Both keys are set together. |

A missing or malformed payload timestamp rejects the message.

## Limits

| What | Limit |
|---|---|
| Payload size | 64 KiB, larger messages are rejected |
| Encoded record | 1 MiB |
| Sinks | 4 |

## Shipped routes

The default `config/` bundle:

| File | Route ID(s) | Topic | Measurement | Calculations | Cache |
|---|---|---|---|---|---|
| `firmware-sensor.json` | `firmware-sensor` | `smarthome/+/bme680` | `bme680` | dew point, heat index, IAQ, absolute humidity, humidity ratio, surface temp at 80 % RH, dew-point depression | ✅ |
| `firmware-status.json` | `firmware-status` | `smarthome/+/status` | `device_status` | – | – |
| `shelly-plug.json` | `shelly-plug-907069671340`, `shelly-plug-90706968bf88` | `shellyplugmg3-<id>/status/switch:0` | `shelly_plug` | apparent power, power factor | – |
| `aqara-p100.json` | `aqara-p100-{buero,kitchen,livingroom,bedroom}` | `zigbee2mqtt/<Room>-Aqara-P100` | `aqara_p100` | – | ✅ |
| `zigbee2mqtt-bridge-health.json` | `zigbee2mqtt-bridge-health` | `zigbee2mqtt/bridge/health` | `zigbee2mqtt_bridge_health` | – | – |

All write to the `history` sink: bucket `sensors`, except bridge health → `metrics`. The
Shelly and Aqara routes contain the author's device IDs; replace them with yours.
Example bundles: [`config/examples`](../../config/examples).
