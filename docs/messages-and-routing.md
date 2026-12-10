# Messages and Routing

The route bundle is the contract between MQTT publishers and the ingest pipeline.
Set `INGEST_ROUTES_FILE` to the required v3 manifest; the shipped configuration is
[`config/routes.json`](../config/routes.json). MQTT subscribes to the bundle's exact
filters. Every subscribed topic, including firmware sensor and status topics, is a
configured route. Route selection does not infer a message type from a topic suffix or
publisher. Every route binding explicitly names its output sink and target. Schema and
schema-resource paths are relative to the bundle file.

## Streaming output event

MQTT and Redis outputs use the version 1 canonical JSON event. It preserves the configured route and
device identities, measurement, event timestamp, sorted tags, typed scalar fields, and
logical source topic. MQTT receive metadata is included only when the source supplied it:
currently `source_metadata.retained` is present for MQTT input and omitted when absent.
The output target is saved separately and is not substituted for `source_topic`. MQTT sends
the event to its saved topic; Redis appends it to the saved Stream key.

Scalar types are explicit (`float`, `integer`, `unsigned`, `boolean`, or `string`) so signed
and unsigned integers remain distinct and are never converted through floating point. A
compact example:

```json
{
  "version": 1,
  "route_id": "firmware-sensor",
  "device_id": "sensor-1",
  "measurement": "bme680",
  "timestamp_ms": 1700000000000,
  "tags": {"device_id": "sensor-1"},
  "fields": {
    "temp_c": {"type": "float", "value": 22.5},
    "sample_count": {"type": "unsigned", "value": 18446744073709551615}
  },
  "source_topic": "smarthome/sensor-1/bme680",
  "source_metadata": {"retained": false}
}
```

The encoded topic and payload are stored in the output WAL before delivery. The MQTT adapter
publishes each saved target/payload at QoS 1 with `retain=false`, in bounded windows of up to
16 records, and advances only after every broker PUBACK. A full PUBLISH packet, including
topic and QoS 1 protocol overhead, may not exceed 1 MiB. Broker PUBACK is not proof of
downstream processing; a crash before WAL cursor commit can replay a publication.

Redis stores the saved JSON event as the `payload` field of an XADD entry under the saved
Stream key. It uses bounded pipelines and advances the WAL cursor only after every command
reply succeeds. Redis server persistence is configured separately from this service.

Kafka saves a versioned envelope containing the concrete topic, device-ID key, and canonical
JSON value before the WAL append. The adapter publishes those frozen fields and waits for
delivery reports. Producer idempotence does not prevent duplicates after a service crash
between broker acceptance and WAL cursor commit.

## IoTDB output rows

IoTDB output stores a validated, versioned typed-row representation in the WAL. It freezes
the event timestamp and sorted tag/field names, categories, types, and values before append;
the adapter does not reconstruct the row from a later route configuration. Compatible rows
for the same saved table are grouped into bounded table-model `insertTablet` requests. The
database and table schema must already exist and match the configured output's STRING tags
and field types. Table and column names are compared case-insensitively; duplicate columns
and the reserved column `time` are rejected at startup. A successful response may be replayed
after a crash before cursor commit.

## Bundle files

The shipped v3 manifest lists active files under [`config/routes/`](../config/routes/).
Each family file groups bindings with exactly the same mapping:

```json
{
  "version": 3,
  "route_files": ["routes/climate.json", "routes/health.json"]
}
```

A family file has `routes` (bindings) followed by `mapping`. Every binding supplies `id`,
`topic`, and a nonempty `outputs` array. Each output specifies a configured `sink` ID and
explicit `target`; a sink may appear only once in a binding. The mapping supplies raw/output
schemas, identity, measurement, tags, fields, timestamp, calculations, and cache policy.
Add a device with the same mapping by adding a short binding. Different mappings or fixed
identities need separate files. Mapping overrides, inheritance and deep merging are
unsupported. Unknown properties and binding keys inside a mapping are rejected.

See the runnable [family example](../config/examples/families/README.md), which uses two
climate bindings with different targets and a separate health family. The manifest may
also register shared schemas with the existing `schema_resources` URI-to-file map. Every
referenced sink must be declared in [`config/sinks.json`](../config/sinks.json).

All relative paths resolve from the **manifest directory**, including schema paths inside
nested family files. V3 requires referenced files to exist inside that directory; absolute
paths, traversal/symlink escapes and repeated family-file references fail. Only listed
files are loaded, in manifest order and then binding order. Unlisted files are inactive;
there is no directory discovery or recursive include mechanism. CD additionally disallows
all symlinks in the runtime configuration.

At startup the loader expands the files into ordinary flat routes, then the existing
compiler validates the entire set. A failure prevents activation of the whole bundle.
Duplicate IDs, overlapping filters and incompatible field types are checked across files.
The same checks run with `--check-config`. There are extra file reads at startup; the
compiled per-message path and runtime route storage model are unchanged.

### Breaking migration to v3

V1 inline bundles and v2 family manifests are not supported. Prepare v3 route and sinks
files alongside the existing configuration:

1. Copy the full validated configuration and schemas into a candidate directory. Preserve
   the old configuration, compatible image, and WAL data as a rollback set.
2. Move each route's `id` and `topic` into a binding with an `outputs` array. Create a
   version-1 sinks file with each named backend's endpoint, organization, token environment
   variable, and independent `wal_max_bytes`. Put bucket names in each binding's explicit
   output `target`; there is no global output or fallback bucket.
3. Group bindings only when their mappings are identical. Set the manifest `version` to `3`,
   list every family file explicitly, and keep schema resources relative to its directory.
   Preserve route IDs, filter ordering, timestamps, defaults, calculations and cache policy.
4. Validate both candidate files with the candidate binary and its normal environment using
   `--check-config`. Provide every token variable referenced by the sinks file.
5. Quiesce publishers, stop the old binary cleanly, and verify its single-output WAL is
   drained. Start the candidate with a new, empty output root; the old flat WAL layout is
   deliberately rejected. Preserve the old root for rollback and keep MQTT identity and
   session state consistent. Change filters only through the subscription migration below.

The candidate binary accepts only v3 routes and named outputs. Older binaries cannot read
the new configuration or output-journal layout. Do not point an older binary at the new
output root; rollback requires the matching old configuration and preserved old WAL.
See the [named-output journal migration](wal-and-reliability.md#single-output-to-named-output-migration).

## House and room tags

For a topic such as `zigbee2mqtt/main-house/kitchen/aqara-p100`, select
`zigbee2mqtt/+/+/+` and use these mapping properties:

```json
{
  "device_id": { "topic_segment": 3 },
  "tags": { "house": { "topic_segment": 1 }, "room": { "topic_segment": 2 } }
}
```

For `<house>/<room>/<deviceId>`, use the filter `+/+/+` and indices 0 for house,
1 for room and 2 for device ID. Narrow the filter with literal houses where needed:
`+/+/+` matches **every** three-level topic, including unrelated publishers or the
DLQ if it has three levels. Route compilation rejects overlapping filters and DLQ matches.

Indices start at zero. A reference must identify a literal or single-level wildcard
in the filter. An empty selected level rejects the input. To accept only one house,
use a literal in the filter, e.g. `zigbee2mqtt/main-house/+/+`.

For `zigbee2mqtt/<room>/<deviceId>` with a known house, use
`"tags": {"house": "main-house", "room": {"topic_segment": 1}}`.
Each omitted location independently becomes the literal tag value `undefined`.
Explicit pointers still require nonempty strings. In v3, bindings share their family's
mapping. Use separate families for different fixed houses.

Existing publishers can keep their topics. The shipped firmware sensor and status, Shelly, Aqara
and bridge health topics have no separate location levels. Their mappings default both
locations to `undefined`. Aqara friendly names
identify devices and are kept whole. The latest-state cache keys by device ID alone.
Each cached publisher needs an ID unique across houses and rooms. Check publisher IDs
before enabling caching on a multi-house route.

For Server-owned bundles, update strict output schemas to allow both string tags
before switching binaries. Startup and `--check-config` reject the previous Shelly
schema because its tag allowlist admits only `device_id`. Rename mapped fields named
`house` or `room` to avoid tag collisions. Configure known locations and coordinate any filter changes with
publishers. New writes start new InfluxDB series. Pending WAL entries replay their
original encoded tags. Queries spanning rollout must include older series with absent
tags as well as new series with explicit location values.

## Synthetic climate walkthrough

The tracked [`config/examples/climate`](../config/examples/climate/README.md) bundle is the
copyable synthetic example. Its README includes a payload; `routes.json` selects
`example/climate/+`, extracts the device ID from topic segment 2, freezes receive time,
maps `/temp_c` and `/rel_hum_perc` as floats, and selects `dew_point`. Missing
`/site_label` maps to the default `"unassigned"`; missing `/sensor_label` is omitted.
`cache: false` is explicit. The raw and output schemas are in that bundle's `schemas/`
directory, and the same bundle is covered by configuration-preflight tests.

Run the same static preflight used for startup after changing the example:

```bash
INGEST_ROUTES_FILE=./config/examples/climate/routes.json ./target/release/smarthome-ingest --check-config
```

The shipped firmware examples are in [`config/routes.json`](../config/routes.json):
`firmware-sensor` subscribes to `smarthome/+/bme680`, writes `bme680`, and opts into
cache; `firmware-status` subscribes to `smarthome/+/status`, writes `device_status`,
and opts out. Their raw and output schemas live under `config/schemas/`.

## Shelly electrical quantities

The shared [`shelly-plug.json`](../config/routes/shelly-plug.json) mapping enables
these calculations for both configured `status/switch:0` bindings and future
bindings added to the same family:

| Calculation | Required mapped float inputs | Float output | Formula |
|---|---|---|---|
| `apparent_power` | `voltage_v` (V), `current_a` (A) | `apparent_power_va` (VA) | `voltage_v * current_a` |
| `estimated_power_factor` | `voltage_v`, `current_a`, `power_w` (W) | `estimated_power_factor` (dimensionless) | `abs(power_w) / (voltage_v * current_a)` |

Each works independently from mapped inputs; the estimate does not depend on a
previously calculated field. At `230 V`, `0.5 A`, `92 W`, outputs are `115 VA` and
`0.8`. Negative active power uses its absolute value for the estimate; the original
`power_w`, `energy_wh` and `returned_energy_wh` retain their values and meanings.

Zero voltage or current emits `apparent_power_va=0` and omits the estimate. A fixed
**1 VA** low-load floor also omits the estimate for positive loads below 1 VA.
At or above 1 VA, only ratios in `[0,1]` are emitted. A ratio above 1 leaves the
source fields and apparent power intact and omits the estimate, without clamping
or quarantining an otherwise valid record. Exactly 1 VA is eligible. Missing,
wrong-type or non-finite required inputs, negative voltage/current and non-finite
multiplication results are rejected through normal validation, even at zero load.
An unexpectedly missing calculated output still fails normalized validation.

The ratio estimates a magnitude from device-reported readings; it is neither a
phase angle nor a new calibrated power-quality measurement. The floor is a
conservative numerical cutoff, not a verified meter-accuracy threshold. These
message-local calculations use no history, appliance metadata or new publisher fields.

Outputs are numeric fields, never tags, on `shelly_plug` in the existing `sensors`
destination. Receive timestamps and `cache: false` remain in effect. Added fields
increase encoded/WAL/storage size and are included in the existing encoded-size
bound; no performance improvement is claimed. Existing WAL payloads replay as
encoded and gain no fields retroactively. Older binaries need their previous
route/schema directory. Daily energy, tariffs, dashboards and Advisor consumer
changes require separate work.

## Zigbee2MQTT bridge health

[`zigbee2mqtt-bridge-health.json`](../config/routes/zigbee2mqtt-bridge-health.json)
selects only `zigbee2mqtt/bridge/health` and writes `zigbee2mqtt_bridge_health` to the
`metrics` bucket. Its fixed `device_id` and `device_class` are `zigbee2mqtt-bridge`;
`cache: false` keeps this operational record out of the latest sensor-state cache.

The mapping follows [Zigbee2MQTT health](https://www.zigbee2mqtt.io/guide/usage/health.html)
and its [implementation](https://github.com/Koenkk/zigbee2mqtt/blob/master/lib/extension/health.ts):

- `response_time` supplies the event timestamp in epoch milliseconds; it is not latency.
  Retained MQTT delivery preserves that original time.
- `os_load_1m`, `os_load_5m`, and `os_load_15m` are load averages, not CPU percentages.
- `os_memory_used_mib` is total minus free host memory. `process_memory_rss_mib` is
  Zigbee2MQTT's resident memory. The publisher divides bytes by 1024 twice despite its
  `_mb` names. Both `*_memory_perc` fields are percentages of total host memory.
- `process_uptime_sec` is Zigbee2MQTT process uptime. MQTT connection state is boolean;
  queued, published, and received counts remain integers. Published/received counts
  reset on restart, and also on each check when `health.reset_on_check` is enabled.
- For the two configured IEEE addresses, `device_<address>_messages`,
  `device_<address>_messages_per_sec`, `device_<address>_leave_count`, and
  `device_<address>_network_address_changes` remain numeric fields. The rate is an
  average since the first counted message in the statistics window. Device counters
  also reset on restart or `reset_on_check`.

An absent device contributes no fields; zero readings remain zero. Other device
addresses pass raw validation but are not stored until their optional field mappings
and output-schema properties are added. This route emits one bridge record per message.

## Route processing

For each subscribed message, the service:

1. Enforces the 64 KiB input limit, decodes UTF-8 JSON, and selects the matching route.
2. Validates the raw JSON against that route's schema.
3. Maps configured JSON pointers into typed tags and fields, applies configured defaults,
   and runs the route's named calculations.
4. Adds the reserved `device_id` tag, preserves source metadata when present, validates the
   normalized record against its output schema and every selected output's constraints,
   then encodes the output payloads.
5. Appends each payload and its explicit target to that output's independent WAL. The input
   becomes durably accepted only after every selected WAL has synced; each forwarder then
   writes its own batches to its configured sink.

At startup, routes with duplicate IDs, reserved or colliding tag/field names, collisions
with calculated fields, or control characters in static output names or values are
rejected. Mapping also limits copied data, including repeated uses of the same JSON
pointer, to prevent a small input from expanding without bound.

`device_id` may also be checked against an explicitly configured topic segment. This
behavior is part of the selected route, not a global MQTT setting. The service captures
the MQTT receive timestamp and retain flag once at intake; a configured timestamp mapping
can use that frozen receive time when the payload timestamp is not valid.

## Shipped firmware routes

The default bundle keeps the existing firmware subscriptions and Influx measurement names:

| Route | MQTT filter | Measurement | Cache |
|---|---|---|---:|
| `firmware-sensor` | `smarthome/+/bme680` | `bme680` | Yes |
| `firmware-status` | `smarthome/+/status` | `device_status` | No |

Both routes use raw and output schemas from `config/schemas/`. Sensor fields map from
`data.*`; status fields map from the root payload. The status route's configured defaults
remain `0` for missing `uptime`/`free_mem` and `""` for missing `ssid`. Optional fields
remain absent if the publisher omits them. The firmware sensor route calculates dew point,
heat index, IAQ and the four climate quantities below. It emits `iaq_score` and `iaq_text`
together unless `warmed_up` is explicitly false. Warm-up does not suppress other calculations.

The same pipeline accepts routes for other device formats and topic layouts. A Zigbee or
other JSON payload needs only a route entry with a filter, raw schema, identity, mappings,
optional calculations/output schema, and measurement. There are no firmware-only runtime
branches.

### Message-local climate quantities

The firmware sensor route enables these independently selectable calculations. All
outputs are float **fields**, never tags, in the normalized record, `bme680` Influx
output and opt-in cache/API/SSE `value` map. Measurements, identity, timestamps and
HTTP/SSE envelopes keep their existing meaning; publisher payloads need no additions.

| Calculation name | Output field | Meaning and unit |
|---|---|---|
| `absolute_humidity` | `absolute_humidity_g_m3` | Water-vapor mass per air volume, g/m³ |
| `humidity_ratio` | `humidity_ratio_g_kg` | Water-vapor mass per dry-air mass, g/kg |
| `surface_temp_at_80rh` | `surface_temp_at_80rh_c` | Hypothetical temperature at which this air's vapor pressure corresponds to 80% RH, °C |
| `dew_point_depression` | `dew_point_depression_c` | Measured air temperature minus its existing dew point, °C |

For mapped temperature `T = temp_c` in °C, `RH = rel_hum_perc` in percent and total
pressure `p = pressure_hpa` in hPa:

```text
es = 6.112 * exp(17.67 * T / (T + 243.5))
e = es * RH / 100
absolute_humidity_g_m3 = 216.7 * e / (T + 273.15)
humidity_ratio_g_kg = 621.98 * e / (p - e)
x = ln(e / (0.8 * 6.112))
surface_temp_at_80rh_c = 243.5 * x / (17.67 - x)
dew_point_depression_c = T - dew_point_c(T, RH)
```

The existing dew-point formula is unchanged. Only humidity ratio needs pressure;
each calculation works alone from mapped floats. All require finite inputs,
`T > -273.15` and `0 < RH <= 100`. Vapor pressure must be positive and finite;
the singularity at `T = -243.5`, underflow to zero, overflow and non-finite
results are rejected. Humidity ratio also requires `p > e`; the surface inverse
rejects a non-finite result at `x = 17.67`. Dew-point depression retains the
existing dew-point singularity check through finite-result validation.

These are approximations intended for ordinary indoor/ambient temperatures.
The vapor-pressure approximation describes saturation over liquid water, not ice;
below-freezing and extreme temperatures are outside the intended indoor use.
Domain/finiteness checks do not certify accuracy over every accepted temperature.
The surface threshold is neither a measured wall/window temperature nor a mould
probability. Dew-point depression describes how close the measured air is to
saturation; it is not a wall/window condensation margin.

At `T=20`, `RH=50`, `p=1013.25`, the four outputs are approximately `8.63750 g/m³`,
`7.25631 g/kg`, `12.62770 °C` and `10.74571 °C`. Calculation failures use the
existing deterministic rejection/quarantine path. The extra fields increase
record, cache, WAL and storage size; no throughput or latency improvement is claimed.
Existing WAL payloads replay unchanged and do not acquire these fields retroactively.
Older binaries cannot load the new calculation names; rollback needs its previous
route/schema directory. Grafana, monitoring rollup allowlists and Advisor consumers
need separate updates to use the new persisted fields.

## Firmware compatibility and migration

The unified route model replaces `MQTT_TOPIC_SENSOR`, `MQTT_TOPIC_STATUS`, other
non-DLQ `MQTT_TOPIC_*` routing variables, and `ENFORCE_TOPIC_DEVICE_MATCH`; these
settings are rejected with a migration hint. Move every desired filter and identity rule
into the versioned route bundle, including the firmware routes, then follow the
[stopped-ingest filter/session migration procedure](operations.md#route-changes-and-subscription-migration).
Do not clear a persistent broker session to force a route update. A resumed MQTT 3.1.1
session cannot enumerate unknown old filters, and reconnect does not reconcile them
without trusted filter history. Already queued or in-flight publications for a removed
filter can still arrive and be rejected.
Where the previous firmware deployment used the default `smarthome/+/sensor` filter,
the shipped sensor route now uses `smarthome/+/bme680`; verify the actual old filters
rather than assuming every deployment used that default.

The firmware routes preserve the `bme680` and `device_status` measurement names and
existing tag/field names and types. Documented additions/deltas are the reserved
`device_id` tag on every route, `altitude_m` on `bme680`,
`time_iso` as a string field on both firmware measurements, present optional booleans
(including `replayed: false`), and the frozen receive time when `time_valid` is false.
A valid payload timestamp of zero is rejected rather than replaced with server time.
When `warmed_up` is false, both IAQ outputs are omitted. The validated payload `time_iso`
is copied unchanged and also appears in the sensor cache; point timestamps still follow
the configured `time_ms`/`time_valid` policy, including receive-time fallback.
See the canonical [unified-route compatibility decision in issue #19](https://github.com/hengsti/ingestion-service/issues/19).

HomeKit continues to read cached `device_id`, `last_seen_ms`, and
`value.{temp_c, rel_hum_perc, iaq_score, iaq_text}`. A retained sensor publication
delivered by the broker can seed the process-local cache after subscription; cache
contents are not persisted across process restarts and do not prove WAL or InfluxDB
delivery. The `route` metric label replaces the old `kind=sensor|status` label; see
[HTTP API and Metrics](http-and-metrics.md#dashboard-and-alert-compatibility).

## InfluxDB output

Each route binding selects a named sink and explicit bucket target. Sink endpoint,
organization and credentials come from the sinks file and its referenced environment
variable. Changing a route target affects only newly admitted records; pending WAL output
retains its encoded payload and target. Field-type compatibility is checked across routes
sharing a sink, bucket and measurement; independent destinations may use different field
types. The [synthetic output example](../config/examples/sink-targets/README.md) demonstrates
separate targets without production device assignments.

One encoder renders every normalized record. It writes the configured measurement, sorted
tags and fields, and the record's validated epoch-millisecond timestamp using
`precision=ms`. Values retain their configured types: floats, signed integers (`i`),
unsigned integers (`u`), booleans, and quoted strings. Optional unmapped values are not
fabricated. Existing Influx series and field names are preserved by the shipped route
bundle; the `device_id` tag is emitted for every route. The former automatic
`mqtt_retained` field is no longer emitted; pending WAL records retain their encoded bytes.

The shared version 1 JSON encoder used by the MQTT output serializes the canonical record
directly. Its envelope contains `version`, `route_id`,
`device_id`, `measurement`, `timestamp_ms`, sorted `tags`, sorted `fields` and
`source_topic`. Each field is an object with `type` (`float`, `integer`, `unsigned`,
`boolean`, or `string`) and `value`; integers remain exact JSON integers.
`source_metadata` is omitted when unavailable and otherwise contains `retained`.

Output validation rejects fields or tags that do not match the route, invalid timestamps,
non-finite numbers, unsupported control characters, and an encoder size bound that exceeds
the WAL reader's record limit. The bound is conservative and is checked before caching
or encoding, so an output near the limit can be rejected even if its actual bytes would
fit. Persistence checks the actual encoded size again before WAL append. Since each point
has a frozen timestamp, re-encoding a record or replaying its saved WAL payload does not
depend on InfluxDB server time.

InfluxDB merges writes that have the same measurement, tag set, and timestamp; fields in
subsequent writes at that point can overwrite matching field keys. WAL replay can cause
at-least-once write attempts, not exactly-once end-to-end delivery: a crash after a
successful sink write but before cursor commit can replay the same point. A permanent
database row per accepted input is not guaranteed. This route cutover does not change the
separate delivery-outcome work tracked by #32.

## Cache

Only routes with `cache: true` update the latest-state cache. Entries are keyed by the
normalized `device_id`, replaced by newer records, and expose the typed record field map as
`value`. The HTTP response envelopes and SSE `sensor` event name remain stable for existing
HomeKit clients. Cache state is not a persistence or delivery receipt.

## DLQ message

Rejected messages are published to the configured `MQTT_TOPIC_DLQ` with QoS
`AtLeastOnce`:

```json
{
  "received_at": "2026-06-20T12:00:00+00:00",
  "src_topic": "smarthome/esp32-1/bme680",
  "error": "raw validation failed: ...",
  "payload_raw": "{\"device_id\":\"esp32-1\"}"
}
```

Non-UTF-8 payloads use `"<non-utf8>"` as `payload_raw`.
