# smarthome-ingest

**Reliable MQTT → database ingestion for your smart home.**
A small, fast Rust service that validates your sensor messages, stores them safely on disk
and forwards them to InfluxDB, MQTT, Redis, Kafka or IoTDB, without losing data when a
database is down.

![CI](https://github.com/hengsti/ingestion-service/actions/workflows/ci.yaml/badge.svg)
![CD](https://github.com/hengsti/ingestion-service/actions/workflows/cd.yaml/badge.svg)
![Rust](https://img.shields.io/badge/rust-1.87.0-orange)

```mermaid
graph LR
    D[Devices] -->|MQTT QoS 1| I[smarthome-ingest]
    I -->|valid| W[(Local disk buffer)]
    W --> DB[(InfluxDB / MQTT / Redis / Kafka / IoTDB)]
    I -->|invalid| Q[(Quarantine + DLQ topic)]
    I --> API[HTTP API: latest values]
    I --> M[Prometheus metrics]
```

## Why use it

- **No code per device.** Describe a device in JSON (topic, fields, schema) and you're done.
- **Survives outages.** Each output buffers on disk and catches up when the database is back.
- **Catches bad data.** Invalid messages are quarantined instead of silently dropped.
- **Live state.** `GET /v1/state` and a Server-Sent Events stream show the latest values.
- **Lightweight.** Single binary, bounded memory, runs on a Raspberry Pi-class ARM64 host.

## Try it in 5 minutes

Requires Docker with Compose.

```bash
git clone https://github.com/hengsti/ingestion-service.git
cd ingestion-service/config/examples/quickstart
docker compose up -d --build

# Publish a test reading (QoS 1 is required)
docker compose exec mosquitto mosquitto_pub -q 1 -t smarthome/esp32-1/bme680 -m \
  '{"device_id":"esp32-1","device_class":"esp32-bme680","fw_version":"1.0.0","time_ms":0,"time_iso":"2026-01-01T00:00:00Z","time_valid":false,"data":{"temp_c":22.5,"rel_hum_perc":45,"pressure_hpa":1013.25,"gas_ohm":50000,"altitude_m":500}}'

curl http://localhost:8085/v1/state
```

The full walkthrough is in [Getting started](docs/getting-started.md).

## Documentation

| I want to… | Read |
|---|---|
| Try it locally | [Getting started](docs/getting-started.md) |
| Ingest a new device | [Add a device](docs/how-to/add-a-device.md) |
| Send data to another database | [Add an output](docs/how-to/add-an-output.md) |
| Run it in production | [Deploy and upgrade](docs/how-to/deploy-and-upgrade.md) |
| Fix a problem | [Troubleshooting](docs/how-to/troubleshoot.md) |
| Look up a setting | [Configuration](docs/reference/configuration.md) |

All pages: [docs/README.md](docs/README.md)

## License

Dual-licensed under [Apache 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
