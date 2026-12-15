# Development

For contributors changing the Rust code. Read [Architecture](explanation/architecture.md) first.

## Build and check

Rust **1.87.0** (pinned in CI and the Dockerfile). Run from the repository root:

```bash
cargo build --locked
cargo fmt --all --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```

> [!NOTE]
> `--all-features` includes Kafka (`rdkafka`), which compiles librdkafka and needs a C
> toolchain plus OpenSSL headers (`libssl-dev pkg-config` on Debian). It usually fails on
> plain Windows: use `cargo build --locked` / `cargo test --locked` there and let CI run the full set.

Run one test or file:

```bash
cargo test --all-features --locked <test_name>
cargo test --all-features --locked --test pipeline_end_to_end
```

## Tests

| Changed | Run |
|---|---|
| Pipeline, mapping, validation, persistence | `--test pipeline_end_to_end` |
| Routes, route files, preflight | `--test route_families`, `--test firmware_routes`, `--test config_preflight` |
| HTTP / cache | `--test http_cache` |
| WAL forwarding, outputs, fan-out | `--test batcher`, `--test output_journals`, `--test fan_out`, `--test named_outputs` |

- Unit tests live next to the code in `#[cfg(test)] mod tests`.
- Shared helpers are in `tests/common/mod.rs` (`build_pipeline`, `open_temp_wal`,
  `valid_sensor_payload`, …). Keep the returned `TempDir` alive for the whole test.
- `tests/influx_timestamp_semantics.rs` only runs when `INFLUX_TEST_URL`, `INFLUX_TEST_ORG`,
  `INFLUX_TEST_BUCKET` and `INFLUX_TEST_TOKEN` are set.

### Container tests

Ignored by plain `cargo test`. They need Docker and use only local, synthetic services.
**Required** when you change broker handling, routes, outputs or WAL behaviour.

**MQTT + InfluxDB** (EMQX, InfluxDB 2.7):

```bash
docker compose -f tests/compose.integration.yaml -p ingest-it up -d --wait
cargo test --all-features --locked --test broker_integration -- --ignored --test-threads=1
docker compose -f tests/compose.integration.yaml -p ingest-it down -v --remove-orphans
```

**Redis, Kafka, IoTDB outputs** (pick the profiles you need):

```bash
docker compose -f tests/compose.adapters.yaml -p ingest-adapters \
  --profile redis --profile kafka --profile iotdb up -d --wait --wait-timeout 240
cargo test --all-features --locked --test adapters_integration -- --ignored --test-threads=1
docker compose -f tests/compose.adapters.yaml -p ingest-adapters down -v --remove-orphans
```

- Keep `--test-threads=1`; tests share one broker.
- For parallel runs, set `INGEST_IT_PROJECT` (or `INGEST_ADAPTERS_PROJECT`) to a unique
  project name and pass it to `-p`.
- Failed runs keep logs and journals in `target/broker-integration/`. Run `down` without
  `-v` if you want to keep the volumes for debugging.
- Fault-injection hooks exist only in debug builds with the `integration-test-hooks` feature.

## Common changes

### Add a calculation

All in `src/calculations.rs` plus one enum:

1. Add the public name to `CalculationName` in `src/config/routes.rs`.
2. In `CalculationRegistry::resolve`: map the name, its required inputs and output fields.
3. In `CalculationRegistry::apply`: implement the checked math. Return an error for
   out-of-domain input; never produce NaN or infinity.
4. Add inline tests (types, domain, outputs, collisions) and document it in
   [Calculations](reference/calculations.md).

Calculations are stateless and have no parameters. No plugins, no expression language.

### Add a pipeline stage

1. New module in `src/pipeline/stages/`, implementing `PipelineStage`. Return
   `Pin<Box<dyn Future<…> + Send + 'a>>` with `Box::pin(async move { … })` (no `async_trait`).
2. Keep state in `PipelineContext`.
3. Bad input → `ctx.mark_rejection(reason)` (quarantined). Operational problem → return an
   error or `ctx.mark_deferred(reason)` (redelivered). `StageFlow::Stop` alone only stops.
4. Register it in `src/main.rs` **and** in the test pipeline builders in `tests/common/mod.rs`.

### Add an output type

Implement `Encoder` (synchronous, no I/O, with a size upper bound that covers every byte)
and `Sink` in `src/infrastructure/sink/`, add its config to `src/config/sinks.rs`, and define
its replay identity. Add an adapter test and a container test.

### Change the WAL

High risk: affects data loss and replay. Identify which guarantee you touch (append
acknowledgement, rotation, recovery, cursor commit, segment deletion, retry, shutdown) and
cover it in the WAL unit tests and `tests/batcher.rs`. `PersistStage` must keep awaiting
`Wal::append_durable`.

### Change configuration

Change `src/config.rs`, `compose.yaml` and [Configuration](reference/configuration.md)
together. CI checks that Compose's environment keys match the code.

## CI and releases

| Workflow | Runs on | Does |
|---|---|---|
| `ci.yaml` | Pull requests, pushes to `master` | fmt, clippy, tests, container tests, Compose check |
| `cd.yaml` | Tags `v*.*.*`, manual run | Runs CI for that commit, builds the ARM64 image, deploys it to the self-hosted runner |

**Release:**

1. Bump `version` in `Cargo.toml` (and `Cargo.lock`), merge to `master`.
2. Tag and push: `git tag v1.2.3 && git push origin v1.2.3`.
3. CD checks the tag matches `Cargo.toml`, publishes `ghcr.io/hengsti/ingestion-service:v1.2.3`
   and `:sha-<full-sha>`, runs `--check-config` on the server's config and deploys by digest.
   If the new version doesn't become ready, it restores the previous image and config.
   No `latest` tag is published.

**Redeploy or roll back:** *Actions → CD → Run workflow* with `image_tag` = `v1.2.3` or
`sha-<40-char-sha>`. Leave it empty to build and deploy the selected branch.
