# Agent guide: smarthome-ingest

This guide applies to the repository and its subdirectories. Check for more-specific
`AGENTS.md` files before editing. Use source code, tests, and current CI configuration
to verify behavior; older explanatory docs can drift.

## Priorities

**Do not overengineer. Optimize for high performance, low latency, and low memory usage.**

- Make the smallest change that fully solves the requested problem. Avoid speculative
  abstractions, unused extension points, unrelated refactors, and unnecessary dependencies.
- Read the affected implementation, callers, and tests before editing. Use Rust
  language-server navigation and version-appropriate Rust/crate documentation when available.
- Preserve bounded memory and concurrency. Avoid extra channel hops, payload copies,
  per-message allocations, and blocking work on async runtime threads.
- Explain performance tradeoffs; do not claim an optimization without evidence.

## Application and code map

A Rust 2021 service that ingests smart-home telemetry from MQTT, validates and maps it
through a configured route, durably fans output to independent named WALs, and forwards
batches to named sinks. Implemented outputs are InfluxDB v2, MQTT, Redis Streams, Kafka
(feature-gated), and IoTDB table REST. Axum serves latest cached device state over HTTP/SSE;
Prometheus metrics and JSON tracing expose operation.
Broker/database administration, device firmware, and dashboards are outside this repo.

| Area | Start here |
| --- | --- |
| Startup, worker pool, shutdown, route registration | `src\main.rs` |
| Environment parsing and source/sink selection | `src\config.rs` |
| Input transport, dispatch, DLQ publishing | `src\infrastructure\source\mod.rs`, `src\infrastructure\source\mqtt.rs` |
| Named output config, journal ownership, output adapters | `src\config\sinks.rs`, `src\infrastructure\output.rs`, `src\infrastructure\sink` |
| Stage interface, context, runner, implementations | `src\pipeline\stage.rs`, `src\pipeline\context.rs`, `src\pipeline\runner.rs`, `src\pipeline\stages` |
| Telemetry types, topic matching, calculations, routing, schemas | `src\model`, `src\calculations.rs`, `src\infrastructure\router.rs`, `src\infrastructure\schema.rs`, `config` |
| Encoding, output adapters, sink errors, InfluxDB line protocol | `src\infrastructure\sink\mod.rs`, `src\infrastructure\sink\json.rs`, `src\infrastructure\sink\influx.rs`, `src\infrastructure\sink\mqtt.rs`, `src\infrastructure\sink\redis.rs`, `src\infrastructure\sink\kafka.rs`, `src\infrastructure\sink\iotdb.rs`, `src\infrastructure\sink\point.rs` |
| WAL append, writer thread, recovery, cursor, forwarding | `src\infrastructure\wal` |
| Latest-state cache, HTTP/SSE, metrics | `src\infrastructure\cache`, `src\infrastructure\prometheus.rs` |
| Shared intake/storage/forwarder operational snapshots | `src\infrastructure\operations.rs` |
| Integration tests and reusable fixtures | `tests`, `tests\common\mod.rs` |
| Build/deployment contracts | `Cargo.toml`, `Cargo.lock`, `Dockerfile`, `compose.yaml`, `.github\workflows` |

```text
Source -> IngestDispatcher -> bounded worker queues -> Pipeline
Pipeline: decode -> validate_raw -> transform -> validate_output
          -> cache_update -> persist -> observe
persist: fan out to selected outputs -> independent WALs -> supervised forwarders -> sinks
reject: quarantine -> active source's DlqPublisher
```

Stages run sequentially for each message, but workers run concurrently. Round-robin
dispatch does not guarantee per-device processing order across workers.

## Contracts to preserve

- **Validate before parsing:** enforce the 64 KiB input limit before UTF-8/JSON decoding.
  The selected route's raw schema validates publisher input; its optional output schema
  validates the normalized typed record. Schema paths are loaded from `INGEST_ROUTES_FILE`.
- **Location tags:** Compiled routes supply independent `undefined` defaults for omitted
  house and room tags. Topic tag indices must reference fixed-position levels.
  Route compilation rejects a direct output-schema tag allowlist that excludes either location key.
- **Keep output bounded:** reject invalid static output names and collisions at route
  compilation, and bound copied mapping data before repeated pointers amplify it. Every
  encoder's allocation-free size bound must cover its encoded bytes and saturate on
  overflow. Validate it before cache/encoding and check actual size before WAL append.
- **Bundle layout is version 3 only:** the required manifest lists explicit family files.
  Bindings supply `id`, `topic`, and explicit `outputs` entries naming configured sinks and
  targets; each family shares one mapping without overrides. `INGEST_SINKS_FILE` defines
  named sink identities, credentials by environment-variable name, and independent WAL
  budgets. Resolve references from the manifest directory, reject duplicate files and
  canonical path escapes, and validate the complete expanded route set before activation.
  Keep discovery, recursive includes and per-message configuration work out of the loader.
  V1/v2 routes and global `OUTPUT_SINK`/`INFLUX_*` configuration are rejected.
- **Outcomes are explicit:** deterministic invalid input uses
  `ctx.mark_rejection(reason)` and is acknowledged only after durable quarantine.
  Operational stage errors and `ctx.mark_deferred(reason)` never become input rejections.
  `StageFlow::Stop` only stops execution; an unmarked stop is deferred. A supplementary
  DLQ publish failure after quarantine is logged, not recursively republished.
- **Context carries stage state:** use `PipelineContext` accessors and propagate missing
  state errors with `?`. Do not bypass validation or silently synthesize missing values.
- **Transport boundaries stay paired:** source construction pairs `Source` and
  `DlqPublisher`; each named output pairs its `Encoder`, `Sink`, independent WAL, and
  forwarder. Keep concrete backend dependencies out of generic pipeline and WAL code.
  `Encoder::encode` remains synchronous and performs no I/O.
- **WAL acknowledgement is a sync boundary:** `PersistStage` must await
  `Wal::append_durable`, not substitute `try_append`. The writer flushes and syncs
  the record before publishing its head or resolving its receipt; new segment and
  cursor directory entries are synced before success or reclamation. Guarantees
  depend on the filesystem and storage honoring sync, and do not yet imply durable
  MQTT acknowledgement. WAL records contain already encoded sink payloads, not raw
  input JSON; account for queued records when changing encoders or serialization.
- **Destinations survive replay:** each output WAL record freezes its explicit route target.
  Every named output has an independent WAL, byte budget, batch, and commit cursor. A failed
  output blocks only its own cursor; other outputs continue draining. Keep sink replay
  identity unchanged while its journal has pending records. Startup rejects the old flat
  single-output WAL; drain it with the old binary and use a separate output root for v3.
  Older binaries cannot read the named-output layout; preserve the matching old config and
  WAL for rollback. Quarantine keeps its separate legacy framing.
- **Replay and commit are coupled:** both retryable and permanent sink errors retain
  the batch without advancing the cursor. Only successful sink writes advance through
  `offset_after`, never past the synced WAL head. Retry cursor commits without
  repeating an already-completed sink write. Readers consume only published synced
  heads and fail closed at a durable gap or corruption; visible bytes past the head
  are not treated as committed. A crash before commit can replay writes: do not claim
  exactly-once or lossless end-to-end delivery.
- **Overflow stays bounded:** a full input worker queue returns the original job and
  increments `ingest_event_queue_full_total` as admission pressure, not a drop count.
  MQTT retains at most one unadmitted input and pauses transport polling while workers
  progress; a real reconnect discards pending QoS 1 input so broker replay owns it.
  WAL capacity pressure waits for reclaim; initial and subsequent writer-queue contention
  retain the encoded event until writer progress. Terminal writer failures defer input,
  not quarantine it. Subscriber ACK eligibility requires durable appends to every selected
  output or a durable quarantine record.
  Queue eligible PUBACKs in receive order even when workers complete out of order.
  Do not replace bounded queues with unbounded buffering.
- **Journal ownership and budgets:** the output root, each sink journal, and quarantine use
  separate, exclusively locked directories with configured byte limits. Count recovered
  segments, pending reservations, metadata headroom, and pending deletions; release reclaimed
  bytes only after directory sync. Do not scan the filesystem per append or claim these
  budgets are filesystem quotas.
- **Cache is not a delivery receipt:** only routes with `cache: true` update the
  latest-state cache, and that update occurs before WAL persistence. Preserve HTTP/SSE
  envelopes; cached state does not prove successful persistence or sink delivery. When
  full, reject an uncached device update that is not newer than the oldest retained entry.
- **Shutdown attempts a bounded drain:** release persistence pressure waits, then give
  queued workers and all output forwarders' final partial-batch flushes a shared five-second
  deadline. Unfinished input stays unacknowledged; preserve uncommitted WAL data for replay.
- **Readiness is durable intake, not database delivery:** `/healthz` remains liveness.
  `/readyz` requires reconciled subscriptions, available bounded admission, writable
  quarantine and required output journals with capacity, live workers/forwarders and no
  reader or cursor-commit fault. Sink retrying/blocked alone does not make intake unready.
  Shutdown disables readiness before draining; HTTP and metrics share the in-memory
  operational snapshots, including per-sink pressure.
- **Downgrade gate:** after stopping a failed candidate, run
  `--check-wal-settled` with its image, configuration, and output WAL mount before
  restoring an older image. Only the explicit “No pending candidate WAL” result permits
  rollback; pending, active, torn, or otherwise unknown state blocks it. The check covers
  output journals, not quarantine or source acknowledgement.

## Rust conventions and change boundaries

- Follow neighboring code and rustfmt defaults. Group imports as standard library,
  external crates, then internal modules. Getter names omit `get_`.
- Async object-safe traits use explicit `Pin<Box<dyn Future<...> + Send + 'a>>` and
  `Box::pin(async move { ... })`; do not introduce `async_trait` just for a new stage.
  Keep the consuming builder style used by `PipelineRunner`.
- Reuse existing error types; use `anyhow::Result` and `.context`/`.with_context` for
  service errors. Prefer `?` over production `unwrap()`. Document new public APIs,
  including `# Errors` and `# Panics` where applicable. Do not add unsafe service logic.
- Keep lock scopes short and never hold a blocking lock across `.await`. Preserve the
  WAL writer's dedicated thread and existing blocking-I/O boundaries.
- New stages must be registered in both `src\main.rs` and test pipeline builders.
  Telemetry changes must keep the route bundle, raw/output schemas, mappings,
  calculations, encoder, and cache/API contracts consistent. See `docs\development.md`.
- Do not casually change persisted formats, external payloads, retry classifications,
  or configuration defaults. Make compatibility implications explicit and cover the
  changed behavior with focused tests. Keep dependency and lockfile edits scoped.

## Commands and tests

Run commands from the repository root. CI and Docker use **Rust 1.87.0**; keep changes
compatible with that toolchain rather than relying on a newer local compiler.

```text
cargo build --locked
cargo fmt --all --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-features --locked
```

Use `cargo fmt --all` to apply formatting. Iterate with the smallest relevant test
selection, then run the fmt, clippy, and full-test commands above for Rust changes.
Schema changes also require the full test suite. Documentation-only changes need
content/path review, not a Rust build.

| Changed behavior | Targeted command |
| --- | --- |
| Pipeline, validation, transformation, persistence | `cargo test --all-features --locked --test pipeline_end_to_end` |
| HTTP/cache API | `cargo test --all-features --locked --test http_cache` |
| Sink writes and WAL forwarding | `cargo test --all-features --locked --test batcher` |
| One unit test or module | `cargo test --all-features --locked <test_name_or_module>` |

- Keep unit tests inline in `#[cfg(test)] mod tests`; integration tests belong in
  `tests`. Use descriptive behavior names, Arrange-Act-Assert, `#[tokio::test]` for
  async cases, and fallible test return values where practical.
- Reuse `tests\common\mod.rs`: `build_pipeline`, `build_pipeline_with_routes`,
  `open_temp_wal`, and `valid_sensor_payload`. Keep the returned `TempDir`
  alive for the whole test or its WAL files disappear.
- The shared DLQ client's event loop is intentionally dropped: publish warnings are
  expected, and these tests do not prove delivery to a broker. Sink integration tests
  use local mock HTTP servers. Prefer these fixtures to real external services.
- Changes to broker fixtures, routes, or sink/WAL behavior also require the isolated
  real-container suite in `docs\development.md`. Ordinary `cargo test` skips it;
  update affected test expectations and report the actual container results separately.
- For WAL changes, cover the affected flush, recovery, rotation, commit, replay,
  overflow, or shutdown guarantee in WAL unit tests and relevant integration tests.

Release build: `cargo build --release --locked`. Container build:
`docker build -t smarthome-ingest .`. Local API documentation:
`cargo doc --all-features --no-deps`.

## Configuration, safety, and handoff

- The binary reads process environment through `Config::from_env`; it does not load
  `.env` itself. Most runtime settings are required. Existing defaults include the
  WAL segment/queue sizes, input queue capacity, and `MQTT_CLEAN_SESSION=false`.
  `MQTT_CLEAN_SESSION=true` is rejected; durable intake requires a persistent session.
  `WAL_QUEUE_CAPACITY` must be positive. Compose supplies its own values; do not
  confuse them with code defaults.
- `INGEST_ROUTES_FILE` supplies the required v3 route bundle and `INGEST_SINKS_FILE`
  supplies the required named outputs; MQTT subscriptions derive only from compiled
  filters. The shipped firmware sensor filter is `smarthome/+/bme680`.
  `MQTT_TOPIC_DLQ` is required and publish-only. Removed
  sensor/status subscription variables and `ENFORCE_TOPIC_DEVICE_MATCH` must fail
  startup with a migration hint.
- Register each configured route's six route-labeled counters at zero before workers run;
  use `CompiledRoute::metric_label()` for updates so IDs remain shared and exporter-safe.
- `WAL_DIR` is the output-journal root; each sink's `wal_max_bytes` is configured in the
  sinks file. `WAL_MAX_BYTES`, `OUTPUT_SINK`, and global `INFLUX_*` settings are rejected.
- Change `src\config.rs`, `compose.yaml`, and `docs\reference\configuration.md` together when
  changing the environment contract. CI renders Compose and checks its environment
  keys against the code; update that check when the contract requires it.
- The Docker healthcheck targets port 8085 and `/healthz`; keep `CACHE_BIND` compatible.
  Keep both journal volume mounts and their directory settings aligned. Use disposable WAL
  directories and separate MQTT client IDs for local experiments, never production state.
- Never expose tokens, passwords, raw sensitive payloads, or personal data in logs,
  fixtures, commits, or responses. Preserve `SecretString` handling and redacted
  configuration debug output. Use structured `tracing` fields and bounded metric
  labels; keep internal errors out of public API responses.
- Check worktree status and preserve unrelated edits. Do not commit, push, tag,
  deploy, or modify live services unless explicitly requested.
- Before handoff, review the diff for scope and accidental secrets, update affected
  documentation, and report the outcome and any blockers accurately. Never imply
  that an unrun check passed. Keep this guide current when its contracts change.

## Read more only as needed

| Need | Reference |
| --- | --- |
| Overview and documentation index | `readme.md`, `docs\README.md` |
| Runtime design, contributor recipes, container tests | `docs\explanation\architecture.md`, `docs\development.md` |
| Environment, sinks file, CLI flags, local quick start | `docs\reference\configuration.md`, `docs\getting-started.md` |
| Route files, calculations, HTTP/SSE, metrics, payloads | `docs\reference\routes.md`, `docs\reference\calculations.md`, `docs\reference\http-and-metrics.md` |
| Durability, sizing, broker session, migration | `docs\explanation\reliability.md` |
| Operator tasks and troubleshooting | `docs\how-to\` |
| CD workflow and releases | `docs\development.md#ci-and-releases`, `.github\workflows\cd.yaml` |

Docs are written for smart-home admins first: short pages, tables over prose, and every
claim (error strings, metric labels, defaults) checked against the code.
