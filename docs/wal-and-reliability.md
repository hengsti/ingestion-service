# WAL and Reliability

## Named output journal ownership

The multi-sink runtime uses a dedicated `WAL_DIR` with one journal per configured
sink ID. Every journal has an independent byte budget and commit cursor.
`QUARANTINE_DIR` must be separate and outside the output root. Startup locks the
root, checks all journal owners and directory entries, and acquires the owned
journal locks before recovery can change a segment or cursor.

The root's versioned inventory pins the backend, normalized endpoint, namespace,
and replay format. Rotate credentials independently of the inventory. Keep an
unused sink in the configuration until its journal drains under its original
identity. After it drains, stop the service and remove the sink from the
configuration before restarting. An existing sink ID with a changed replay
identity is rejected. To reuse that ID, complete its drained removal first.

New sink directories are created and synced while empty, then the inventory is
synced before journal initialization. Restart can adopt an empty directory for a
configured sink if the previous startup stopped during creation. A missing owned
directory or a nonempty directory without an owner causes refusal. Drained
removal first records a durable retirement marker, then removes that journal's
files and syncs its removal before clearing the marker. Restart resumes an
interrupted retirement. Only the committed inventory is authoritative.

For the cutover, drain and stop the previous binary with its original configuration,
verify the cursor has reached the durable head, and preserve its storage and
configuration. Use a separate output root for the candidate. A flat pre-cutover
output WAL is rejected.

Each route validates the canonical record and checks every selected output's encoded
size, target, and WAL framing before updating the cache or starting an append.
Each worker holds up to four prepared frames of at most 1 MiB plus framing. The
worker starts the selected WAL appends concurrently. A pressure retry keeps only
its unfinished payload in memory. The source receives one durable completion
after every selected WAL has synced.

Separate journals can retain partial successes. If a failure or shutdown occurs
after one append syncs, the source replay can append a duplicate to that journal.
Unacknowledged input only replays the original full destination set when that
configuration is still active. Quiesce and settle in-flight events under their
original routes before changing destination sets. The journals hold the already
prepared outputs and cannot reconstruct an unfinished fan-out by themselves.

Each output WAL is the durability boundary for one named sink. A route fans out to its
selected outputs; ingestion can continue during a sink outage while that output's local
budget and bounded input queues have capacity.

## Data Stored

The persist stage stores already-rendered sink payloads, not raw JSON. With the current `InfluxEncoder`, that payload is a single InfluxDB line-protocol line.

Each WAL record has a bincode body with a four-byte prefix:

```text
[u32 little-endian length and format flag][bincode body]
```

The low 31 bits encode the body length, limited to 1 MiB. Bit 31 marks targeted
output: the body is `(topic: String, ts_ms: i64, payload: String, sink_target: String)`.
Unflagged legacy/quarantine bodies remain `(topic: String, ts_ms: i64, payload: String)`.
All strings use bincode's fixed-width length encoding. Targeted frames account for
eight length bytes plus the target bytes in the existing size and capacity limits.
Older binaries reject the flagged prefix as an oversized frame rather than sending
targeted records to their global bucket.

`WalEvent` fields:

| Field | Meaning |
|---|---|
| `topic` | Source topic string (MQTT today) |
| `ts_ms` | Ingest time when the WAL event was created |
| `payload` | Complete sink payload (InfluxDB line protocol today) |
| `sink_target` | Frozen bucket name for output; absent on legacy/quarantine records |

## Single-output to named-output migration

The current runtime requires a v3 route manifest and a version 1 sinks file. Every route
binding names one or more configured sinks and explicit targets; there is no global output
setting or fallback bucket. The new runtime also uses an output root containing one
independently owned WAL per sink. It deliberately rejects the old flat single-output WAL.

Before upgrading:

1. Prepare and validate the v3 route manifest and sinks file with the candidate binary.
   Keep the existing route directory, old image, and old WAL unchanged as a rollback set.
2. Quiesce publishers or otherwise stop new intake without clearing the persistent MQTT
   session. Let the old forwarder drain, then stop ingest cleanly. Verify its cursor has
   reached the durable head, including the final partial batch.
3. Configure the candidate with a separate, new output root. Preserve the old root and
   quarantine journal. Start only after the candidate preflight succeeds and confirm
   readiness before resuming publishers.

The new output WAL stores encoded payloads and explicit targets; pending entries are never
reinterpreted by later route edits. Keep each configured sink's replay identity (backend,
endpoint, organization, payload version, and precision) unchanged while its journal has
pending data. Credentials may rotate independently. A sink ID cannot be rebound to a
different replay identity until its journal is fully drained and removed through the
supported retirement process.

Older binaries cannot read the new configuration or output-root layout. Never point an old
binary at the new output root. Rollback requires the matching old route configuration and
the preserved old WAL root; keep the new root separate until its data has been drained or
otherwise intentionally retained for recovery. Preserve the quarantine journal and trusted
MQTT subscription history using the
[stopped-ingest migration procedure](operations.md#route-changes-and-subscription-migration).

## Files

The output inventory and per-sink journal directories live under `WAL_DIR`.

| File | Purpose |
|---|---|
| `sinks.inventory.json` | Durable mapping of sink IDs to replay identities and retirement state |
| `<sink-id>/00000000000000000001.log`, ... | That sink's segment files |
| `<sink-id>/commit.cursor` | 16-byte committed offset for that sink |
| `<sink-id>/.journal.lock` | Persistent lock held while that sink journal is in use |

The output root and every sink journal have separate persistent lock files. Segment names
use 20 decimal digits plus `.log`.

## Writer

The WAL writer runs on a dedicated OS thread because it performs blocking file I/O.

Append flow:

1. Pipeline creates a `WalEvent`.
2. `append_durable` rejects bodies over 1 MiB, reserves journal capacity, and sends the event
   through a bounded sync channel. Capacity rejection returns the event to the caller.
3. The writer encodes and writes the record to a `BufWriter`.
4. The writer batches records for up to 5 ms, or until pending receipts reach the queue capacity,
   then flushes the buffer and calls `File::sync_data`.
5. Only after a successful sync does the writer advance the in-memory head and resolve the
   group's append receipts. A write, flush, sync, or rotation failure stops the writer, fails
   affected receipts, and leaves the head at the last successful sync.

Sync adds storage latency to each batch; 5 ms is the batching deadline, not a bound on total
append latency. The head uses a mutex-free, single-writer atomic snapshot: readers retry when
its version is odd or changes and may spin during publication. It represents the last
successfully synced offset. `Wal::writer_failure()` exposes a terminal writer failure
independently of thread liveness.

When a selected output's capacity is full, the persist stage retains its unfinished event
and waits for successful reclaim rather than treating storage pressure as a schema rejection.
If a writer queue is full on the first attempt or during a retry, that output remains pending
until its writer progresses. Worker queues remain bounded. Shutdown releases pressure waits
and gives workers and all output forwarders a shared five-second drain deadline, so sink
recovery is not required for shutdown. Unfinished
workers are aborted at the deadline without acknowledging their input or advancing the WAL cursor.
QoS 1 messages are acknowledged only after durable output WAL or quarantine persistence. Queue
admission failures and failed quarantine appends leave messages unacknowledged; persistent broker
sessions are required for redelivery after a disconnect.

On Linux, file sync uses `fdatasync` and directory sync uses `fsync`. These calls are meaningful
only when the filesystem, volume driver, and storage device honor flush requests; they cannot
protect against lost media or unsupported network/virtual storage guarantees. On Windows the
code also attempts real file and directory-handle syncs and reports failures, but Windows'
directory-entry crash guarantees are not claimed. Linux/ARM64 is the production target;
Windows tests do not establish its power-loss behavior.

## Segment Rotation

The writer rotates when appending the next record would exceed `WAL_SEGMENT_BYTES` and the current segment is not empty.

Rotation flow:

1. Flush and sync any pending records in the current segment.
2. Publish the synced head and acknowledge those records.
3. Create and sync the next numbered segment, then sync its directory entry.
4. Continue writing at byte offset `0`. Failure leaves the new record unacknowledged.

Fatal writer failures are counted by `wal_writer_fatal_total` with reasons:

- `flush_or_sync`
- `flush_before_rotation`
- `open_next_segment`
- `write_all`

## Recovery

On startup, `Wal::open`:

1. Creates `WAL_DIR` if needed, syncs relevant parent entries, acquires exclusive ownership,
   and probes file create/write/sync/rename/read capability.
2. Lists segment files.
3. Reads `commit.cursor` and validates its segment and record boundary before changing files.
4. Syncs retained older segments before publishing a recovered head.
5. Scans the active segment for the last complete offset.
6. Truncates and syncs an incomplete trailing record only after the committed cursor is validated.
7. Reclaims segments older than the validated committed cursor and syncs their removal.
8. Reconciles existing segment sizes against the byte limit, starts the subscription at the
   committed cursor (or the first segment offset `0`), and starts the writer at the recovered
   offset after syncing its active segment and directory.

If the active segment is empty after an interrupted rotation, recovery accounts for the
preceding retained segment and preserves enough headroom to admit a maximum-sized record.

A corrupt or inconsistent committed cursor is a startup error, including an existing empty
cursor file; recovery preserves the segment instead of truncating through it. Complete corrupt
records and missing or unreadable segments within the known durable range also fail closed.
Only the documented incomplete trailing crash tail may be truncated, and only after the
committed cursor has been validated. Complete corruption is preserved and reported with its
offset; it is not skipped or automatically repaired.

## Subscription

The forwarder reads through `WalSubscription`.

The subscription:

- Reads records from the committed cursor forward, but never beyond the last synced head
  published by the WAL writer.
- Uses blocking file reads on `spawn_blocking`.
- Keeps a reusable payload buffer to reduce allocation.
- Waits for writer notifications when it reaches the synced head or an expected future
  segment.
- Advances to the next segment only when it is within the durable range.
- Returns a read/integrity error at the offending durable offset for invalid frames,
  unexpected short reads, or open/seek failures; it does not skip records or roll forward.

The commit operation rejects offsets beyond the synced head. This prevents a cursor or segment
reclamation from passing unread data. A read or cursor-commit/reclaim fault is exposed to readiness
and retains uncommitted output. Stop the service and preserve the files for diagnosis; never
advance the cursor or delete/truncate data to bypass a read failure. See the
[reader fail-closed contract](https://github.com/hengsti/ingestion-service/issues/39).

On commit, the subscription:

1. Writes and syncs `commit.cursor.tmp`.
2. Renames it to `commit.cursor` and syncs the directory.
3. Only after those steps succeed, deletes segment files with ids strictly lower than the
   committed segment and keeps the segment containing the committed offset.

Segment deletion or directory-sync failures fail the commit operation and are retried at the
same cursor without repeating the successful sink write. Deleted bytes remain accounted until
the directory sync succeeds. Startup also reclaims older segments left behind after a crash.

Each sink's `wal_max_bytes` in the sinks file and `QUARANTINE_MAX_BYTES` are independent
logical budgets. Each counts segment lengths, recovered journal metadata, pending reservations,
a per-segment allowance, and fixed metadata headroom. Rejections are stored in the separate
quarantine journal and are not sent to output forwarders. See
[Configuration](configuration.md#wal) for the exact limits and minimum.

## Forwarder Guarantees

Each output forwarder flushes its own batch when:

- Batch length reaches `BATCH_SIZE`.
- The 4 MiB batch charge is reached or the next record would exceed it.
- `FLUSH_INTERVAL_MS` ticks with a non-empty batch.
- The next record has a different saved sink target.
- The WAL closes and a final partial batch remains.

Sink outcomes:

| Sink result | Forwarder action | Cursor action |
|---|---|---|
| Success | Clear batch | Commit through highest `offset_after` |
| Permanent failure | Retain batch and retry with backoff until repaired | Do not commit |
| Retryable failure | Retain batch and retry with backoff | Do not commit |

Retry backoff:

- Initial retry delay is `min(max(FLUSH_INTERVAL_MS, 1), 1000)` ms.
- Delay doubles up to 5000 ms.

Cursor commit failures after a successful sink write are retried in-loop. The sink write is not repeated while the cursor commit is being retried.

Only consecutive records with the same saved target share a batch within one output.
The batch charge includes framed records, the request body, and allocated event-vector
capacity, including unused slots. One decoded lookahead entry is held separately while
flushing, and allocator overhead is not a filesystem or process-memory quota.
Each forwarder retains at most `BATCH_SIZE` events plus that lookahead and sends one HTTP
request at a time. Alternating targets produce
smaller batches and more requests. A failed target blocks later writes only in that output;
other output forwarders continue independently.

## Delivery Semantics

The service retains each output's WAL batch and retries delivery after retryable and permanent
sink failures. For QoS 1 input, PUBACK follows durable appends to every selected output WAL or
the quarantine journal. If any selected durable append does not complete, the message remains
unacknowledged. QoS 0 input cannot be
replayed through this contract; a persistent MQTT session is required for redelivery after
disconnect. Broker expiry/queue limits and the local journal budgets bound the guarantee.
Sync receipts depend on the filesystem and storage honoring sync, and do not provide
exactly-once sink delivery or protection from lost media.

With the current `InfluxSink`, cases to understand are:

- If an InfluxDB output is temporarily unavailable, its forwarder holds the batch and does not advance its cursor; other outputs continue.
- If the process crashes before committing a successfully written batch, the batch can be replayed after restart.
- If InfluxDB returns a permanent 4xx error, except `408` or `429`, the batch remains pending and blocks later writes until the destination or pending output is repaired.
- Every encoded point carries a validated epoch-millisecond timestamp before WAL append.
  Replayed writes use the same measurement, tag set, fields, and timestamp; InfluxDB merges
  same-identity writes and may overwrite matching fields. A crash before cursor commit can
  replay a successful write, so this is not exactly-once delivery and InfluxDB server time
  is never substituted.

The WAL is not a general event archive. Committed older segments are deleted.

## Operational Implications

- Put `WAL_DIR` on persistent storage with enough capacity for the aggregate configured output budgets and expected outage duration.
- Alert on `wal_forwarder_retry_outage_active == 1`.
- Alert on per-output `ingest_output_wal_accounted_bytes` approaching
  `ingest_output_wal_capacity_bytes`, `wal_capacity_full_total`, and underlying filesystem
  free space.
- Investigate permanent sink-error logs and repair the cause; the forwarder retains the failed batch and does not advance the cursor.
- Investigate `wal_writer_fatal_total`; it means the WAL writer exited and subsequent appends will fail.
- Investigate `wal_forwarder_read_failed` and cursor commit/reclaim failures without
  modifying the cursor or segment files. Stop the process and preserve the journal for
  diagnosis; complete corruption is fail-closed, not a supported repair workflow.
