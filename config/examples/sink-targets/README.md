# Synthetic sink targets

Set `INGEST_ROUTES_FILE` to this directory's `routes.json` and configure the referenced
named sink in `INGEST_SINKS_FILE`. The two synthetic routes write to `example-sensors`
and `example-metrics` on that sink's configured InfluxDB server and organization.
Create the buckets separately and give the token named by `token_env` write access to
both. Route JSON contains sink IDs and bucket names only; connection settings and
credentials remain outside the route bundle.

Example input:

```text
example/samples/unit {"temperature":21.5,"count":7,"active":false,"label":"lab","time":1700000000123}
example/health/unit {"code":-2,"active":true,"time":1700000000124}
```

Each route's explicit output target is frozen into new WAL records, independently of later
route edits. There is no fallback bucket. See
[named-output migration instructions](../../../docs/wal-and-reliability.md#single-output-to-named-output-migration).
