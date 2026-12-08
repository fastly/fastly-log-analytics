# High-scale Insights rollup: schema and backfill

Every Insights evaluation compares a window against a baseline (168 h by default). Without help,
each detection scans raw `request_facts` over the whole range. `request_insight_hourly_v2` (queried
via `request_insight_hourly_v2_effective`) holds sample-weighted hourly request counts (`request_count Float64`)
and exact raw row counts (`row_count UInt64`) per detector key, so 20 count-only detections read
their whole baseline hours from the rollup instead.

## What was added

| Object | Purpose |
|---|---|
| `request_insight_hourly_v2` (`ReplicatedSummingMergeTree`, 30-day TTL) | One row per (service, hour, shape, `batch_id`, `publication_state`, key values) storing weighted `request_count Float64` and `row_count UInt64` |
| `request_insight_hourly_v2_mv` | Materialized view on `request_facts`; fills `request_insight_hourly_v2` at insert time |
| `request_insight_hourly_v2_repair` / `request_insight_hourly_v2_repair_marker` | Append-only repair rows (`ReplacingMergeTree(repair_generation)`, 30-day TTL) and shadow tombstones for non-mutating backfill repairs |
| `request_insight_hourly_v2_effective` | Merged serving `VIEW` masking repaired/deleted `(service_id, bucket_start, batch_id)` base rows via `latest_markers` |

A shape is the set of fields some detections group or filter on (`ROLLUP_SHAPES` in
[`backend/high_scale/insights/rollup.py`](../../backend/high_scale/insights/rollup.py)): `url_status`, `url_cache`,
`misc` (cache, transport, ost, p_type, method, c_type, c_speed), `geo` (country, city, region,
status), `asn` (asn, p_type), `ua`, `referer`, `waf`. Each raw row adds exactly one count to every
shape.

## Exactness

- Rows keep `batch_id` and `publication_state`, and readers apply the same publication fence as
  `request_facts` (`visible_fact_clauses`), so a rollup row is visible exactly when its source
  batch is. `delete_batch_rows` on `request_facts` deletes the batch from the rollup too.
- Only detections whose baseline is a plain request count per key use the rollup
  (`ROLLUP_DETECTIONS`). `rollup_problems()` rejects anything else: distinct counts, quantiles,
  averages, min/max and sums of anything other than the row count.
- Each evaluation compares per-hour row counts and batch checksums of the raw facts with each
  shape's rollup, and reads from the rollup only for the longest run of whole baseline hours that
  match. The window, partial edge hours, hours with mismatches, and filtered evaluations all read
  raw facts. If the coverage read fails, everything reads raw facts.

Results are identical to the raw-only queries. The gated real-ClickHouse tests prove it
(`RUN_HS_READERS_CLICKHOUSE_INTEGRATION=1 uv run pytest tests/high_scale/test_insights_rollup.py`).

## Applying the schema

All five statements (`request_insight_hourly_v2`, `_mv`, `_repair`, `_repair_marker`, `_effective`) are `CREATE ... IF NOT EXISTS` in
[`backend/high_scale/sql/request_schema.sql`](../../backend/high_scale/sql/request_schema.sql). They contain no
`POPULATE`, `DROP` or `ALTER`, so they are safe to run from several pods at once. They are applied
by `install_clickhouse_schema()` in `backend.high_scale.archive` (run automatically
at backend and worker startup; run manually below only when applying schema
ahead of a rollout):

```
python -c "from backend.high_scale.archive import install_clickhouse_schema; install_clickhouse_schema()"
```

Until the table exists, the coverage read fails and Insights reads raw facts as before.

Once the view exists, every `request_facts` insert also writes the rollup. If the view's insert
fails, the source insert fails with it.

## Backfill

Hours written before the view existed have no rollup rows, so they read raw facts until they are
backfilled. The backfill rebuilds hours from `request_facts` and never touches `request_facts`.

```
uv run python -m backend.high_scale.insights.rollup_backfill --service-id <SERVICE_ID>
uv run python -m backend.high_scale.insights.rollup_backfill --service-id <SERVICE_ID> --apply
```

- **Dry run by default.** The dry run prints each hour's plan, then
  `would rewrite N hour(s) (dry run; add --apply)`.
- **Idempotent per hour.** For each hour, the backfill compares per-batch row counts and source
  checksums between raw facts and `request_insight_hourly_v2_effective`. Rather than running
  mutations against `request_insight_hourly_v2`, `apply_hour()` writes replacement rows into
  `request_insight_hourly_v2_repair` and repair/tombstone records into
  `request_insight_hourly_v2_repair_marker` (using `repair_generation`, `source_checksum`, and
  `insert_deduplication_token`), which `request_insight_hourly_v2_effective` overlays cleanly. Hours
  that already match are skipped, so a rerun resumes where the previous one stopped.
- **Bounded.** The backfill processes the newest hour first. Options:
  - `--days` (1–30, default 8) sets how far back to go.
  - `--skip-recent-hours` (default 2) leaves in-flight hours alone.
  - `--batch-size` (1–500, default 100) sets how many batches each insert covers.
  - `--max-hours` stops after that many rewritten hours.

A batch published while the backfill runs only makes that hour mismatch. The hour reads raw facts
until a rerun repairs it.

## Weighted v2 Rollup & Background Migration

Sampled log ingestion requires sample-weighted counts in `request_insight_hourly_v2` (and its
supporting objects `request_insight_hourly_v2_mv`, `request_insight_hourly_v2_repair`,
`request_insight_hourly_v2_repair_marker`, and `request_insight_hourly_v2_effective`; DDL in
`backend/high_scale/sql/request_schema.sql`, query constants in `backend/high_scale/insights/rollup.py`
and `backend/high_scale/insights/rollup_backfill.py`).

- **Startup migration worker:** `start_rollup_migration_worker`
  (`backend/high_scale/insights/rollup_migration.py`, invoked in `backend/core/lifespan.py`)
  runs under `process_context_scope("background:insights_rollup_migration")` with
  `INSIGHTS_MIGRATION_ID = "request_insight_hourly_v2:1"`.
- **Coverage & TTL safety:** `coverage_sql()` aliases `sum(row_count) AS covered_rows` (consumed by
  `evaluator.py`) so ClickHouse column names never shadow inside `sum(cityHash64(batch_id) * row_count)`.
  `_active_retention_start()` clamps the scan floor against
  `ceil_utc_hour(now + lease_seconds) - 30 days` (`MAX_DAYS`) so ClickHouse's 30-day bucket TTL cannot
  drop repaired rows during a lease.
- **PostgreSQL fencing & `MigrationConfig`:** `PostgresMigrationStore` tracks `frontier_generation`
  against `high_scale_settled_watermarks` (`%s::bigint` nullable checks) and desired service lists in
  `high_scale_migration_desired_membership`. Default bounds: `retention_days = 30`,
  `immutable_delay_hours = 2`, `max_hours_per_run = 24`, `interval_seconds = 60.0`,
  `lease_seconds = 900.0`, `rollback_hours = 168`, `retire_v1_mv = False`, `drop_v1_table = False`,
  `v1_table_retention_hours = 720`, `full_audit_interval_seconds = 86400.0`.
