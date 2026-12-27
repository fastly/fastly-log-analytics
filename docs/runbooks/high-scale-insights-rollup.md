# High-scale Insights rollup: schema and backfill

Most Insights detections compare a window against a baseline (168 h by default). Without the
rollup, those queries read raw `request_facts` over the whole range. `request_insight_hourly_v2` (queried
via `request_insight_hourly_v2_effective`) holds sample-weighted hourly request counts (`request_count Float64`)
and exact raw row counts (`row_count UInt64`) per detector key. Twenty detections can use the
rollup for whole baseline hours.

## Rollup objects

| Object | Purpose |
|---|---|
| `request_insight_hourly_v2` (`ReplicatedSummingMergeTree`, 30-day TTL) | One row per (service, hour, shape, `batch_id`, `publication_state`, key values) storing weighted `request_count Float64` and `row_count UInt64`. Only holds rows from the retired insert-time view, until they expire |
| `request_insight_hourly_v2_repair` / `request_insight_hourly_v2_repair_marker` | Append-only rows and markers (`ReplicatedReplacingMergeTree(repair_generation)`, 30-day TTL) that hold every newly rolled-up hour and every non-mutating repair |
| `request_insight_hourly_v2_effective` | Merged serving `VIEW` masking repaired/deleted `(service_id, bucket_start, batch_id)` base rows via `latest_markers` |

A shape is the set of fields some detections group or filter on (`ROLLUP_SHAPES` in
[`backend/high_scale/insights/rollup.py`](../../backend/high_scale/insights/rollup.py)): `url_status`, `url_cache`,
`misc` (cache, transport, ost, p_type, method, c_type, c_speed), `geo` (country, city, region,
status), `asn` (asn, p_type), `ua`, `referer`, `waf`. Each raw row contributes one to `row_count`
and its sample weight to `request_count` in every shape.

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

Coverage checks don't disable query sampling. For example, when both the baseline and the
covered span reach 72 hours, the `url_cache` batch (`cache_collapse` and
`cacheability_regression`) samples and reweights hours. Don't expect a sampled result to
match a full scan. The gated ClickHouse tests compare the converted detections with raw facts
(`RUN_HS_READERS_CLICKHOUSE_INTEGRATION=1 uv run pytest tests/high_scale/test_insights_rollup.py`).

## Applying the schema

All four statements (`request_insight_hourly_v2`, `_repair`, `_repair_marker`, `_effective`) are `CREATE ... IF NOT EXISTS` in
[`backend/high_scale/sql/request_schema.sql`](../../backend/high_scale/sql/request_schema.sql). They contain no
`POPULATE`, `DROP` or `ALTER`, so they are safe to run from several pods at once.
`install_clickhouse_schema()` in `backend.high_scale.archive` applies them automatically at backend
and worker startup. The `local` profile strips the `Replicated` prefix and Keeper arguments;
`portable-production` keeps the replicated engines shown above.

If the table is missing, the coverage read fails and Insights reads raw facts.

Inserting into `request_facts` doesn't write the rollup. The `hourly_rollup_seal` job and the repair
worker (below) build each hour after it closes, and Insights reads raw facts for an hour until then.

Older installs filled the rollup at insert time through the `request_insight_hourly_v2_mv`
materialized view. Schema setup doesn't remove a leftover view. To check for one and drop it:

```
uv run python -m backend.high_scale.mv_offload
uv run python -m backend.high_scale.mv_offload --apply
```

The first command is a dry run. The tool also drops the retired `slo_burn_5m_mv` and
`slo_burn_hourly_mv` views, and adds the repair marker's `built_at` column if it is missing.

## Backfill

The rollup repair worker (below) keeps the rollup in step on its own. The manual backfill is for
repairing hours whose rollup no longer matches the raw facts without waiting for the next audit.
It rebuilds hours from `request_facts` and never touches `request_facts`.

```
uv run python -m backend.high_scale.insights.rollup_backfill --service-id <SERVICE_ID>
uv run python -m backend.high_scale.insights.rollup_backfill --service-id <SERVICE_ID> --apply
```

- **Dry run by default.** The dry run prints plans for hours with facts or orphaned rollup rows,
  then `would rewrite N hour(s) (dry run; add --apply)`. `--apply` also needs PostgreSQL to
  allocate durable repair generations.
- **Idempotent per hour.** For each batch, the backfill compares raw row counts with every
  shape in `request_insight_hourly_v2_effective` and checks the source checksum when a
  repair marker exists. An hour whose rollup rows carry no stored checksum is settled by row counts
  alone, so its facts are not hashed unless a count differs. Rather than running
  mutations against `request_insight_hourly_v2`, `apply_hour()` writes replacement rows into
  `request_insight_hourly_v2_repair` and repair/tombstone records into
  `request_insight_hourly_v2_repair_marker` (using `repair_generation`, `source_checksum`, and
  `insert_deduplication_token`), which `request_insight_hourly_v2_effective` overlays cleanly. Hours
  that already match are skipped, so a rerun resumes where the previous one stopped.
- **Bounded.** The backfill processes the newest hour first. Options:
  - `--days` (1–30, default 8) sets how far back to go.
  - `--skip-recent-hours` (minimum and default 2) leaves at least the current and previous hours alone.
  - `--batch-size` (1–500, default 100) is validated but does not change the writes.
    `apply_hour()` repairs one batch at a time, writing replacement rows if needed and then a marker.
  - `--max-hours` stops after that many hours needing repair, even in a dry run.

If concurrent publication leaves an hour out of sync, the coverage check falls back to raw facts
for that hour until a rerun repairs it.

## Weighted v2 rollup and the background repair worker

Sampled log ingestion requires sample-weighted counts in `request_insight_hourly_v2` (and its
supporting objects `request_insight_hourly_v2_repair`, `request_insight_hourly_v2_repair_marker`, and
`request_insight_hourly_v2_effective`; DDL in `backend/high_scale/sql/request_schema.sql`, query constants in `backend/high_scale/insights/rollup.py`
and `backend/high_scale/insights/rollup_backfill.py`).

- **Repair worker:** `start_rollup_migration_worker`
  (`backend/high_scale/insights/rollup_migration.py`, started in `backend/core/lifespan.py`) runs
  continuously: it repairs hours once they are older than `immutable_delay_hours`, then stays in
  `monitoring` status and re-audits the retention window every `full_audit_interval_seconds`. When the
  settled watermark advances, usually hourly, the next save is rejected and the audit is due again. It runs
  under `process_context_scope("background:insights_rollup_migration")` with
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
  `lease_seconds = 900.0`, `full_audit_interval_seconds = 86400.0`.
