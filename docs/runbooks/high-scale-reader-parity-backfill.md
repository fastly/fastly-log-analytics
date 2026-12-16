# High-scale reader parity: projection columns and rebuilding from the archive

The high-scale readers (Origin, CMCD, RUM, Insights, Logs, Sessions, Dashboard) compute real
results instead of returning empty or approximated stand-ins. Several of them depend on
projection and fact-table columns beyond the raw request fields. They're part of the ClickHouse
schema that `install_clickhouse_schema()` (`backend.high_scale.archive.clickhouse_batch`) creates
at worker start-up, so every install has them from the first row.

## Columns the readers depend on

| Table | Columns | Used by |
|---|---|---|
| `origin_minute_summary` | `latency_sk_v/_w`, `ttlb_sk_v/_w`, `overhead_sk_v/_w`, `origin_bytes_sk_v/_w` (`Array(Float64)` centroid values, `Array(UInt32)` counts) | Origin summary percentiles |
| `origin_minute_dimensions` | `latency_sk_v`, `latency_sk_w` | Origin timeseries, slow URLs, POP, path, IP health percentiles |
| `cmcd_projection_facts` | `country LowCardinality(String)`, `asn Nullable(UInt32)` | CMCD rebuffer by country / ASN, `country` / `asn` filters |
| `rum_vitals_facts` | `browser`, `os`, `device`, `city`, `region`, `pop`, `tls`, `ttfb` | RUM environments, filters, live events |
| `rum_error_facts` | the same plus `error_line`, `error_col` | RUM environments, exception line/column, filters, live events |

Origin sketches use the Cloud-compatible 672-bucket log histogram. The reader merges centroid
values and counts with `quantilesExactWeightedArray`; counts stay exact, percentiles are approximate.

## Rebuilding projections from the archive

`scripts/backfill_high_scale.py` re-derives one projection or fact table for one service from
the FOS archive. Use it when a table lost rows (for example a ClickHouse volume was replaced
without a full [cold-start restore](../disaster-recovery.md#high-scale-cold-start-recovery)), or
to re-derive a window after a projection fix. The archive is the source and is never modified.

```
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection origin --replace-existing --days 30
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection cmcd --replace-existing --days 30
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection rum_vitals --replace-existing --days 30
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection rum_errors --replace-existing --days 30
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection performance --until <ISO-8601-UTC> --days 30
uv run python scripts/backfill_high_scale.py --service-id <SERVICE_ID> \
    --projection security --days 30
```

`origin` and `cmcd` rebuild from the request archive. `rum_vitals` and `rum_errors` replay
manifests owned by that domain, starting with the most recent 24 hours or half the window,
whichever is shorter. `performance` rebuilds the window ending at `--until` (required, ISO 8601
with a UTC offset). `security` rebuilds Security projections from the request archive.
`--days` defaults to 30. All except `performance` accept `--capacity-json` for measured replay capacity.

Only `origin`, `cmcd`, `rum_vitals` and `rum_errors` accept `--replace-existing`. Check coverage
and existing rows **before** starting a new rebuild. The CLI does not check for duplicates.

- It runs `ALTER TABLE ... DELETE WHERE service_id = ... AND <time column> >= <now - days>`
  synchronously (`mutations_sync=2`) on the selected projection's table(s), then rebuilds.
  A fresh rebuild publishes under new batch IDs, so overlapping rows can be counted twice.
  There is no automatic rollback. The CLI rejects `--rebuild-id` with `--replace-existing`:
  a resumed rebuild skips batches already recorded as visible, which the purge would delete.
- **RUM:** the purge clears only the selected fact table. Replay also writes dimension
  aggregates, and it does not replay sibling rows from manifests owned by the other RUM
  domain. Check both manifest ownership and existing aggregates before purging; a fresh
  rebuild can miss sibling rows or duplicate aggregates.
- **Performance and Security:** there is no purge option. Use uncovered windows and keep
  the rebuild ID to resume the same work. Performance prints its ID to stderr before replay.
- Run one projection at a time per service and let each report `full_rebuild_complete: true`
  (exit code 0; 1 means the rebuild was incomplete, 3 means it completed but the capacity
  claim was invalid).
- Rows from a window the archive does not cover are lost by the purge. Check the archive coverage
  for the requested `--days` first, or narrow `--days` to the covered range.

## Verifying

- Origin: use a minute-aligned, unfiltered window with captured origin latency. Projection-backed
  sections of `POST /api/origin/aggregates` show `_approx: true` with a histogram `_approx_note`;
  check `ottfb_p95_ms` in the summary.
- CMCD: `POST /api/cmcd/aggregates` returns `rebuffer_by_country` and `rebuffer_by_asn` rows.
- RUM: `GET /api/services/<id>/rum/analytics` returns non-empty `environments` and exception
  line/column; `GET .../rum/live-events` shows real browser/OS/POP values.
- ClickHouse: for each table, `SELECT count() FROM <table> WHERE service_id = '<id>' AND
  <new column> IS NOT NULL AND <new column> != ''` (or `notEmpty(<array column>)`) rises to cover the
  window, and the visible row count per batch matches `high_scale_batch_publications`.

## Reader & Schema Contracts

No `high_scale` reader may return hardcoded empty lists/dicts, a swallowed query failure, or a silently ignored filter/parameter. When ClickHouse lacks data, add it to a projection and rebuild rather than inventing a value.

- **Percentiles:** never average per-minute percentiles. Merge the per-minute sketches as described above.
- **Filters:** `request_filter_clauses` ([`backend/high_scale/_common.py`](../../backend/high_scale/_common.py)) translates request filters with typed params; unsupported filters raise `ValueError` (HTTP 400), never get dropped. RUM and CMCD have narrower allow-lists for their tables.
- **Dashboard window boundaries:** a sub-minute start or end uses the scoped facts reader (whole-minute projections cannot represent partial minutes); aggregate cache keys retain seconds and fractions; minute-aligned unfiltered windows keep the projection path.
- **Visibility fence:** fact readers require the batch's publication row to be `visible` (`visible_fact_clauses`).
- **Filtered Origin & Performance:** both aggregate readers use `request_facts` for active filters and set `_approx: false`. Origin also falls back to facts for partial minutes or legacy projection versions. It uses `quantilesExact` and prefers `ottfb`, falling back to `ttfb` only for requests that reached an origin. Filtered Performance URL and ASN percentiles use ClickHouse `quantile`, not `quantileExact`. The `performance_minute_dimensions.latency_*_ms` columns hold microseconds; the reader divides by 1000.
- **Security reads:** [`backend/high_scale/security.py`](../../backend/high_scale/security.py) mirrors the repository contract and never returns a hardcoded empty section. `request_facts` has no `waf_req_id`, so NGWAF names are resolved at ingest (`_enrich_high_scale_ngwaf_bots`, before facts publish) and persisted as `ngwaf_bot` / `ngwaf_bot_category` / `ngwaf_wellknown_bot`. `mask_ips` masks `active_clients[].ip` and `top_ips_header[].ip`; the router must pass it and clamp `threat-intel` / `proxies/export` windows.
- **SQL console trust boundary** ([`backend/high_scale/query.py`](../../backend/high_scale/query.py)): never splice scope into user SQL. Service, publication-fence, and window scope are sent via the `additional_table_filters` HTTP setting in `ClickHouseClient.execute(settings=...)` (allow-listed names only); the row cap wraps user SQL as `SELECT * FROM (\n<sql>\n) LIMIT n` plus `max_result_rows`; function calls are checked against `_ALLOWED_FUNCTIONS` (rejecting `remote`, `url`, `file`, `getSetting`, etc.); and the first query per client probes `system.one` to fail closed if the server does not enforce the filter. Analysts get the console only through per-service, per-mask-mode least-privilege ClickHouse identities (`fla_cv_*` views under `SQL SECURITY DEFINER` — see [high-scale-analyst-console.md](high-scale-analyst-console.md)).
- **Adding a column to a projection or fact table** touches: the `.sql` schema's `CREATE` (the schema supports fresh installs only, so no `ALTER`), `CLICKHOUSE_HIGH_SCALE_COLUMNS` / `CLICKHOUSE_HIGH_SCALE_TABLES` in `backend/core/clickhouse/constants.py`, the writer's column lists, the projection builder, a purge + rebuild path in `backend/high_scale/recovery.py` wired into [`scripts/backfill_high_scale.py`](../../scripts/backfill_high_scale.py), the reader, and this runbook.
- **ClickHouse dialect traps** (only visible against a real engine): `formatDateTime` minutes are `%i` (`%M` is the month name); a trailing `ORDER BY`/`LIMIT` after `UNION ALL` binds to the last `SELECT` only (wrap the union); `greatest(UInt64, Float64)` is illegal (`toFloat64`); a `LEFT JOIN` miss yields defaults, not NULL (`ifNull`); 64-bit ints are unquoted only because the client sets `output_format_json_quote_64bit_integers=0`. Real-engine integration tests in `tests/high_scale/` are gated by `RUN_HS_*` env vars.
- **High-scale archive retention:** The FOS archive (`high-scale/archive/` by default) is the recovery source. `provisioning.cron_sync.delete_after` defaults to `true`; raw deletion waits for acknowledgement and the deletion deadline. [`HighScaleArchiveExpirer`](../../backend/high_scale/postgres_control/deletion.py) runs from `HighScaleDeletionSweeper.sweep` and expires `source_deleted` manifests once coverage is older than retention plus one day (`data_retention_days` for requests, `rum_retention_days` for RUM, `0` keeps forever). With raw deletion disabled, `manifest_committed` and `deletion_eligible` manifests can also expire. It deletes the `.commit` marker first, then the `.json` manifest and artifact, and sets `archive_expired_at`. `manifests_covering` skips expired manifests.

## Regression gates

- `uv run pytest tests/high_scale` (unit, fake clients).
- `uv run pytest tests/high_scale/test_schema.py tests/high_scale/test_rum.py` validates the
  ClickHouse DDL, archive/manifest parity, and RUM reader/ingest SQL contracts.
