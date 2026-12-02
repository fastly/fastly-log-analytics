# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Breaking

- The admin ingest-status routes dropped their Celery-era names:
  `GET /api/admin/celery/status`, `GET /api/admin/celery/ledger`,
  `POST /api/admin/celery/ledger/retry` and `POST /api/admin/celery/ledger/purge`
  are now `/api/admin/ingest/status`, `/api/admin/ingest/ledger`,
  `/api/admin/ingest/ledger/retry` and `/api/admin/ingest/ledger/purge`. The
  `celery-status` admin SSE channel is now `ingest-status`.
- Removed Control Room actuation/wizard stubs and legacy sampling/cookie dimensions:
  `/api/services/{service_id}/control-room/{tab}`,
  `/api/services/{service_id}/control-room/allowlist`,
  `/api/services/{service_id}/control-room/big-red-button`,
  `/api/services/{service_id}/control-room/cost-governor`,
  `/api/services/{service_id}/control-room/mitigations`,
  `/api/services/{service_id}/control-room/rules`,
  `/api/services/{service_id}/control-room/wizard/state`, and
  `/api/services/{service_id}/control-room/wizard/step`.
- Removed uncalled High-Scale async/export/aggregate endpoints (keeping
  `POST /api/high-scale/services/{service_id}/request-facts` and
  `POST /api/high-scale/restore-from-fos`):
  `/api/high-scale/request-facts`,
  `/api/high-scale/services/{service_id}/aggregates`,
  `/api/high-scale/services/{service_id}/cmcd-facts`,
  `/api/high-scale/services/{service_id}/exports`,
  `/api/high-scale/services/{service_id}/exports/{export_id}`,
  `/api/high-scale/services/{service_id}/exports/{export_id}/cancel`,
  `/api/high-scale/services/{service_id}/queries`,
  `/api/high-scale/services/{service_id}/queries/{job_id}`,
  `/api/high-scale/services/{service_id}/queries/{job_id}/cancel`, and
  `/api/high-scale/services/{service_id}/rum-facts/{domain}`.
- Removed superseded, duplicate, and legacy admin/analytics/debug endpoints:
  `/api/origin/drilldown`, `/api/origin/ip-health`, `/api/origin/path-breakdown`,
  `/api/origin/pop-latency`, `/api/origin/shielding-analysis`,
  `/api/origin/status-codes`, `/api/origin/summary`,
  `/api/usage/geography`, `/api/usage/platform`,
  `/api/debug/recent-sqlite`, `/api/debug/clear-sqlite`, `/api/debug/state`,
  `/api/debug/page-telemetry`, `/api/dashboard/raw/csv`, `/api/download-all`,
  `/api/services/{service_id}/log-field-audit`, `POST /api/services/{service_id}/log-fields`,
  `POST /api/services/{service_id}/rollback`, `/api/services/{service_id}/time-range`,
  `/api/services/{service_id}/cmcd/status`, `/api/services/{service_id}/cmcd/enable`,
  `/api/services/{service_id}/cmcd/disable`, `/api/services/{service_id}/scoring/dashboard`,
  `DELETE /api/admin/slow-queries`, `/api/admin/high-scale/retention-recommendation`,
  `/api/admin/sync-status`, `/api/admin/share/invites/{invite_id}/reactivate`,
  `/api/admin/share/invites/{invite_id}/regenerate-passcode`,
  `/api/admin/share/invites/{invite_id}/revoke`, and
  `/api/admin/share/sessions/{session_id}/revoke`.

### Deprecated

- `CELERY_BROKER_URL` is now `VALKEY_URL`, and the Helm value
  `secrets.celeryBrokerUrl` is now `secrets.valkeyUrl`. The old names are still
  read when the new ones are unset, including a `CELERY_BROKER_URL` key in a
  pre-created `secrets.existingSecret`; they will be removed in a later release.

## [3.0.0-beta1] - 2026-11-24

> **Upgrading from v2:** there is no upgrade path. Tear down your services on v2, install v3 fresh, and re-provision. All v2 data is discarded. See [the migration guide](docs/MIGRATION_v3.0.0_GUIDE.md).

### Highlights

- **Two deployment editions in one codebase** — **High-Scale** (ClickHouse + PostgreSQL 16 + stateless ingest workers on Docker Compose or Kubernetes) and **Cloud** (serverless Fastly Compute + Fastly Object Storage + browser DuckDB-WASM analytical engine) share one frontend and response contract.
- **Unified local storage and usage billing** — `/usage` computes incurred Fastly Object Storage GB-hours (including 30-day minimum billing on deleted objects) and Class A/B operations directly from service-local telemetry on both editions, keeping Fastly Platform stats informational.
- **Cross-edition parity across all analytics pages** — `/network` (DMA polygons, health score, request-weighted summaries), `/streaming` (CMCD), `/insights` (28 Cloud Tier-1 rollup detectors with HLL/sketch parity), `/rum`, `/assets-shield`, `/fastly-value`, `/security`, `/performance`, `/sessions`, and `/admin/session-scoring` share consistent metrics, contracts, and contextual `?` card help modals across all analytical and operational views on Cloud and High-Scale.
- **Query, ingest, and bandwidth optimizations** — High-Scale batches 40 insight detectors into 13 single-pass ClickHouse queries with 15 s header / 30 s SSR cache tuning and adds 60 s bucketed warm caching on `/usage` and `/streaming`; Cloud folds 30-day FOS deletions in-worker, bounds multi-file/whole-file compaction and catalog manifest reuse, caps projected wire-byte scans, defers `/rum` offscreen resource queries, and uses narrow two-pass projections for `/admin/session-scoring`.
- **Hardened ingest, recovery, and security gates** — archive replay, receipt fencing, stale-owner/epoch protection, offline access lifecycle, DR parity, SQL validation, secret redaction, and multi-browser Playwright E2E coverage.

## [3.0.0-rc4] - 2026-11-21

> This release candidate consolidates the rc3 hardening and verification work into the final pre-release branch.

### Changed

- **Combined deployment and load verification** — Cloud and High-Scale are deployed and verified together at one SHA, with exact request/RUM reconciliation, page sweeps, browser verification, and cron checks.
- **Cloud dashboard startup and file access hardened** — persisted generation-scoped manifests, scoped in-flight file coalescing, whole-file range reuse, and compact/open-bundle planning remove redundant reads without weakening completeness checks.
- **High-Scale publication and recovery strengthened** — archive replay, receipt fencing, stale-owner/epoch protection, and disposable Postgres/ClickHouse proofs cover interrupted publication paths.
- **Release and security gates expanded** — offline access lifecycle, DR parity, SQL validation, raw-socket forwarding, secret redaction, generated-file hygiene, and E2E contracts are covered by CI.
- **Obsolete product deploy/browser harness removed** — packaging and application tooling remain in this repository; combined deploy, browser verification, and billed load orchestration belong to external operator tooling.

## [3.0.0-rc3] - 2026-11-05

> **Upgrading from v2:** there is no upgrade path. Tear down your services on v2, install v3 fresh, and re-provision. All v2 data is discarded. See [the migration guide](docs/MIGRATION_v3.0.0_GUIDE.md).

### Changes since 3.0.0-rc1

- **Unified ClickHouse + PostgreSQL 16 + FOS Archive Parquet architecture** — ClickHouse serves all analytical queries across every deployment footprint (from single-worker Docker Compose on a laptop up to 1,000,000 RPS on Kubernetes), PostgreSQL 16 stores all operational metadata and ingest control-plane state, and stateless ingest workers write canonical Archive Parquet batches to Fastly Object Storage (`{prefix}/archive/`).
- **Removed legacy mode flags and catalog fields** — removed single-mode compatibility shims, legacy catalog/pool status fields, and obsolete custom-field `sql_type` aliases across backend models, frontend components, Helm templates, Docker Compose manifests, and operational scripts.
- **KEDA scales ingest workers on the real backlog** — with `autoscaling.enabled`, the worker ScaledObject now uses a PostgreSQL trigger on the count of `discovered` rows in `high_scale_source_objects` (target `autoscaling.workerBacklogPerReplica`, default 100) instead of three Celery Redis lists that nothing filled, so workers never scaled above `minReplicas`. It needs `secrets.metadataDsn` or `secrets.existingSecret` (a `METADATA_DSN` key) whose host resolves from KEDA's namespace; the unused `broker` values block is removed.
- **Removed the unused Celery worker** — it had no registered tasks; ingest runs in the High-Scale workers (`python -m backend.high_scale.worker`). Removed the `celery` dependency, the Celery app and worker inspection, the `broker_reachable` / `workers` / `queues` fields of `GET /api/admin/celery/status`, the always-null `celery` field of the health snapshot, `dispatched` from the ledger retry/purge responses, the queue-depth, worker and Celery trend panels on `/admin/queue` and the System Health card, and the celery-exporter (`observability.exporters.celery`, its Compose service, Prometheus job and Grafana panels). The admin overview's Workers & Queues card is now an Ingest Ledger card. Valkey stays: `CELERY_BROKER_URL` / `secrets.celeryBrokerUrl` keep their names and still carry the Valkey URL for the SSE backplane and log flusher, and the `/api/admin/celery/*` routes and `celery-status` stream channel are unchanged.

## [3.0.0-rc1] - 2026-11-02

> **Upgrading from v2:** there is no upgrade path. Tear down your services on v2, install v3 fresh, and re-provision. All v2 data is discarded. See [the migration guide](docs/MIGRATION_v3.0.0_GUIDE.md).

### Changes since 3.0.0-beta4 (prerelease; not relevant to fresh installs)

#### Removed

- The `backend.core.local_compaction` import alias and the `backend/__init__.py` module-alias machinery behind it (nothing else used it). Import compaction helpers from `backend.core.storage`.
- Dead legacy SQLite `db_path()` and `_DATA_DIR` compatibility shims from `backend.core.metadata`, and the unused `avro` extension from `backend/Dockerfile`.

#### Added

- `restore-data` restores saved views from the cloud admin-state snapshot, and High-Scale compaction/retention deletions now count as still-billed FOS storage for 30 days in the cost surfaces.
- `POST /api/admin/rebuild-country-daily-rollup` rebuilds defective daily `country` rollup bundles in isolated staging from a complete 24-hour retained raw request-event window after validating against retained hourly or daily-minute reference totals, with compaction guards so partial hourly remnants never overwrite a newer raw-backed daily repair.

#### Changed

- **Zstd S3 log compression and batched RUM beacons** — Fastly S3 logging endpoints now provision with `zstd` compression (and `ingest` transparently decodes both `.zst` and `.gz`), RUM collector snippets batch sub-events per flush and strip redundant `service_id`/request query parameters before logging, and the cost calculator / UI field-size estimators reflect `zstd` compression ratios and batched RUM beacon overhead.
- **Dashboard and analytical query fast paths** — `POST /api/dashboard/bundle` reuses an inclusive shared active-hour temp table (`t_active_direct_*`) across total-row counts, exact endpoint counts, Top-N cards, connection-request histograms, time series, and bot summaries, pushes contiguous boundary ranges down via `UNION ALL` in `verified_boundary_table`, and caches lake view resolution when local cache and buffer state match.
- Dashboard aggregate queries (`POST /api/aggregates`) now project only the columns required by the currently visible Dashboard cards (`fields` parameter), defaulting to all fields only when `fields` is omitted while honoring an explicit empty list.
- `rum_commit` log summaries now label captured client exception files as `js files` instead of `errors files` so normal RUM beacon commits are not mistaken for ingestion failures.
- Versioned `v*` release branches now run full GitHub Actions CI/E2E gates and Jenkins container image builds.

#### Security

- **Bot-source fetcher & alert webhook SSRF hardening** — `backend/utils/bot_sources/fetcher.py` and `backend/routers/alerts.py` resolve hostnames across all `A`/`AAAA` records, reject private, loopback, link-local, multicast, CGNAT, and IPv4-mapped IPv6 addresses, and validate every redirect hop.
- **Analyst service-scope tenancy enforcement** — `/api/sync-status`, `/api/log-extents`, `/api/presets` (`backend/routers/admin/sync_status.py`), and session-scoring events (`backend/routers/session_scoring/scoring_analytics.py`) strictly enforce `require_service_access` against the analyst's allowed services.
- **Helm chart credential & Postgres DSN guards** — `deploy/chart/fastly-log-analytics` requires an explicit ClickHouse password or `existingSecret` and enforces `postgresql://` DSNs for `metadataDsn`.

#### Fixed

- **Log accounting and 30-day rolling retention boundary verification** — `/api/admin/log-accounting` and `/api/admin/health-snapshot` reconcile RUM beacon rows, active-hour committed lake rows, and `table_name`/`file_date` filters without false ingest-gap warnings, and `minute_reference_proofs` allows idle in-window hours on 30-day retention-pruned leading boundary days without demanding pruned pre-window hours.
- Hiding all Dashboard cards no longer leaves infinite loading skeletons; the Dashboard UI now distinguishes a pending field catalog from an explicitly empty card selection.
- Running `python -m backend.provision.cli` no longer emits a `RuntimeWarning` from `backend/provision/__init__.py`.
- **High-Scale ingest coordinator, projection recovery, and reader parity** — `backend/high_scale/ingest_controller/coordinator.py` and `backend/high_scale/recovery.py` hold batch acknowledgement when derived projection writes fail and replay derived projections during recovery; `backend/high_scale/dashboard.py`, `backend/high_scale/cmcd.py`, `backend/high_scale/performance.py`, `backend/high_scale/rum.py`, and `backend/high_scale/security.py` filter non-event archive rows, preserve sub-minute cache-key bounds, and include the exact `end_time` endpoint.
- **Metadata summary transactions, `job_runs` retention, and rollup bundle safety** — `backend/core/metadata/fos_usage.py` and `backend/core/metadata/ingest_log.py` wrap summary updates in transactions scoped to the `logs` table; `backend/core/metadata/cron_runs.py` prunes terminal `job_runs` rows older than 7 days; `backend/core/reset.py` propagates ClickHouse purge failures; and `backend/core/rollups/day_bundles.py` preserves existing rollup bundles on query error.
- **Frontend SQL worker offload, scoring UI state, and E2E paint stability** — SQL result JSON parsing runs in a Web Worker, `LabelsTab` and `TopFlaggedTable` (`frontend/components/SessionScoring/LabelsTab.tsx`, `frontend/components/SessionScoring/TopFlaggedTable.tsx`) invalidate and bound state cleanly, and compositor paint checks are aligned on headless Linux Chromium.

#### Breaking

- Renamed the storage admin API: `/api/admin/iceberg-info` is now `/api/admin/storage-info`, `/api/admin/iceberg-calendar` is `/api/admin/storage-calendar`, `/api/admin/iceberg-tree` is `/api/admin/storage-tree` (it now lists the archive data files in FOS), and `/api/admin/commit-iceberg` is `/api/admin/commit-storage`. The status fields `iceberg_bytes` and `iceberg_files` are now `storage_bytes` and `storage_files`, and the `Iceberg*` response models are `Storage*`.
- Admin state, the scoring matrix and its history moved from `{prefix}/iceberg/meta/` to `{prefix}/meta/` in the FOS bucket, and the CDN never-cache rule now matches `/meta/admin_state.json`. There is no read fallback: re-provision beta services (the old objects can be deleted).
- Removed `POST /api/admin/backfill-window` (it only called a no-op). New CDN services no longer get the `iceberg-metadata-pointer-ttl` snippet, and the `iceberg` extension is no longer installed in the backend image.
- Removed analyst Path A (the "independent instance" analyst join that used read-only FOS credentials). Remote sharing (Path B) is the only analyst access model. Removed endpoints: `POST /api/services/{service_id}/generate-viewer-key`, `GET /api/services/{service_id}/lake-info` and `POST /api/provision/lake-info`. Also removed: the `invite-analyst` CLI command, the Provision Wizard "Analyst: Join" mode and its analyze, settings and confirm steps, the `metadata_sync` cron job and `import_admin_state`, the read-only `access_level` service setting (the `access_level` and `analyst_path_a_supported` fields are gone from API responses), and the `iceberg_metadata_location` field.
- `POST /api/admin/rebuild-local-view` now rebuilds the view in a background thread and no longer returns a `run_id`; it no longer starts a `metadata_sync` run.
- Service reset and teardown now remove archive data (the FOS `archive/` prefix and the service's analytical tables) instead of the legacy `iceberg/default/` prefix.

- Removed the raw-logs and live-tail endpoints `POST /api/logs`, `POST /api/logs/query`, `GET /api/logs`, `GET /api/logs/{service_id}`, `GET /api/stream/{service_id}` and `GET /api/services/{service_id}/stream`. Their only consumers, the `/logs` Raw Logs and Live Tail tabs, were removed; use `POST /api/query` raw-query mode instead.

## [3.0.0-beta4] - 2026-10-20

### Added

- **High-Scale reader parity and 30-day ClickHouse projection backfill tooling** — High-Scale ClickHouse readers across Dashboard, Logs, Sessions, Security, Network, Origin, Performance, CMCD, RUM, and all 51 Insights detections now serve filtered analytics, merged histogram percentiles, and visibility-fenced availability natively from ClickHouse projections and `request_facts`. Added `scripts/backfill_high_scale.py` (`--projection {origin,cmcd,rum_vitals,rum_errors,performance,security} --replace-existing`, which prints its `rebuild_id` up front so an interrupted run can resume via `--rebuild-id`) to backfill historical ClickHouse projections from verified archive Parquet artifacts.
- **Ratchet gates for hand-rolled retry loops and inline `COALESCE(` SQL** — `make retry-guard` and `make coalesce-guard` (wired into `make ci` and CI) fail on new copies of either pattern; baselines only go down.
- **Shared null-default SQL helpers** — `sum_or_zero`, `column_or_default`, `coalesce` and `HIT_STATES` in `metric_expressions`, with golden-string tests per call site.
- **Single SQL identifier validator** — `backend.core.sql_ident` replaces the private identifier regexes in the lake, buffer and rollup modules.
- **Shared-helpers documentation** — AGENTS.md, the architecture guide, ADR-09 and the cron docs now describe `cron_run`, `draft_version`, the service-config lock and snapshot helpers, `retry_call`, the cache registry, the date helpers, the error and SSE helpers, and the Postgres busy-connection rule.

### Changed

- **Insights prewarmer now runs only on active `/api/insights` demand** — `insights_prewarmer` skips ticks when `/api/insights` has not been requested for a service within the configurable idle window (`provisioning.cron_insights_prewarmer.idle_minutes` / `INSIGHTS_PREWARM_IDLE_MINUTES`, default 30 minutes), avoiding background analytical scans when the Insights page is unused.
- **Insights cold-compute SQL prunes 30-day baseline scans to window candidates** — window-first `AS NOT MATERIALIZED` CTEs, distinct-dimension regex pre-evaluation, pre-filtered window-function sorts, and schema-driven scratch column pruning reduce cold `/api/insights` wall p50 by 28% (p95 by 35%) and process CPU p50 by 21% with identical outputs across all 51 detections.
- **Schema cache is now a bounded TTL cache** — the per-source schema cache expires and evicts through `BoundedTTLCache` and is cleared in place, so modules that import it by name no longer read a stale copy after a clear.
- **Metadata retention cleanup no longer carries a constant Postgres flag** — the `usage_log` table keeps its dedicated statements; behavior is unchanged.
- **Repository null-default SQL now renders through shared helpers** — rendered SQL is byte-identical.

### Fixed

- The Usage page cost calculator and `/api/usage` now follow each service's own settings and the cleanup. The prefill used an unrelated `log_retention_days` instead of the service's `data_retention_days`; it now also returns `rum_retention_days`, and the calculator models request and RUM retention separately, the High-Scale archive (measured per-artifact and per-row size, deleted a day after retention) and the 30-day billing of deleted objects. `current-storage` adds the live archive and recently expired archive bytes.
- High-Scale archive artifacts are now deleted after the service's retention. The design said the archive follows `data_retention_days` (`rum_retention_days` for RUM), but nothing enforced it: every artifact since the first day was still in FOS. The worker's deletion sweep now removes a manifest's artifact, manifest and commit marker one day after the retention window (0 keeps forever), once its raw source is gone, and marks the manifest expired so replay skips it.
- Committed Parquet artifacts are mirrored to Fastly Object Storage. Every commit (and RUM commit, optimize and expire run) mirrors the catalog's live files to `{prefix}/archive/`, and `python -m backend.provision.cli restore-data --service-id <id>` rebuilds data from that copy. Reset now also deletes the cloud copy. A fresh catalog after a full loss never deletes the old copy: pushes only delete files this catalog wrote until the catalog adopts the copy (a `_catalog.json` marker, written by `restore-data` or when the copy holds nothing foreign).
- **High-Scale SQL console (`POST /api/query`) scope pinning and HTTP settings enforcement** — `backend/high_scale/query.py` and `backend/core/clickhouse/client.py` now pin every allowed ClickHouse fact table (`request_facts`, `rum_vitals_facts`, `rum_error_facts`, `cmcd_projection_facts`) with `additional_table_filters` and row-cap settings (`max_result_rows`, `result_overflow_mode = break`) passed as HTTP query parameters alongside an outer `SELECT * FROM (\n{sql}\n) LIMIT {row_cap}` wrapper, verify filter enforcement with a `system.one` probe (`_assert_table_filters_enforced`), and reject unsafe ClickHouse table/dictionary functions (`_reject_unsafe_functions`), preventing user `OR` clauses or trailing `--` comments from escaping service, visibility-fence, or time-window scope.
- **Filtered High-Scale Origin queries served from `request_facts`** — `backend/high_scale/origin.py` and `backend/high_scale/query_service.py` now route filtered `/api/origin/*` and `/api/origin/aggregates` requests to `request_facts` when filters reference fields outside `origin_minute_dimensions`, instead of failing or dropping filter predicates.
- **High-Scale Network and header readers no longer swallow ClickHouse failures** — `backend/high_scale/network.py` and `backend/high_scale/query_service.py` propagate unexpected ClickHouse query failures instead of silently returning empty fallback responses.
- **Active proxy client risk-level sort order** — `GET_ACTIVE_PROXY_CLIENTS` in `backend/repositories/security/sql.py` now orders rows by severity rank (`High` → `Medium` → `Low`) rather than lexicographical `risk_level DESC` (which placed `'Medium'` ahead of `'High'`).
- **Rollup gap warning on freshly booted hosts** — `backend/core/rollups/_common.py` now emits the first rollup-gap warning even when `time.monotonic()` is below the throttle interval (`_GAP_WARN_THROTTLE_SECS`).
- **RUM queries dropped live rows when racing `rum_commit` buffer unlinks** — `_view_cache` was keyed by `source_name` alone so `logs`, `client_vitals`, and `client_errors` overwrote each other's view fingerprints, and `fetch_rum_analytics` / `fetch_rum_live_events` did not retry on stale buffer file errors (`is_stale_view_error`). `_view_cache` is now keyed by `(source_name, table_name)`, pooled connections track RUM buffer mtimes, and RUM reads self-heal and re-glob on concurrent buffer unlinks.
- **Long-window (`> 6h`) RUM views lagged behind `1h` by the rollup interval** — windows over 6 hours (`24h`, `7d`, `30d`) read only pre-aggregated `rum_vitals_aggregates` / `rum_error_aggregates`. They now merge the deduplicated active/un-rolled tail since `MAX(hour_bucket)` from `client_vitals` and `client_errors` (keyed by composite natural key) on read so newly ingested RUM beacons appear immediately across all windows without double-counting rolled-up hours.
- **High-Scale RUM decoder emitted only one row per multi-event Faro `rum_body` beacon** — `decode_source_object` in `backend/high_scale/ingest_controller/service.py` now expands multi-measurement and multi-exception Faro payloads via `extract_metrics_from_faro_payload` with deterministic per-sub-event UUIDs, matching multi-event row emission.
- **Historical RUM hours written by earlier builds lacked `total_beacons` rollup rows** — `backfill_missing_rum_aggregates()` previously skipped hours that already had any `rum_vitals_aggregates` row, leaving pre-existing hours without `(dimension='total', value='total_beacons')` rows on 7d/30d RUM views. It now detects and recomputes any hour within the 30-day lookback window missing `total_beacons` (or missing `rum_error_aggregates` for `client_errors` hours) during `rum_commit` and `rollup_heal`.
- **Next.js frontend logged recurring `ECONNRESET` errors when proxying to `backend-svc`** — `NextResponse.rewrite` in `frontend/proxy.ts` routed `/api/*` and `/js/*` through Next.js's internal `httpxy` rewrite proxy, which enforced a 30-second `proxyTimeout` (dropping `/api/events` SSE streams every 30s) and logged `Failed to proxy ... ECONNRESET` on normal client aborts or upstream keep-alive socket recycling, while SSR fetches in `frontend/lib/ssr/upstream.ts` reused pooled keep-alive sockets across uvicorn's 5s `--timeout-keep-alive` boundary. Replaced rewrite proxying with streaming Route Handlers (`frontend/app/api/[...path]/route.ts`, `frontend/app/js/[...path]/route.ts`) and `frontend/lib/apiSsrProxy.ts` (`agent: false`, `Connection: close`, no timeout on SSE, quiet client-disconnect handling, and one-shot `GET`/`HEAD` retry on `ECONNRESET`/`EPIPE`), and disabled keep-alive pooling with one-shot retry in `frontend/lib/ssr/upstream.ts`.
- **High-Scale RUM archive replay failed on mixed vitals/error manifests and downloaded Parquet artifacts twice** — `replay_manifest` in `backend/high_scale/recovery.py` now filters archived rows with `row_matches_serving_domain` and skips empty serving batches (matching live ingest), and `ArchivePublication.read_artifact` in `backend/high_scale/archive/jobs.py` reuses the verified artifact bytes instead of issuing a second object-store GET.

- **Raw logs showed the previous service's rows after a service switch** — the explorer kept the last result set as placeholder data across services; placeholders are now kept only within the same service.
- **Synthesized live-stream event ids could be reversed to the client IP** — events without a native id got an unkeyed hash that included the raw client address; the id is now a keyed HMAC, stable within a session.
- **Concurrent service-config edits could overwrite each other** — config read-modify-write paths now run under the per-service config lock, and a config rollback can no longer undo a cid-salt rotation.
- **Missing `service_id` returned 422 on some routes** — every route now returns 400 `service_id_required`.
- **Background Postgres queries could be cut off at shutdown** — draining connections now leaves a connection with a statement in flight to its owning thread.
- **Insights prewarm competed with ingest** — the prewarmer now yields to in-flight request and RUM ingest for the same service while the cached result is still fresh.

- **RUM ingestion unified with request ingestion** — `rum_sync` previously listed the full `raw/rum/` prefix on every tick, never deleted raw objects inline, used a divergent parser that silently dropped unparseable timestamps, lacked a time budget, and left `ingested_files` untrimmed. RUM ingest now shares discovery (incremental minute-prefixes via `rum_minute_list_prefix`), inline raw deletion (`_delete_objects_robust_with_failures` under `resolve_raw_delete_after`), Trap #41 time budgeting (`max_seconds`), parser and exact-byte quarantine (`_parse_rum_beacon_file`, `_quarantine_rum_corrupt_lines`), and durable row bookkeeping. Re-enabled RUM `ingested_files` trimming in `metadata_cleanup` using a window strictly larger than raw retention (`log_retention_days + 1`).
- **Daily metadata cleanup re-ingested RUM beacons as duplicates** — `metadata_cleanup` trimmed RUM `ingested_files` rows after 1 day, but RUM raw objects are kept far longer and `rum_sync` lists `raw/rum/` in full, so every aged-out beacon file was ingested again (about 50k files in one run, which also tripped the 300 s cron watchdog). RUM dedup rows are no longer trimmed.
- **Dashboard traffic delayed request ingest by 20–30 s** — `log_discovery` used the active-request start gate, so any in-flight API request (including the dashboard's own polling) made a tick return silently and wait a full interval. Back-to-back skips pushed ingest lag past 30 s. The freshness-critical tick now always runs; in-flight requests still get priority mid-tick through `yield_to_api`.
- **Filter-suggestion refresh held back the newest request rows** — once a minute the request-discovery tick rebuilt filter suggestions (about 5 s on a busy host) before publishing the header status, so the rows that tick ingested appeared that much later. Status now publishes first.
- **Usage-log bookkeeping ran on every request-discovery tick** — the ~3 s backfill, reconciliation, and retention purge sat between one tick's last ingest pass and the next tick's first, adding to request lag. It now runs once per 60 s heavy-refresh window.
- **Usage-log backfill delayed the next FOS poll by ~5 s** — every `log_discovery` tick loaded every historical `fastly.edge` URL from `usage_log` (~450k on long-lived services) to find the last hour's unbackfilled files. The lookup now queries only those files' URLs.
- **Adaptive polling hid ingested rows for up to 20 s** — `log_discovery` re-polls FOS up to twice within a tick, but only published the view and header extents after the last pass. Each follow-up pass now publishes the previous pass's rows first.
- **Post-ingest view refresh stalled behind lake commits** — every buffer commit and table optimize paginated through all legacy Iceberg `metadata.json` objects in FOS while holding the per-service lock (30 s+ on services with long Iceberg history), so the dashboard view kept serving stale buffer paths. The lake catalog writes no Iceberg metadata, so both calls are removed.
- **Single-node request lag exceeded one minute** — `log_discovery` ran hourly rollup recomputes inline (90–170 s on a busy service), so most ticks were skipped. Rollups now run on a per-service single-flight background worker that coalesces queued hours.
- **High-scale request lag reached minutes under load** — the isolated high-scale worker processed each page's source objects serially at about 3 s per object. Objects in a page now run concurrently (`HIGH_SCALE_OBJECT_CONCURRENCY`, default 4).
- **Local analytical scheduler deadlock froze the backend** — the pool and insights prewarmer changed the instance-global `threads` setting at runtime, deadlocking worker relaunch against an in-flight lake scan. Threads are now set once at startup.
- **Dashboard failed with `schema "lake" does not exist`** — returning a pooled connection detached `lake` from the shared per-service analytical instance, evicting it from sibling requests still mid-query. Pool release no longer detaches.
- **High-scale source cursor stalled under multiple worker replicas** — every replica lists the same page, and a claim lost to a sibling counted as a failure, which blocked cursor advancement. Contended claims now count as duplicates; expired sibling leases are still recovered independently.
- **High-scale deletion sweeps stalled ingest for minutes** — each worker ran its raw-source deletion sweep inline after every page, and each deletion re-verifies the archive in FOS (about 1 s), so a 100-object sweep blocked ingest for over a minute. Sweeps now run on a background thread that never overlaps itself.

### Breaking

- **Removed intermediate Celery ledger mode** — The intermediate Celery ledger mode has been completely removed in favor of ClickHouse and dedicated stateless micro-batching workers.
- The legacy `GET /api/admin/quarantine/export` and
  `GET /api/admin/quarantine/{quarantine_id}/download` endpoints were removed.
  Quarantine now exposes paginated per-item evidence and exact-byte downloads
  through `GET /api/admin/quarantine` and
  `GET /api/admin/quarantine/download/{item_id}`.

## [3.0.0-beta1] - 2026-09-02

Scalable ingest architecture. The commit-path storage engine, the ingest data
plane, and the metadata backend were all replaced to allow ingestion to scale
horizontally across many worker processes.

**Read before upgrading:** [ADR-15](docs/adr/15-multi-writer-topology.md) (multi-writer
topology), [ADR-16](docs/adr/16-ingest-ledger.md) (ingest ledger), and
[ADR-18](docs/adr/18-serving-tier-single-pod.md) (serving tier).

### Added

- **Parquet lake commit path** — replaces Apache Iceberg/pyiceberg as the catalog and write path; committed parquet lands in Fastly Object Storage for cloud-backed sources.
- **Distributed ingest ledger** — discovery and conversion fan out across workers coordinated by an `ingest_ledger` state machine (`discovered → claimed → committed`, with `quarantined` / `dead_letter` terminal states) instead of running in one process's scheduler loop. Converts are idempotent, so at-least-once redelivery is safe, and a sweeper reclaims dead-worker claims, re-dispatches lost messages, and diffs a lookback window against object storage to catch anything discovery missed.
- **Batched commits** — a batch of objects costs one catalog transaction rather than one per file, keeping catalog snapshots proportional to batches instead of to file count. Tunable via `LEDGER_CONVERT_BATCH_SIZE` (default 50).
- **Postgres metadata backend** — `METADATA_DSN` switches cron state, the ingest ledger, and ingested-file manifests from per-node SQLite to a shared Postgres database, which is what allows more than one ingest process to coordinate. Cron leases are acquired atomically via a partial unique index so two processes can never run the same job.
- **RUM beacon ingest on the ledger** — client vitals and client errors ingest through the same ledger/worker path, writing both tables in one transaction.
- **Observability** — OTLP metrics and traces export, per-route span names, and a local Grafana/Prometheus/Tempo stack for the multi-node topology.
- **Deployment** — a multi-node Docker Compose topology and a Helm chart.

### Changed

- **Scheduled jobs run on the unified in-process APScheduler.** Jobs that fan out conversion work dispatch tasks to workers; jobs that read or write node-local state execute directly on the serving pod's scheduler. Two job families were renamed as part of this: `sync_{id}` → `log_discovery_{id}` and `commit_{id}` → `log_ingest_{id}`. Historical `cron_runs` rows under the old names are still read.
- Retention deletion, snapshot expiry, table info, and the snapshot calendar all read and write the Parquet catalog rather than the previous catalog.

### Breaking

- **Distributed ingest requires Postgres.** `METADATA_DSN` must be a Postgres DSN, and the backend and workers refuse to boot otherwise. Per-node SQLite metadata cannot serialize a cron lease across processes.
- `POST /api/security/top-bots` and `POST /api/security/proxies` were removed in favor of `POST /api/security/aggregates`.
- Deployments missing the required Postgres DSN will not start until it is configured, and the Helm chart rejects an install that is missing the Postgres DSN at `helm template` time.

### Upgrading from 2.x

Upgrading is code-and-restart: the app migrates itself.

- **The Postgres metadata schema is created at startup** when `METADATA_DSN` is set — by the backend lifespan and by each worker, idempotently and safe against several pods booting at once. `scripts/setup_pg_schema.py` still works and remains the explicit ops command for provisioning a database ahead of a deploy.
- **Pre-3.0 log history is adopted on first boot**, once per service, in the background. The legacy Iceberg table's own data files are enumerated from object storage — not from the local cache, which only holds `cache_retention_days` of history — and registered in place, so nothing is copied and no egress is incurred.

### Known limitations

- **Only the ingest tier scales horizontally in beta1.** Several scheduled jobs write node-local output under a cross-node lease. See [ADR-18](docs/adr/18-serving-tier-single-pod.md).
- **Analyst "independent instance" (Path A) is unsupported.** The previous catalog could be reconstructed from object-storage contents alone, which is what let an analyst run a self-sufficient copy with only read-only bucket credentials; the v3 catalog cannot.
- Under a shared catalog, snapshot retention and file cleanup are catalog-global rather than per-service, so one service's retention window applies to every service sharing that catalog.

## [2.4.1] - 2026-08-25

### Added

- **Diagnostic Tools**: Enhanced frontend `DebugPanel` with copy-to-clipboard actions (for SQL, metadata, and FOS/API calls) fully formatted and annotated for copy-pasting to AI code assistants.
- **Advanced Bot-Detection Insights**: Implemented 11 beautiful, highly descriptive help modals explaining what each insight measures, how it works, why it is valuable, and what actions to take. Also added security regression test suite for advanced bot metrics.
- **Statically Served MapLibre Workers**: Served the MapLibre GL worker statically from the public directory, solving several layout and WebGL incompatibilities.

### Changed

- **RUM Analytics Performance**: Bypassed 6 sequential Parquet scans in favor of pre-filtering rows upfront into session-isolated `t_client_vitals` and `t_client_errors` memory tables, improving response times by over 74% (~219ms on production).
- **Network Quality & CMCD Caching**: Implemented a response-memo caching mechanism with short-TTL for CMCD/streaming analytics and optimized network quality queries with pre-filtered memory tables.
- **Strict Build Gates & Compile Guard**: Adopted the shared `useMounted` hook, reconciled explicit `any` violations, unescaped JSX characters, and ratcheted the ESLint ceiling down to 835.

### Fixed

- **Map Rendering viewport races**: Defer MapLibre layers until GeoJSON resolves and force resize on dataset change to solve 1x1 empty viewport layout collapse bug.
- **Database Teardown Races**: Coordinated test database teardowns to prevent segment faults and stabilized timezone clock clamping.

## [2.4.0] - 2026-08-20

### Added

- **Real User Monitoring (RUM) & Grafana Faro SDK Integration**: Added comprehensive real-user core web vitals tracking (LCP, FID, CLS, TTFB) with dedicated JSON beacon ingestion endpoints, parallel unpackers, and a self-hosted Faro SDK caching layer.
- **Assets Shielding**: Built-in VCL and edge routing headers for Fastly Shielding optimizations, utilizing cryptographic edge-hop limits to scrub forged client-side edge IP headers.
- **Declarative IaC Orchestration Engine**: Transactions-based cross-service reconciliation across Fastly KV Stores, Compute Scorer, and VCL targets.
- **Remote Sharing Security**: Secure origin routing and SSL mapping for analyst login.

### Changed

- **Dashboard Query Performance**: Numeric and quantitative non-top-N fields are pruned from dashboard aggregates, avoiding heavy grouping overhead.
- **Total Rows Count Optimization**: Global count query removes redundant IP checks when no explicit IP filter is set, leveraging fast metadata/index lookups to bypass full table scans.


## [2.3.0] - 2026-08-04

### Added

- **Project Log Reset ("Delete Data")** in the admin Services table's Manage
  menu — wipes a service's log history back to a 0-state (cloud Iceberg
  table, local cache, ingestion ledgers) while preserving its saved views,
  alerts, and audit history, with a type-to-confirm safety step and live
  progress over SSE.

### Changed

- **Insights** runs its four coalesced aggregate scans in parallel instead
  of sequentially.
- Network-health temp-table builds are coalesced across concurrent
  identical requests instead of racing duplicate builds.
- Top-N field limits are applied per-field instead of a single collapsed
  global max, so overriding one field's limit no longer silently raises
  every other field's cutoff too.
- The local-cache directory walk on bootstrap no longer blocks startup for
  minutes after a restart.
- The backend healthcheck (and `restart.sh`'s polling loop) now checks the
  deep readiness signal instead of the always-200 liveness endpoint, so a
  restart no longer reports "Healthy" while still 15-20 minutes from ready.
- `/api/bootstrap` no longer withholds the admin token during per-service
  startup warm-up — admin auth and per-service data readiness are now
  tracked independently.

### Fixed

- The rDNS cache now bounds its pending backlog and periodically sweeps
  stale/overflow rows instead of growing without limit.
- A concurrent-login race that could transiently exceed the configured
  session cap is now closed.
- Cloud Iceberg writers (commit, optimize, cloud maintenance) now serialize
  against a Project Log Reset in progress instead of racing it, which could
  otherwise corrupt the freshly-reset table.
- A view refresh no longer falls back to a crash-prone read path once it
  already knows the underlying table is broken.
- `metadata.db` VACUUM now runs in chunks instead of holding an exclusive
  lock for the full rewrite, which was starving other SQLite writers.
- Slow-query batch flushing moved off the request hot path so a disk stall
  while flushing can't block the query that just finished.

## [2.2.2] - 2026-08-03

### Added

- **Live System Time as the default timezone**, with manual override still
  available; the trigger now shows a short abbreviation instead of the full
  IANA zone name.
- **Server Specifications** section in the README for self-hosted
  deployments (16 GB RAM, 2 vCPU, 4–8 GB swap).

### Changed

- **Daily Iceberg optimize cron** moved from 03:00 to 04:00 UTC, giving the
  03:30 full-sweep and 03:45 audit-purge jobs a clear window before it fires;
  the displayed schedule in the cron settings modal and provisioning wizard
  stays in sync.
- **Reconciliation performance.** SQLite usage-log chunking is more
  efficient, with self-healing recovery for the metadata DB and cleanup of
  stale usage-log rows during purging.
- Iceberg manifest scans skip the thread pool once already cached.

### Fixed

- The sync-status SSE now publishes before the slower config-status rescan
  runs, instead of after — the "latest log" badge no longer lags behind a
  slow refresh.
- NGWAF bot-cache reads go through a real in-memory analytical catalog instead of
  a same-named schema, and no longer read the SQLite file directly.
- `/api/cron-schedule` cache now busts instantly when a cron job's status
  changes, instead of waiting for the next poll.

## [2.2.1] - 2026-07-30

### Added

- **Secure loopback HTTPS for tunneled admin access.** The admin SSH-tunnel
  path (port 8443) now terminates TLS with Caddy's internal certificate
  authority and negotiates HTTP/2 over the tunnel, replacing a plain-HTTP
  loopback listener whose HTTP/1.1 connection limit could starve the browser
  and freeze admin tabs under load. The listener stays pinned to loopback
  only.
- **"Copy queries" export and a wider time range on Notable Slow Queries.**
  The admin Query Monitor's historical slow-query view gains 1h/6h/12h
  windows alongside the existing 24h/7d options, and a Copy button renders
  the current window (with attribution, timing, and SQL text) as plain text
  for pasting into an incident channel or ticket.
- **Column resizing on read-only data tables**, with a fix so header and
  memoized rows re-render live while a column is being dragged instead of
  only after the drag ends.

### Changed

- **Dashboard performance.** SQLite-backed metadata reads (log accounting,
  usage reconciliation, schema reflection, the query-monitor and NGWAF bot
  caches) are faster under load — self-healing file-existence checks,
  covering indexes, and reduced write contention — and analytical scan overhead
  on log-accounting counts is lower.
- **Session rollups** resolve the streaming-session indicator from the fast
  rollup path instead of falling back to a raw scan, and stream-detail links
  now carry the originating service id so deep-linking into a session from a
  service-scoped view lands on the right service.

### Fixed

- **The Value/Summary page's cache-miss latency and bot-verification numbers
  were silently wrong.** An unquoted `cache = MISS` comparison in the
  rollup-backed query never matched any row, so miss-latency stats read as
  zero; verified-bot counts are now computed instead of always reporting
  "unknown." The network-summary rollup also falls back to a live scan
  instead of erroring when a rollup read fails.
- **Deep-linking to a service via URL no longer gets overridden by
  localStorage.** Loading a page with `?service=` in the URL (e.g. a shared
  stream-detail or dashboard link) previously had its service silently
  replaced by whatever was last active in this browser; the URL parameter
  now wins on load.
- Removed a loading gate that could leave a warm server showing an infinite
  spinner, in favor of a lightweight spinner instead of the full init splash.
- Restored compatibility with ISO-string timestamps in the log-accounting
  slow-query arm.

## [2.2.0] - 2026-07-17

### Added

- **Real-time Control Room.** A new admin-only operational dashboard polls
  Fastly's real-time analytics API at 1-second cadence and streams live metrics
  via SSE to the browser. Nine tabs — Overview, Performance, Origin, Security,
  Network, Sessions, Cost, Insights, and Admin Health — show rolling bar charts,
  KPI metric cards, and a PoP traffic heatmap, all seeded with recent historical
  data on page load so charts start full. Contextual help icons explain each
  panel, drill-down tabs support configurable time windows, and the poller runs
  on a dedicated thread with connection pooling to maintain reliable tick
  delivery under event-loop load.

- **CMCD streaming analytics.** Services that enable Common Media Client Data
  (CMCD) logging — v1 (query-string) or v2 (request-header) — get a new
  Streaming page with buffer-health distributions, bitrate and throughput time
  series, content-type breakdowns, top streaming URLs, and concurrent-session
  counts over time with auto-refresh. A per-session detail page shows a
  timeline of buffer, bitrate, and quality events for a single stream. CMCD
  field extraction is handled at the edge via generated VCL snippets, and an
  admin settings UI selects the CMCD version and manages the field catalog.
  Services without CMCD logging see the Streaming nav item hidden automatically.

- **Fastly Value executive summary.** A new Service Summary page consolidates
  the measurable value Fastly delivers into tabbed sections: Summary (with a
  precomputed overview rollup for fast loads), CDN & Caching, Security, Bot
  Management, Network & Performance, and Image Optimizer. Each tab rolls up
  key metrics into hero stat cards with supporting charts — cache hit ratio,
  offload percentage, WAF blocks, bot mitigation, TLS adoption, latency
  percentiles, and IO transform savings — giving operators a single page to
  quantify Fastly's impact.

- **Image Optimizer analytics.** Services with Fastly IO enabled get a
  dedicated IO tab on the Service Summary showing format distribution
  (WebP/AVIF/JPEG/PNG breakdown), estimated bandwidth savings from format
  conversion, per-request transform metrics from the `Fastly-Io-Transform-Stats`
  header, and an optimization-opportunity table linking to URLs with the highest
  potential savings. IO metrics also feed into the Usage & Cost calculations.

- **Ingest error quarantine.** Corrupt or unparseable log lines that previously
  caused silent row drops are now isolated into an `errors/` prefix in FOS,
  classified by failure reason (malformed JSON, schema mismatch, encoding
  error), and surfaced in a Quarantine section on the admin page with export
  and download endpoints. Quarantine storage is included in usage cost
  calculations. Purging deletes all quarantined files rather than only expired
  ones.

- **Estimated incurred cost chart.** The Usage page gains a cost chart that
  overlays estimated FOS operations cost against CDN egress bandwidth cost over
  time, with an operations-rate subtitle on the stat card. The chart uses amber
  bars for CDN egress to visually distinguish it from operations cost.

- **Backend startup state tracking.** The backend now broadcasts its startup
  phase (initializing, loading metadata, warming caches, ready) via a global
  state object. The frontend shows a branded initializing screen with status
  text during bootstrap rather than rendering an empty shell, so the app feels
  responsive even when the backend is still warming up.

- **Custom Caddy reboot screen.** When the backend is restarting, Caddy serves
  a branded 502/503 page that auto-refreshes every few seconds until the app is
  back, replacing the browser's default connection-refused error.

- **Repeated-patterns fingerprint insight.** A new Insights detection
  (`repeated_patterns_fp`) identifies scripted traffic by fingerprinting
  request cadence patterns per client, complementing the existing
  regularity-based detection.

- **ASN hosting-shift insight.** A new detection (`asn_hosting_shift`) flags
  ASNs whose traffic shifts from consumer to datacenter IP space — a signal of
  residential-proxy or VPN migration.

- **Stream detail drill-down.** Session detail pages now include a visible pill
  button linking to the CMCD stream detail page for sessions with streaming
  data.

### Changed

- **Control Room tabs are fully live.** All nine tabs now render real data from
  the RT API — the previous stub structures have been replaced with full
  implementations including rolling-average smoothing, cache-hit-ratio charts on
  the origin tab, and SI-suffix formatting (k, M, G) on Y axes.

- **Usage chart labels are clearer.** The Usage page relabels "Log Activity
  (Generated)" as "Estimated Incurred Cost", renames Fastly-side counts to
  "Logs Sent" (with "Processed" hover prefix), and uses "Log Lines Ingested"
  vs "Log Lines Emitted" for the ingestion chart. The Fastly overlay now uses
  request counts rather than log counts to match Fastly's billing model.

- **Log-activity row counts read from precomputed rollups.** The log-activity
  panel's row counts now come from a precomputed rollup instead of
  SQLite metadata, and the reader skips the writer-behind check for rollup
  reads. Parquet reads use an in-memory query context, dropping the live-hour scan.

- **Active Fastly version lookups are faster.** The backend now queries the
  active-version endpoint directly instead of listing all versions, with
  backward-compatible fallbacks for older API responses.

- **Service context survives navigation.** All internal links now carry
  `?service=` so switching pages doesn't lose the active service context.
  Insights investigation links also carry service context to prevent
  cross-service navigation.

- **Date-range picker visibility.** The active preset button is now blue for
  better visibility against inactive presets.

- **Tab icons on Control Room** match the Service Summary style for visual
  consistency.

- **E2e tests run against production builds.** Playwright tests now run
  against `next start` builds rather than dev server to eliminate dev-only
  flakiness.

- **CI caches Terraform provider plugins** in the GitHub Actions pipeline.

### Fixed

- **Bootstrap loading state shows the initializing screen** while the backend
  is still loading, not just when `initializing=true` — fixing a flash of empty
  content on slow startups.

- **Log-fields 500 on model drift.** The log-fields endpoint no longer crashes
  when a service config is missing `field_overrides` or when the Pydantic model
  shape drifts from the stored config.

- **Log settings modal infinite loading.** The modal now shows an error state
  instead of spinning forever when the backend returns an error.

- **Log format budget starvation.** Custom fields that used `bytes_estimate`
  for `substr` defaults no longer starve the log-format byte budget.

- **Cron console raw JSON.** The cron console no longer shows raw JSON for
  completed events that lack a message field.

- **Error extraction from middleware fallback.** `extractApiError` now handles
  plain `{message}` objects from the middleware catch fallback.

- **App shell auth gate.** The app shell is now gated behind authentication
  so `/share-login` renders bare without leaking the admin layout.

- **CMCD boolean VCL extraction.** Boolean CMCD fields use a comma-sandwich
  pattern instead of `$` anchoring, and pre-pad into a temp variable to avoid
  false matches on substring field names.

- **Group M VCL log format.** JSON key prefixes are now included in log format
  expressions for field group M.

- **IO header name.** Corrected from `Fastly-Io-Info` to
  `Fastly-Io-Transform-Stats` and guarded regsub extractions against missing
  header fields.

- **Single-point chart axes.** Time series with a single data point now pad
  the axis and format the distribution empty state correctly.

- **Control Room chart fixes.** Fixed chart legend toggle, chart clipping,
  hover tooltips, uniform-width 60-slot X axes, correct baseline column names,
  and replay-buffer skip for backfill ticks.

- **Admin "No cache" on bootstrap.** The BootstrapService model no longer
  strips enriched fields, and `extra="allow"` no longer leaks `custom_fields`
  to the wire.

- **New-sessions query.** Fixed the `first_ts` alias in the bucket expression.

- **PoP traffic map.** Baseline dots now come from bootstrap data, the ocean
  background renders correctly, and idle styling is applied.

- **Link prefetch spam.** Disabled Next.js Link prefetch on remaining bare
  Links to stop preload console spam.

- **Control Room analyst access.** Analysts can now reach the streaming/CMCD
  page and service summary value endpoint. Telemetry beacons are exempted from
  the analyst service-scope gate. Origin gate and service-scope desync on
  path-param routes are fixed.

- **Flaky e2e tests.** Fixed control-room sidebar nav timing, admin contrast
  accessibility, viewport card races, and sidebar link enable-wait.

### Performance

- **Control Room tick delivery.** The RT poller runs on a dedicated daemon
  thread with httpx connection pooling, bypassing the event loop entirely for
  sub-millisecond SSE delivery. Replay buffer and progressive chart rendering
  keep initial loads fast. Plotly is lazy-loaded to reduce bundle size.

- **Analytical and SQLite tuning.** Optimized temp-table configs, reduced
  SQLite WAL contention under concurrent access, and deduped alert subqueries.
  `ILIKE` filters are rewritten to `starts_with` where possible.

- **Frontend aggregates.** Vitest pre-bundles heavy deps and skips CSS
  processing. Backgrounded browser tabs stop polling queries.

- **Overview rollup.** A precomputed overview rollup powers the Service Summary
  page, and merged overview + caching queries into a single analytical scan.

- **CMCD query optimization.** CMCD queries use a temp table with combined
  time-series and eliminated self-joins.

### Security

- **Hardening across the analyst and admin surfaces.** Request validation
  strengthened on analyst-facing endpoints, service-scope enforcement tightened
  on path-parameter routes, pool oversubscription guards added, SSR seed
  requests no longer carry admin credentials, and Insights SQL injection
  surface reduced. Frontend accessibility and keyboard navigation improved.

## [2.1.0] - 2026-07-07

### Added

- **Analyst invites can be redeemed with OAuth/OIDC single sign-on as an
  alternative to a passcode.** Operators can register an OpenID Connect
  provider (Google works out of the box; others via standard discovery) and
  choose passcode or SSO per invite; analysts then sign in through the
  provider's own login on the share-login page. An OAuth login lands in
  exactly the same analyst session as a passcode login — service scoping, IP
  masking, terms acknowledgement, the concurrent-session cap, revocation, and
  audit logging all apply unchanged — and the invite is pinned to the provider
  identity on first login, with the auth method visible on the invitations,
  sessions, and audit views. A fully-trusted, organization-restricted provider
  can additionally be flagged to auto-provision an invite just-in-time for a
  verified member of the org (with a preset service scope and masking policy),
  so trusted teams don't need every user invited by hand; this is off unless
  explicitly enabled. The whole feature is inert until a provider registry and
  its credentials are configured — the production compose file passes the
  relevant environment variables through from the host — and the existing
  passcode flow is unchanged.

- **Per-invite "Allow shared logins" toggle.** Analyst invites are single-seat
  by default — each new login boots the invite's previous session — so a link
  shared among several people kept kicking them off each other. An opt-in
  toggle (set at creation or edited later, shown as a "Shared" badge) now lets
  multiple analysts stay signed in under one invite at once, still bounded by
  the global concurrent-session cap, and expiry, revocation, IP allowlisting,
  and masking continue to apply per invite. Note that on a shared invite,
  audit events can no longer attribute an action to one individual, since
  everyone authenticates as the same name and email.

- **Twelve new anomaly detections, and the Insights page is reorganized into
  category tabs.** New insights flag content-discovery scanning (one IP
  bursting 404s across many distinct URLs), low-and-slow probing of sensitive
  paths, credential stuffing against login/auth endpoints, per-ASN
  network-health degradation (packet loss, jitter, TCP retransmissions),
  traffic from an ASN never seen in the baseline, a single Referer suddenly
  driving an outsized share of traffic, write-method surges on a GET-dominated
  service, US-metro delivery-rate drops, unusual connection-type mix shifts,
  per-Fastly-PoP latency regressions, HTTP/3 clients falling back to TCP, and
  service-wide cache-hit-ratio cliffs. The page's cards are now grouped into
  Security & Threat Detection, Origin Health & Stability, Edge & Delivery
  Performance, Network Path, and Traffic & Volumetrics tabs, each badged with
  its critical/warning counts, and only the selected tab's cards are rendered.
  Under the hood, related per-IP and per-dimension detections share coalesced
  scans so the larger insight set doesn't slow the page, and security insights
  honor an analyst invite's IP-masking policy.

- **Three new insights backed by three new edge-captured log fields.** Payload
  Compression Regression flags compressible responses that flipped from
  gzip/brotli to uncompressed versus baseline; Session Harvesting flags a
  single IP presenting many distinct session cookies — session-token brute
  force or cookie replay; Origin Timeout Split separates origin slowness into
  connect time versus read time and flags whichever regressed. Each is powered
  by a new log field (response Content-Encoding, an edge-hashed session-cookie
  id, and origin connect/TLS handshake time), so a service must redeploy its
  logging configuration — and accrue some history — before these cards
  populate. The session-cookie id is strictly opt-in (no preset or field group
  enables it — enable the field explicitly to turn Session Harvesting on), is
  SHA-256-hashed at the edge so the raw cookie never leaves Fastly, and is
  redacted on every analyst-facing surface for invites with IP masking.

- **The share dashboard now shows who is actually using shared access.** The
  Active Invitations table gains a Last-login column and a live "online now"
  indicator — derived from the existing login audit events, so it works
  retroactively with no migration — and the Services column shows each
  service's friendly name alongside its id. All three share tables
  (invitations, sessions, audit log) are now sortable by clicking column
  headers, and the audit log is rendered as a proper table.

- **Active filters are pinned at the top of the field-value search dialog.**
  Opening a top-N card's search (e.g. the Edge PoP card) now starts with a
  "Selected" section listing the filters already applied for that field —
  marked as include or exclude and removable in place without closing the
  dialog. Selected values are deduplicated from the fetched list below and
  follow the search text as you type.

### Fixed

- **The Debug Panel's SQLite section now shows what the current page
  actually executed, not the whole backend's recent activity.** The
  section previously rendered the process-global capture buffer — cron
  and background statements included — so a dashboard load could report
  seconds of "SQLite time" the page never spent. Each API response now
  carries the SQLite statements that ran while serving it, the panel
  defaults to this per-page view, and the process-wide buffer moved
  behind an explicit "Process-wide" toggle (its 5-second polling now
  only runs while that view is open).

- **Active-hour panels no longer double-count the freshest few minutes of
  traffic.** The fast direct read behind the dashboard's current-hour
  merging also picked up buffer files whose rows had already been committed
  to the hourly partitions (they linger briefly on disk for in-flight
  queries), inflating the active hour's contribution to top-N cards, the
  connection-reuse histogram, the traffic chart, and the NGWAF bots panel
  by up to ~10 minutes of recent rows.

- **Dashboard/Security/Origin/Performance no longer flash the wrong
  service's data on a direct or hard-refresh load.** The server-rendered
  first paint resolved the active service from the account's default only,
  ignoring the page's own `?service=` link — so opening a direct link to a
  non-default service briefly rendered the default service's numbers before
  the client silently swapped in the right ones. The server render now
  prefers the URL's `service` param, matching the client's own resolution.

- **`/api/health?deep=1` no longer flags a healthy, low-traffic service as
  degraded during a normal quiet spell.** The ingest-staleness check used
  one fixed threshold for every service; a service's own historical ingest
  cadence now widens that threshold when its typical quiet periods run
  longer than the default, while services with steady traffic are
  unaffected.

- **The Insights page's default view is fast again on services with 30+ days
  of history.** The background prewarmer still warmed a fixed one-week
  baseline while the page's adaptive default (introduced in 2.0.0-beta.2) had
  grown to a 30-day baseline once enough history accrued, so every default
  Insights load on a long-history service missed the warm cache and paid the
  multi-second cold computation. The prewarmer now derives the same
  window/baseline pair the page itself will pick from the service's log
  history, and warms it for both admin and analyst views.

- **The Debug Panel's query-time readout no longer sits at 0 queries / 0.00ms
  on server-rendered page loads.** Backend responses only include per-query
  timings when the request opts in via a debug header, and the server render's
  own fetch never sent it — so cold loads that the server render fully
  satisfied left the panel with nothing to read. The debug toggle now also
  sets a cookie the server render honors (admin sessions only, never analyst),
  browsers that enabled the toggle before the cookie existed heal themselves
  automatically, and flipping a toggle refreshes the open page's data so the
  panel populates without a reload.

- **Report pages no longer silently swap their charts moments after first
  paint on services whose logs lag behind the clock.** The server-rendered
  first paint of Dashboard, Security, Origin, and Performance anchored the
  time window on the render-time "now", while the client immediately
  re-snapped the window to the service's actual log range — changing the
  query and replacing the just-painted data with no loading indicator. The
  server render and the client now share the same snap-to-log-extents
  decision, so the first paint already shows the window the page settles on.

- **Top-N cards no longer silently under-count the current day on services
  with bursty log delivery.** Precomputed hourly top-N rollups for a closed
  hour were only written when a later ingest batch straddled the hour
  boundary; on services whose traffic bursts end mid-hour, every closed hour
  of the current day could be missing from the cards until the nightly
  rebuild — visible as the exact "Total Logs" count disagreeing with every
  card's total by the whole day's traffic. A new hourly heal pass now
  backfills any missing closed hours within about an hour, verified-empty
  quiet hours are stamped as covered so they cost nothing, and the reader
  falls back to querying still-uncovered hours live — so a rollup-writer
  outage now degrades to slower-but-correct cards instead of silent
  under-counts.

- **Short time-range presets no longer show all-time numbers.** The compact
  range encoding used by the Dashboard, Security, Origin, Performance, and
  Network pages only recognized the 24h / 7d / 30d / auto presets, so picking
  1h, 3h, 6h, 12h, or 3d fell back to an unbounded scan and the top-N cards
  reported all-time counts. Every quick preset is now recognized, an
  unrecognized preset degrades to the displayed window instead of all-time,
  and clicking a preset in a long-lived tab scans the window the chart
  actually displays rather than one anchored at page load.

- **Analyst IP and session-id masking closes its remaining side doors.** For
  invites with client-IP masking enabled: filter keys and field-value
  dimensions spelled as case or punctuation variants of a masked column
  ("IP", "ip.") now resolve to the same masked column instead of slipping
  past the policy while still querying the real data; the field-value picker
  no longer returns raw distinct client IPs; and ad-hoc query expressions
  that rebuild an identifier through string operations or grouping come back
  redacted, because masking is applied at the query's source view.

- **Switching services gives every panel a clean start.** The service
  switcher now performs a full page reload instead of an in-place route
  change, which could leave the traffic chart (and other panels) showing the
  previous service's in-flight data. The newly selected service survives the
  reload, so there's no bounce back.

- **Session-detail clicks no longer sporadically fail with "Session reference
  expired" after a backend restart.** Without an explicit
  `SESSION_TOKEN_SECRET`, two simultaneous first requests after startup could
  each mint a different ephemeral sealing key for the opaque session-detail
  tokens, so sessions listed under the losing key could never be opened until
  the next restart. Key initialization is now race-safe; deployments that
  configure the secret were never affected.

- **Invite creation recovers from share-database schema drift.** If the share
  database's schema version stamp ever got ahead of its actual columns (a
  skipped migration), the missing columns were never retried and creating an
  invite failed with a server error from then on. Expected additive columns
  are now reconciled automatically every time the database is opened — a
  purely additive self-heal that never rewrites or drops existing data.

- **Byte sizes just under a unit boundary now read in the next unit up.**
  Size displays across the app (storage and usage totals, cache size, file
  listings, per-line estimates) showed values like "1023.24 MB" right at the
  edge of a gigabyte; formatting now promotes to the next unit once a value
  would need four digits, so it reads "1 GB" instead.

### Changed

- **Dashboard and Top Bots load substantially faster.** The dashboard's
  rollup path no longer materializes a per-request temp table; the
  connection-reuse histogram is served from the existing per-hour
  connection-reuse rollup; the current-hour slice of every panel is read
  once per request (directly from buffer/hourly parquet, skipping files
  that can't contain current-hour rows); and a new per-hour NGWAF-bots
  rollup replaces the per-request join against the bot cache. Measured on a
  busy 24h window: Top Bots ~0.57s → ~0.15s; the bot-UA matcher is also
  pre-compiled at startup so the first Top Bots request after a restart no
  longer pays a ~300ms compile.

- **The Network page loads much faster on wide windows.** The latency heatmap
  and geographic health sections are now served from precomputed per-hour
  rollups when an unfiltered window of 48 hours or more is mostly closed
  history, skipping the 2–4 second full scan the page previously paid on a
  30-day view. Filtered and short windows keep the exact live path.

- **Background housekeeping no longer stalls the app.** Metadata cleanup now
  deletes in batches, so a large purge can't hold the metadata write lock for
  tens of seconds and queue sync bookkeeping behind it; the storage-stats
  sampler reads the database file size instead of scanning every page on each
  metrics tick; concurrent Insights requests for the same service now share
  one scan instead of running expensive duplicates; and the sessions API
  defaults to the last 7 days when called without a time range instead of
  scanning all history.

- **Source installs now require Python 3.12 or newer.** The backend already
  uses Python-3.12-only syntax, so installing on an older interpreter failed
  midway with a bare `SyntaxError`; declaring the true floor turns that into
  a clear, up-front pip error. Docker deployments already run Python 3.13 and
  are unaffected.

- **Tabs read more clearly.** The active tab is now filled with the primary
  color instead of a subtle shade, tabs get a background lift on hover, and
  the Insights tab's count badge keeps accessible contrast against the newly
  colored active tab.

- **The admin API surface is now fully typed.** Session-scoring, share-admin,
  provisioning, service, query-monitor, usage, compaction, and saved-view
  endpoints now declare typed response models in the OpenAPI schema
  (previously untyped in the generated client). The wire shape is unchanged —
  responses are byte-identical for both admin and analyst.

### Security

- **A broad hardening pass across the analyst surface, sign-in flow, and edge
  log capture.** Analyst requests are path-normalized and service-scoped more
  strictly before permission checks, and ad-hoc query validation inspects
  what a table function actually is rather than just its name. The sign-in
  flow leaks less: a successful login no longer resets the per-IP failure
  counter, and invite verification takes the same time whether or not the
  invite exists. Oversized or deeply nested telemetry payloads and
  out-of-range alert-preview parameters are now rejected, custom log-field
  names are escaped in ingest SQL, server-rendered pages no longer attach
  admin credentials to their internal fetches, and edge capture bounds logged
  values so a pathological header can't corrupt a log line.

### Removed

- Dropped three vestigial fields from the `/api/bootstrap` response:
  `custom_fields_catalog` (always emitted empty), and `cron_schedule` /
  `share_status` (always `null`). The log-fields catalog, cron schedule, and
  share status are each served by their dedicated endpoints, and the bundled
  frontend never read the bootstrap copies.

## [2.0.0-beta.2] - 2026-07-01

### Added

- **Scripted Traffic Patterns insight.** A new Insights card flags client IPs
  sending requests on a highly regular cadence — scrapers, pollers, cron jobs,
  and beacons that slip under volumetric rate limits — by measuring
  inter-arrival-time regularity over the live window. Verified crawlers and
  monitors (Googlebot, Pingdom, UptimeRobot) are suppressed so they don't
  dominate the card, and a 0–100 regularity score drives severity. It runs on
  every service (it needs only client IP and timestamp).
- **"Why we flagged this" evidence modal for Scripted Traffic Patterns.** Each
  flagged IP opens a click-through modal showing the per-IP evidence (regularity
  score, cadence variability, modal fraction, mean interval, jitter, volume/span,
  distinct user-agents), mirroring the Impossible Distance and Cache Collapse
  affordances. It reads pre-embedded evidence, so there's no extra request.
- **Scripted Traffic Patterns help content.** The insight's "How this works"
  dialog explains the cadence-regularity detection and sub-rate-limit evasion,
  with a script-vs-human cadence diagram.
- **Fullscreen Edge → Shield Transit Map.** The inline shielding map gains an
  Expand button that opens the same map full-size in a dialog, making the
  great-circle transit arcs easier to read as a 3D globe at scale. A bare
  mousewheel zooms the big globe directly in the modal, and it opens one zoom
  level closer than the inline card for a bigger initial view.
- **User-adjustable shielding minimum-requests floor.** The Edge → Shield card's
  low-sample floor is now a "Min requests" dropdown (No minimum / 10 / 30 / 50 /
  100) with a help tooltip, so an operator can scrutinize quiet routes or tighten
  the gate on a busy service. Adjusting it recomputes client-side with no
  refetch.
- **3D-globe transit map by default.** The Edge → Shield transit map now defaults
  to a 3D globe (toggle back to flat Mercator via the map's globe control),
  because edge→shield arcs are great-circle paths that read as misleading
  straight slashes on a flat projection.
- **Volume overlay on scoring charts.** The Scorer Latency chart gains a
  toggleable request-volume overlay and the Scorer Errors chart gains a
  toggleable error-rate percentage line, both on a secondary axis, so latency and
  error counts can be read against traffic volume.
- **Approximate-latency badges on origin panels.** The slow-URLs, PoP-latency,
  and IP-health tables and the origin latency chart show a shared "approximate"
  badge when a section is served from precomputed rollups (percentiles are
  request-weighted averages of per-hour values on wide windows). Request counts,
  the 5xx error rate, and the status-code distribution stay exact and are not
  badged.
- **Honor an operator-supplied client IP.** When a logging service sits behind a
  fronting proxy or CDN, operator VCL that rewrites `Fastly-Client-IP` to the
  true source IP is now respected for the captured client IP, with a true-edge
  scrub so a spoofed header can't poison the log.
- **Toggle IP masking on an existing invite.** The analyst-invite editor now
  exposes the "Anonymize client IPs" control, so masking can be turned on or
  off after an invite is created (previously settable only at creation). It
  applies to a live analyst session without requiring a re-login.
- **Adaptive Insights default range.** When a service has less history than the
  7-day baseline needs, the Insights page now defaults to the best
  window/baseline for the data that exists (e.g. ~2 hours of data compares the
  last hour against the previous hour) instead of showing "not enough data".
- **Session-scoring enablement pre-checks.** Enabling session scoring now
  verifies the Fastly products the scorer needs (Compute, KV Store, Config Store)
  before standing anything up. If a product isn't enabled the enable modal
  surfaces a clickable manage.fastly.com link for the missing product, and any
  failure during setup rolls back every resource created, so a botched enable
  leaves nothing behind.
- **Object Storage enablement pre-check in provisioning.** After the API token is
  entered, the wizard probes whether the account has enabled Object Storage
  (required for log storage) and surfaces a clear "Enable Object Storage"
  message — with a clickable link to the Fastly product page — instead of failing
  later at the storage-access step.
- **Edge rate-limiting detection before deploying.** Provisioning now probes the
  account's edge rate-limiting entitlement up front and persists the result, so
  the CDN-fronting service deploys the correct VCL on the first try. It re-checks
  on logging-settings updates and manual CDN redeploys, so an account that
  enables rate limiting later is picked up automatically.
- **Instructions-first provisioning preview.** In the Terraform & VCL preview,
  the Instructions tab now leads and is selected by default, so the step opens
  showing setup guidance rather than a raw `.tf` file.

### Changed

- **Analyst invites require at least one service.** Creating or editing an
  invite with no authorized services is now rejected, preventing an analyst
  from landing on an empty "no service found" dashboard.
- **Provisioning requires a superuser token.** The wizard and CLI now state that
  creating Fastly resources needs a superuser token; an engineer token cannot
  create services.
- **Full teardown now removes session scoring.** Tearing down a service now also
  tears down its session scoring instead of orphaning it — stripping the scoring
  VCL and backend and deleting the Compute service, both Config Stores, and the
  matrix KV store. Disabling scoring also removes the published matrix and its
  history.
- **Smarter scorer redeploy.** Redeploy now reads the live edge and skips each
  no-op leg independently: the Wasm upload is skipped when the committed build
  matches the live package, and the logging-VCL clone/activate is skipped when
  the live snippets and backend already match — so a redeploy no longer forces
  pointless version bumps.
- **Cooperative scroll-zoom on maps.** The network, ASN, shielding, and dashboard
  maps no longer capture the page scroll — a plain mousewheel scrolls the page,
  and you zoom with Ctrl/⌘ + wheel, pinch, or the on-map +/- buttons.
- **Sub-minute sync intervals are honored.** A service configured for a log-sync
  period below 30 seconds now actually syncs at that interval instead of being
  silently rounded up to a 30-second floor (the 5-second minimum still applies;
  the 120-second default is unchanged).
- **Terraform preview is a preview-only step.** The Terraform & VCL preview no
  longer offers a confusing duplicate deploy button; Deploy to Fastly / Complete
  Setup live on the Review step, and the preview offers a single Back-to-Review
  control.
- **Clearer storage-maintenance wording.** Cron, cost-calculator, and
  provisioning storage copy now distinguishes always-on local cache compaction
  (keeps dashboard queries fast) from the nightly Object Storage optimize
  (storage-side housekeeping that controls cloud storage cost).
- **Newly typed API responses.** `GET /scoring/labels` and `GET /api/cron-runs`
  now return typed responses (previously untyped in the generated client); the
  wire shape is unchanged for both admin and analyst.
- **Internal maintenance.** Sundry non-user-facing refactors and test/CI
  improvements landed alongside the above — shared helpers for router
  section-selectors, PII field sets, and SQLite caches; deduplicated frontend
  chart/column/skeleton scaffolding and generated-type adoption; simplified
  edge-hop detection in generated VCL; and quieter, more reliable test runs. No
  behavior change.

### Breaking

- **Admin live-update streams consolidated into one endpoint.** The three
  always-on admin Server-Sent Events streams — `GET /api/sync-status/stream`,
  `GET /api/cron-runs/stream`, and `GET /api/admin/system-metrics/stream` — are
  replaced by a single multiplexed `GET /api/admin/events/stream?channels=…`.
  An admin browser tab now holds one persistent connection instead of three,
  fixing HTTP/1.1 connection-pool starvation (slow / "pending" requests) when
  several admins use the app at once. The analyst `GET /api/log-extents/stream`
  is unchanged.
- **Share-dashboard live stream folded into the multiplexed admin stream.** The
  dedicated `GET /api/admin/share/stream` SSE endpoint is removed; its live
  updates now ride the `share` channel of `GET /api/admin/events/stream`, so the
  `/admin/share` page holds one connection instead of two over the admin tunnel.
  The `GET /api/admin/share/live` polling snapshot endpoint is unchanged.

### Fixed

- **PII masking now covers the dashboard Top-IPs card.** Analysts whose invite
  has IP masking enabled previously still saw raw client IPs on the dashboard's
  top-IPs panel (the Sessions list was already masked). IPs are now masked
  wherever they appear; user-agent and URL stay visible and admin views are
  unaffected.
- **IP filtering is blocked end-to-end for masking analysts.** When an analyst
  has client-IP masking on, filtering by client IP is now rejected server-side
  and every IP drill-down affordance is hidden in the UI (the dashboard IP card
  rows, IP-family filter menus, and the IP entry in Add Filter). Origin IP stays
  visible and filterable since it's infrastructure, not end-user data.
- **Session detail resolves for masked analysts.** When PII masking is on, the
  session-detail modal previously showed "No results" for every session because
  the masked IP was round-tripped back as the lookup key. Detail lookups now key
  on an opaque per-row token that seals the real session identity
  (service-bound), so the modal resolves correctly while the response stays
  masked; a tampered or expired token returns a clear error instead of a silent
  empty result.
- **Single-request sessions resolve detail.** A session whose start and end
  timestamp are identical (a single-request, sub-second session — a large share
  of real sessions) previously failed the time-range clamp and showed "No
  results" on click for every role. The window is now widened slightly before
  clamping so the session's request is matched.
- **Single-log and fresh services load.** A service with a single log (or all
  logs sharing one timestamp) previously failed the entire dashboard load because
  the auto-range collapsed to a zero-width window; a degenerate range now widens
  to a 1-hour window around the log so the dashboard renders.
- **Analytics pages distinguish "disabled" from "no data".** Origin, security,
  network, dashboard, and charts panels previously showed "Requires Group X to be
  enabled in Fastly logging" whenever a query returned zero rows, so on a fresh
  or low-traffic service every empty panel read as misconfigured. Panels now show
  the enablement hint only when the field group is genuinely off, otherwise a
  neutral "no data in this range".
- **Cold-load charts scan and scale to what's on screen.** On a service with 30+
  days of history, a cold load previously scanned 30 days while the chart x-axis
  showed only 24 hours, squashing every visible bar; custom absolute ranges (date
  picker, chart zoom, saved views) were also ignored. Charts now scan exactly the
  displayed window and honor explicit custom ranges.
- **Sparse bar charts render honest, even-width bars.** A low-traffic or filtered
  COUNT series (a quiet dashboard route, a quiet scoring hour) previously
  collapsed bars to hairlines and turned empty buckets into ambiguous gaps. Empty
  time buckets are now zero-filled so the series reads as an even-width bar chart
  with honest zeros. Latency/throughput scatter series stay sparse, since a
  missing percentile is undefined rather than zero.
- **Top-N values fill available width.** Short top-N values like IPv4 addresses
  were being truncated even with empty space beside them; short values now fit
  fully while long URLs and user-agents still truncate.
- **New logs appear immediately on the dashboard.** A freshly-buffered log could
  show in the status cache while every windowed aggregate returned zero, leaving
  the dashboard looping on "Preparing your data" (and never resolving on setups
  that run no background jobs). When the newest log falls in the window but the
  query returns nothing, the underlying view is now rebuilt once and re-queried
  so the log appears right away.
- **Dashboard no longer hangs on an empty filtered result.** An empty result for
  an active filter is now treated as a legitimate "no rows match" instead of a
  stale-view symptom, ending an expensive retry loop that could leave the
  dashboard stuck on "Preparing your data".
- **Ingest-gap detector uses the correct request baseline.** The ingest-loss
  detector and gap-heal job now measure loss against Fastly's `requests` count
  rather than the `log` counter, which can read a permanent multiple of real
  traffic on services with restart or bot-challenge paths — a phantom gap that
  isn't data loss. The Ingest Accounting / Ingest Gap panels compare ingested
  rows against requests.
- **Service-scoped admin cards follow the active service.** The Ingest Gap and
  Notable Slow Queries admin cards previously kept showing the previous service's
  value (or the backend's default service) after a service switch, because admin
  requests didn't carry the active service id and their caches weren't keyed on
  it. They now re-key on the active service and update immediately on switch,
  including over the live update stream.
- **Shielding anomaly flags gated on sample size.** On a quiet site, the Edge →
  Shield analysis was flagging routes with only a handful of requests as
  suboptimal peering and painting extreme percentiles. Low-sample routes stay
  visible on the map and in the table (painted a neutral grey with an explanatory
  note) but are no longer flagged, so low-traffic routes stop crying wolf.
- **Anomalous low-volume routes are no longer truncated away.** The shielding
  analysis previously ranked and truncated routes by volume before scoring for
  anomalies, so a mis-peered low-traffic route could be dropped before it was ever
  evaluated. The query now keeps the union of top-by-volume and
  top-by-transit-overhead routes, and the table shows a "Showing N of M routes"
  caption.
- **Shielding analysis tolerates missing edge timing.** Routes with a NULL edge
  origin-time-to-first-byte now fall back to time-to-first-byte instead of
  dropping out of the transit-overhead calculation.
- **Edge-only overlay agrees between the shielding map and table.** The transit
  map's "Edge-only logging detected" overlay is now gated the same way as the
  table's empty-state copy, so the map and table no longer disagree on a service
  that has origin/shield fields enabled but no shield traffic in the window.
- **Rolling-window invites no longer widen forward.** A rolling-window analyst
  invite could adopt a future upper bound from the request, widening the
  effective window past the invite's anchor; the upper bound is now capped to the
  anchor.
- **Bootstrap no longer errors when masking is revoked mid-session.** Re-syncing
  an analyst's policy to disable masking previously could cause the next page load
  to fail with a server error; masking state is now read safely.
- **Live share widgets no longer break server-side rendering.** The share page's
  live uptime and lockout countdown are now mounted client-side only, fixing a
  hydration error on `/admin/share`.
- **Provisioning keeps the admin on the admin app after deploy.** A missing token
  on the post-deploy workspace update caused the app to treat a successful
  provision as a dead analyst session and bounce the operator to the analyst
  sign-in; the operator now stays on the admin app.
- **Provisioning wizard: return to Review from the Terraform preview.** The Back
  button now returns to Review from the Terraform & VCL preview, and provision
  mode can deploy correctly from that flow instead of running the ingest-only
  path.
- **Re-provisioning refreshes storage credentials in-process.** A same-process
  teardown-then-re-provision of a service used to keep presenting the deleted
  storage key until the backend was restarted, causing every ingest and read to
  fail auth. The storage client and read connections now invalidate on
  re-provision, teardown, and ingest so the new key is picked up without a
  restart.
- **Provisioning retries transient storage errors.** Occasional Object Storage
  5xx blips during teardown cleanup and table initialization are now retried
  instead of surfacing as a hard error.
- **Keep the admin on a freshly-added service when switching.** Switching to a
  newly-added second service no longer crashes the app shell with a URL↔state
  feedback loop, and the admin stays on the selected service.
- **Service switching no longer crashes the shell.** Two live crashes on service
  switch (a max-update-depth loop from the URL↔state sync, and a hook-count
  change on the security and sessions pages) are fixed, so switching services no
  longer drops the app to its error fallback.
- **Choropleth map no longer repeats on wide screens.** The dashboard map no
  longer renders repeating world copies on wide viewports.
- **Widened shielding-map visibility.** The Edge → Shield transit map now renders
  in more low-signal cases where it was previously hidden.
- **Accessibility: "Updating" badge stays legible.** The live-updating badge now
  pulses only its dot rather than the whole pill, keeping the label text at full
  contrast (WCAG AA) during the animation.

### Performance

- **Origin, security, and performance analytics serve wide windows from
  precomputed rollups.** The origin, security, and performance analytics pages
  now answer their heavy sections (status/PoP/origin-IP/edge and per-minute
  latency time-series on origin; request size, connection reuse, top IPs,
  coverage, and well-known bots on security; the time-to-live distribution on
  performance) from parquet rollups on wide windows, and skip or narrow the
  expensive temporary-table materialization when every requested section is
  rollup-served. Wide-window loads that previously took many seconds now return in
  ~1–4 seconds.
- **Analytics pages paint from a server-rendered first paint.** The dashboard,
  origin, security, and performance pages now prefetch their default selection on
  the server and hydrate the first paint from that cache, so a cold load skips the
  client round-trip and skeleton flash. Query keys are anchored on a reproducible
  relative-range token so the server-seeded cache byte-matches the first client
  key.
- **Network Health page caches across rolling-minute reloads.** The network-health
  response memo is now reachable for the section-scoped requests the live page
  actually sends and is keyed on a quantized relative-range anchor, so a 30-day
  network view serves from cache across minute-to-minute reloads (including on the
  analyst path) instead of recomputing its multi-second pipeline every minute.
- **Insights prewarms the analyst cache.** The Insights cache now warms a stable,
  invite-keyed entry for analysts too, so an analyst opening Insights hits a warm
  cache instead of paying the full computation.
- **Lighter first paint.** The heaviest admin-only data is dropped from the
  initial bootstrap payload, layout-shift on several admin and log pages is cut
  with structure-matching skeletons, the filter bar defers its field-catalog
  queries until opened, and the below-the-fold shielding map defers its
  map-library initialization until it nears the viewport.

### Documentation

- **Install walkthrough video** added to the README, with a clickable thumbnail
  after the intro and a pointer at the top of Quick Start.
- **Custom-fields docs** clarify that enabling "Show in Dashboard" for a field
  turns on automatic rollups for it.
- **Site description** reworded to describe the app as powered by Fastly Object
  Storage rather than analyzing it.

## [2.0.0-beta.1] - 2026-06-23

### Added

Feature work shipped alongside the cleanup sweep below.

- **In-UI scorer redeploy.** The Session Scoring admin page gains a
  **Redeploy** button plus an edge-drift warning when the deployed Wasm
  lags the current scorer build, so re-shipping the edge scorer no longer
  requires the CLI.
- **Scoring dashboard depth.** A fail-open breakdown card surfaces how
  often the edge scorer failed open, a two-phase redeploy log shows code
  vs matrix propagation, and the 1-hour window renders per-minute charts.
- **`enable-scoring` / `disable-scoring` CLI subcommands** for headless
  provisioning and teardown of session scoring on a service.
- **Opt-in RUM Web Vitals collection.** Real-user Core Web Vitals can be
  collected to a rotating JSONL sink, **off by default** and enabled only
  via a host `.env` flag (never baked into the image). Ships with a dev
  analysis script and size-based log rotation.
- **Edge Layer-2 enforcement is an explicit operator opt-in.** The
  route-transition (L2) sub-score is always computed and logged, but its
  contribution to the *enforced* combined score is now gated behind a
  per-service switch instead of an automatic deployment-age ramp, so
  there is no clock-driven monitoring-to-blocking transition. An
  `L2EnforcementCard` near the threshold controls (confirm-dialog gated,
  with a readiness banner) and a `GET`/`PUT /scoring/l2-enforce` endpoint
  drive it; enabling fades L2 in over three days from the moment of
  consent, disabling returns it to observe-only. Deployment age is now
  only an advisory readiness gauge.
- **Request correlation + operations hardening.** Every request now mints
  an app-level request id that threads through the admin/analyst access
  log (which also gains per-request latency) and the slow-query
  attribution, so a slow request can be pivoted to the queries it ran.
  The admin health snapshot gains scheduler-tick liveness, recent
  cross-service cron failures, the effective log/exporter mode,
  config-backup freshness, an opt-in FOS reachability probe, query pool
  saturation-reject / last-warmed counters, and a traffic-normalized
  scoring fail-open rate; deep `/api/health` additionally degrades on a
  stuck `running` sync row and on errored commit / metadata-sync crons.
  The System Health card surfaces the new tiles and a cron-failure banner.
- **Human-readable PoP and ASN labels everywhere.** Points of presence
  now render as `DEN (Denver, CO - USA)` (code prominent, location muted)
  through one shared component sourced from a `pop_geo` map seeded by
  `/api/bootstrap`. Wired into the Network Quality Avg RTT by PoP, the
  Shielding Analysis table / map tooltip / a11y table, the dashboard
  top-N PoP card, and origin by PoP. The Network Quality Avg RTT by ASN
  breakdown likewise shows the ASN name alongside the number.
  Click-to-filter keeps the raw code / ASN while the label is
  display-only.

### Performance

- **Filter bar** no longer causes a pre-hydration layout shift on load.
- **Session scoring** paints its status panel immediately instead of
  blocking on the analytics fetch.
- **Edge scorer** ships ~13% smaller (491 KB → 429 KB) via a gated
  `wasm-opt` build pass on top of the existing cargo LTO/strip, and opens
  each edge ConfigStore once per request instead of up to four times
  (same fail-open / reject behavior).
- **Scoring sub-fetch** `first_byte_timeout` lowered 200 ms → 100 ms on the
  Compute scoring backend, tightening the worst-case added latency before
  the request fails open.

### Changed

- **CI** gates frontend ESLint with a count-ceiling ratchet so the error
  count can only ratchet down.

### Dependencies

- **Dependency freshness sweep** across all ecosystems. Python in-range:
  `fastapi 0.136.3 → 0.138.0`, `uvicorn 0.48.0 →
  0.49.0`, `sqlalchemy 2.0.50 → 2.0.51`, `pytest 9.0.3 → 9.1.1`, `ruff
  0.15.15 → 0.15.18`. Frontend majors: `@types/node 25 → 26`,
  `react-plotly.js 2 → 4` (drops the redundant `@types/react-plotly.js`);
  TypeScript stays at `^5.9` (the 6.0 bump broke the Docker `npm ci` via an
  `openapi-typescript` peer). Frontend in-range: `next 16.2.6 → 16.2.9`,
  `lucide-react`, `@radix-ui/react-slider`, `@playwright/test`, `vitest`,
  `tailwindcss`. Scorer Cargo lockfile refreshed within constraints.

### Documentation

- **OSS front-door tidy** — the README Quick Start uses `docker compose`
  (v2) with an EOL note for the v1 binary, CONTRIBUTING gains
  development-setup and test-running sections, ARCHITECTURE glosses
  FOS/NGWAF on first use and links a new ADR index, and the orphaned
  `configs/ssh_known_hosts` plumbing left from the removed SSH
  reverse-tunnel is dropped.

### Cleanup

Cleanup sweep applying an in-tree code-quality review. The pattern
across the work was the same on every front: kill the dual maintenance
that survived the package carve-up.

- **Three SQLite pools collapse into one.** `metadata.base`,
  `metadata.usage_log_db`, and `share_db.connection` all owned
  identical thread-local pool machinery (same module globals, same
  PRAGMAs, same init lock). They now share `ThreadLocalPool` in
  `backend/core/sqlite_pool.py`. share_db queries flow through
  `InstrumentedConnection` for the first time — they now appear in
  the Live Query Monitor under `service=__global_share__`.
- **Origin summary's per-query templates collapse into one path.**
  `TEMP_SUMMARY_ROLLUP` + `TEMP_SUMMARY_BY_EDGE` are gone; the live
  and TEMP-table paths both use `SUMMARY_GROUPING_SETS` through a
  shared `_shape_summary` helper that reads rows by column name
  (`cursor.description` dict access) instead of positional indices.
- **Cron job tails consolidated.** Five `finally:` blocks ending in
  the same `if run_id: update_cron_duration ... except: pass`
  boilerplate route through `finalize_cron_duration`. The 16+
  `load_config / 404` preambles funnel through `load_service_config`.
  Three `start_cron_run → spawn-thread → 503` triples collapse into
  one `start_or_resume_cron`. Per-hour bundle walks
  (`collect_hourly_bundle_paths`) and the two cross-package migration
  runners (`run_pending_migrations`) get the same treatment.
- **Mixins + helpers for the small repeated shapes.**
  `LogExtentsMixin` (`earliest_log_at` + `latest_log_at`),
  `OkResponse` (`ok: bool = True`), `_atomic_write_json`,
  `_get_cfg_field`, `client_ip`, `shim_attr`, plus iceberg
  `_iceberg_root_prefix` + `_metadata_pointer_candidates`.
- **`fetch_service_name` now routes through the shared `fastly()`
  client** instead of an inline urllib body. Adds a `timeout` keyword
  to `fastly()` (default 30 s preserves the existing behavior of the
  ~50 other call sites) and the name-fetch call site pins
  `timeout=10` + `max_retries=1` so the cold-path tail caps at ~21 s
  vs the client default of ~127 s. Caller is behind a 300 s name
  cache so steady-state cost is unchanged.
- **`_run_falco_lint` absorbs the falco subprocess plumbing** shared
  by `vcl_utils.lint_log_format` (logging-endpoint VCL check) and
  `vcl_validator.lint_vcl` (scoring-snippet VCL check). Each caller
  keeps its own falco-not-available handling, timeout budget, and
  output parser — the helper only owns the tempfile lifecycle,
  `subprocess.run` invocation, and tempfile-path redaction. The two
  use cases stay distinct on purpose (logging is best-effort, scoring
  is a security boundary).
- **Comment hygiene pass.** Removed stale, redundant, and duplicate-divider
  comments across the tree and condensed embedded changelog blocks (the CI
  coverage gates and the ESLint ceiling) down to their conventions. Load-bearing
  rationale, incident references, and functional directives are left intact.

### Fixed

- `start_proxy_server` race that surfaced as
  "proxy server is not running" when N reader threads called
  `get_connection` simultaneously on a cold process. Concurrent
  first-callers now serialise the thread-start decision and wait
  on `_READY` outside the lock so every caller reads `_PORT` after
  the server has bound.
- `get_metadata_storage_stats` + `cleanup_metadata` silently
  ignored the `usage_log` table on every fresh service after
  the v2.0 per-service-file split — the helpers still read
  `metadata.db`. Routed through `usage_log_db` so admin storage
  stats and the retention cleanup job actually see the rows.
- `sync.py` cron tail used to emit a misleading
  "View refresh + warm: Xms" status event even on failure (the
  success log sat outside the try/except). The shared
  `refresh_view_and_warm_pool` puts the success log inside the
  try/except so failure means no event.
- `start_cron_run` non-sync task types fell back to
  the compaction schedule's log_retention_days via a buggy ternary; the
  promoted `_TASK_TO_CRON_KEY` mapping plus a default 7-day
  fallback gets the correct retention applied per task.
- `query_instrumentation._safe_weakref` silently no-op'd the
  memory probe when wrapping non-weakref-able cursors; promoted
  the registry-version's strong-ref-closure fallback so the probe
  always tracks.
- `local_compaction` hour-tier tests were flaky on any clock more
  than 30 days past the hardcoded sample dates — the fixture now
  pins both `_DAILY_TIER_AGE_DAYS` and `_WEEKLY_TIER_AGE_DAYS` so
  neither tier sweeps the test partitions out from under the
  assertions.
- **Edge scorer** now treats encoded slashes (`%2F`) as data during
  route normalization, so paths with encoded slashes are scored
  correctly (the Wasm package was rebuilt to ship it).
- **Scoring sub-fetch** is no longer inspected by NGWAF, fixing
  intermittent `compute-unavailable` 406s on the scoring path.
- **Analyst idle timeout now tracks real interaction only.** A share
  session's 2-hour idle clock was being reset by activity the analyst never
  initiated, so sessions could stay alive indefinitely: the SSE
  log-extents stream re-stamped activity every ~30s even while the tab was
  backgrounded, background telemetry beacons and react-query refetches
  counted as interaction, and an IP change (rotating NAT) reset the clock
  on its own. Requests now carry an `X-User-Active` signal so the
  middleware refreshes the idle deadline only on genuine analyst activity;
  SSE streams are exempt; IP roaming updates the session's recorded address
  without bumping the clock; and the lightweight heartbeat doubles as the
  activity channel for an otherwise-quiet dashboard. The analyst access log
  records the signal per request (`act`, `idle_touch`) for observability.
- **Sync cron** never leaves an orphaned `running` row behind; a
  per-task orphan timeout reaps a stalled run instead of wedging
  ingestion on every subsequent tick.
- **Origin analytics** holds its pool connections until every parallel
  gather worker finishes, fixing a connection released mid-query.
- **Stale browser tabs** no longer get stuck in a hard-reload loop.
- **Scoring admin** modal copy matches the orchestrator's actual
  behavior, the redeploy modal text is no longer clipped, and status
  fetches are type-clean.
- **Structured logging** surfaces stdlib `extra=` fields via
  `ExtraAdder`.
- Restored the router-independence import contract.
- **Backend failures surface inline instead of silently.** Where a 5xx
  previously left a forever spinner or fabricated zeros (the network map
  and Network Quality section, the dashboard chart and bot cards, session
  detail, the `/usage` storage + cost cards, and the logs import / commit
  quick actions) the UI now shows an inline alert with a Retry. The
  analytics request `sections` and several response reads are typed
  through the generated OpenAPI schema so a backend rename is a compile
  error rather than a blank card.
- **Interrupted-delete raw files** are now reclaimed automatically. A
  restart between the dedup-ledger write and the object-storage delete
  used to strand a raw `.gz` in the bucket, invisible until the daily
  ledger trim re-listed it; the sync reconcile now re-issues the delete
  from durable state (default-deny: only files positively proven to hold
  ingested data are removed).
- **Analytical object-cache leak** that grew unbounded under continuous
  buffer + compaction file churn (and OOM-killed the container) is bounded
  by a periodic, timeout-guarded instance-recycle job that briefly drains
  connections — reads queue rather than fail during the drain — to free the
  cache and let it re-warm lazily. Off by default, opt-in via deploy config.
- **SQLite connection leak that drove the backend into an OOM-restart
  loop.** A jemalloc heap profile attributed ~93% of the unbounded RSS
  growth to live SQLite memory: the cron watchdog built a fresh
  `ThreadPoolExecutor` every tick, and `ThreadLocalPool` opens one
  `check_same_thread` connection per thread (metadata + usage-log) pinned
  in a process registry until shutdown — so every tick orphaned ~2
  connections (WAL file descriptors + up-to-64 MB page caches) that never
  freed, accumulating hundreds within minutes. `ThreadLocalPool` now reaps
  connections whose owning thread has exited (swept on cold-open) and
  guards cached borrows against an out-of-band close; the cron watchdog
  reuses a single bounded executor instead of one per tick.
- **Process-level memory guard** converts a destructive cgroup
  OOM-`SIGKILL` into a graceful self-restart (SIGTERM → uvicorn drains →
  container restart) when RSS crosses a configurable ceiling
  (`BACKEND_GRACEFUL_RESTART_RSS_MB`, opt-in). The query connection pool
  is also capped to the host core count with a lower recycle RSS threshold
  so the object-cache recycle can actually drain and free the cache.
- **Fresh-install provisioning** no longer aborts step 1 with
  "No active service — request aborted"; `/api/provision` is exempt from
  the API client's serviceless-request guard (regression-pinned).
- **Custom Caddy image build** gives its rate-limit build a distinct image
  tag instead of overwriting its `caddy:2-alpine` base, so the privileged
  build steps no longer fail on rebuild.
- **Total Logs badge and ingest skipped-files counts** no longer drift
  upward over time. The `ingested_files_summary` rollup is now recomputed
  after a retention trim (it was incremented on ingest but never
  decremented on delete), per-run `skipped_files` reports the files
  actually re-seen and skipped rather than the dedup-ledger size, and the
  Total Logs badge prefers the last-known-good row count during a
  transient catalog rebuild.
- **Access logs render through structlog.** Uvicorn's private
  `uvicorn.access` handler used to emit plaintext access lines (carrying no
  `trace_id`) into the otherwise-structured stream; they are now bridged
  through the shared root handler at startup so every post-boot line is
  structured.
- **Accessibility remediation** brings every loopback-reachable admin and
  usage route axe-clean: light-mode status / destructive color tokens
  deepened to clear 4.5:1 contrast, a duplicate focus trap removed from
  dialogs so nested selects stay open, and the cost-calculator number
  inputs given accessible names.

### Removed

- `backend/utils/retry.py`, `backend/utils/cdn.py`,
  `backend/core/settings.py` (Path-B removal of three migration
  scaffolds that never adopted in tree). `pydantic-settings`
  removed as a *direct* dependency from `pyproject.toml` (it was the
  sole first-party consumer; it remains in `uv.lock` transitively via
  the OpenAPI spec/schema validators used in tests).
- Legacy `usage_log` DDL + 3 triggers + 4 indexes in
  `metadata.base._SCHEMA` (the table moved to its own per-service
  file pre-2.0). `migrate_from_metadata_db` and
  `_migration_003_rebuild_usage_log_hourly_summary` deleted.
- Scrypt passcode verify path + `PASSCODE_DEFAULT_ALGO_KEY` +
  `_migration_003_passcode_algo_marker` (cutover happened
  pre-2.0; fresh installs have no scrypt rows).
- `TunnelState.use_tunnel` + `tunnel_url` + the
  `share_admin` response keys that exposed them (always
  False/None since v2.0 deleted the SSH path).
- Per-checkin `_cleanup_temp_tables` sweep in the query pool —
  the "safety net" was unreachable because the failure path
  discards the connection before the sweep can run.

### Release overview

Architecture cleanup release. The post-`v1.2.0` perf branch closed the
worst read-path latency by stacking remediation on top of an
architecture that wasn't designed for the workload; this release pays
that down. The largest backend files were carved into per-concern
packages, telemetry moved to OpenTelemetry + structlog, tenancy got a
typed `RequestContext` boundary, frontend hydration warm-up hacks were
replaced with policy, and the test + type gates ratcheted to a level
that catches regressions on the way in. Composite endpoints land as a
hard cutover — frontend + backend ship together, granular endpoints
deleted.

### Architecture

- **`backend/core/iceberg.py` (4,232 LOC)** → `iceberg/` package
  (`view`, `catalog`, `warehouse`, `manifest`, `fs`, `_core`,
  `buffer`, `ddl`, `snapshot_cache`, `dedup`, …). Custom
  `FosFsspecFileIO(FsspecFileIO)` + `CachedFosS3FileSystem(S3FileSystem)`
  subclasses replace 5 of the 6 historical `s3fs` monkeypatches;
  only the `ThreadPoolExecutor.submit` ContextVar wrapper remains
  (documented in `MONKEYPATCHES.md`).
- **`backend/scheduler.py` (2,843 LOC)** → `backend/cron/` package
  with `scheduler`, `decorators`, and per-job modules under
  `cron/jobs/` (`sync`, `commit`, `compaction`, `optimize`, `expire`,
  `metadata`, `gap_heal`, `rollup_compact_daily`). The scheduler
  picks the **separate-pool** isolation strategy based on Phase 1
  thread-wait telemetry; the deferred-view-cache-invalidation hack
  is gone.
- **`backend/core/metadata_db.py` (3,168 LOC)** → `backend/core/metadata/`
  package with concern-partitioned mixins (`base`, `alerts`, `views`,
  `ingest_log`, `cron_log`, `asn_cache`, `usage_log`, `reconciliation`,
  `state`). `metadata_db.py` becomes a thin backward-compatible shim.
- **`backend/utils/tunnel.py` (1,022 LOC)** → `backend/utils/tunnel/`
  package (`manager`, `session`, `rate_limiter`, `state`,
  `fingerprint`). The SSH-to-localhost.run path is **deleted entirely**
  (~400 lines): no more SSH subprocess + sleep-listener + reconnect
  state machine. Direct-mode only; production has always used direct.
- **`backend/core/share_db.py` (1,312 LOC)** → `backend/core/share_db/`
  package (`connection`, `schema`, `invites`, `sessions`, `audit`,
  `passcode`, `tos`, `settings`). `argon2-cffi` replaces `scrypt` for
  passcode hashing.
- **`backend/routers/admin.py` (1,650 LOC)** → `backend/routers/admin/`
  package (14 sub-modules: `pop_locations`, `ingest`, `trees`,
  `downloads`, `sync_status`, `compaction`, `health`,
  `log_accounting`, `iceberg`, `bot_sources` + shared
  `_helpers` / `_dir_size` / `_router`).
- **`backend/core/rollups.py` (2,045 LOC)** → `backend/core/rollups/`
  package (8 sub-modules: `_common`, `time_series`, `sessions`,
  `hour_bundles`, `day_bundles`, `recompute`, `wellknown_bots`).
- **`RequestContext` replaces `AnalyticsDeps`** ([`backend/core/request_context.py`](backend/core/request_context.py)).
  Tenancy is enforced at context construction; routes never parse a
  `service_id` from a path param. The security-load-bearing private
  `read_only` attribute is now structurally unexposable as a query
  param.
- **Composite endpoints + hard cutover** — `dashboard/bundle`,
  `security/bundle`, `network/bundle` ship together with the frontend
  swap. Granular per-card endpoints deleted, `_meta_con` parallel path
  dropped, `is_cached/_is_cached` alias collapsed,
  `AnalyticsDeps = RequestContext` shim removed. Top-5 backend files
  now ≤ 1,461 LOC; no backend file > 1,500.

### Telemetry, observability

- **OpenTelemetry** (`opentelemetry-api/sdk` +
  `fastapi`/`botocore`/`aiohttp` instrumentors) replaces the four
  fragmented custom telemetry surfaces. Console exporter ships by
  default; backends (Jaeger / Tempo / Honeycomb / …) are a
  deploy-config decision, not part of this release.
- **`structlog`** wires `trace_id` + `span_id` into structured log
  output via a custom processor.
- **`process_context_scope` + `_ACTIVE_CONTEXTS` mirror kept** at
  [`backend/utils/telemetry.py`](backend/utils/telemetry/). OTel context
  propagation uses Python ContextVars under the hood, which inherit
  the cross-thread limitation (fsspec iothread, pyiceberg
  ThreadPoolExecutor) the manual mirror was built to solve; removing
  the mirror would re-introduce the ~80%-NULL telemetry bucket
  observed on 2026-05-20. Docstring + plan entry document the
  reasoning.
- **`RequestTelemetry`** thin wrapper owns section spans, query
  attribution, call log, and the custom `app.thread_wait_ms` metric
  that fed the Phase 6 separate-pool decision.

### Reliability, perf

- **`aiodns` + `asyncio.gather` + bulk-transaction sqlite writes** in
  `backend/utils/rdns_cache.py` replace the
  serial-blocking `socket.gethostbyaddr` loop that wedged the sync
  worker for minutes on bulk lookups.
- **`tenacity`** decorator-based retry replaces ad-hoc try/except loops
  for Fastly API + NGWAF + SQLite WAL-busy paths; centralised policy
  on `Settings`.
- **`pydantic-settings`** centralises env-var reads + boot validation
  (the "TRUSTED_PROXY_IPS required in prod" gate is now a pydantic
  validator).
- **`cachetools`** replaces `bounded_cache` / `rdns_cache` /
  `ngwaf_bot_cache` in-process LRU/TTL implementations.
- **Structured `.tf.json`** generation replaces f-string HCL +
  `_hcl_escape` regex (`backend/utils/terraform_gen.py`), eliminating
  the custom-HCL escaping injection vector.
- **`orjson` via FastAPI `ORJSONResponse`** for ~5–10× faster JSON
  serialisation on composite endpoint payloads.
- **`rich` + `typer`** for the provision CLI; `httpx` everywhere
  except `telemetry_proxy.py` (which stays on `aiohttp` for the proxy
  server role).
- **`nuqs`** as the URL state source on the frontend, replacing the
  custom Zustand/Effect sync hooks that produced hydration desync on
  refresh.
- **`session_scoring._cached`** clears `_inflight` on the cache-hit
  path too, not only on producer-path teardown — concurrent callers
  on a hot cache key no longer leak the inflight registration when
  the producer finishes before they wake up.
- **`iceberg/buffer.tombstone_buffer_files`** logs + skips on
  marker-write failure (the immediate-`os.remove` fallback re-opened
  the in-flight-query race the tombstone grace window exists to
  close). Pair regression test pins the contract.
- **`DROP TABLE IF EXISTS` identifier quoting** at 11 temp-table
  cleanup sites so the drop tolerates reserved keywords / hyphenated
  service slugs that would otherwise raise.

### Trust topology, middleware

- **Middleware order asserted at boot AND in tests** — the
  multi-paragraph prose comments in `main.py` were replaced with
  one-line `# INVARIANT` markers + a boot-time crash if
  `app.user_middleware` doesn't match the declared tuple. Snapshot
  tests cover Caddy + docker-compose middleware order too.
- **`@pytest.mark.security_regression` marker + monotonic-count CI
  gate** (floor: 24, from `audit-findings/`). Every test covering a
  verified security fix carries the mark; a refactor cannot silently
  drop coverage of a known fix.
- **Trust-topology snapshot tests** pin Caddy `@from_fastly` matcher,
  XFF forwarding, `/share-login` rate-limit, and the backend
  `--forwarded-allow-ips=127.0.0.1` flags.
- **`raise_internal(logger, exc, code, status)`** replaces
  `raise HTTPException(detail={"error": str(e)})` at every backend
  except site that previously echoed the original exception message
  to the client. Detail is now `{"error": <code>, "error_id": <8-hex>}`;
  the full exception lands in the server log with the same
  `error_id` so operators triage without the upstream body / token
  fragments leaking on the wire.
- **`escape_sql_literal`** applied at every `read_parquet()` /
  `glob()` site that interpolates a computed path. Closes the
  injection surface a partially-validated path could open through
  `read_parquet()` glob expansion.
- **Caddy container drops privileges** — `caddy/Dockerfile` adds
  `USER caddy` (the base image ships the user). Caddy is the only
  externally-facing socket and binds nothing below port 1024, so
  there's no reason to keep `root` in the runtime.

### Frontend

- **RSC/CSR boundary** documented in `app/_routing.md`. The
  hidden-Plotly + hidden-MapLibre + `setTimeout` warm-up hacks are
  dropped; replaced with `modulepreload` + the styledata-event swap
  pattern.
- **16 frontend files > 500 LOC split.** `ProvisionWizard.tsx`
  (3,582 LOC) → `wizard/steps/*` + `state.ts` + `api.ts`;
  `app/logs/page.tsx` (2,136 LOC) → `_sections/*` + `_state.ts`.
  `app/admin`, `app/dashboard`, `app/alerts`, `app/security`, etc.
  all post-split < 500. **No frontend file > 499 LOC.**
- **Live Query Monitor** — live-first sort, peak-memory column,
  keyboard shortcuts, URL-persisted filters, per-run inline expand
  for ×N cron-grouped rows, ≥ 30 s stuck-query pulse, copy-SQL,
  sound notification removed.
- **Operations Overview cards** on the admin landing page surface
  ingest gap + live query activity + slow-query count so the things
  operators actually care about don't live three clicks deep.
  Tone-coded (default → attention → warning → critical) so a
  sustained_loss event jumps out.
- **Stable React keys on dynamic lists** — `DebugPanel`, `CronLiveLog`,
  the network metro leaderboard, the query toolbar, and the
  custom-field drawer now key off a stable identity instead of array
  index. `useSSE` attaches a monotonic `_id` to each line so
  append-only feeds (cron progress, query streams) keep stable keys
  across re-renders.
- **Accessibility pass** — `FieldGroups` and `FileBrowser` disclosure
  widgets are real `<button>`s with `aria-expanded`; `SSEModal` uses
  the base-ui `Dialog` render prop instead of a non-keyboard `<div>`
  wrapper; per-row "view audit logs" buttons carry an `aria-label`
  that includes the row's email so screen readers don't read 20
  identical "View" buttons in a row.
- **`fetchWithTimeout` helper** (30 s default; heartbeat tightens to
  10 s) applied to `share-login`, `acknowledge`, and
  `useAnalystHeartbeat` so a hung request surfaces as an error
  instead of an infinite spinner.

### Quality gates

- **Backend coverage gate `--cov-fail-under` 78 → 85** (final actual
  85.05 %). Per-module test waves cover every cleanup-touched module
  + the post-split `rollups/` and `admin/` packages.
- **Frontend coverage gate `coverage.thresholds.lines` 44 → 58**
  (final actual 61.66 %).
- **`tool.mypy.overrides` `ignore_errors` list: 36 modules → 0.**
  Every backend module type-checks under default settings. Three real
  bugs surfaced + fixed during the burndown
  (`repositories/network.py:260` was passing the query connection
  where `get_asn_names` expected `service_id`;
  `routers/share_auth.py:125,203` had an `iso_z_now() and 24*60*60`
  cookie `max_age` expression where the `and` was a no-op leftover;
  `routers/admin.py` shadowed loop variable that defeated narrowing).
- **mypy per-module strict block: 19 modules opted in**
  (`disallow_untyped_defs` + `disallow_incomplete_defs` +
  `check_untyped_defs` + `warn_return_any` + `warn_unused_ignores`).
  Live-query-monitor surface + every module the v2.0 waves added
  tests for. Full mypy: 221 source files clean.
- **Load-harness CI step**: `scripts/emit_perf_latest.py` runs a
  100K-row synthetic analytical workload (~2 s wall); `scripts/perf_gate.sh`
  fails on > 50 % regression vs `tests/perf/baseline.json`. Production
  targets (≤ 2,800 / ≤ 1,900 ms on 36 M rows) documented in
  `baseline.json` `production_targets_comment` and validated by the
  manual `scripts/dev/loadtest_probe.sh`, not the CI gate (GH Actions
  runner variance is too high).

### Operations, portability

- **VM-agnostic deploy runbooks** at
  [`docs/deploy/`](docs/deploy/): `aws_ec2.md`, `azure_vm.md`,
  `gce.md`, `generic_linux.md`. Storage stays Fastly Object Storage
  (S3-compatible API; boto3 keeps working). GCE-specific wording in
  comments renamed to "cloud" / "VM" (the link-local
  169.254.169.254 metadata IP is identical on AWS + GCE; the SSRF
  gate works on both).
- **`scripts/refresh_fastly_cidrs.py`** pulls
  `api.fastly.com/public-ip-list` and rewrites the Caddy
  `@from_fastly` block. Manual or cron-scheduled.

### Breaking

- **Composite-endpoint cutover.** The granular per-card dashboard
  endpoints `/api/dashboard/raw` and `/api/dashboard/top_n` are
  **deleted**; callers must use the composite (`/api/dashboard/bundle`).
  (`/api/dashboard/aggregates` remains.) External integrators were
  notified 24–48 h ahead.
- **Removed endpoints.** `/api/sources`, `/api/dma.json`,
  `/api/performance/origin-ts`, and `/api/services/{id}/rename` are
  **deleted**.
- **GET → POST.** `/api/provision/check-fos`, `/api/provision/lake-info`,
  and `/api/share/claim/{token}` moved from GET to **POST** so a
  cross-origin `<img>` / prefetch GET can no longer trigger their
  side-effecting work.
- **PATCH alias dropped.** `/api/services/{id}/cron-settings` and
  `/api/services/{id}/logging-settings/update` are now **POST-only**; the
  former PATCH alias is removed.
- **`AnalyticsDeps`** alias for `RequestContext` is removed.
- **`is_cached` / `_is_cached`** alias on `BaseResponse` is removed
  (`is_cached` is the canonical name).
- **SSH-to-localhost.run analyst sharing** is removed. The laptop-
  admin tunnel use case is no longer supported; production has always
  been direct-mode against the Fastly+Caddy public URL.

## [1.2.0] - 2026-06-09

Dashboard performance overhaul plus capability-focused security hardening. Cold and warm dashboard loads drop from seconds to sub-second on large services; sustained concurrent load no longer wedges the backend. Read-path I/O is structurally cut by a per-service query connection pool, a per-minute time-series rollup bundle, size-capped bin-packing local compaction, composite endpoints that collapse multi-card admin pages into one request, and a frontend pre-warm / hover-prefetch pattern that makes navigation feel instant. Security hardening tightens cross-tenant boundaries, closes a ContextVar propagation hole in the s3fs proxy hook, removes a secret-in-URL leak on downloads, and adds strict validation across the destructive-op surface.

### Performance

Structural:

- **Per-minute time-series rollup bundle** (`backend/core/rollups.py`) precomputes a hour-bundled per-minute aggregate for the dashboard chart, eliminating the wide Iceberg scan on chart render. Generated alongside the existing Top-N rollups.
- **Per-day compaction tier for rollups** — closed days are compacted into per-day parquet files; the reader prefers the per-day file and falls back to hourly only for the current day, cutting file-handle pressure on long-running services.
- **Size-capped bin-packing local compaction** (backend/core/local_compaction.py) replaces single-file daily/weekly rollups with sequential bin-packing capped at `_MAX_PARTITION_BYTES` (default 256 MB). Hourly partitions older than 7 days bin-pack into daily files; daily files older than 30 days bin-pack into weekly files. Query parallelism is preserved on multi-month services where the prior single-file approach degraded to scan-of-one-huge-file.
- **Connection-pool tuning knobs** — per-pool-connection memory and thread count caps prevent 8 concurrent queries from oversubscribing physical cores or ballooning RSS. Pool view-binding moved outside the `Condition` lock to eliminate a deadlock under stale-Iceberg-snapshot reload.
- **Composite read endpoints** collapse multi-card mounts into single requests:
  - `POST /api/scoring/dashboard` (8 per-card requests → 1)
  - `GET /api/scoring/analytics` and `GET /api/scoring/config`
  - `GET /api/network-health` now includes shielding analysis
  - `POST /api/origin/aggregates` (new) batches the origin page's per-card queries
  Per-card endpoints stay mounted for back-compat; the frontend opts into composite where it makes sense.
- **Parquet ingest sort key** changed to `(timestamp, ip)` so sessions queries can stream-merge on `ip` instead of materialising a temp table — ~2× speedup on sessions dashboards.
- **`ingested_files.file_date` column + `(source_name, file_date)` index** added via numbered SQLite migration. The log-accounting fast path uses the index to bucket by day without scanning every row; `metadata_db.get_node_count_avg` and `get_log_accounting_counts` split on it.
- **Iceberg commit hygiene** — buffer files are tombstoned and removed on the next pass instead of unlinked inline at commit time, removing a commit-path stall. `optimize_table` adds `union_by_name` + retry-on-CAS-conflict to silence the nightly schema-evolution warning.
- **Bootstrap stale-while-revalidate** — `/api/bootstrap` returns cached dir-stats immediately and refreshes in the background; views are folded into the response so the admin page doesn't issue a follow-up.

Tuning:

- Dashboard live-hour TEMP TABLE shared across CTEs; Python-side bot match + memoised `ngwaf_top` cut query round-trips.
- Insights coalesce four city/region/country queries into one and four URL-keyed insights into one CTE (Option C pattern).
- Sessions split the monolithic CTE into measurable stages and eliminate the temp-table materialisation on the hot path.
- Origin summary combines two sequential scans into one via `GROUPING SETS`.
- Cron-runs `since_id` delta-poll param + frontend wiring on `/logs recentCrons` so the page only fetches new events.
- Admin usage-log visibility-gates its 30s tick and rewrites the latest-per-task SQL to skip the full join.
- Admin shielding banner endpoint trimmed; share-status `staleTime` tightened.
- Bot-source cache: 60s TTL on the recursive cache-dir `scandir` (was 200–1500 ms per `/api/bootstrap`).
- React-Query: skip 4xx retries; hooks lifted out of insights / ReportLayout render-props so each page mount re-uses one query instance instead of re-mounting on every parent render.

Frontend:

- **`starlette-compress` replaces `GZipMiddleware`** — backend now negotiates `br` / `zstd` / `gzip` (was gzip-only). Modern browsers get brotli; rendered-text payloads drop ~25 % on the wire.
- **Keep-alive on Next.js http/undici global agents** so the proxy reuses TCP connections to the FastAPI backend instead of new-handshake-per-request.
- **Pre-warm + lazy-mount pattern** — plotly + maplibre-gl + `world.geojson` are pre-warmed on `AppLayout` mount via hidden one-point charts; the visible chart hydrates from the warm module cache instead of triggering a fresh import on first render. `LazyMount` + `PlotlyChart` start `visible=false` to avoid the hydration-mismatch warning that came with the prior eager-mount pattern.
- **Hover-prefetch sidebar links** so the destination's data warms before the click commits.
- **Per-insight skeleton cards on first paint**; full skeleton rendered from `CARD_CATEGORIES` on the dashboard.
- **Modulepreload for the plotly chunk** via a build-time-generated preload manifest (`scripts/build-preload-manifest.mjs` + `lib/preload-manifest.ts`); restores plotly's preload without re-introducing the nav-lag the first attempt caused.
- **Drop `force-dynamic`** on routes that don't need it; root layout opts out of build-time SSG so the preload manifest is read at request time.
- **`/geo/*` static assets cached aggressively**; `PlotlyChart` dynamic-import on `/network`.
- **`SystemHealthCard` polling moved to 1 s** for live attack/load feedback now that the endpoint is cheap.
- **`useNowMs` reuse** — multiple visible-tick components (countdowns, "X seconds ago") share one interval.
- **Map style-data listener** replaces a 100 ms `setTimeout` poll.

### Reliability

- **Multi-worker login loop fixed** — `tunnel.py` now rehydrates a share session on-demand from SQLite when an in-memory cache miss happens on a different uvicorn worker. Previously, login on worker A would loop because worker B couldn't see the freshly-minted session.
- **Connection lock conflict resolved** between the connection pool and cron writes — `get_connection` forces `read_only=False` so pool readers and cron writers no longer trip a "different configuration" error on the same file.
- **Stale-view self-heal** — `QueryRunner` clears `_view_cache` before the `force=True` rebuild on the post-empty recovery path so the next query doesn't see the stale schema.
- **Iceberg s3fs proxy hook** falls back to the process-global source so the hook always registers, even when the ContextVar is empty (e.g. cold-start LIST before any `_get_catalog` has fired).
- **Top-N current-hour merge** — a silent `ImportError` was dropping the current-hour merge; restored with an explicit fail-loud import.
- **Rollup compaction** — `run_id` threaded through the error branch and the compaction step now uses an in-memory query connection so a corrupted on-disk catalog can't wedge the cron.
- **Dashboard response cache** — write to `is_cached` (not the aliased `_is_cached`) so Pydantic doesn't drop the flag on serialise.
- **Dashboard cache hit rate** — disabled the 30 s response-level cache that was masking the rollup wins for fast-changing queries.
- **Usage-log rollup drift** — reconcile cycle changed from DELETE+INSERT to UPSERT so concurrent flushes can't lose rows.
- **Botnet insight investigate link** filters only the queried column, not all of them.
- **`expire_snapshots`** updated for pyiceberg 0.11.1 API and now emits `cron_runs` telemetry.
- **Proxy compatibility** — switched from `middleware.ts` to `proxy.ts` for Next.js 16; restored the Caddy-marker middleware that the upgrade broke.
- **Telemetry response middleware backstop** (backend/utils/telemetry_response_middleware.py) auto-injects `_debug_queries` / `_debug_calls` / `_is_cached` into JSON-dict responses that bypassed `BaseResponse.with_telemetry`, so newly-added endpoints don't silently blank the Debug Panel.

### Security

Capability-focused hardening across the backend and frontend trust boundaries.

- **Cross-tenant ContextVar leak in the s3fs proxy hook** closed. PyIceberg writes parquet via a `ThreadPoolExecutor`; ContextVars don't propagate to executor workers by default, so the prior fix used an endpoint-keyed global registry that was vulnerable to overwrite when two tenants shared an endpoint URL. Replaced with a global `ThreadPoolExecutor.submit` monkeypatch that wraps the callable in `contextvars.copy_context()` — matches asyncio's `loop.run_in_executor` semantics. Documented in `MONKEYPATCHES.md` §6.
- **Path-param service-scope desync** — analyst sessions could supply a `service_id` path param that didn't match their session scope on a handful of mutation endpoints. Centralised the check via a router-utils helper invoked on every scoped route.
- **Secret-in-URL leak on downloads** — the download endpoint previously embedded the shared CDN secret in the redirect URL where it could land in browser history / referrer headers. Switched to a signed short-lived bearer that's stripped before the redirect.
- **Strict input validation** on the destructive-op surface — provision teardown, NGWAF workspace mutations, scoring threshold + enforce-status-code + recv-exclusion-regex changes — runs through length caps, character allowlists, and (where applicable) `falco` static analysis before any VCL ships.
- **CSRF gates** — moved GET→POST on `logging-settings/update` and sibling state-changing endpoints that were addressable via GET.
- **Authorisation tightening** — share-admin endpoints reject the Caddy-marker header from non-Caddy paths; `claim_token` path consolidated under a single atomic UPDATE so concurrent claims can't both succeed.
- **Cross-tenant cache audit** — re-verified that every per-tenant cache key includes `service_id`; closed two missing entries on insights and origin paths.
- **Thread leak fix** — the share-login flow was leaking a daemon thread per failed login on multi-worker setups; the new on-demand SQLite rehydration replaces the thread entirely.
- **Terms-of-service bypass** — share-login `/acknowledge` now fetches the active TOS version and refuses acknowledgement of a stale one; frontend was sending a hardcoded version.
- **Telemetry-proxy diagnostics** for silent 400s (`Missing X-Fos-Target`) and unclassified `list_objects_v2` calls; preserve `Content-Type` so downstream compression always fires; preserve multi-valued response headers.

### Tests

- 3500+ backend tests (+450).
- 290+ frontend vitest tests (+25).
- New coverage: `test_local_compaction.py`, `test_rollups_compaction.py`, `test_rollups_hour_bundling.py`, `test_iceberg_helpers.py`, `tests/services/test_service_manager.py`, `tests/utils/test_sql_validator.py`, `test_telemetry_response_middleware.py`, `test_router_utils.py`, `test_state_sync.py`, `test_terraform_gen.py`, plus router coverage for the new composite endpoints and the destructive-op-auth surface.
- `make ci` green: lint + format + mypy + pytest + vcl-test + verify-deps + typecheck-frontend + test-frontend + osv + secret-scan.

### Infrastructure

- **Synthetic load generator** (scripts/loadtest_generator.py) and **read-path probe** (scripts/dev/loadtest_probe.sh) for reproducible perf measurement against local Parquet+Iceberg.
- **Two-pass next build** in the frontend Dockerfile so SSG sees the correct plotly chunk hashes; preload-manifest scanner runs after `next build` to capture them.

### Documentation

- `AGENTS.md` — added Key Systems entries for the query connection pool, the hourly Top-N rollup pipeline, and the response telemetry middleware. Updated the local-compaction section to reflect the bin-packing tiers.
- `MONKEYPATCHES.md` — documents the new `ThreadPoolExecutor.submit` patch.

## [1.1.0] - 2026-06-03

Edge session scoring. Every request is classified in real-time at the edge by a Fastly Compute service that runs an L1 (cookie compliance + timing rules) + L2 (PageRank-trained transition matrix) scorer, returning a combined 0-100 score that lands in the analytical store for analyst review. Operators can label sessions, watch live ROC-AUC, retrain the matrix, roll back to a prior matrix, rotate the AES cookie key, and push a hard enforcement threshold that rejects flagged requests at the edge with an operator-chosen HTTP status code (default 429).

### Highlights

- **Edge scoring** — Fastly Compute scorer + 6-snippet VCL preflight pattern (recv/pass/fetch/deliver/miss/enforce), AES-GCM-encrypted session cookie carrying rotating sid + transition state, `fastly.ddos_detected` gate so Compute is bypassed under L7 attack.
- **Admin UI** at `/admin/session-scoring` — StatusPanel with live AUC against accumulated labels, ScoringHealthCard with fire rate / score distribution / top reasons / matrix-staleness alert, ThresholdSlider with counterfactual flag/pass preview + precision/recall + commit-threshold persistence, RocPrCurves with ROC + Precision-Recall plots, TopFlaggedTable + LabelsTab with click-to-view-events per sid, RetrainButton (session traces → train.py → publish matrix to FOS), SinceHoursPicker driving all six cards on one shared time window.
- **Labels CRUD** — POST/PATCH/DELETE per-sid labels (good/bad/neutral) feed `evaluate_from_persisted_scores` to compute live ROC-AUC. Min-samples gate (≥3 per class) prevents noisy display.
- **ROC + PR curves** + per-reason AUC breakdown (split by L1/L2 rule: cookie-missing, impossibly-fast, robotic-consistency, rare-transition, low-transition-prob).
- **Composite `/scoring/dashboard`** endpoint collapses the 8 per-card requests into one in-flight-collapsed payload; the existing per-card endpoints stay mounted for back-compat.
- **`edge_score_reason` virtual field** — CSV-split via `unnest(string_split(...))`, top-N cards + click-to-filter same as NGWAF signals.
- **FOS matrix persistence** — `enable_scoring` publishes the trained matrix to FOS; backend auto-fetches on startup (no more per-host scp).
- **Matrix version history + rollback** — every publish snapshots the prior matrix to `iceberg/meta/scoring_matrix_history/{version}.json`; new `/scoring/matrix-versions` lists them and `/scoring/matrix-versions/{v}/restore?confirm=true` copies a historical matrix back. AUC reflects the rollback immediately; Wasm at edge keeps the embedded matrix until `deploy_wasm.sh` re-runs (deploy_hint surfaced).
- **Threshold enforcement (live blocking)** — operator commits a threshold, scorer reads it from `scoring_config` ConfigStore, emits `X-Edge-Score-Enforce: 1` when score≥threshold, the new `Session Scoring - Enforce` VCL snippet rejects those requests on the post-scoring restart. Effective at the edge within seconds. Confirm-dialog-gated PUT endpoint + LIVE warning chip in the slider UI. The response code defaults to 429 (Too Many Requests) and is operator-overridable per-service via a new `Enforce response code` selector (403 / 429 / 451 / 503; backend accepts any 4xx/5xx) — picks land via a focused `update_enforce_status_code` orchestrator that swaps only the enforce snippet (~5–10s end-to-end vs. the full enable_scoring flow). Audit-logged as `scoring_enforce_status_code_changed`.
- **URL exclusion regex override** — operator-tunable per-service regex for "which URLs bypass the scorer". Defaults to the built-in static-asset extension list; the new `ExcludeRegexCard` on the Session Scoring page accepts a custom regex (e.g. exclude `/healthz`, exclude entire path prefixes, scope scoring to specific traffic). The PUT endpoint validates input through three layers before any VCL ships: (1) input policy — length cap, no quote / control chars, must compile under Python's `re`; (2) [falco](https://github.com/ysugimoto/falco) static analysis on the assembled recv snippet (catches regex+VCL composition errors that slip past Python's compiler); (3) Fastly's own VCL compiler at activate time. A focused `update_recv_exclusion_regex` orchestrator clones the active version, swaps only the recv snippet, and activates — ~5–15s end-to-end vs. the full enable_scoring flow. Confirm-dialog-gated. Audit-logged as `scoring_exclude_regex_changed`. Falco shipped in the backend Docker image; production sets `SCORING_REQUIRE_FALCO=1` so a missing binary fails closed instead of degrading to input-policy-only.
- **AES key rotation** — `POST /scoring/rotate-key` mints a fresh 32-byte key, moves the prior to `previous_key_hex` (grace slot — Rust cookie codec falls back to it so in-flight cookies keep decoding through one rotation cycle).
- **Cookie lifecycle bounds** — `SESSION_IDLE_EXPIRE_S` (30 min) + `SESSION_HARD_CAP_S` (24h) in the Rust scorer mint a fresh sid when either threshold is exceeded. Stolen cookies can't replay beyond their window; long-running sessions stop biasing the L1 variance estimator.
- **Per-reason AUC breakdown UI** — `PerReasonAucCard` renders AUC split by which L1/L2 rule fired (cookie-missing, impossibly-fast, robotic-consistency, rare-transition, low-transition-prob).
- **Operator audit log** — new `scoring_audit` table + `/scoring/audit` endpoint records every scoring_enabled, scoring_disabled, threshold_committed/cleared/enforced, matrix_retrained/restored, key_rotated event with actor + timestamp + details. Per-host, never mirrored via state_sync.

### Reliability

- **Cron-progress reliability** — `end_progress` auto-emits `done` when the last event isn't terminal; `list_active_runs` triple-guards (last-event filter + 5-min staleness + DB-status cross-check via `get_cron_run_status`); `reap_zombie_runs` called from every cron-tick cleanup. Fixed a production incident where 382 stale "sync" entries piled up on the System Health card.
- **state_sync merge guards** — `import_admin_state` no longer overwrites scoring `custom_fields` with stale FOS payloads (root cause of a production data-loss incident); sibling fixes in `cli.handle_update_logs`, `provision.write_service_config`, and `api_service_log_fields_set` close every "remote-overwrites-code-managed-state" path.
- **Defense-in-depth** — `enable_scoring` rollback + `disable_scoring` final-save reload cfg right before writing to close the 30-120s race window where concurrent writers got clobbered.
- **Per-key in-flight collapse** in `_cached` so the dashboard's 8-card mount no longer queues queries behind one global lock.

### Performance

Structural:

- **Query connection pool** replaces per-request connection setup; eliminates the per-request connection initialisation cost on hot paths.
- **Hourly Top-N rollup pipeline** (`backend/core/rollups.py` + `scripts/backfill_rollups.py`) precomputes the dashboard's most-asked aggregates; cold-load dashboard scans drop from seconds to tens of ms.
- **Bounded cache primitive** (`backend/utils/bounded_cache.py`, 13-test `tests/utils/test_bounded_cache.py`) replaces several previously-unbounded dict caches across the request path (also referenced under Security → `_StaticAssetLimiter` and the analytics cache in `session_scoring._cached`).

Tuning:

- `security/top-bots` consolidated UA + NGWAF onto one temp table (was 2 independent Iceberg scans per dashboard mount).
- `dashboard/raw` uses `get_source_extent` for cached steady-state extent.
- `usage/prefill` cached-status fast path skips the analytical hop when the sync cron has populated it.
- `get_enriched_services` 60s TTL cache on the recursive cache-dir `scandir` (was 200-1500ms per `/api/bootstrap`).
- `loading.tsx` Suspense skeletons + dynamic imports (LabelsTab, ChoroplethMap) cut admin-page click lag.

### Cleanup

- Dropped dead `@daypicker/react` dep + dead `frontend/components/ui/calendar.tsx`.
- Collapsed 7-site `cleanup_progress + reap` boilerplate into `cleanup_progress_and_reap()` helper.
- Refactored `security.py`'s ad-hoc temp-table to use the existing `QueryRunner.temp_table()` context manager.
- Narrowed `get_cron_run_status` exception scope to `sqlite3.Error` with DEBUG log so future triage isn't flying blind.

### Security

Capability-focused hardening across the FastAPI backend, Fastly VCL, Next.js frontend, and Rust scorer. All changes deployed and verified.

- **Trust-boundary normalisation**:
  - uvicorn runs with `--proxy-headers --forwarded-allow-ips=127.0.0.1` so `request.client.host` is the real client IP via Caddy's authoritative XFF rewrite.
  - `is_request_remote()` reads `request.client.host` instead of the forgeable Host header; in-app leftmost-XFF parsing is gone.
  - Caddyfile gates `Fastly-Client-IP → X-Forwarded-For` rewrite on `remote_ip` matching Fastly edge ranges. Startup assertion on `TRUSTED_PROXY_IPS` / `UVICORN_FORWARDED_ALLOW_IPS` + integration test prevent silent regression.
  - Next.js `/admin` middleware gates on the Caddy-injected `X-Proxied-By-Caddy: true` marker instead of the forgeable Host header.
- **Destructive-op auth**:
  - `/api/provision/teardown` validates a caller-supplied Fastly token via `/tokens/self` for the `global` scope before any destructive op; never falls back to server-stored credentials. Frontend TeardownDialog prompts admin for the token.
  - `/api/provision/ngwaf-workspaces` token-gated (constant-time stored-key match OR validated `global`-scope token); NGWAF workspace mutation enforces analyst-session scope.
- **User-SQL safety**:
  - New `backend/utils/sql_validator.py` enforces a statement-type whitelist + recursive parse-tree walker with catalog blocklist (`pg_*` prefixes, `information_schema` / `pg_catalog` / `system` schemas, non-`main` catalogs) + function denylist (`read_csv` / `read_parquet` / `iceberg_scan` / `glob` / `lsdir` / `getenv` / `current_setting` / postgres / sqlite / mysql scanners) + fail-closed parse + audit logging + perf budget. Replaces a regex-based blocklist that missed `read_csv_auto`, `information_schema`, `INSTALL/LOAD`, and `getenv`.
  - `escape_sql_literal` helper applied at four ingest call sites; characterisation tests cover the PoC payload + multi-byte UTF-8 + backslash + empty + long-with-many-quotes.
  - `time_range` validated via `dateutil.isoparse` before SQL interpolation.
  - `get_con` / `get_meta_con` dropped the auto-query-param `read_only` flag.
- **VCL header & cache discipline**:
  - `vcl_recv` preamble unsets every internal `x-of-*` / `x-fos-edge-data` / `x-is-cluster-fetch` / `X-Edge-*` header on the inbound request.
  - Origin-metric VCL fields: numeric regex gates + `json.escape` on string values (log-injection).
  - VCL ua/referer keeps its `substr` cap.
  - Fastly `vcl_hash` now keys on the full `req.url` (path + query), not just `req.url.path` — closes cross-query cache poisoning. Auth `key` querystring is already stripped earlier so no secrets leak into cache keys.
- **Cross-tenant scope enforcement**:
  - `/api/alerts/*` and `/api/views/*` enforce analyst-session scope on every read and mutation; pre-flight scope check on PATCH / DELETE via new `get_alert_by_id` / `get_view_by_id` helpers so unauthorised mutations never land.
  - `/api/sources`, `/api/log-fields/catalog`, NGWAF workspace listing — analyst-scope filtering.
  - Cache-layer audit confirmed every per-tenant cache (`session_scoring._cached`, iceberg, bot_sources) includes `service_id` in the key.
- **Path-traversal cages**:
  - `/api/download` path traversal: `realpath` + `commonpath` cage.
  - Cache cleanup rejects bucket separators + `realpath` cage.
  - `service_id` alphanumeric/dash/underscore validation in path helpers.
- **Secret & data hygiene**:
  - `claim_token` TOCTOU → atomic UPDATE with rowcount check.
  - `share_db` quarantine narrowed to actual SQLite corruption signatures (was wiping the DB on transient `OperationalError`).
  - Email-enumeration timing equalised via dummy scrypt on miss.
  - `validate_session` re-syncs `pii_policy` / window / `service_ids` on every call so admin permission edits take effect immediately.
  - `_StaticAssetLimiter` bounded at 10 k tracked IPs.
  - `logging-settings/update` moved GET → POST/PATCH (CSRF).
  - `query_errors` decorator logs traceback server-side, never in the response body; sweep fixture asserts no `trace` key leaks from any route.
- **SSH host-key pinning**: `configs/ssh_known_hosts` pinned, source-controlled, and gitignore-excepted; tunnel manager refuses to start when the file is missing (fail-safe; no TOFU fallback).
- **Scorer signal tightening**: Python + Rust parity — `L1_SCORE_COOKIE_TAMPERED = 100` (was capped at 75 with missing/expired); `L1_ROBOTIC_DWELL_LOW_S 0.5 → 0.20` (closes the 0.20s–0.50s robotic-bot threshold gap). Tracked follow-up sliding-window mean (needs cookie-schema v3) — partial mitigations via `SESSION_IDLE_EXPIRE_S=30 min` + `SESSION_HARD_CAP_S=24h` + session-max scoring bound the practical attack window.

### Tests

- 3070 backend tests
- 65 scorer Rust tests (+8)
- 265 frontend vitest tests (+13)
- `make ci` green: lint + format + mypy + pytest + vcl-test + verify-deps + typecheck-frontend + test-frontend + osv.

### Infrastructure

- Backend Docker image: `python:3.12-slim-bullseye` → `python:3.12-slim-bookworm` (cuts CVE-laden Debian 11 base; remaining 13 high CVEs are deep-dependency / OpenSSL CVEs every major Python base inherits). Frontend image's api-schema stage bumped to match.
- Backend image now ships [`falco`](https://github.com/ysugimoto/falco) v2.3.0 (Fastly VCL static analyser) — required by the scoring-recv-snippet validator.
- **Secret scanning** — [`gitleaks`](https://github.com/gitleaks/gitleaks) v8.30.1 wired in three places: `.pre-commit-config.yaml` (blocks accidentally-staged credentials at commit time), `make secret-scan` Makefile target chained into `make ci`, and a dedicated step in `.github/workflows/ci.yml` (fails the build on any non-allowlisted finding). Configuration in `.gitleaks.toml` extends the built-in ruleset and adds path allowlists for tracked test fixtures, Rust lockfile checksums, the public SSH host key, and (for working-tree-only scans) the gitignored real-config / `.next/` / `data/system/` directories. Verified clean against the full branch history. Policy + suppression playbook documented in **AGENTS.md** §Secrets.
- **CDN cache-key hardening** — `backend/core/fastly/utils.py` `vcl_recv` now runs `querystring.filter_except` to drop all non-S3-API query parameters (caller-injected tracking params, marketing UTMs, session IDs) BEFORE the cache lookup, followed by `querystring.sort` to canonicalise the remaining param order. Composes with the `vcl_hash` fix: untrusted params can no longer fracture the cache OR leak the auth `key` into the cache key.
- Dependency freshness sweep on all four ecosystems:
  - **Python:** `aiohttp 3.13.5 → 3.14.0`, `cfn-lint 1.51.2 → 1.51.4`, `distlib 0.4.0 → 0.4.1`, `filelock 3.29.0 → 3.29.1`, `idna 3.17 → 3.18`, `joserfc 1.6.8 → 1.7.0`.
  - **Frontend:** `@tanstack/react-query 5.100.14 → 5.101.0` (+ devtools), `@types/react 19.2.15 → 19.2.16`, `react/react-dom` resolved to `19.2.7` via the existing `^19.2.5` range. `next` + `eslint-config-next` stay pinned at `16.2.6`.
  - **Rust:** `bitflags 2.11.1 → 2.12.1`.
  - **Deferred (major bumps reserved for 1.2):** TypeScript 5.9 → 6.0 (compiler-API breaking changes); Fastly Rust SDK 0.11 → 0.12 (Compute@Edge API changes); jsdom / eslint / vitest where we're already ahead of the npm "latest" tag.

### Known limitations

- Rate limiting at the edge is NOT included. The DDoS gate (`fastly.ddos_detected`) handles attack-scale traffic by bypassing Compute; sustained-low-rate abuse is left to the operator's existing WAF/NGWAF policies. A future rate-limiting feature is tracked separately.
- When a matrix is rolled back via the UI, the edge Wasm continues to use its embedded matrix until `scripts/scoring/deploy_wasm.sh` re-runs. The Restore endpoint returns a `deploy_hint` with the exact command. See `docs/session_scoring_runbook.md`.

## [1.0.0] - 2026-06-01

Initial public release. Self-hosted dashboard for searching, filtering, and visualizing request-level Fastly logs streamed to Fastly Object Storage.

### Highlights

- **Apache Iceberg data lake** in Fastly Object Storage — ACID-compliant log storage, safe for concurrent readers and writers, with automated compaction and snapshot expiration.
- **Automated provisioning** — guided wizard (and equivalent `backend/provision.py` CLI) creates the FOS bucket, scoped access key, CDN-fronting Fastly Delivery service, and the logging endpoint on your VCL service. Auto-rollback on failure.
- **Crash-safe ingestion** — buffered locally, atomically committed; interrupted imports never corrupt the table.
- **CDN-accelerated reads** — every FOS data read goes through a Fastly Delivery service for free egress and edge caching.
- **Multi-source support** — analyze logs from multiple Fastly services side by side, each with its own analytical engine and table.
- **Interactive dashboards** — traffic over time, global request map, top-N aggregations across every dimension, paginated raw-log viewer with click-to-filter.
- **Insights** — automated anomaly detection for error spikes, regional traffic surges, new IPs, WAF signal changes, cache efficiency collapses, and latency regressions.
- **Usage & Cost** — live storage breakdown, FOS Class A / B operation counts, period totals, and an interactive cost estimator pre-filled from your traffic stats.
- **Log-line accounting** — reconciles Fastly's authoritative `/stats/service/{id}` counter against locally-ingested rows bucket-by-bucket and surfaces sustained pipeline loss.
- **Configurable log fields** — thirteen built-in field groups (HTTP, network, geo, TLS, NGWAF, QUIC/HTTP3, origin metrics, etc.) plus arbitrary custom VCL fields with auto-generated Edge Data Capture snippets.
- **Alerts** — threshold-based, webhook-delivered, with optional comparison-period evaluation and per-status-code scope.
- **Two collaboration modes** — invite analysts to run an independent copy (durable JSON-config join with read-only FOS credentials), or share your running instance live via three sharing modes: SSH reverse tunnel via localhost.run, your own hostname, or your own public IP. Per-analyst passcode invites, optional IP allowlist, optional expiry, and instant single-invite or sever-all revoke. Per-mode trust-model trade-offs are documented in [SECURITY.md](SECURITY.md#live-dashboard-sharing--trust-model).
- **Field-size guard** — warns when your selected log fields approach Fastly's ~8 KB log-format limit.

See [docs/features.md](docs/features.md) for the full feature reference.

[3.0.0-rc3]: https://github.com/fastly/fastly-log-analytics/releases/tag/v3.0.0-rc3
[3.0.0-rc1]: https://github.com/fastly/fastly-log-analytics/releases/tag/v3.0.0-rc1
[3.0.0-beta4]: https://github.com/fastly/fastly-log-analytics/releases/tag/v3.0.0-beta4
[3.0.0-beta1]: https://github.com/fastly/fastly-log-analytics/releases/tag/v3.0.0-beta1
[2.4.1]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.4.1
[2.4.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.4.0
[2.3.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.3.0
[2.2.2]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.2.2
[2.2.1]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.2.1
[2.2.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.2.0
[2.1.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.1.0
[2.0.0-beta.2]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.0.0-beta.2
[2.0.0-beta.1]: https://github.com/fastly/fastly-log-analytics/releases/tag/v2.0.0-beta.1
[1.2.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/v1.2.0
[1.1.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/1.1.0
[1.0.0]: https://github.com/fastly/fastly-log-analytics/releases/tag/1.0.0
