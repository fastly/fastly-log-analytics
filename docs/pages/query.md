# SQL Query Pad (`/query`)

Read-only log explorer with two modes: a structured mode driven by the global filter bar with server-side column sorting, and a raw SQL mode with a schema sidebar.

Source: [`frontend/app/query/`](../../frontend/app/query/) (`page.tsx`, `_sections/QueryClient.tsx`, `QueryEditorSection.tsx`, `QueryToolbarAndResults.tsx`). The editor is CodeMirror with SQL highlighting.

## URL parameters

| Parameter | Meaning |
|---|---|
| `q` | SQL text; its presence switches the page to raw SQL mode. |
| `mode` | `raw` opens raw SQL mode; the mode toggle writes this back. |
| `start_time`, `end_time`, `filters` | Window and filters handed off from other pages (the Dashboard's "See Raw Logs" button). |

Raw mode starts with `SELECT * FROM logs LIMIT 100` (switching datasets updates to `SELECT * FROM <dataset> LIMIT 100`; toggling Structured -> Raw populates `structuredSql`). Query history is kept in browser storage.

## UI

- Toolbar: dataset selector (`logs`, `client_vitals`, `client_errors`), row-limit selector (up to 10,000), Explain toggle, preset queries, history, Run, CSV export (client-side from the loaded rows).
- Structured Explore (`StructuredMode` in [`QueryEditorSection.tsx`](../../frontend/app/query/_sections/QueryEditorSection.tsx)): click-to-filter facet sidebar (`status`, `method`, `cache`, `pop`, `country`), pipe transform bar (`where ... | stats ... | sort ...`) with **Run Pipe** (`POST /api/query/pipe`) and **Inspect SQL**, and sub-tabs for `logs`, `fields` (column presence and distinct counts), and `patterns` (`PatternsTab` backed by `POST /api/insights/patterns`).
- Schema sidebar (raw mode): calls `GET /api/schema` (`QueryClient.tsx`) and uses hardcoded `RUM_SCHEMAS` for `client_vitals` / `client_errors`; clicking a column inserts it.
- Results table is virtualised. On High-Scale, raw SQL results whose query omits `timestamp`/`event_timestamp` show an `Unbounded (all stored history)` badge in the results header. Errors render in a destructive alert. While the engine or a query is running the page shows reserved skeleton states.

## Roles

- **High-Scale:** Admin has full read-only SQL. Remote-share analysts (`POST /api/query`) have windows clamped, IPs masked server-side (`mask_ips`), and execute through a per-service least-privilege ClickHouse identity (`CLICKHOUSE_CONSOLE_SECRET`; 403 `console_unavailable_for_analysts` if unset — [runbook](../runbooks/high-scale-analyst-console.md)). Both masked and unmasked sessions can query the auxiliary `slo_burn_5m` / `slo_burn_hourly` rollups through that identity's per-service views. `archive_logs` (server-scoped `s3()` over up to 100 live PostgreSQL `high_scale_archive_manifests`) is admin-only: analyst SQL that mentions it gets 403 `console_unavailable_for_analysts`, and analysts' presets and schema omit it.
- **Cloud Serverless:** `admin`, `analyst`, and `analyst_masked` execute `POST /api/query` locally in DuckDB-WASM. Compute denies raw `/api/file` to `analyst_masked`, while [`frontend/lib/cloud-engine/query.ts`](../../frontend/lib/cloud-engine/query.ts) masks/excludes client and stable-session identifier columns using `WITH` CTE shadowing for `analyst_masked` and scrubs sensitive values from error text.

## Backend & Cloud Differences

High-Scale routes are in [`backend/routers/query.py`](../../backend/routers/query.py); models in [`backend/models/analytics/dashboard.py`](../../backend/models/analytics/dashboard.py).

- `POST /api/query` (`QueryRequest`: `sql`, `dataset`, `max_rows` 1 to 10,000 default 500, `explain`, `start_time`, `end_time`) returns `QueryResponse` (`columns`, `data`, `row_count`, `total_rows`, `truncated`, `elapsed_ms`, `explain_plan`). Empty SQL is 400 `empty_sql`. On High-Scale, `start_time` and `end_time` pass through `ctx.clamp(req.start_time, req.end_time)` and constrain `additional_table_filters` (`event_timestamp` / `window_start`) when provided.
- `POST /api/query/pipe` (`PipeQueryRequest`: `pipe`, `dataset`, `max_rows` 1 to 10,000 default 500, `explain`, `start_time`, `end_time`) returns `QueryResponse` with the same `ctx.clamp` window binding. Compiles pipe syntax via `compile_pipe_to_clickhouse_sql` ([`backend/high_scale/pipe_compiler.py`](../../backend/high_scale/pipe_compiler.py)) on High-Scale and `compilePipeToDuckDBSql` ([`frontend/lib/pipe-compiler/`](../../frontend/lib/pipe-compiler/)) on Cloud; empty pipe is `400 empty_pipe` / invalid syntax is `400 invalid_pipe`.
- `GET /api/schema` (`bootstrap.py`) and `GET /api/presets` (curated `PresetQuery` list) support the page (the legacy `/api/query/schema/{service_id}` High-Scale route and `PinToCasebookButton` were removed).

Validation ([`backend/core/sql_validator.py`](../../backend/core/sql_validator.py), `validate_user_sql`) parses the statement AST allowing only `SELECT` and set operations (403 `sql_not_permitted` on reject) and executes against **ClickHouse** with server-enforced `additional_table_filters`. On **Cloud**, `frontend/lib/cloud-engine/query.ts` validates and runs **DuckDB SQL** in DuckDB-WASM (aliasing `logs` -> `requests` with normalized columns including `sample_prob`, `trace_id`, `span_id`, and `client_ip`, `validateUserSql`, `MAX_QUERY_ROWS`, `ctx.since` scoping).

## Cloud

The selected service and time window travel alongside SQL as file-loading scope;
explicit request bounds take precedence. Structured queries use half-open
`[start, end)` bounds. Raw SQL keeps its own predicates: Cloud does not rewrite
the user's comparison operators or inject a time condition, apart from the
newest-window scope described below. Discovery
conservatively includes the upper-endpoint file and rounds outward to native
second precision; SQL still decides which loaded rows match.

SQL reads complete normalized views over cached Parquet bytes, rather than
full-width decoded copies. The selected service, file versions and loaded range
stay bound to that read. Range replacement or backend recovery invalidates an old
read instead of letting it query a newer or empty dataset. A failed query is not
automatically replayed by the engine.

Request queries load only the columns the SQL reads. Cloud finds them from the
statement's names and confirms the set with DuckDB's binder against empty tables
of the same schema, custom fields included. `SELECT *`, whole-row references and
anything the check can't confirm load every column. Projected bytes are measured
from Parquet footers and count against the same 256-file and 64 MiB limits.

Row-limited queries load the newest hour of the range first and widen it four
times per step, up to the full range, only while the result has fewer rows than
the limit. This applies to a plain single-table `SELECT` with no ordering,
grouping, aggregate, `DISTINCT`, window or join, and to the same shape ordered by
`timestamp DESC`. For the ordered form Cloud reads every file overlapping the
window and restricts the table to rows at or after the window start, so the
newest rows match a full-range query. Other queries load the full range with
projection. Client vitals and errors still load whole files.

When the needed bytes or files still exceed the limit, the 413 response names the
needed and allowed size and asks for a shorter range or fewer columns.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "raw scan" is a DuckDB-WASM read of Parquet under the browser scan limit (64 MiB, 256 files). Over-limit SQL/pipe queries return `413` with the needed and allowed size rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| SQL editor (structured or raw SQL) | `POST /api/query` (`QueryClient.tsx`, a mutation with no client cache). UI row limit defaults to 100; options up to 10,000 | Row-level results or whatever the SQL aggregates | `backend/routers/query.py`: runs the SQL against the tables it names; `ctx.clamp(req.start_time, req.end_time)` binds `start_time`/`end_time` into `additional_table_filters` when provided (and clamps to the invite window for analysts) | Raw scan planned by `planCloudQueryScan` (`query.ts`): only the columns the SQL needs. A plain `SELECT ... LIMIT` loads the newest hour first and widens 4x until the result is full | Structured mode embeds the page filters in the generated SQL. Over the limit: `413` with the needed and allowed size; not narrowed |
| Pipe query | `POST /api/query/pipe` | Same | Compiled to ClickHouse SQL (`compile_pipe_to_clickhouse_sql`), then the same executor with `ctx.clamp(req.start_time, req.end_time)` | Compiled to DuckDB SQL (`compilePipeToDuckDBSql`), then the same plan | Same |
| Patterns tab | `POST /api/insights/patterns`, sent with window and baseline hours only (`PatternsTab.tsx`); it does not use the page's time range | Per URL, counts in the window and baseline, with sample request IDs; clustered in the browser | `backend/repositories/patterns.py`: `request_facts`, top 50,000 URLs ordered by `count() DESC` (`capped: true` at 50,000) | Raw scan (or chunked scan-and-merge), top 50,000 URLs ordered by `COUNT(*) DESC` (`capped: true` at 50,000) | No filters are sent; `PatternsTab` renders an amber notice banner when `capped` is true |
| Schema sidebar | `GET /api/schema`; shares its cache entry with the Logs schema tab | Column list | Bootstrap schema handler | Built from the field catalog and service settings; no Parquet read | Not applicable |
| Presets | `GET /api/presets` | Saved query presets | Presets handler | `getQueryPresets` | Not applicable |
| Facets and fields sub-tab | None: computed in the browser from the loaded rows | Top 5 values per field over the rows shown | Not applicable | Not applicable | Not applicable |

## Tests

- Backend: [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/security/test_no_raw_exception_in_responses.py`](../../tests/security/test_no_raw_exception_in_responses.py), [`tests/high_scale/test_query_service.py`](../../tests/high_scale/test_query_service.py)
- E2E: `SQL Query Pad Page Contract` in [`frontend/e2e/pages/core-analytics-pages.spec.ts`](../../frontend/e2e/pages/core-analytics-pages.spec.ts) (schema reflection, valid query, rejected `DROP TABLE`, CSV export, `?mode=raw` round trip)
