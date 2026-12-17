# Traps & Gotchas

Extracted from [AGENTS.md](../../AGENTS.md) so the root reference stays untruncated. Trap numbers (`#1`–`#56`) are stable identifiers cited by code comments and docs; gaps in the numbering are removed entries.

### 1. `openapi-fetch` semantics
The global middleware throws on 4xx/5xx. Handle with try/catch or TanStack Query's `isError`; extract the message with `r.error?.detail?.error || r.error?.error`.

### 2. Python `UnboundLocalError` from conditional imports
An `import x` anywhere in a function makes `x` local for the whole function; any earlier use raises `UnboundLocalError`. Keep imports at module level or at the very top of the function.

### 3. Falsy empty list in `or` chains
```python
# WRONG: data["data"] == [] falls through despite the key existing
raw = data.get("data") or data.get("workspaces") or []
# RIGHT:
raw = data.get("data") if "data" in data else data.get("workspaces", [])
```
(NGWAF workspace listing: `GET /api/provision/ngwaf-workspaces`, response key `"data"`.)

### 4. `_safe_table()` is mandatory
All SQL table/view names derived from user-controlled values (service IDs, field names) go through `_safe_table_name()` / `_safe_table()` ([backend/core/fos_client.py](../../backend/core/fos_client.py) and `backend/repositories/utils/response_shaping/`). Never interpolate into SQL. Other bare identifiers use `require_safe_ident`; string literals use `escape_sql_literal`; filter values use parameters.

### 6. Configs are keyed by LOGGING service ID, not CDN service ID
`service_configs.service_id = logging_service_id`. When looking up a stored API key, use the logging service ID; `cdn_service_id` is a different Fastly service.

### 7. APScheduler "config not found, skipping" during teardown is normal
A job fired after its config was deleted; the next `reload()` evicts the stale job.

### 8. Ruff format must pass
`make ci` fails `format-check` on unformatted files.

### 9. OpenAPI types must be regenerated after backend schema changes
`make gen-types` (or `cd frontend && npm run gen:types`). `make ci` does it automatically; running `tsc` by hand does not.

### 11. All configs are schema v2
`lf = cfg.get("log_fields") or {"schema_version": 2, "custom_fields": []}` — always.

### 12. NGWAF bot cache lives in PostgreSQL
`ngwaf_bots` is stored in Postgres (`pg_schema.py`) and populated by `_run_ngwaf_bot_sync` ([backend/cron/jobs/metadata.py](../../backend/cron/jobs/metadata.py)), providing verified-bot enrichment for ClickHouse security readers.

### 13. Next.js startup crash on restricted macOS
`ERR_SYSTEM_ERROR: uv_interface_addresses returned Unknown system error 1` on some hardened systems. The `dev` script in `frontend/package.json` binds `-H 127.0.0.1` to bypass interface enumeration. Don't drop the flag.

### 14. VCL regex right-hand side must be a string literal
The RHS of `~` / `!~` must be a literal — no variables or concatenation. Use `regsub()` / `regsuball()` for dynamic logic.

### 15. Operational metadata lives in PostgreSQL 16
Alerts, views, audit, cron history, ingested-file dedup, ASN names, source registration, slow-query history, usage telemetry, live share, the NGWAF bot cache, and the ingest control plane live in Postgres via `METADATA_DSN` ([ADR-22](../adr/22-postgres-only-metadata.md)). Read/write through [backend/core/metadata/](../../backend/core/metadata/) (`from backend.core import metadata as metadata_db` resolves through the package's `_ShimModule`) and [backend/high_scale/postgres_control/](../../backend/high_scale/postgres_control/). MVCC means background cron writers never block readers or cause file-lock deadlocks.

### 17. MSW + openapi-fetch ordering — `server.listen()` must run at module load
`openapi-fetch` captures `globalThis.fetch` at `createClient` time and `frontend/lib/api.ts` creates its client at module load, so MSW's `server.listen()` must execute at the top of `vitest.setup.ts`, **not inside `beforeAll`**. Otherwise the captured fetch is the unpatched original and tests silently bypass MSW (symptom: handlers never fire, requests hit real loopback).

### 18. `@testing-library/react` auto-cleanup is OFF when `globals: false`
`vitest.config.ts` sets `globals: false`, so RTL registers no `afterEach(cleanup)`; `vitest.setup.ts` has an explicit one. Without it, earlier components stay mounted and pollute `screen.getBy*` (input values accumulate).

### 19. `extractApiError` Error-instance trap
`Error.message` is non-enumerable, so `JSON.stringify(new Error('boom'))` is `"{}"`. `extractApiError` in `frontend/lib/api.ts` early-returns `error.message` for `instanceof Error`; keep that check first.

### 20. `RemoteAccessMiddleware` blocks admin routes over the live-share tunnel
The tunnel exposes the same FastAPI app to the internet. The middleware classifies by `Host` and blocks remote requests to admin paths, including `/api/admin/share/*`. Register analyst-reachable endpoints under `/api/share/*` or update `_is_blocked_path()`. Don't remove the `testclient`/`testserver` allow-list entries; they let pytest hit admin routes.

### 23. SSR upstream fetch must use `node:http`, not `fetch()`
See rule 1 of [frontend/docs/routing.md](../../frontend/docs/routing.md#ssr-bootstrap-pre-fetch--hydration-invariants). `fetch()` rewrites `Host`, the backend classifies the request as admin-from-loopback, and the full admin bootstrap dehydrates into anonymous public HTML. Copy the `rawRequest` pattern in `apiSsrProxy.ts`.

### 27. System-managed custom fields must be re-asserted on every `log_fields` write
Session scoring and CMCD each inject a canonical set of `log_fields.custom_fields` from code; `_is_system_field` ([backend/core/catalog.py](../../backend/core/catalog.py)) hides them from the user-editable list, so any writer persisting `log_fields` from a list it didn't author omits them: the UI round-trip, an admin-state pull, or a provisioning reconcile built from groups alone. The omission isn't cosmetic — `reconcile_vcl_state` regenerates the Fastly log format from the persisted config, so a dropped field leaves its extraction VCL running while nothing writes its output; the column then ingests empty string (not NULL), the feature's `available` probe still passes because the schema column exists, and the page renders zeros with no error. Route every such write through `reconcile_system_custom_fields` / `reconcile_cfg_system_custom_fields` ([backend/provision/cmcd_fields.py](../../backend/provision/cmcd_fields.py)) and key it on the **current** feature state (`system_feature_flags`), never on a state transition: a reconcile that says nothing about the feature must still re-assert its fields, and a disable must strip them. **A third system-managed feature adds its flag to `system_feature_flags`; do not add another re-injection block.**

### 29. Feature extraction VCL must be emitted BEFORE field capture
Generated `vcl_recv` has two related blocks: **extraction** parses a source into `req.http.x-<feature>:*`, and **capture** promotes it into `req.http.x-fos-edge-data:<field>`, which the log format reads. If capture is emitted first it copies empty strings and extraction runs too late. The failure is silent everywhere you'd look: the VCL is valid and `validate` passes; the schema columns exist so the feature's `available` probe is true and the page shows zeros instead of "not enabled"; and the extraction itself genuinely works, so an edge cache-key probe proves CMCD is handled while saying nothing about whether the value reached the log line. Both generators (`generate_capture_vcl` in `fastly_api.py` and the consolidated snippet in `declarative/vcl_builder.py`) must order extraction before capture; a feature that extracts into a `req.http.x-*` header for logging needs ordering coverage in the VCL tests.

### 30. The log-line budget silently truncates late custom fields
`generate_log_format` tracks an aggregate `budget` (`FASTLY_LOG_LINE_DELIVER_MAX`) and clamps each variable-length field to what's left (`cf_limit = max(0, min(cf_limit, budget))`), allocated greedily in `custom_fields` order. Once the budget is dry, later fields get `substr(x, 0, 0)` and log null with no warning (e.g. a 36-char UUID squeezed to 26 chars, breaking session joins). Values logged before the squeeze are full length, so one column can hold mixed lengths, which reads like a client quirk. `byte_limit` only lowers a cap, can't create budget, and shifting allocation can zero other fields. Inspect the real generated format (`generate_log_format(cfg)`; grep for `substr(..., 0, 0)` and per-field caps). The real levers are fewer enabled groups/custom fields or a higher line budget, which trade against Fastly silently dropping over-long lines.

### 31. Teardown: dereference before delete, and ENUMERATE what you remove
Teardown touches a service the customer still serves traffic from, so ordering is a correctness property: **every step that strips VCL from the customer's service must complete before any step that deletes a service that VCL points at**, or their active version routes to a deleted host. Order in `perform_teardown`: scoring VCL strip + Compute delete → logging endpoint and all owned VCL off the customer service → FOS keys → FOS bucket → analytics-owned CDN service last.
- **Never delete by guessed name.** Blind DELETEs of hardcoded snippet names that swallow 404s report success while leaving the capture VCL live. GET the list and delete what you can attribute, narrowly: the `Fastly Log Analytics` prefix plus the canonical `scoring_snippet_names()` / `cmcd_snippet_names()` / RUM sets. Do **not** prefix-match `Session ` — a customer's `Session Tracking - *` snippets sit beside our `Session Scoring - *` ones.
- **Reconcile follows the same rule for logging endpoints.** `reconcile_vcl_state` diffs only the logging endpoints (native `fos` or legacy `s3`) `_is_managed_endpoint` attributes to this install (the configured request and RUM endpoint names plus the legacy defaults `Fastly Log Analytics`, `Fastly Object Storage Logs`, `Fastly RUM Logs`, `Fastly RUM Object Storage Logs`), and `_apply_diff` skips any other name. A customer's own endpoint or a Cloud install's endpoint on the same service is never updated or removed. A rename from one custom name to another leaves the old endpoint in place. Deletes go through each endpoint's live type (`current_endpoints` into `_apply_diff`; `list_log_endpoints` in teardown).
- **No best-effort dereference followed by unconditional delete.** If the VCL strip fails, abort and leave the Compute service in place: an orphaned Compute service is cheap and re-deletable, a dangling backend on live traffic is an incident (Fastly 500s on these calls are real).
- **Never label a destructive log line with a name you didn't resolve from the thing being deleted;** log the id alongside every delete.
Cover ordering changes with the provisioning/teardown tests in `tests/provision/`.

### 37. Map prewarming must configure the worker before constructing any map
MapLibre shares its worker pool across map instances, and `MapPrewarm` can run before any visible map module, so it must call `setWorkerUrl('/maplibre-gl-worker.mjs')` immediately after its lazy import and before constructing a map. Otherwise it creates a worker with an empty URL, the browser fetches the page HTML as a module, fails MIME checking, and every later map inherits the broken pool. Configuring the visible map later does not repair workers already created. An attached canvas is not proof a map works (the 1 px prewarm canvas exists even with no geometry loaded); map E2E tests must supply country data and require rendered `countries` features on the full-size map.

### 38. NGWAF dashboard cards require a configured workspace
`bootstrap.ngwaf_configured` is the active service's attachment flag, available to admin and analyst without exposing the workspace id. `useDashboardCards` excludes NGWAF Verified Bots and NGWAF Signals from the available card list when it is false. Virtual fields must not bypass this gate: persisted card selections, "Show all" or leftover WAF log fields do not establish NGWAF is configured. The header counts only available selected cards; saved preferences stay intact when switching to a service where NGWAF is configured.

### 39. Header freshness is request-event time, not a log-file timestamp
The REQUEST header uses `request.latest_log_at`, the request table's event-time extent. A raw object's filename timestamp belongs in `latest_ingested_file_at` / `latest_available_file_at` and must never overwrite that extent in a cached status overlay, or REST and SSE report an older request than `log-extents` and the header falsely looks stalled. Bootstrap cache hits and misses must preserve the same meaning. Use the current snapshot's request metrics, falling back to the flat extent only when the request group is absent; keep RUM separate. Explicit nulls clear metrics; omitted fields in a partial SSE update retain prior values. Never take the max of old and new timestamps: a reset or replacement can legitimately move the extent backward. `request_metrics_observer` (started in `backend/core/lifespan.py`, implemented in `request_telemetry/tracker.py`) owns a single backend reconciliation loop — observe the durable serving view, persist, publish changed status via SSE — waiting 15 s after each completed pass. It is serving work, stays enabled with development ingest crons paused, and never starts an ingest writer.

### 40. METRICS-group catalog fields have no real column
`LOG_FIELD_CATALOG` entries in the `METRICS` group (`requests`, `hit_rate`, `5xx`, `4xx`, `p50_latency`, `p95_latency`, `p99_latency`, `throughput`, `req_size`, `ttfb_ms`) have `vcl=None`: chart-metric-only synthetic concepts, never an ingested column (`LogField.is_derived`). Derive the exclusion from the registry (`{f.code for f in in_group(Group.METRICS)}`), never a hand-maintained list, whenever iterating catalog fields to build per-field SQL projections.

### 41. Incremental ingest must attempt one batch after an expensive LIST
The `log_discovery` budget covers both FOS discovery and batch claiming/processing. On a high-object-count bucket the four-hour incremental lookback can consume the whole 240 s budget before the first batch; checking `max_seconds` before the first batch then stalls permanently (every tick lists the same backlog, processes zero files, reports "No new log files found"). Always allow the first bounded batch to run, then enforce the limit before subsequent batches.

### 43. Request lag comes from serial work on the ingest tick, not the poll interval
The freshness SLA is 10–20 s. Serial per-object processing (FOS GET/PUT, ~15 Postgres control transitions, ~7 ClickHouse publish+verify pairs) starves ingest. The page-batched pipeline instead (1) ingests pages of objects (`HIGH_SCALE_MAX_BATCH_OBJECTS`, default 10 on lightweight workers, up to 50–100), decoding concurrently in Arrow memory and writing one merged archive Parquet per page to amortize the FOS PUT; (2) registers one `ArchiveManifest` (`batch_{manifest_id}`) per page with member source keys, SHA-256 digests and per-source replay offsets, so replay and retention stay granular per source; (3) collapses control traffic into batch transactions (`claim_sources_batch`, a batch-manifest put, publish marking, `acknowledge_sources_batch`) with bulk ClickHouse inserts verified in one pending→visible gate; (4) partitions sources by key hash under a single owner epoch, so replicas claim exclusive ranges without contending. Page objects run on a bounded thread pool (`HIGH_SCALE_OBJECT_CONCURRENCY`, default 4) with pooled Postgres connections; size worker counts against Postgres `max_connections`.

### 44. RUM and request ingest must share the parse, quarantine, and deletion contract
RUM ingest (`rum_discovery` / `ingest_controller`) must follow the same contract as request ingest: (1) discovery uses bounded incremental minute prefixes (`rum_minute_list_prefix`) with `StartAfter` bounds, never a full `raw/rum/` scan per tick (which burns CPU and starves request discovery); (2) raw objects are deleted after archive verification under `resolve_raw_delete_after`, excluding unreadable objects and objects whose quarantine capture failed; (3) one shared parser (`_parse_rum_beacon_file` / `_parse_rum_line`) and quarantine flow, so rows missing timestamps are quarantined with exact bytes via `_quarantine_rum_corrupt_lines` ([backend/core/rum_ingest.py](../../backend/core/rum_ingest.py)), never silently dropped; (4) the `max_seconds` budget with the first batch always allowed ([Trap #41](#41-incremental-ingest-must-attempt-one-batch-after-an-expensive-list)).

### 45. Never return a busy Postgres connection to the pool from another thread
`close_all_pg_connections()` drains every tracked thread connection (teardown, shutdown). Handing a libpq connection back to the pool while its owner has a statement in flight frees it under the running query (segfault or cut-off). Each `PgConnectionWrapper` carries a `_busy` `RLock` held for the duration of `execute`; the drain takes it with `acquire(blocking=False)` and **skips** (leaves tracked) any connection it can't take. Never `putconn` / `_return_to_pool_once` a connection you don't own without taking `_busy` non-blocking first; never block on `_busy` from the drain path (a hung query would hang shutdown); an ending thread calls `release_pg_thread_connection()` for its own connection. The `_checked_out` WeakSet must not become a strong list (it would pin dead threads' connections until the pool times out).

### 46. Gate non-SSR-seeded store/query state on `useMounted()` in route chunks (React #418)
In the App Router, the root layout (`StoreHydrator`, `useBootstrap`, admin SSE) mounts and runs effects before late-loaded route chunks hydrate. In that gap `useServiceStore.activeServiceId` (null during SSR without a `?service=` param) is set and fast local queries/SSE can populate caches before the route's first client render. A route component that reads `activeServiceId` or non-SSR-seeded query data directly in its first render renders populated DOM where SSR rendered `null`/a skeleton, producing `Minified React error #418`. Gate those reads on `const mounted = useMounted()` so the first client pass matches SSR byte for byte. Clock-derived chart labels (`Date.now()`) need the same gate, since a second can pass between server render and hydration — including in screen-reader tables even when the chart itself is client-only.

### 48. A shared `raw/rum/` object belongs to one domain but carries both
`rum_vitals` and `rum_errors` discovery both list `raw/rum/`, and the source ledger is `UNIQUE(service_id, object_key)`, so the first domain to see an object claims it. Decoding only the claimed domain silently drops the sibling's rows, and the raw object is then deleted. `ingest_controller` therefore decodes the sibling domain from the same payload, keeps only rows passing `row_matches_serving_domain`, and publishes them under `build_batch_id_from_manifest_id(f"{manifest_id}:{sibling}")` before the source is acknowledged; sibling rows are not counted, archived or dead-lettered as the claimed domain's rows. Don't "fix" this with separate ledger rows per domain or cursor resets. Regression: `test_rum_errors_claim_also_publishes_sibling_vitals_from_the_shared_object` (`tests/high_scale/test_ingest_controller.py`).
- **An error-owned archive is not an error-only archive.** Inspect exact `sources_json` slices and deduplicate expanded copies of each `raw_json` by source version and original line ordinal before diagnosing loss; empty `error_message` rows can be genuine vitals. Faro's exception discriminator is authoritative, not the envelope's metric fields or query string; `_rum_kind` prevents an exception from becoming a false vital. Message-less exceptions keep `Unknown error`; flat errors need an actual discriminator (stack, file or exception kind). Invalid metrics and flat records with neither kind are dead-lettered with their original bytes; sibling rejections are counted separately. Custom Faro events project as `event_<name>=1.0`, and navigation attributes/measurements can expand to multiple metrics, so input-event counts don't prove valid-vital counts.
- **Historical repair:** a recovery tool must default to a read-only dry run for exactly one unambiguous terminal manifest, reconstruct both domains from retained original lines, check physical facts across all batch ids and visible publication receipts (including semantic equivalents with changed event ids), and block apply on hidden, duplicate, conflicting, expired or unprovable identities. Require an explicit plan-digest approval before apply; serialize repairs and hold the terminal-source/current-owner fence throughout. Generation is the manifest's **owner epoch**, not its archive epoch. Stable missing-set batch ids plus pre/post identity checks make retries safe beyond ClickHouse's block-dedup window. Never substitute a generic rebuild, blind replay, cursor reset or source-ledger edit; see the capacity runbook.

### 51. Field-picker reservoir samples have no request scope
`top_values.json` is an unbounded reservoir sample. `get_field_values` may use it only with no search, time bounds or active filters; scoped suggestions query the scoped data, keeping the own-field filter exclusion.

### 53. Dashboard component cache keys must preserve exact window bounds
Dashboard aggregate and top-bot cache keys retain seconds and fractions in both bounds; minute-truncating explicit bounds lets different event windows reuse each other's results even when the SQL is correctly scoped. Relative-window quantization belongs to request-window resolution, not the component cache key. Identical-window hits, TTL and ingest invalidation are unchanged.

### 54. RUM fetch flushes must survive document dismissal
The generated tracker unrolls queued Faro events into empty-body POSTs, and its fetch path needs `keepalive: true` (see [backend/provision/rum_assets.py](../../backend/provision/rum_assets.py)); otherwise navigation can cancel the old document's requests before they reach the server, and can leave Chromium Fetch interception ids invalid, failing a guarded browser capture without an origin rejection. Keep disposable-analyst origin guards fail-closed — don't ignore cancelled interception commands. Both fetch- and XHR-triggered flushes must retain keepalive; the native `sendBeacon` path is separate.

### 56. Single-host deploys: host bind-mounts must be owned `1000:1000`
Production runs `docker-compose.yml` plus `docker-compose.prod.yml` ([docs/deploy/](../deploy/)); omitting the prod overlay silently drops `network_mode: host`, loopback-only binds and the anti-XFF-spoofing hardening (`TRUSTED_PROXY_IPS`, `REQUIRE_PROXY_HEADERS`) while the stack still comes up. The backend image runs as `app` (UID/GID 1000) and the Dockerfile chowns the in-image paths, but nothing enforces ownership of the **host-side** bind-mount sources (`data/`, `configs/`). If those drift to another UID:GID the container starts and then crash-loops on its first write with `PermissionError`, possibly long after the change. Before restarting containers verify `stat -c '%u:%g' data configs` (Linux) or `stat -f '%u:%g' data configs` (macOS) reads `1000:1000`.
