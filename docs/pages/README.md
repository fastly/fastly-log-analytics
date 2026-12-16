# Page Specifications (`docs/pages/`)

One document per route. Each describes what the page shows, High-Scale vs Cloud Serverless edition behavior, the backend/browser APIs it calls, who can use it, and the tests that cover it. For system design see [ARCHITECTURE.md](../ARCHITECTURE.md) and [AGENTS.md](../../AGENTS.md); background jobs are in [docs/cron](../cron/README.md) (High-Scale) and [docs/cloud/crons](../cloud/crons/README.md) (Cloud Serverless).

## Pages

| Route | Edition | Spec | Focus |
|---|---|---|---|
| `/` | Both | [dashboard.md](dashboard.md) | Redirects to `/dashboard` |
| `/dashboard` | Both | [dashboard.md](dashboard.md) | Traffic chart, country map, Top-N cards, global filters |
| `/origin` | Both | [origin.md](origin.md) | Origin latency, errors, status codes, slow URLs, per-IP health |
| `/performance` | Both | [performance.md](performance.md) | Latency waterfall, slowest URLs and networks, cache TTL, origin vs edge |
| `/security` | Both | [security.md](security.md) | Bots, TLS fingerprints, header anomalies, proxy watchdog |
| `/network` | Both | [network.md](network.md) | ASN and PoP health, transport metrics, RTT breakdowns, shielding |
| `/insights` | Both | [insights.md](insights.md) | Both editions implement all 51 detectors in five categories. Thresholds differ for `origin_latency_spike`. |
| `/streaming` | Both | [streaming.md](streaming.md) | CMCD video quality across all viewers |
| `/rum` | Both | [rum.md](rum.md) | Core Web Vitals, JS errors, environments, live events |
| `/sessions` | Both | [sessions.md](sessions.md) | Reconstructed request sessions, flagging, inspector |
| `/sessions/detail` | Both | [sessions.md#request-trace](sessions.md#request-trace-sessionsdetail) | Standalone non-media session request trace (`?token=...`) |
| `/sessions/stream` | Both | [sessions-stream.md](sessions-stream.md) | Per-session video QoE |
| `/fastly-value` | Both | [fastly-value.md](fastly-value.md) | Offload, cache, bandwidth, threats, Image Optimizer |
| `/assets-shield` | Both | [assets-shield.md](assets-shield.md) | Cache and compression by asset type |
| `/query` | Both | [query.md](query.md) | Read-only SQL pad (ClickHouse or DuckDB-WASM) and structured log browser |
| `/logs` | Both | [logs.md](logs.md) | Data management: crons, audit, ingestion, archive storage, schema |
| `/alerts` | High-Scale only | [alerts.md](alerts.md) | Alert rules and notifications |
| `/usage` | Both | [usage-and-cost.md](usage-and-cost.md) | Storage and API usage, cost estimator |
| `/cache` | Both *(Cloud functional)* | [browser-cache.md](browser-cache.md) | Cloud browser Parquet/OPFS/CacheStorage usage and clear controls |
| `/control-room` | Both | [control-room.md](control-room.md) | Real-time metrics, recent errors, and WAF signal correlation |
| `/high-scale/request-facts` | High-Scale only | [high-scale-request-facts.md](high-scale-request-facts.md) | Paged request-fact explorer |
| `/share-login` | Both | [share-login.md](share-login.md) | High-Scale analyst sign-in / Cloud WebAuthn passkeys |
| `/share-login/acknowledge` | High-Scale only (terms gate) | [share-login.md](share-login.md) | Analysts accept pending terms of access. Cloud exports the route but doesn't use it for passkey sign-in. |
| `/how-it-works` | Both | [how-it-works.md](how-it-works.md) | Public explainer of the Cloud or High-Scale install |
| `/admin` | Both | [admin/overview.md](admin/overview.md) | Status cards, services, health, quarantine, settings |
| `/admin/queries` | High-Scale only | [admin/queries.md](admin/queries.md) | Live query monitor |
| `/admin/queue` | High-Scale only | [admin/queue.md](admin/queue.md) | Ingest ledger, schedules |
| `/admin/usage-log` | Both | [admin/usage-log.md](admin/usage-log.md) | Per-operation FOS and CDN ledger |
| `/admin/rum` | Both | [admin/rum.md](admin/rum.md) | RUM enablement and settings |
| `/admin/session-scoring` | Both | [admin/session-scoring.md](admin/session-scoring.md) | Edge session scoring console & DuckDB retraining |
| `/admin/share` | Both | [admin/share.md](admin/share.md) | High-Scale remote share invites OR Cloud WebAuthn passkeys & users |
| `/admin/clickhouse` | High-Scale only | [admin/clickhouse.md](admin/clickhouse.md) | ClickHouse status and bounded replay |

## Conventions shared by the pages

**Layout and state.** Analytics pages are built on `ReportLayout` ([`frontend/components/ReportLayout.tsx`](../../frontend/components/ReportLayout.tsx)), which provides the service selector, time range, filter bar, saved views and compare mode; navigation arrays and Cloud pruning live in [`frontend/components/AppLayoutChrome.tsx`](../../frontend/components/AppLayoutChrome.tsx) and enforcement/redirects live in [`frontend/components/AppLayout.tsx`](../../frontend/components/AppLayout.tsx). Global state lives in [`frontend/stores/filterStore.ts`](../../frontend/stores/filterStore.ts) (filters, time range, compare, edge-only) and the service store; per-page hooks are in [`frontend/hooks/`](../../frontend/hooks/). Multi-panel pages fetch one composite endpoint (for example `POST /api/dashboard/bundle`, `POST /api/origin/aggregates`, `POST /api/network/bundle`) instead of one request per panel. Casebooks (`/casebooks`, `/api/casebooks/*`) have been removed across both editions.

**Time range.** The default window is the last 24 hours. A service with less history uses its full extent (`isAutoRange`). Requests can carry a relative `range_token` plus an `anchor`; the server resolves the window from them (`backend/utils/time_window.py`) and clamps it to the caller's ceiling. Real-time pages (`/control-room`, `/sessions/stream`) use their own windows.

**Loading.** Almost every route has a `loading.tsx` (the exceptions are `/cache`, `/how-it-works`, and `/sessions/detail`, which renders an inline `<Suspense>` `<Loading />` fallback). Cards reserve their height and show a per-panel loading message; refetches dim existing content rather than replacing it with a skeleton. On High-Scale, routes whose default first-paint query key is deterministic on the server (`/origin`, `/performance`, `/security`, `/insights`, `/streaming`, `/assets-shield`, `/alerts`, `/logs`) prefetch and dehydrate their default data via `HydrationBoundary`; Cloud Serverless serves statically exported pages (`STATIC_EXPORT=1`) with `earlyHintsDuckdbRoutes` preloading listed in `frontend/static-export-policy.json`.

**Roles.**
Both editions share the unified three-role model `admin`, `analyst`, and `analyst_masked` ([`frontend/types/product-role.ts`](../../frontend/types/product-role.ts)). `AppLayout` (`frontend/components/AppLayout.tsx`, `frontend/components/AppLayoutChrome.tsx`) gates sidebar items via `analystVisible` uniformly across analyst roles (without `isShareAnalyst` or `shareAnalystVisible`) and treats `/logs` as admin-only on both editions.
- **High-Scale:** Two personas — Admin (`admin`, `read_write`) and remote-share Analyst (`analyst` or `analyst_masked` via passcode or OAuth/OIDC SSO + `/share-login/acknowledge` ToS gate, `analyst_session_id` cookie). `RemoteAccessMiddleware` ([`backend/utils/remote_access.py`](../../backend/utils/remote_access.py)) and `RequestContext` ([`backend/core/request_context.py`](../../backend/core/request_context.py)) enforce service access, time clamping, PII masking, and API blocklists (`_ANALYST_BLOCKED_PREFIXES`: `/api/admin/`, `/api/provision/`, `/api/debug/`, `/api/usage/`, `/api/cron-runs`, `/api/audit-logs`, `/api/alerts`, plus `_ANALYST_BLOCKED_SUBPATHS`); `AppLayout.tsx` enforces UI route blocks (`/admin`, `/alerts`, `/logs`, `/high-scale/*`, and `/usage` on High-Scale).
- **Cloud Serverless:** WebAuthn Passkey sessions (`fla_session` cookie) with the roles `admin`, `analyst`, and `analyst_masked`. Compute (`compute/cloud/src/shell.rs`) rejects non-admins (`403`) on `/admin/*`, `/logs`, `/api/admin/*`, `/api/provision/*`, and **all** `/api/services/*/scoring/*` routes, and blocks `/api/file` and `ops*` datasets for `analyst_masked` while client-side DuckDB/adapter handlers mask client and stable-session identifiers. `AppLayout` keeps `/usage` visible in the Cloud analyst sidebar (`cloudMode`), while Compute `/api/admin/usage/*` and `ops*` endpoints enforce admin-only (`403`).

**Serving architecture.**
- **High-Scale:** FastAPI + ClickHouse readers in `backend/high_scale/` (returning real data or failing loudly), with operational metadata and ingest control state in PostgreSQL 16 ([ADR-21](../adr/21-high-scale-serving-architecture.md), [ADR-22](../adr/22-postgres-only-metadata.md)).
- **Cloud Serverless:** Static Next.js export (`frontend/static-export-policy.json`, pruning `app/high-scale`, `app/alerts`, `/admin/clickhouse`, `/admin/queries`, `/admin/queue` at build time) served by Fastly Compute (`compute/cloud/src/`). Analytical endpoints execute client-side in [`frontend/lib/cloud-engine/adapter.ts`](../../frontend/lib/cloud-engine/adapter.ts) via browser DuckDB-WASM, Parquet column projection, and v3 summary/rollup bundles (`summary_bundle`), backed by hour and closed-day compaction (`day_bundle=`, [`compute/cloud/src/ingest/compaction.rs`](../../compute/cloud/src/ingest/compaction.rs)). Single DuckDB-WASM loads are bounded by browser scan limits (`64 MiB` compressed per scan, `256` request files or `2,048` RUM files); when a raw analytical scan exceeds those bounds, `streamCloudRange` ([`frontend/lib/cloud-engine/chunk-runner.ts`](../../frontend/lib/cloud-engine/chunk-runner.ts), [`range-loader.ts`](../../frontend/lib/cloud-engine/range-loader.ts)) replaces `RAW_WINDOW_ROUTES` narrowing by streaming disjoint file/time chunks with between-chunk eviction (`evictUnpinned`) and merging results across the full requested range.

**Telemetry.** The frontend API client sends `X-Page-Load-ID` on every request; when debug responses are enabled it also sends `x-debug-responses: 1`, and responses then include `_debug_queries` / `_debug_calls` that the Debug Panel renders.

## Test layout

- Frontend unit tests: [`frontend/__tests__/`](../../frontend/__tests__/) (vitest, MSW)
- E2E: [`frontend/e2e/`](../../frontend/e2e/) (Playwright); page contracts are in `pages/dashboard.spec.ts`, `pages/core-analytics-pages.spec.ts`, `pages/admin-overview.spec.ts` and `zz-analyst-share-login-lockout.spec.ts`
- Backend: [`tests/`](../../tests/) mirrors the source tree (`routers/`, `repositories/`, `core/`, `cron/`, `high_scale/`, `remote_access/`)

## Writing or updating a page spec

State only what exists: the route and its source files, URL parameters, panels, roles, endpoints with request and response fields taken from the Pydantic models, and tests that exist in the repository. Keep it short.

Every page that loads data has a **Widgets and data** section: one row per request the page makes, naming the caller, the data it needs, the High-Scale source, the Cloud source, and what Cloud does when the page is filtered or over the scan limit. Read the code for each row before writing it, and update the row in the same change as the code.
