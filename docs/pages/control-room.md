# Control Room (`/control-room`)

> **Edition Availability:** **Both editions (High-Scale and Cloud Serverless).** Live 1-second metrics (`rt.fastly.com`) run identically across all six tabs in both editions. High-Scale streams recent errors from ClickHouse over SSE, while Cloud Serverless queries the newest ingested Parquet window via browser DuckDB-WASM and refreshes automatically when ~60-second catalog manifests commit. The legacy mutation stubs were removed from `backend/routers/control_room.py` (`501 cloud_endpoint_unsupported` on Cloud when unbridged).

Real-time operations console. Live metrics come from Fastly's real-time analytics API (`rt.fastly.com`, one tick per second) paired with recent 4xx/5xx error inspection and dimension correlation from ingested logs. It is not a historical, time-windowed report, so it uses `ReportShell` rather than `ReportLayout`.

Source: [`frontend/app/control-room/`](../../frontend/app/control-room/) (`page.tsx`, `_sections/ControlRoomClient.tsx`, per-tab files, `useControlRoomStream.ts`), Cloud handlers in [`frontend/lib/cloud-engine/control-room.ts`](../../frontend/lib/cloud-engine/control-room.ts), and Compute proxy in [`compute/cloud/src/realtime.rs`](../../compute/cloud/src/realtime.rs).

## URL parameters

`tab` (`overview` default, `origin`, `security`, `performance`, `network`, `admin`).

## UI

- Header: a connection badge (SSE or 1s poll stream state) and a freshness badge (time since the last tick).
- Tabs: Summary, CDN & Caching, Security, Performance, Network and Admin. Each historical tab links to its report page (`/dashboard`, `/origin`, `/security`, `/performance`, `/network`). The Network tab includes a PoP traffic map. The Admin tab is hidden from analysts and shows `ControlRoomAdminHealthTab` (RT Stream, Active PoPs, Compute Scorer Health, and VCL Execution telemetry); its bottom admin link routes to `/admin`.
- The chart is seeded with up to 60 recent ticks on load (`GET /api/services/{service_id}/realtime-seed`), then updated every second:
  - **High-Scale:** server SSE push from `GET /api/services/{service_id}/realtime-stream`, paired with SSE `Live errors` (`GET /api/services/{service_id}/control-room/error-stream`).
  - **Cloud Serverless:** sequential 1-second polls to `GET /api/realtime/tick?service_id=...&cursor=...` (bypassing Query Debug telemetry, with Core Cache coalescing and 300s `lastgood` fallback), paired with `Recent ingested errors` (`GET /api/services/{service_id}/control-room/recent-errors` over a fixed 15-minute window with no silent widening, displaying `Latest log: Xs ago` lag) and Security `Top WAF Signals` (`CorrelatorLeaderboard` via `POST /api/services/{service_id}/control-room/correlate` with `window_minutes: 60` on both editions), both running in browser DuckDB-WASM within a `16 MiB` / `64`-file cap, showing an amber `role="alert"` over-budget banner when `budget_exceeded: true`, and auto-refreshing immediately on catalog manifest commits (`subscribeCatalogCommit`) or on a 60s fallback timer.
- Narrow viewports switch from tabs to a condensed `MobileOverview`.
- Background tabs stop polling (`refetchIntervalInBackground: false`).

## Roles

| Capability | High-Scale Admin / Analyst | Cloud `admin` / `analyst` / `analyst-no-pii` |
|---|---|---|
| Seed and live metrics stream | Yes (`/realtime-seed`, `/realtime-stream` SSE) | Yes (`/api/realtime/seed` & `/api/realtime/tick`; `Class::Session`) |
| Recent errors & correlator | Yes (`client_ip` masked when `mask_ips` active; PII dimensions blocked with `403 pii_policy_violation`) | `admin`/`analyst` query Parquet in browser (`client_ip` masked when `mask_ips` active; `client_ip` correlate blocked `403 pii_policy_violation`); `analyst-no-pii` receives `200` with `pii_restricted: true` without reading raw `/api/file` |
| Admin tab | Admin only (`/admin` & log-field audit) | Admin only (links to `/admin`) |

## Serving & Proxies

- **High-Scale (`backend/routers/control_room.py`):** scoped by `service_id` (`require_service_access`):
  - `GET /api/services/{service_id}/realtime-seed` & `GET /api/services/{service_id}/realtime-stream`: FastAPI's pooled `rt.fastly.com` poller (`backend/core/realtime`).
  - `GET /api/services/{service_id}/control-room/error-stream`: ClickHouse `request_facts` SSE poll every 2s over the last 15 minutes (`RECENT_HIGH_SCALE_ERRORS`).
  - `POST /api/services/{service_id}/control-room/correlate` (`CorrelateRequest`: `dimension`, `window_minutes` 1 to 60 default 5, `limit` 1 to 100 default 10; `CorrelatorLeaderboard` sends `60`): top values among 4xx/5xx requests.
- **Cloud Serverless (`compute/cloud/src/realtime.rs` & `frontend/lib/cloud-engine/control-room.ts`):**
  - `GET /api/realtime/seed` & `GET /api/realtime/tick` on Compute (`Class::Session`): proxy `https://rt.fastly.com/v1/channel/{service_id}/ts/...` over backend `rt_fastly` using the service's Fastly API token, with `1s`–`2s` Core Cache coalescing and `300s` `lastgood` preservation on `rt_down`.
  - `GET /api/services/{service_id}/realtime-seed`, `GET /api/services/{service_id}/control-room/recent-errors` (fixed 15-minute window, no 1h→24h widening), and `POST /api/services/{service_id}/control-room/correlate` in `adapter.ts` / `control-room.ts`: bridge seed + execute serialized DuckDB-WASM scans over `[latest_log_at - window, latest_log_at + 1s]`, returning `budget_exceeded: true` when over the 16 MiB / 64-file cap.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the browser scan limit (64 MiB, 256 files). "Narrowed" means an over-limit raw scan answers over only the newest part of the range and returns `raw_window`.

| Widget | Request | Data needed | High-Scale source | Cloud source | Cloud over the scan limit |
|---|---|---|---|---|---|
| Live metric tiles and charts (all tabs) | `GET /api/services/{id}/realtime-seed`, then SSE `/realtime-stream` (High-Scale) or a 1-second poll of `/api/realtime/tick` (Cloud) (`useControlRoomStream.ts`) | 1-second Fastly real-time ticks; 120 kept in memory | Pooled `rt.fastly.com` reads (`backend/routers/control_room.py`); not ClickHouse | Compute proxy to the real-time API (`compute/cloud/src/realtime.rs`) | Not applicable |
| Live errors (High-Scale), Recent ingested errors (Cloud) | High-Scale: SSE `/control-room/error-stream`. Cloud: `GET /control-room/recent-errors`, refetched every 60 s and when new logs are committed | Latest 20 4xx/5xx rows: time, status, URL, PoP, client IP | `request_facts`, last 15 minutes | Raw scan of five columns under a 16 MiB / 64-file bound, over the 15 minutes ending at the latest log (`control-room.ts`) | Returns an empty list with `budget_exceeded: true`; the card shows an over-budget alert |
| Top WAF Signals | `POST /control-room/correlate` with `waf_sig`, 60 minutes, limit 5 | Top values of one dimension among 4xx/5xx | `request_facts`, now minus 60 minutes | Raw scan of time, status and the signal columns, anchored at the latest log; signal lists are split on commas | Returns no rows with `budget_exceeded: true`; the card shows an over-budget alert |

## Tests

- Rust Compute: `compute/cloud/src/realtime.rs` unit tests + `compute/cloud/tests/route_auth/` (`/control-room` in `ANALYTICS_SITE_ROUTES`, `/api/realtime/{seed,tick}` session auth).
- Frontend unit: [`frontend/lib/cloud-engine/control-room.test.ts`](../../frontend/lib/cloud-engine/control-room.test.ts).
- E2E: `Control Room` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../frontend/e2e/pages/admin-overview.spec.ts) (sidebar link, desktop tabs, connection badge, mobile layout, accessibility).
