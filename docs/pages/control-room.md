# Control Room (`/control-room`)

> **Edition Availability:** **Both editions (High-Scale and Cloud Serverless).** Live 1-second metrics (`rt.fastly.com`) run identically across all six tabs in both editions. High-Scale streams recent errors from ClickHouse over SSE, while Cloud Serverless queries the newest ingested Parquet window via browser DuckDB-WASM and refreshes automatically when ~60-second catalog manifests commit. The legacy mutation stubs were removed from `backend/routers/control_room.py` (`501 cloud_endpoint_unsupported` on Cloud when unbridged).

Real-time operations console. Live metrics come from Fastly's real-time analytics API (`rt.fastly.com`, one tick per second) paired with recent 4xx/5xx error inspection and dimension correlation from ingested logs. It is not a historical, time-windowed report, so it uses `ReportShell` rather than `ReportLayout`.

Source: [`frontend/app/control-room/`](../../frontend/app/control-room/) (`page.tsx`, `_sections/ControlRoomClient.tsx`, per-tab files, `useControlRoomStream.ts`), Cloud handlers in [`frontend/lib/cloud-engine/control-room.ts`](../../frontend/lib/cloud-engine/control-room.ts), and Compute proxy in [`compute/cloud/src/realtime.rs`](../../compute/cloud/src/realtime.rs).

## UI

- Header: a connection badge (SSE or 1s poll stream state) and a freshness badge (time since the last tick).
- Tabs: Summary, CDN & Caching, Security, Performance, Network and Admin. Each historical tab links to its report page (`/dashboard`, `/origin`, `/security`, `/performance`, `/network`). The Network tab includes a PoP traffic map. The Admin tab is hidden from analysts and shows `ControlRoomAdminHealthTab` (RT Stream, Active PoPs, Compute Scorer Health, and VCL Execution telemetry); its bottom admin link routes to `/admin/trends` on High-Scale and `/admin` on Cloud.
- The chart is seeded with up to 60 recent ticks on load (`GET /api/services/{service_id}/realtime-seed`), then updated every second:
  - **High-Scale:** server SSE push from `GET /api/services/{service_id}/realtime-stream`, paired with SSE `Live errors` (`GET /api/services/{service_id}/control-room/error-stream`).
  - **Cloud Serverless:** sequential 1-second polls to `GET /api/realtime/tick?service_id=...&cursor=...` (bypassing Query Debug telemetry, with Core Cache coalescing and 300s `lastgood` fallback), paired with `Recent ingested errors` (`GET /api/services/{service_id}/control-room/recent-errors`, displaying `Latest log: Xs ago` lag) and Security `Top WAF Signals` (`CorrelatorLeaderboard` via `POST /api/services/{service_id}/control-room/correlate`), both running in browser DuckDB-WASM within a `16 MiB` / `64`-file cap and auto-refreshing immediately on catalog manifest commits (`subscribeCatalogCommit`) or on a 60s fallback timer.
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
  - `GET /api/services/{service_id}/control-room/error-stream`: ClickHouse `request_facts` SSE poll every 2s.
  - `POST /api/services/{service_id}/control-room/correlate` (`CorrelateRequest`: `dimension`, `window_minutes` 1 to 60 default 5, `limit` 1 to 100 default 10): top values among 4xx/5xx requests.
- **Cloud Serverless (`compute/cloud/src/realtime.rs` & `frontend/lib/cloud-engine/control-room.ts`):**
  - `GET /api/realtime/seed` & `GET /api/realtime/tick` on Compute (`Class::Session`): proxy `https://rt.fastly.com/v1/channel/{service_id}/ts/...` over backend `rt_fastly` using the service's Fastly API token, with `1s`–`2s` Core Cache coalescing and `300s` `lastgood` preservation on `rt_down`.
  - `GET /api/services/{service_id}/realtime-seed`, `GET /api/services/{service_id}/control-room/recent-errors`, and `POST /api/services/{service_id}/control-room/correlate` in `adapter.ts` / `control-room.ts`: bridge seed + execute serialized DuckDB-WASM scans over `[latest_log_at - window, latest_log_at + 1s]`.

## Tests

- Rust Compute: `compute/cloud/src/realtime.rs` unit tests + `compute/cloud/tests/route_auth/` (`/control-room` in `ANALYTICS_SITE_ROUTES`, `/api/realtime/{seed,tick}` session auth).
- Frontend unit: [`frontend/lib/cloud-engine/control-room.test.ts`](../../frontend/lib/cloud-engine/control-room.test.ts).
- E2E: `Control Room` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../frontend/e2e/pages/admin-overview.spec.ts) (sidebar link, desktop tabs, connection badge, mobile layout, accessibility).
