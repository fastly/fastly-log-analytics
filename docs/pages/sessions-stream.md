# Stream Session Detail (`/sessions/stream`)

Per-session video QoE inspector for a session that carries CMCD data. It is reached from the Sessions table through an opaque token; the fleet-level view is [streaming.md](streaming.md).

Source: [`frontend/app/sessions/stream/page.tsx`](../../frontend/app/sessions/stream/page.tsx) (client page with `loading.tsx`), [`streamAggregates.ts`](../../frontend/app/sessions/stream/_components/streamAggregates.ts), and help dialogs in [`frontend/app/sessions/_sections/SessionsHelp.tsx`](../../frontend/app/sessions/_sections/SessionsHelp.tsx). Aggregation happens client-side in `computeStreamAggregates` over the returned request rows.

## URL parameters

- `token`: the `session_token` from `POST /api/sessions` (see [sessions.md](sessions.md)). Without it the page shows a "No session token" alert with a link back to `/sessions`.
- `service`: handled by the shared service resolution.

## Panels

- Summary cards: Duration, Avg Bitrate, Top Bitrate, Utilization, Rebuffers, Startup Time, Buffer Health.
- Session Timeline, Bitrate Distribution (with upshift/downshift counts), Buffer Depth Distribution, Network Conditions, Content Breakdown, Buffer Starvation Events.
- Alerts: "Partial data" when exactly 500 rows come back (the analysis covers the first 500 requests); "No video segment requests" for manifest-only sessions; "Failed to load session" on error.

## Roles

Admin and analyst both load the page. An analyst's IPs are masked per invite; the sealed token is what lets a masking analyst open the detail. `POST /api/sessions/detail` is the only data call.

## Backend & Cloud Differences

`POST /api/sessions/detail` (dispatched with `x-service-id` under the unified `queryKeys.sessions.detail(serviceId, token)` cache key) with `{session_token}` returns `SessionDetailResponse` (`columns`, `data`) capped at 500 rows:
- **High-Scale:** Served by [`backend/routers/session_scoring/scoring_analytics.py`](../../backend/routers/session_scoring/scoring_analytics.py) against ClickHouse `request_facts`, unsealing the AES-GCM `session_token` and masking IPs for share analysts.
- **Cloud Serverless:** Handled in the browser by `handleSessionsDetail` ([`frontend/lib/cloud-engine/sessions.ts`](../../frontend/lib/cloud-engine/sessions.ts)) over DuckDB-WASM Parquet files projected to `SESSIONS_DETAIL_COLUMNS` (25 core + `cmcd_*` columns) using client-sealed `fls_...` tokens and applying `redactQueryRowsForPii` for `analyst_masked`.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source |
|---|---|---|---|
| Every panel on the page | `POST /api/sessions/detail` with the sealed token and `x-service-id` (`stream/page.tsx`); shares `queryKeys.sessions.detail` with the modal and `/sessions/detail`; computes aggregates in the browser (`computeStreamAggregates`) | Up to 500 request rows for one session | Same as the session detail request in [sessions.md](sessions.md#widgets-and-data): `request_facts` on High-Scale, a raw scan projected to `SESSIONS_DETAIL_COLUMNS` over the token's bounds on Cloud. A "Partial data" alert shows at 500 rows |

## Tests

Covered by [`frontend/__tests__/app/usage-sessions-streaming.test.tsx`](../../frontend/__tests__/app/usage-sessions-streaming.test.tsx), [`frontend/__tests__/app/stream-detail-state.test.tsx`](../../frontend/__tests__/app/stream-detail-state.test.tsx), [`frontend/__tests__/app/sessions-stream-aggregates.test.ts`](../../frontend/__tests__/app/sessions-stream-aggregates.test.ts), [`frontend/lib/cloud-engine/sessions.test.ts`](../../frontend/lib/cloud-engine/sessions.test.ts), and [`tests/core/test_session_token.py`](../../tests/core/test_session_token.py).
