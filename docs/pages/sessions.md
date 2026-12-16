# User Sessions (`/sessions`)

Request-level sessions reconstructed from the logs, with filtering, operator flagging and a per-session inspector.

Source: [`frontend/app/sessions/`](../../frontend/app/sessions/) (`page.tsx` re-exports `_sections/SessionsClient.tsx`, `SessionsTable.tsx`, `SessionsHelp.tsx`, and subroute `detail/page.tsx` + `detail/trace.ts` with inline `<Suspense>` `<Loading />` fallback), inspector in [`frontend/components/SessionDetailModal.tsx`](../../frontend/components/SessionDetailModal.tsx), flagging UI in [`frontend/components/SessionScoring/`](../../frontend/components/SessionScoring/). Built on `ReportLayout`; not SSR-seeded.

## How sessions are formed

[`backend/high_scale/sessions.py`](../../backend/high_scale/sessions.py) partitions requests in ClickHouse `request_facts` by client IP (plus JA4 when the field is logged) and starts a new session after a gap of more than 30 minutes. Each row reports start/end, request count, unique URLs, 4xx/5xx counts, bytes, median RTT, edge/shield counts, `edge_sid` and, when CMCD fields exist, `is_streaming`. The page is limited to a 7-day window; a wider range shows a notice asking the user to narrow it. Single-request sessions are widened by one second each side before the analyst time clamp.

## URL parameters

Shared range and filter parameters (see [dashboard.md](dashboard.md)) plus `page` (integer, default `1`), `flagged` (boolean), `streaming` (boolean, only when CMCD is enabled), `min_reqs` and `min_4xx_pct` (integer thresholds, sent as `min_reqs_flag` and `min_4xx_pct_flag`, that define a flagged session: at least that many requests, or at least that share of 4xx; the Flagged only switch filters on them), and `edge_only` (boolean, filters the session inspector modal to edge hops). `/sessions/detail` reads `token` (required sealed `session_token`) and `service`.

## Panels

- Controls: flagged-only, streaming-only, minimum requests, minimum 4xx %.
- Sessions table (newest first): IP, country, started, requests, unique URLs, ASN, 4xx%, median RTT, JA4, edge/shield, user agent, a streaming icon, and a Flag action. Optional columns appear only if the underlying fields are logged (`has_rtt`, `has_ja4`, `has_edge`, `has_edge_sid`, `has_cmcd`).
- Row click opens the session inspector dialog. **Session Details** opens `/sessions/detail` for non-media sessions; **Stream Details** opens `/sessions/stream?token=...` for streaming sessions ([sessions-stream.md](sessions-stream.md)).
- Flagging records a scoring label through `/api/services/{service_id}/scoring/labels` (see [admin/session-scoring.md](admin/session-scoring.md)); labelled sessions show their label.

## Request trace (`/sessions/detail`)

The standalone `/sessions/detail` route ([`frontend/app/sessions/detail/page.tsx`](../../frontend/app/sessions/detail/page.tsx), trace logic in `trace.ts`) uses the same `POST /api/sessions/detail` query as the modal inspector. Both High-Scale and Cloud Serverless pass `?token=...` (`session_token`): on High-Scale the server seals `(ip, ja4, start, end)` with AES-GCM; on Cloud `sealSessionToken` seals `(ip, ja4, s, e, svc)` into an opaque `fls_...` token keyed by browser storage (`localStorage`/`sessionStorage`), so URLs never leak raw client IPs.

The 24-bucket timeline separates Edge, Shield, and Unspecified hops (`analyzeTrace`). Select a finding chip to filter records to HTTP errors, First HTTP Error & Later 2xx Recovery on that target, or Slowest Request, toggle `Edge only`, or pivot into `/dashboard` (`buildSessionDashboardUrl`). Counts and timings describe the returned records (capped at 500), with explicit banners for limit truncation vs missing status fields vs zero observed HTTP errors.

## Opaque session tokens

Every row carries a service-bound `session_token` so analysts can open session details even when the displayed IP is masked. Both editions reject a masked analyst's attempt to look up a raw `ip` without a token.

- **High-Scale:** The server seals `(ip, ja4, start, end)` with AES-GCM (`seal_session_token` in [`backend/core/request_context.py`](../../backend/core/request_context.py)). It uses `SESSION_TOKEN_SECRET`, falling back to `HIGH_SCALE_CURSOR_SECRET`, then `CURSOR_SECRET`, then a process-local ephemeral key.
- **Cloud:** [`sessions.ts`](../../frontend/lib/cloud-engine/sessions.ts) seals and opens expiring `fls_` tokens in the browser. The key is specific to that browser's storage, so copying a detail URL to another browser won't open the session.

## Roles

| Role | Access |
|---|---|
| Admin | Full, raw IPs, flagging. |
| Analyst (remote share) | Read-only; `/api/sessions` is in the analyst POST allowlist; IPs masked per invite; flagging writes are rejected (`read_only`). |

## Backend

Router: `sessions_router` (prefix `/api/sessions`) in [`backend/routers/session_scoring/scoring_analytics.py`](../../backend/routers/session_scoring/scoring_analytics.py); models in [`backend/models/analytics/sessions.py`](../../backend/models/analytics/sessions.py).

- `POST /api/sessions` (`SessionsRequest`: range fields, `filters`, `page`, `limit` up to 500, `sort_by`, `sort_dir`, `flagged_only`, `streaming_only`, `min_reqs_flag`, `min_4xx_pct_flag`) returns `SessionsResponse`: `sessions[]`, `asn_names`, `total`, `page`, `limit`, the `has_*` flags, and on Cloud `total_scope` (`"full"` | `"loaded_slice"`).
- `POST /api/sessions/detail` (`SessionDetailRequest`: `session_token`, or `ip`/`ja4`/`start_time`/`end_time` for admins) returns `SessionDetailResponse` (`columns`, `data`). All three callers (`SessionDetailModal`, `/sessions/detail`, and `/sessions/stream`) share the unified `queryKeys.sessions.detail(serviceId, token)` cache key and send the `x-service-id` header.

The ClickHouse reader ([`backend/high_scale/sessions.py`](../../backend/high_scale/sessions.py)) applies the shared filters, `sort_by`/`sort_dir`, real pagination and a real window `total`; `is_streaming` and `streaming_only` read the stored `cmcd` map.

## Cloud

Cloud sessionizes raw Parquet in local DuckDB ([`frontend/lib/cloud-engine/sessions.ts`](../../frontend/lib/cloud-engine/sessions.ts), [`sessions-window.ts`](../../frontend/lib/cloud-engine/sessions-window.ts)); the legacy `buildSessionsRollupStitchSql` rollup stitch path was removed. The browser's DuckDB has 256 MB and can't spill, so the list never loads the whole range with every column.

The default newest-first page loads only the files from the last 45 minutes: sessions that start in the last 15 minutes, plus the 30 minutes before them, because a session that starts at t follows 30 minutes of silence. If that slice holds fewer sessions than the page, the slice widens 4× (1 h, 4 h, …, then the whole range) and loads only the older files it needs, releasing the narrower read. Other sorts load the whole range. Either way the ranking pass skips `ua` and `url` (except `url` when sorting by unique URLs). A second pass then reads `ua` and `url` only from the files that the page's sessions overlap (at most 8 loads), and fills in the user agent and unique URLs for those sessions. Results equal a whole-range scan exactly. One client's sessions never overlap, so its rows inside a session's span are exactly that session's rows.

On `session-scans.test.ts`'s day of 5-minute files (57,691 rows, 1.65 MiB of Parquet), page 1 reads 2,214 rows and 47 KiB instead of the whole day.

A filter or `flagged_only` that matches few sessions can widen to the whole range. When the single-shot 256-file or 64 MiB compressed scan limit is exceeded, `adapter.ts` dispatches `handleSessionsListChunked`, which sessionizes each chunk, coalesces adjacent sessions per `(ip, ja4)` across chunk boundaries within the 30-minute gap, merges `TDigest` RTT summaries, sorts/paginates, and enriches page `ua`/`unique_urls` via `enrichSessionsPage`. `total` reports the matching sessions in the scanned scope (`COUNT(*) OVER ()` for single-shot or `mergedSessions.length` for chunked), with `total_scope` distinguishing `"loaded_slice"` (newest-first slice stopped early after filling `limit`) from `"full"` (entire window scanned). When `total_scope === 'loaded_slice'`, `SessionsClient.tsx` labels the pager total `"in loaded slice"` and `SessionsTable.tsx` displays a `"<N> in loaded slice"` badge. `/api/sessions/detail` projects only `SESSIONS_DETAIL_COLUMNS` (25 core request + `cmcd_*` columns via `sessionsDetailColumns()`), and analyst/masked sessions mask `ip` (`[redacted]`) and `edge_sid` identically on both `/sessions` and `/sessions/detail`.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit list scans stream disjoint chunks via `handleSessionsListChunked` rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| Sessions table, pager, controls | `POST /api/sessions` (`SessionsClient.tsx`); disabled when the range exceeds 7 days | Sessions built from request rows by client IP (and JA4) with a 30-minute gap; 100 per page; median RTT; distinct URLs | `backend/high_scale/sessions.py` `sessions_endpoint`: `request_facts` window functions, 30 s memo | No summaries: a raw scan, newest-first in slices of 15 minutes widening 4x (`sessions.ts`) | Filters are applied in SQL; over the single-shot limit, `handleSessionsListChunked` scans and merges chunks (`total_scope: "full"`). `total_scope: "loaded_slice"` when newest-first stops early |
| Flag state and flag popover | `GET /api/services/{id}/scoring/labels` (`useScoringLabels`); `POST` to the same collection to flag, `DELETE /api/services/{id}/scoring/labels/{label_id}` to unflag | One label per edge session ID | Postgres `scoring_labels` (`backend/scoring/__init__.py`) | Compute reads `scoring:labels:{id}` in `fla_state` KV, falling back to FOS `processed/scoring/labels.json` only when the KV record is absent; admin only | Not applicable |
| Session inspector, `/sessions/detail`, `/sessions/stream` | `POST /api/sessions/detail` with the sealed token and `x-service-id`; shares the unified `queryKeys.sessions.detail` cache key across all three | Up to 500 request rows for one session | `sessions.py` detail query | Raw scan projected to `SESSIONS_DETAIL_COLUMNS` (26 columns, including 9 CMCD fields) for the token's exact bounds (`handleSessionsDetail`) | Not narrowed. Over the limit: `413` |
| Session events | `GET /api/services/{id}/scoring/sessions/{sid}/events` | Scoring events for one session | `_fetch_session_events` | Raw scan (`SCORING_EVENTS_COLUMNS`) | `403` when client IPs are masked. Not narrowed |

## Tests

- Frontend / Cloud: [`frontend/__tests__/app/usage-sessions-streaming.test.tsx`](../../frontend/__tests__/app/usage-sessions-streaming.test.tsx), [`frontend/__tests__/app/session-detail.test.tsx`](../../frontend/__tests__/app/session-detail.test.tsx), [`frontend/lib/cloud-engine/session-scans.test.ts`](../../frontend/lib/cloud-engine/session-scans.test.ts), [`frontend/lib/cloud-engine/sessions.test.ts`](../../frontend/lib/cloud-engine/sessions.test.ts)
- Backend: [`tests/core/test_session_token.py`](../../tests/core/test_session_token.py), [`tests/routers/test_session_scoring_router.py`](../../tests/routers/test_session_scoring_router.py), [`tests/high_scale/test_sessions_and_analytics_parity.py`](../../tests/high_scale/test_sessions_and_analytics_parity.py)
- E2E: `User Sessions Explorer Page Contract` in [`frontend/e2e/pages/core-analytics-pages.spec.ts`](../../frontend/e2e/pages/core-analytics-pages.spec.ts)
