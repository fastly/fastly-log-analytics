# Request Facts (`/high-scale/request-facts`)

> **Edition Availability:** **High-Scale only** (also not linked in `SERVICE_NAVIGATION` in `AppLayoutChrome.tsx`). Pruned from Cloud Serverless static export (`frontend/static-export-policy.json`) and blocked in `CLOUD_PRUNED_NAV_HREFS`; raw log exploration on Cloud lives on [`/query`](query.md).

Paged explorer over the raw ClickHouse `request_facts` table for one service, with filters, response metadata (status, exactness, coverage, freshness) and cursor pagination.

Source: [`frontend/app/high-scale/request-facts/page.tsx`](../../frontend/app/high-scale/request-facts/page.tsx) (the page itself; `loading.tsx` alongside) and `HighScaleRequestFactsPanel` in [`frontend/app/high-scale/request-facts/_sections/HighScaleRequestFactsClient.tsx`](../../frontend/app/high-scale/request-facts/_sections/HighScaleRequestFactsClient.tsx).

## UI

- Metadata bar: status, exact or approximate, coverage, freshness lag and watermark.
- Mode badge (`data-testid="high-scale-mode-badge"`): renders the static label `"ClickHouse Distributed Cluster"` (`HighScaleRequestFactsClient.tsx`).
- Filters: `status`, `domain`, `pop`, `country`, `batch_id`, with Clear filters. The time window comes from the shared time range.
- Read-only table with previous/next cursor paging; "No request facts in this time range." when empty; loading card "Loading request facts…" while fetching; refetches dim the table.

## Roles

Admin. The UI route is blocked for share analysts in `AppLayout` (`/high-scale` is in the analyst-blocked prefixes). `/api/high-scale/` read queries allow analysts scoped with `RequestContext` (window clamped, `client_ip` masked per invite policy), while `/api/high-scale/restore-from-fos` is blocked (`_ANALYST_BLOCKED_SUBPATHS`) and admin exports require admin auth.

## Backend

Routes in [`backend/routers/admin/high_scale.py`](../../backend/routers/admin/high_scale.py) (router prefix `/api/high-scale`; models in [`backend/models/admin/high_scale.py`](../../backend/models/admin/high_scale.py)); query logic in [`backend/high_scale/query_service.py`](../../backend/high_scale/query_service.py).

- `POST /api/high-scale/services/{service_id}/request-facts` (used by the page): `HighScaleRequestFactRequest` (`start_time`, `end_time`, `limit` up to the page maximum, `cursor`, `status`, `domain`, `pop`, `country`, `batch_id`). Returns `HighScaleRequestFactResponse`: `rows`, `next_cursor`, and `metadata` (`status`, `exact`, `coverage`, `freshness_lag_seconds`, `watermark`, `approximation_error`, `error`, `mode` = `clickhouse`).
- `POST /api/high-scale/restore-from-fos`: recovery endpoint on the same router.

A service must be bound through `HighScaleServiceRegistry`. Pagination uses HMAC-signed opaque cursors; ClickHouse readers require the batch's publication row to be `visible`. High-scale startup requires `HIGH_SCALE_CURSOR_SECRET`; use a stable, long, random value across all API replicas so existing cursors remain verifiable.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | Source |
|---|---|---|---|
| Request facts table, metadata bar, pager | `POST /api/high-scale/services/{service_id}/request-facts` (`useHighScaleRequestFacts`, `HighScaleRequestFactsClient.tsx`) | Row-level request facts, paged with signed cursors; page size 100 in the UI, 500 maximum; exactness and coverage metadata | `backend/routers/admin/high_scale.py` -> `query_request_facts` (`backend/high_scale/query_service.py`): raw `request_facts`, visible publications only, window clamped to the caller's ceiling. Responses are cached and coalesced per argument set (`_REQUEST_FACTS_CACHE`) |

High-Scale only; the page is pruned from the Cloud export.

## Tests

- Backend: [`tests/high_scale/test_query_service.py`](../../tests/high_scale/test_query_service.py)
- E2E: `High-Scale Request Facts API Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
