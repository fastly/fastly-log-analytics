# Frontend Patterns & Testing Guide

Extracted from [AGENTS.md](../../AGENTS.md) so the root reference stays untruncated.

## Frontend Patterns

Next.js 16 App Router docs are vendored in `frontend/node_modules/next/dist/docs/` (referenced by [frontend/AGENTS.md](../../frontend/AGENTS.md)). For the route rendering table, SSR bootstrap pre-fetch invariants (`node:http.request`, `X-Remote-Analyst: 1`, `dynamic = "force-dynamic"`, seed key matching), and Next.js navigation/loading conventions, see [frontend/docs/routing.md](../../frontend/docs/routing.md).

**Type-safe client** ([frontend/lib/api.ts](../../frontend/lib/api.ts)):
```typescript
import createClient from "openapi-fetch";
import type { paths } from "@/types/api.generated";
const client = createClient<paths>({ baseUrl: "" });
```
A global middleware checks `response.ok` and **throws a JS Error** on 4xx/5xx. FastAPI wraps errors as `{"detail": {"error": "..."}}`; extract with `r.error?.detail?.error || r.error?.error` or use `extractApiError`. Use try/catch or TanStack Query's `isError`; never `.then((r) => r.data?.x || fallback)` without checking `r.error`. **Generated types:** `cd frontend && npm run gen:types` after backend endpoint/model changes (`make gen-types`; `make ci` runs it). **Streaming/binary endpoints** (SSE, blobs) use raw `fetch()`.

### Canonical patterns

1. **`response_model=` on every router handler.** Without it OpenAPI emits `Record<string, unknown>`. Routes using `Depends(get_source)` also lift `service_id: str` into the signature. For dict-shaped endpoints use a model with `extra="allow"` + `response_model_exclude_unset=True`, string (`.isoformat()`) timestamps, fields derived from the producer's actual payload — byte-identical wire output, typed OpenAPI. SSE/file/binary routes carry an explicit exemption comment.
2. **Page context hooks** — `useTimeRange`, `useFilterUrlWriteback`, `useServiceQuery`, `useAnalyticsReportQuery`, `useReportRangeAnchor` ([frontend/hooks/useDashboardCards.ts](../../frontend/hooks/useDashboardCards.ts)); `useTimezone`, `useNowMs` ([frontend/hooks/usePersistentPreferences.ts](../../frontend/hooks/usePersistentPreferences.ts)); `useMounted`, `useEffectiveServiceId`, `useIsDataReady` ([frontend/hooks/useBootstrap.ts](../../frontend/hooks/useBootstrap.ts)).
3. **`ReportLayout`** ([frontend/components/ReportLayout.tsx](../../frontend/components/ReportLayout.tsx)) for analytics pages — bundles page context + report config + debounced filter payload + `useViewMetricUrlSync` + `useServiceQuery` + `ChartIntervalButtons` + `ReportShell`. Fall back to `ReportShell` only for multi-query or non-standard chrome.
4. **`HelpDialog`** for help content. **`createBaseMap` + `addCountryBaseLayer`** ([frontend/components/Map/NetworkMap/types.ts](../../frontend/components/Map/NetworkMap/types.ts)) for MapLibre setup. **`CardErrorState`** (alert + Retry) for cards whose query can fail.
5. **`analystFetch`** ([frontend/hooks/useAnalystAndServiceHooks.ts](../../frontend/hooks/useAnalystAndServiceHooks.ts)) — shared analyst fetch + envelope unwrapping. **`getPageLoadId()`** ([frontend/lib/api.ts](../../frontend/lib/api.ts)) is the single page-load correlation id source.
6. **PoP labels** render as `DEN (Denver, CO - USA)` via the shared helper seeded from `bootstrap.pop_geo`; keep the raw code for click-to-filter.
7. **Route decomposition** — route pages keep `page.tsx` as a thin server/wrapper entry and split UI into `_sections/<Route>Client.tsx` plus focused section panels, sharing `useReportPageState` ([frontend/hooks/useReportPageState.ts](../../frontend/hooks/useReportPageState.ts)). `createRouteErrorBoundary` ([frontend/app/error.tsx](../../frontend/app/error.tsx)) builds route `error.tsx` components. `resolveDefaultSsrRangeKey` ([frontend/lib/ssr/upstream.ts](../../frontend/lib/ssr/upstream.ts)) resolves default SSR range keys.
8. **Backend:** `metadata.record_audit(service_id, event_type=..., details=...)`; `date_utils.parse_iso_utc` / `iso_z`; `@cron_task`; `SectionTimer`, `_compact_sql_for_debug`, and `_safe_table` in `backend/repositories/utils/response_shaping/`.

## Testing

### Test commands & CI gates

```bash
uv run pytest tests/routers/test_dashboard_router.py
uv run pytest -k "test_specific_feature"
cd frontend && npx vitest __tests__/hooks/useBootstrap.test.ts
cd frontend && npx playwright test --project=chromium
make fast-ci   # OpenAPI drift, typechecks, linters, frontend contract tests, core unit dirs
make ci        # Full CI gate
```

CI enforces coverage and code-quality ratchets:
- Backend coverage floor: `--cov-fail-under=85`
- Frontend vitest coverage floors: lines 66 / statements 65 / functions 54 / branches 52
- Security-invariants manifest gate: `uv run python scripts/check_security_invariants.py` (`scripts/security_invariants.json`)
- Pattern ratchet guards: `make retry-guard`, `make coalesce-guard`, `make dateparse-guard`, `make urllib-guard`, `make import-contracts`, `make secret-scan`

### Backend (`tests/`)

Fixtures in [tests/conftest.py](../../tests/conftest.py): `service_source`, `client` (FastAPI `TestClient`); mock data and ClickHouse test doubles in [tests/_helpers/](../../tests/_helpers/__init__.py).

**Per-test isolation:** The autouse `isolate_metadata_db` fixture probes `_PER_TEST_RESET_TABLES` with one `UNION ALL … WHERE EXISTS` query and `TRUNCATE`s only tables that hold rows. **Any new Postgres metadata table that tests write to must be added to `_PER_TEST_RESET_TABLES`** or rows leak between tests. Module-level caches drain through `CacheRegistry.clear_all()`. Parallel xdist workers each claim an exclusive per-worker PostgreSQL database (`fla_test_slot<N>`, via advisory lock in `_pg_worker_schema`) and rewrite `METADATA_DSN` for isolation. Hypothesis `RuleBasedStateMachine` tests call `metadata_db.teardown(service_id)` in `@initialize()`.

### Frontend (`frontend/__tests__/`, vitest + jsdom)

[frontend/vitest.setup.ts](../../frontend/vitest.setup.ts) provides global mocks (Next router, `localStorage`, `matchMedia`). `globals: false`, so the setup file explicitly registers `afterEach(cleanup)` and MSW's `server.listen()` at module top level — see [Traps #17/#18](traps.md#17-msw--openapi-fetch-ordering--serverlisten-must-run-at-module-load).

### E2E ([frontend/e2e/](../../frontend/e2e/), Playwright)

Chromium, Firefox and WebKit run in CI. A mock backend boots from `frontend/e2e/global-setup.ts` under `FASTLY_MOCK_MODE=1` on port 18004 (frontend 13004, via `playwright.config.ts`). SSE specs split on `/\r\n\r\n|\n\n|\r\r/` (`sse-starlette` emits `\r\n\r\n`). SSR-seeded route fixtures cover both server and browser requests via the contract fixture backend ([scripts/run_contract_backend.py](../../scripts/run_contract_backend.py)).

### Performance gate

- **Perf gate:** `PERF_NUM_ROWS` selects a scale in [tests/perf/baseline.json](../../tests/perf/baseline.json): `smoke_100k` (default, PR-blocking), `mid_500k` (opt-in), `nightly_1m` ([.github/workflows/perf-nightly.yml](../../.github/workflows/perf-nightly.yml)). Refresh: `PERF_NUM_ROWS=500000 uv run python scripts/emit_perf_latest.py && bash scripts/perf_gate.sh`.
