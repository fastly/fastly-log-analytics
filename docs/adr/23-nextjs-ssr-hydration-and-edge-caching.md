# ADR-23 (ADR-023) — Next.js SSR Hydration and Edge Caching Invariants

**Status:** Accepted
**Decided by:** Frontend architecture & security hardening (extending [ADR-05](05-frontend-rendering-boundary.md))
**Date:** 2026-12-02

---

## Context

Extending [ADR-05](05-frontend-rendering-boundary.md), the Next.js 16 App Router frontend serves two distinct trust audiences from the same runtime in High-Scale deployments — SSH-tunnel/local administrators and public Caddy-fronted live-share analysts — while also supporting static export for Cloud deployments.

Several coupled failure modes emerged across SSR prefetching, CDN caching, CSP enforcement, client state hydration, and background telemetry streams:

1. **CDN Auth-Shell Poisoning vs. Router Cache Bypass:** Next.js sets `Cache-Control: s-maxage=31536000` by default on prerendered HTML, which would cause Fastly to cache an anonymous or wrong-audience HTML shell for a year and bypass `/share-login` redirects. Conversely, setting `no-store` disables the Next.js client Router Cache and forces a server round-trip on every link click.
2. **Audience-Scoped SSR Prefetching & Cold-Load Key Matching:** Root bootstrap (`/api/bootstrap`) and route-level RSC shells (`/alerts`, `/logs`, `/security`) read inbound cookies and the `X-Proxied-By-Caddy` trust marker via `next/headers`. Static prerendering or omitting `X-Remote-Analyst: 1` on Caddy-proxied SSR requests would leak admin defaults or cache wrong-audience state. Furthermore, if an RSC `HydrationBoundary` seeds React Query under `bootstrap.active_service_id` when `?service=` is present in the URL, React Query (`keepPreviousData`) flashes the wrong service's data before the client fetch replaces it.
3. **Host-Header Spoofing & Inline Script Injection:** Trusting `Host: localhost` allowed sender-controlled headers to masquerade as admin requests, while permissive `script-src` policies exposed hydration scripts if any upstream sanitizer regressed.
4. **Client Hydration Mismatches, Double-Fetches & Reload Storms:**
   - Synchronous `localStorage` reads by Zustand `persist` during module load diverge from SSR defaults and trigger React `#418` hydration errors across nav links and service badges.
   - Hydrating `filterStore` from URL query parameters inside a React render/effect raced with first-render `useFilterStore()` subscribers, causing duplicate API requests (`hits_per_load = 2`).
   - Default React Query retries (`retry: 3`) amplified deterministic `4xx` errors into 4x traffic, while pool-saturated `503` (`err.busy = true`) responses needed bounded backoff to let backend pools drain.
   - Stale tabs left open across deployments occasionally entered Next.js chunk-recovery `window.location.reload()` loops.
   - Opening separate SSE connections per admin widget exhausted HTTP/1.1 tunnel concurrency.

---

## Decision

### 1. Per-Request `force-dynamic` RSC Prefetching & Non-Fatal Fallback

- **Root SSR Bootstrap (`frontend/app/layout.tsx`):** Fetches `/api/bootstrap` per request to pre-seed React Query (`useBootstrap`). Whenever the inbound request carries `X-Proxied-By-Caddy`, the SSR upstream helper (`frontend/lib/ssr/upstream.ts`) forwards `X-Remote-Analyst: 1` so the backend scopes the response to the analyst session (or anonymous stub) instead of loopback-admin defaults. Any upstream failure (timeout, `5xx`, missing `API_PROXY_URL`) resolves to `null` so client-side `useBootstrap` takes over cleanly without failing the page render.
- **Route RSC Shells (`frontend/app/alerts/page.tsx`, `frontend/app/logs/page.tsx`, `frontend/app/security/page.tsx`):** Declare `export const dynamic = 'force-dynamic'` because their server fetchers inspect cookies and `X-Proxied-By-Caddy` via `next/headers`. Upstream errors return `null` and fall back transparently to client `useQuery`.
- **Exact Cold-Load Query Key Parity (`frontend/app/security/page.tsx`):** Server-side `HydrationBoundary` seeds must byte-match `SecurityBody`'s cold-load query key `['security', 'aggregates', serviceId, '24h', quantizeAnchor(now), {}, 3600]`, preferring the URL `?service=` query parameter over `bootstrap.active_service_id` so deep links and same-tab navigations never flash wrong-service data or double-fetch.
- **Layered App Router Error Boundaries (`frontend/app/error.tsx`, `frontend/app/global-error.tsx`):** Segment-level `app/error.tsx` isolates route-body render crashes while keeping `<AppLayout>` mounted and auto-resetting on navigation. Root `app/global-error.tsx` renders its own minimal zero-UI-kit `<html>`/`<body>` shell when root layout SSR bootstrap or `QueryProvider` throws, avoiding cascading failures from missing chunks or UI dependencies.

### 2. Edge HTML Cache Control & `proxy.ts` Trust/CSP Gate

- **`private, no-cache` HTML Override (`frontend/next.config.ts`):** All non-static routes override Next.js's default `s-maxage=31536000` with `Cache-Control: private, no-cache`, while content-hashed `/_next/static/*` and `/_next/image` assets remain edge-cacheable. `private` prevents Fastly/CDN caching of auth-dependent HTML shells, and `no-cache` (rather than `no-store`) preserves the Next.js client Router Cache for prefetched RSC payloads.
- **Caddy Marker 307 Gating & Nonce CSP (`frontend/proxy.ts`):**
  - Requests carrying the Caddy-injected `X-Proxied-By-Caddy` header (public analyst path) targeting `/admin` or other admin-only routes receive an immediate `307` redirect to `/` rather than relying on `Host` headers or client-side redirects.
  - Every request receives a fresh cryptographic nonce on `x-nonce` paired with `script-src 'nonce-...' 'strict-dynamic'` (keeping `'unsafe-inline'` only as a CSP2 fallback ignored by CSP3 browsers when a nonce is present).
  - **Development-Only Escape Hatches:** Only in `NODE_ENV === 'development'`, CSP permits `ws:`/`wss:` for Turbopack/webpack HMR WebSockets, `'unsafe-eval'` for HMR module patching, and cross-origin `localhost:<NEXT_PUBLIC_BACKEND_PORT>` fetches when frontend and backend run on separate local ports.

### 3. Client Hydration Ordering, Retry Policy, Loop Breaking & Multiplexed SSE

- **Module-Load URL-to-`filterStore` Hydration (`frontend/components/QueryProvider.tsx`, `frontend/components/ReportLayout.tsx`):** Synchronous URL filter parameters (`range`, `?filters`, `?filter_<col>=`) hydrate into `filterStore` at client module load before any React component renders or subscribes, guaranteeing initial React Query keys match the URL on first render (`hits_per_load = 1`). `ReportLayout`'s post-mount effect handles only asynchronous `?view=<id>` resolution (which depends on `activeServiceId` and `/api/views/{sid}`) and page-local `?metric=` state.
- **Post-Mount Zustand Persistence (`frontend/components/QueryProvider.tsx`):** Persisted Zustand stores configure `persist({ skipHydration: true })` so SSR and the initial client render share identical default snapshots (`activeServiceId = null`, `services = []`, `timezone = 'UTC'`, `debug = false`), then call `rehydrate()` inside a client `useEffect` after first paint to eliminate React `#418` mismatches.
- **Status-Aware Query Retries (`frontend/components/QueryProvider.tsx`):** React Query never retries `4xx` responses, allows up to 2 retries on generic `5xx`/network errors, and grants 3 retries with capped exponential backoff (`1s -> 2s -> 4s`, `8s` max) on transient `503` pool-saturation responses (`err.busy === true`).
- **Deployment-Skew Reload-Loop Breaker (`frontend/components/QueryProvider.tsx`):** Tracks repeated hard document loads of the same pathname within a short sliding window via `useSyncExternalStore` (`getServerSnapshot -> false` for SSR parity). Crossing the threshold unmounts the app subtree and renders a manual recovery prompt so route prefetchers stop triggering `window.location.reload()`.
- **Single Multiplexed Admin SSE Stream (`frontend/components/SyncStatusBadge/SyncStatusBadge.tsx`):** The persistent header opens a single multiplexed admin SSE connection carrying `sync-status`, `cron-runs`, `system-metrics`, and (when on `/admin/share`) `share` channels — while analysts use their single projected `log-extents` stream — preventing HTTP/1.1 connection starvation across SSH tunnels and proxies.

---

## Implementation & Code Pointers

- `frontend/app/layout.tsx` (`C06901`) — Per-request `/api/bootstrap` SSR seed forwarding `X-Remote-Analyst` via `frontend/lib/ssr/upstream.ts` with `null` fallback.
- `frontend/app/alerts/page.tsx` (`C06860`), `frontend/app/logs/page.tsx` (`C06917`), `frontend/app/security/page.tsx` (`C06936`) — `force-dynamic` RSC shells and `?service=` cold-load query-key parity.
- `frontend/app/error.tsx` (`C06883`), `frontend/app/global-error.tsx` (`C06891`) — Segment vs. zero-dependency root error boundaries.
- `frontend/next.config.ts` (`C09762`) — `Cache-Control: private, no-cache` override for non-static routes.
- `frontend/proxy.ts` (`C09770`, `C09773`) — `X-Proxied-By-Caddy` admin `307` gating, `x-nonce` + `'strict-dynamic'` CSP, and dev-only HMR/backend-port CSP allowances.
- `frontend/components/QueryProvider.tsx` (`C07220`, `C07226`, `C07237`, `C07241`) — `useSyncExternalStore` reload-loop breaker, post-mount Zustand `rehydrate()`, module-load `hydrateFilterStoreFromUrl()`, and `4xx`/`5xx`/`503-busy` retry policy.
- `frontend/components/ReportLayout.tsx` (`C07244`) — Post-mount effect scoped strictly to async `?view=<id>` and page-local `?metric=`.
- `frontend/components/SyncStatusBadge/SyncStatusBadge.tsx` (`C07291`) — Single persistent multiplexed admin SSE stream.

---

## Consequences

- **Zero CDN Cross-Audience Leakage with Fast Client Navigation:** Fastly never caches auth-sensitive HTML shells, while Next.js's client Router Cache still retains prefetched RSC payloads across client transitions.
- **Deterministic Cold-Load Queries:** Server-seeded `HydrationBoundary` payloads and client module-load URL hydration converge on identical initial query keys without React `#418` hydration errors, wrong-service flashes, or double fetches.
- **Bounded Upstream & Tunnel Load:** `4xx` failures fail fast, `503` pool contention backs off exponentially, deployment skew cannot spin infinite reload loops, and admin SSE traffic consumes a single persistent connection per tab.
