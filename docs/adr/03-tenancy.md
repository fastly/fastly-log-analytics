# ADR-03 — Tenancy

**Status:** Accepted (tenancy rules); storage references superseded by [ADR-21](21-high-scale-serving-architecture.md) and [ADR-22](22-postgres-only-metadata.md)

> [!NOTE]
> The Iceberg/PyIceberg, `AnalyticsDeps`, and DuckDB pool references below describe the earlier design. Analytical storage is now ClickHouse + FOS batch archive ([ADR-21](21-high-scale-serving-architecture.md)), metadata is PostgreSQL 16 ([ADR-22](22-postgres-only-metadata.md)), and request-scoped tenancy is enforced in [`backend/core/request_context.py`](../../backend/core/request_context.py).
**Decided by:** Engineering retrospective
**Supersedes:** the "tenancy is whatever each route remembered to enforce" pattern

## Context

Tenancy was retrofitted onto a single-tenant codebase. The symptoms:

- Cross-tenant remediation findings (now resolved, though the underlying structural shape required dedicated architectural controls)
- Service-scope desync on path-params (`fastly_service_id` in URL diverging from the service the connection was opened against)
- Writer contention between cron and API on the same DuckDB connection pool
- Per-service slug rollup view names (carry the service id in the SQL identifier; identifier collisions become tenancy bugs)
- A security-load-bearing private attribute on `AnalyticsDeps` that exists to keep query-string params from forging it (`deps.py:84`)
- The cross-tenant `ThreadPoolExecutor` ContextVar leak (historical PyIceberg/s3fs era, resolved when that storage stack was removed)

Each of these is a separate fix on top of the same root cause: tenancy isn't a structural property of the system, it's an aspirational check each surface remembers (or forgets) to make.

## Decision

Three structural invariants make tenancy load-bearing:

### 1. Service is injected by middleware, never parsed by routes.

The middleware that constructs `RequestContext` (ADR-02) is the sole resolver of `service_id` from the request. Routes receive a `RequestContext` parameter, not a `service_id` path param. If a route function signature contains `service_id: str`, that is a bug — it must be reachable only via the context.

### 2. Cron and API never share a DuckDB connection or pool.

The pool split isolates API requests onto the read pool while background jobs use a dedicated writer connection, eliminating the need for deferred invalidation because writer contention is prevented by construction.

### 3. Analyst-session tenancy is enforced at the context boundary, not at each route.

`RequestContext` construction checks that the resolved service is one the analyst session is permitted to see (per the invite + permission table). Routes don't repeat the check. This subsumes today's standalone `require_service_access` calls.

## Boundary-crossing rules

- **Background workers (cron, scheduler)** construct a `BackgroundContext` with explicit `service_id` (never inferred from anywhere). (Historical: the pyiceberg `ThreadPoolExecutor` ContextVar propagation patch was removed with the PyIceberg storage stack; [MONKEYPATCHES.md](../../MONKEYPATCHES.md) lists the patches still active.)
- **Composite endpoints** aggregate within a single service. Cross-service aggregation is not a supported feature.
- **Admin endpoints** that operate on a specific service still construct a context for that service — admin bypass means the tenancy check passes, not that it is skipped.

## Consequences

- `RequestContext` and cron isolation jointly close the tenancy gap.
- The `_read_only` private-attribute trick is structurally eliminated by ADR-02; this ADR makes its security guarantee load-bearing in a different way.
- Tenant isolation assertions are tagged `@pytest.mark.security_regression`.
- Per-service slug-named views use UUIDs or service-id hashes instead of raw slugs to prevent identifier collisions from becoming tenancy bugs.
- The security-regression baseline protects verified cross-tenant fixes against silent regression during refactors.

## Out of scope

- Per-tenant rate limiting (Caddy's `caddy-ratelimit` zones in the root `Caddyfile` and `backend/utils/rate_limit.py` limit by client IP, not by tenant)
- Tenant deletion / GDPR erasure flows
- Cross-tenant data sharing UI
