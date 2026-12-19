# ADR-09 — Error Handling, Retry, and Idempotency

**Status:** Accepted

**Decided by:** Engineering retrospective

## 1. Context & Motivation

The codebase has several retry sites: inline `@tenacity.retry` decorators (the Fastly API client in [backend/core/fastly/client.py](../../backend/core/fastly/client.py), webhook delivery in [backend/cron/jobs/metadata.py](../../backend/cron/jobs/metadata.py)), the shared [`retry_call`](../../backend/core/retry.py) helper, and the High-Scale ingest's fenced claim and archive state machine ([ADR-21](21-high-scale-serving-architecture.md)). Each was added in response to a specific incident; this ADR writes down the model they collectively express.

The cost of not having the model written down: every new router and every new cron job re-derives whether/how to retry, and gets it slightly wrong, as the earlier stale-view, `ThreadPoolExecutor` ContextVar propagation and compaction-race fixes showed.

This ADR captures the model the existing code already expresses and makes it the contract for new code. It is not a redesign — every concrete claim below points at code that already works.

## 2. Decision

The codebase classifies operations along two axes: **what kind of failure can it survive** (retry classification) and **what must be true to make it safe to re-run** (idempotency contract). Every new endpoint, cron job, or sub-operation declares both implicitly by structure, and explicitly in its docstring when non-obvious.

### 2.1 Three retry tiers

| Tier | Trigger | Mechanism | Examples |
|---|---|---|---|
| **Fast-fail** | Auth, permission, validation errors (HTTP 4xx that aren't 429) | Raise to caller immediately; no retry adds value | `PermissionError`, `HTTPException(403)`, Pydantic validation |
| **Self-heal once** | A known transient race between writer and reader | A dedicated retry primitive that repairs the cause (for example, busts a cache) before its one retry | None in the backend today: the storage-race primitives went away with the pre-v3 DuckDB/Iceberg stack. The frontend's `STALE_VIEW_RETRY_OPTIONS` is the client-side equivalent. |
| **Bounded backoff** | Network / SDK contention (HTTP 5xx, 429, connection drops) | Inline `@tenacity.retry` decorators and `retry_call` | Fastly API calls, webhook delivery |

**The shared primitive.** New bounded-backoff retries use [`retry_call`](../../backend/core/retry.py): an explicit `retry_on` predicate (returning `False` re-raises immediately, so it can never broaden what is retried), `attempts`, exponential `base_delay`/`multiplier`/`max_delay` with optional `jitter`, an optional `max_elapsed` wall-clock budget, a `before_retry` hook for the one specialized recovery step (e.g. busting a view cache), and an injectable `sleep` for tests. It owns retry mechanics only; classification and recovery stay at the call site, which is why it is not a unified executor. A `for`/`while` loop with `try/except` and `sleep` is a hand-rolled retry: `make retry-guard` ratchets them (baseline only goes down). Loops whose timing `retry_call` cannot reproduce (a fixed sleep that also runs after the final attempt, a stepped schedule, status events yielded between attempts) are intentionally left as they are.

**Rules of thumb when adding a new retryable surface:**

- If the existing policy class fits, use it. Don't define a 4th retry decorator.
- A new self-heal primitive needs its own ADR amendment — it implies a new failure class we've decided is worth treating as recoverable. Don't quietly add one.
- Never retry a 401/403 / `PermissionError`. The user/auth state isn't going to change in the retry window.

### 2.2 The idempotency contract

**All cron jobs and all state-mutating operations MUST be safe to invoke twice.** "Twice" here means: if the process dies mid-operation, the next tick (or next request) can re-run the same logic without producing duplicate or corrupted state.

The codebase achieves this via four building-block patterns. Use one (or compose them); don't reinvent.

#### Pattern A — Mark-before-write
The High-Scale archive is the canonical example: a manifest row is recorded as `artifact_uploading` before its Parquet artifact goes to FOS, then moves through `artifact_verified` → `manifest_prepared` → `manifest_committed` (`high_scale_archive_manifests`, [`backend/high_scale/postgres_control/`](../../backend/high_scale/postgres_control/)). A crash at any step leaves a row that says exactly how far it got, so the next worker can finish or discard it.

**Use when:** the operation writes to disk OR mutates external state (FOS, CDN config, etc.). The mark must include enough information to reconstruct intent (the manifest row carries the artifact URI, checksum, size and coverage).

#### Pattern B — Deterministic naming
ClickHouse publication rows carry `publication_batch_uuid` ([`backend/high_scale/archive/clickhouse_batch.py`](../../backend/high_scale/archive/clickhouse_batch.py)): a `uuid5` of the service, domain, generation and batch id. Re-publishing the same batch produces the same `batch_id`, so a retry finds the first attempt's publication row and ClickHouse rows and either promotes them or deletes and re-inserts them, instead of counting the batch twice.

**Use when:** you need the second run to find/recognize the first run's output without separate bookkeeping.

#### Pattern C — Upsert over delete-then-insert
The 2026-06-09 incident (CHANGELOG v1.2.0) showed delete-then-insert under concurrent flushes can lose rows. Use `INSERT … ON CONFLICT DO UPDATE` for repeated writes to the same logical key (e.g., service-config `last_updated` rollups, `usage_log` aggregation).

**Use when:** the second invocation should update existing state, not duplicate it.

#### Pattern D — Per-service lock around destructive operations
`_get_service_lock` ([`backend/core/reset.py`](../../backend/core/reset.py)) serializes a service's data reset so two resets can't interleave; the reset also refuses to start while a cron run is busy. The lock is held only for the mutation window, with a bounded acquire timeout.

**Use when:** you delete or rewrite a service's data while other work for that service might run. Document the held region in a code comment.

### 2.3 Error classification at the boundary

What the HTTP layer surfaces to clients:

- **400-class** for caller-fault: validation, missing required param, unknown service ID, malformed query.
- **403** for tenancy/permission violations (the canonical surface; the [RequestContext](../../backend/core/request_context.py) gate enforces this structurally).
- **429** for self-imposed rate limits (e.g., long-running query already in flight for this service).
- **500-class** for server-fault, with the exception class name in the `detail` field when it doesn't leak sensitive info. **Never** include stack traces, query bodies, or internal paths in the response — those go to structlog only. At an `except` site whose text could carry server paths, upstream Fastly bodies or cid-salt material, call `raise_internal(logger, exc, code=...)` ([`router_utils`](../../backend/utils/router_utils.py)): it logs the full exception and returns only a generic code plus an `error_id` (and `request_id` when known) for correlation. Text that does reach an analyst passes through `redact_error_text` ([`backend/utils/telemetry/logging_config.py`](../../backend/utils/telemetry/logging_config.py), re-exported by `router_utils`), which strips absolute server paths, registered salts, URL credentials, secret-looking header/key-value/JSON fields and AWS access key IDs. Build the envelope with `make_error(code, message=None, **extras)`.
- A route that needs a service and did not get one answers **400 `service_id_required`** via `require_service_id(...)`, never FastAPI's 422 validation body.
- **503** for "transient — retry later" when self-heal-once exhausts. Clients with React-Query default behavior will retry; clients without should treat as 5xx-class.

Internal background work (cron, rollups, gap_heal) does not have an HTTP surface. Failures are logged at `error` level with structured fields (`service_id`, `task`, `attempt`) and surface via `/api/admin/health-snapshot` `recent_cron_failures`.

### 2.4 What gets retried at the React-Query / frontend boundary

[React-Query](../../frontend/) defaults apply unless explicitly overridden:

- 4xx responses (except 408, 429) do **NOT** retry. The `STALE_VIEW_RETRY_OPTIONS` ([frontend/lib/api.ts](../../frontend/lib/api.ts)) variant exists for endpoints that legitimately need client-side patience while the backend rebuilds; use it sparingly.
- 5xx responses retry per React-Query's default exponential backoff up to 3 attempts.
- Network errors retry the same way.

Don't add request-level retry logic in the frontend on top of React-Query. React-Query handles the wait.

## 3. Out of Scope

- **Circuit breakers / bulkheads / hystrix-style isolation.** Single-backend project; the failure surface that justifies a circuit breaker doesn't exist. Reach for the pattern only if a downstream dependency starts failing in a way that causes cascading slowness, which has not happened.
- **Graceful degradation cache layer.** The dashboard cache that v1.2.0 added then disabled (TTL=0) demonstrates the smell — caching to mask transient errors creates a coherence problem worse than the original symptom. Out of scope until a concrete cache-coherence design lands (it would itself need an ADR).
- **Per-request wall-clock timeout policy.** Uvicorn and ClickHouse timeouts exist; how aggressively the application enforces them is per-endpoint and lives in [ADR-07](07-feature-budgets.md) budget statements.
- **Third-party SDK retry behavior modification.** Keep retry behavior at the call site via `retry_call` rather than monkeypatching third-party SDK internals.
- **Frontend error handling beyond React-Query.** Toast styling, error boundary UX, retry-affordance buttons live in the frontend codebase and are not the backend philosophy's concern.
- **Distributed consistency primitives.** Single process, single backend. We don't need consensus or distributed locks.

## 4. Failure Modes & Recovery

| Scenario | Behavior |
|---|---|
| New retry decorator added without ADR amendment | Code review catches; the three tiers in §2.1 (fast-fail / self-heal-once / bounded-backoff) cover everything that's come up. A 4th policy is a smell. |
| Cron job ships without idempotency contract | The next time the process dies mid-tick, the recovery path either no-ops (good) or duplicates state (bad). Code review is the only gate; there's no automated idempotency test suite. |
| Self-heal retry runs in a loop indefinitely | All self-heal primitives are bounded to a single retry. If the second attempt fails, the error surfaces. If you see infinite-retry behavior, the wrapping layer is recursing — read the call chain. |
| ContextVar isolation regression (cross-tenant leak) | Caught by [security_regression](../../tests/) test marker and CI regression suite. The 2026-06-06 incident is the canonical case; the named manifest gate in `scripts/check_security_invariants.py` and `scripts/security_invariants.json` prevents silent removal or renaming of critical coverage. |

## 5. Verification

This ADR succeeds if:

- A new contributor adding a cron job grep-reads this doc, finds the "Pattern A — Mark-before-write" section, and applies it without help.
- `git log --grep="retry"` over the next year shows additions that fit one of the three tiers; nobody invents a 4th decorator.
- Production incidents that involve retry behavior cite a specific tier ("self-heal exhausted", "bounded backoff didn't recover") rather than "the retry didn't work."
- Every named security invariant in `scripts/security_invariants.json` is verified by `scripts/check_security_invariants.py`, preventing silent removal or renaming of audited fixes.

It fails if the codebase accumulates `try/except`-with-sleep retry loops in router handlers, or if a new cron job ships without a stated idempotency pattern.

## 6. Rollback

This ADR describes existing patterns; the patterns are load-bearing and cannot be rolled back without re-introducing the incidents that produced them. Rolling back the ADR means deleting the doc; the code stays.

If a specific decision in this ADR turns out wrong (e.g., we decide we DO want a 4th retry tier), amend the relevant section with the new decision and a one-line rationale. Don't delete and re-write — the change history is the audit trail.
