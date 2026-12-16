# ADR-08 — Observability Strategy

**Status:** Accepted (Storage Updated by [ADR-22](22-postgres-only-metadata.md))
**Decided by:** Engineering retrospective

> [!NOTE]
> **Architectural Amendments (v3.0):**
> - **PostgreSQL 16 Unified Storage ([ADR-22](22-postgres-only-metadata.md)):** Layer 4 (`usage_log`) has migrated from per-service SQLite `metadata.db` to unified PostgreSQL 16 (`usage_log` and `usage_log_hourly_summary`), queryable across all deployments via `/api/admin/log-accounting`.
> - **Unified ClickHouse Telemetry ([ADR-21](21-high-scale-serving-architecture.md)):** ClickHouse query spans and stateless worker telemetry are integrated into system vitals and Prometheus/OpenTelemetry metrics.
> - **Optional private receivers (2026-10):** The existing OTLP/HTTP
>   exporters can send directly to private Prometheus/Tempo receivers through
>   the opt-in Compose overlays or the Helm chart's separate minimal
>   profile. No Collector or Grafana is required; existing defaults are unchanged.
>   See the [deployment guide](../deploy/observability.md) for resource/retention
>   bounds, private Prometheus UI access, and the distinct container-SDK and
>   normal-request delivery proofs. Neither proves all-endpoint coverage or durability.

## 1. Context & Motivation

Early v2/v3 hardening wired OpenTelemetry (spans + metrics + structlog correlation) and added a custom thread-wait histogram. The mechanics work; what's missing is a doc that says **what** is monitored, **what** the operator should look at when something is wrong, and **how** the exporter is supposed to be turned on in a real production environment.

The 2026-06-10 OTel-spam incident is the canonical motivating failure: `OTEL_EXPORTER` defaulted to `console`, so every metric tick wrote a 50-line JSON blob to backend stdout and every request emitted a span dump. ~1 MB/min of unconsumable noise polluted prod logs for weeks before anyone noticed. The fix was structural — make the exporter opt-in — but the absence of a strategy doc meant nobody had a checklist that would have caught it pre-ship.

This ADR codifies the four things that need to be true for production observability: a named set of signals, a named exporter target (or an honest "none, by design"), a debug playbook for the failure modes that have actually happened, and a contract for what future endpoints/jobs MUST emit.

## 2. Decision

Observability is structured as four layers, each with a named owner, a defined output target, and a documented use case. Operators consult the layers in the order listed — the higher layers are cheap; the lower layers exist for when the higher ones aren't enough.

### 2.1 The four signal layers

| Layer | What it captures | Output | Consumed via |
|---|---|---|---|
| **HTTP responses** | per-request status, `BaseResponse._section_timings`, `_debug_queries` when `DEBUG_RESPONSES=1` | response body | browser devtools, ad-hoc `curl` |
| **Structlog (stdlib bridge)** | named events (`logger.info("event", key=val)`), warnings, errors, exceptions, OTel trace_id/span_id when a span is active; **uvicorn access/server logs** too — `bridge_uvicorn_loggers()` (lifespan startup) re-points uvicorn's loggers onto the root handler, so they render through the same chain (the two pre-startup boot lines are the only exception) | container stdout — console by default (`STRUCTLOG_FORMAT=console`); structured JSON lines when `STRUCTLOG_FORMAT=json` for downstream log aggregators (see §3) | `docker compose logs backend`, external log aggregator |
| **OpenTelemetry spans + metrics** | request-scoped spans, query/call sub-events, `app.thread_wait_ms` histogram (defined by `thread_wait_histogram()` in `instruments.py`; no production code path records it yet) | configurable via `OTEL_EXPORTER` (`none` / `console` / `otlp` when wired) | exporter destination |
| **PostgreSQL usage_log** | every FOS/CDN op with byte count, duration, function caller, Class-A/B classification | PostgreSQL `usage_log` / `usage_log_hourly_summary` → `/api/admin/log-accounting` endpoint | admin UI's cost panel |

### 2.2 Endpoint-class p95 targets (initial, revise on real data)

These are the budgets [ADR-07](07-feature-budgets.md) endpoints declare against. They are intentionally coarse — narrow per-endpoint targets live in the endpoint's docstring.

| Class | p95 warm | p95 cold | Notes |
|---|---|---|---|
| `/api/health`, `/api/log-extents`, nav/bootstrap | < 200ms | < 500ms | Cache-only or trivial |
| Dashboard analytics panels | < 800ms | < 1.5s | ClickHouse minute projections / facts |
| Sessions / raw-logs tables (paginated) | < 3s | < 5s | ClickHouse query bound |
| Admin one-shot reports (`/api/admin/health-snapshot`, `/api/admin/log-accounting`) | < 10s | n/a | Manual operator pull |

These are not SLOs (we make no uptime promise). They are the line at which a regression is worth investigating; budget misses get revised, not fire-drilled, per ADR-07 §2.4.

### 2.3 Exporter wiring contract

[`backend/core/request_telemetry/instruments.py`](../../backend/core/request_telemetry/instruments.py#L33) reads `OTEL_EXPORTER` to select the exporter:

- `none` (default in prod) — SDK uninitialised; spans/metrics record against global no-op providers; zero network/disk cost. Right answer for "we're not running a collector yet."
- `console` (explicit development-only choice) — `ConsoleSpanExporter` +
  `ConsoleMetricExporter`. Writes to stdout. **Never set in prod** — the
  2026-06-10 incident is the load-bearing reason. Unset still means `none`.
- `otlp` — the existing `_setup_sdk` in
  [`instruments.py`](../../backend/core/request_telemetry/instruments.py#L46) uses OTLP/HTTP
  exporters with both explicit full signal endpoints. It supports direct
  Prometheus metrics and Tempo traces; a Collector is not required. Metrics
  export every 15 seconds; span sampling follows the SDK configuration.

The exporter choice is honest about reality: there is no production collector today, so the production default is `none`. The frontend bug-report flow + per-service `usage_log` queries cover the cost-attribution use case that an OTLP backend would otherwise own.

### 2.4 Debug playbook — the three failure modes we've actually seen

Each entry: symptom → first thing to look at → next thing → resolution if known. Add new entries here when an incident requires more than 10 minutes of code-reading to diagnose.

#### A. Dashboard panels stall during cron activity
**Symptom:** browser sees panel queries take seconds where they normally take hundreds of ms; correlated with sync/commit cron firing.
**Look at:** `app.thread_wait_ms` p95 on the dashboard endpoint once a pool records it (nothing does yet). Pool-wait p95 > 50ms = pool saturation; > 200ms = red flag.
**Then:** check `/api/admin/health-snapshot` for `in_flight_runs` overlap. Check `backend.cron.scheduler.progress.list_active_runs()` output.
**Resolution:** ClickHouse serving removes the per-service DuckDB view-warming path; inspect `cron_runs` for ingestion backlog and query ClickHouse / PostgreSQL telemetry via `/api/admin/health-snapshot` and `/api/admin/queries`.

#### B. Analyst dashboard 403 spam on admin endpoint
**Symptom:** backend stdout shows repeated `GET /api/<some-admin-endpoint> HTTP/1.1 403 Forbidden` from non-loopback IPs.
**Look at:** the endpoint path. Is it under `_ANALYST_BLOCKED_SUBPATHS` in [backend/utils/remote_access.py](../../backend/utils/remote_access.py)?
**Then:** find the FE caller. The frontend probably needs to switch to an analyst-safe sibling endpoint (ADR-12 sibling pattern), not paper over with a query param.
**Resolution:** the 2026-06-10 incident shipped `/api/log-extents` as the analyst-safe projection of `/api/sync-status`. New similar incidents follow the same pattern.

#### C. FOS / CDN cost spike
**Symptom:** Fastly billing or Class-A counter in `/api/admin/log-accounting` shows order-of-magnitude jump from baseline.
**Look at:** `usage_log` aggregates per `function_name`. The 2026-05-20 incident was 517K manifest reads from one function path.
**Then:** check git history on the storage/ingest modules; if a caching or batching fix was reverted or rebased away, it likely re-opened the regression.
**Resolution:** depends on root cause. Restore the relevant caching/batching guard or pin the affected dependency back to a known-good version.

### 2.5 What every new endpoint / cron job MUST emit

Minimum bar for "good citizen" instrumentation. Reviewer enforces at PR time:

- **HTTP endpoint**: nothing extra — `BaseResponse._section_timings` + structlog access log covers it. Only add a span event for sub-operations that take > 100ms.
- **Cron job**: must call `start_progress` / `end_progress` ([backend/cron/scheduler/progress.py](../../backend/cron/scheduler/progress.py); `cron_run` does both) so `/api/admin/health-snapshot` reflects it. Errors must be `logger.exception("event", service_id=..., ...)`.
- **Sub-operation that hits FOS or CDN**: must flow through the existing helpers that write `usage_log` rows. Don't bypass; if a new code path needs FOS access, route it through the existing wrapper or add a wrapper that tags `function_name`.
- **Anything user-facing > 100ms**: name an OTel sub-span. `start_as_current_span("descriptive_name")` so traces are inspectable when the exporter is wired.

## 3. Out of Scope

- **Picking a production OTLP collector vendor.** Vendor selection (Honeycomb, Grafana Cloud, self-hosted Jaeger) is deferred until there's a concrete need a `usage_log` query cannot answer. The exporter switch is in place; flipping it on is one commit.
- **Synthetic uptime monitoring.** External (UptimeRobot-style) probes aren't part of the application. Provision via infrastructure when an SLO is committed.
- **Alerting + paging infrastructure.** No SLO → no alerts to page on. Operator monitors `/api/admin/health-snapshot` manually until that changes.
- **Per-user cost attribution.** `usage_log.function_name` is process-side; user-level billing is a different problem and is not implied by this ADR.
- **Distributed tracing across services.** Single backend, no service mesh. Not applicable.
- **Frontend perf budgets (LCP, TBT, bundle size).** Owned by [ADR-05](05-frontend-rendering-boundary.md).
- **Cache-coherence state-machine abstractions.** Explicitly rejected by the v2.0 retrospective based on the 2026-06-09 incident analysis — the bottleneck then was DuckDB view rebuild time, not cache policy (historical: ClickHouse serving removed the DuckDB view path, [ADR-21](21-high-scale-serving-architecture.md)).

## 4. Failure Modes & Recovery

| Scenario | Behavior |
|---|---|
| `OTEL_EXPORTER=console` accidentally set in prod | Backend stdout floods with JSON blobs. Detection: `docker compose logs --tail 200 backend \| grep -c resource_metrics`. Recovery: unset env var or set to `none`, restart container. The 2026-06-10 incident is the canonical case; the doc above § "what every new endpoint MUST emit" exists so this can't recur silently. |
| OTLP endpoint missing at boot | [`_setup_sdk`](../../backend/core/request_telemetry/instruments.py#L59) raises `ValueError` when `OTEL_EXPORTER=otlp` lacks either signal endpoint. Set both `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, or set `OTEL_EXPORTER=none`, then restart. |
| structlog config breaks (e.g. processor exception) | Process exit at boot. Recovery: revert the structlog change; structlog is load-bearing for the access log. Verify locally with `STRUCTLOG_FORMAT=json` before shipping any structlog-config change. |
| PostgreSQL `usage_log` write contention or table growth | Background writes slow down or fail. Recovery: prune or archive old `usage_log` rows (rolling telemetry log; aggregated into `usage_log_hourly_summary`) and inspect Postgres pool saturation. |
| `app.thread_wait_ms` histogram reports p95 > 200ms sustained (once a pool records it; nothing does yet) | Thread/connection saturation. Recovery: inspect `/api/admin/health-snapshot` and `/admin/queries` for long-running queries. |
| The in-memory cron progress tracker shows a stuck "running" status for a job that's actually dead | Every `cron_run` start calls `cleanup_progress_and_reap()`, whose `reap_zombie_runs()` evicts runs with no progress for 5 minutes (`_STALE_AFTER_SECONDS`), and `list_active_runs()` hides runs whose `cron_runs` row is already terminal (`_db_status_is_terminal`). Recovery: if it didn't, mark manually via SQL: `UPDATE cron_runs SET status='error' WHERE id=...`. |

## 5. Verification

This ADR has succeeded if, six months from now:

- A new endpoint shipped without instrumentation triggers a PR comment ("does this need a sub-span? does it write `usage_log`?") rather than landing silently.
- A new operator can read the four-layer table + debug playbook above and diagnose B (analyst 403) or A (cron stall) without code archaeology.
- `OTEL_EXPORTER=console` does not appear in any deployed env file — enforced by [scripts/check_no_console_otel.sh](../../scripts/check_no_console_otel.sh), wired into the CI backend job and `make ci` (the grep CI step this section called for).
- The thread-wait histogram (`app.thread_wait_ms`) is recorded and emitting — verifiable through the configured `OTEL_EXPORTER` (the health snapshot has no pool-wait field). Today the histogram is defined but nothing records it.

It has failed if observability decisions get made ad-hoc per endpoint, if the debug playbook hasn't grown to include incidents that demonstrably required code-reading to diagnose, or if `OTEL_EXPORTER` defaults change without an explicit ADR amendment.

## 6. Rollback

This ADR documents existing behavior; rolling back means undoing the strategy, not the code. Concretely:

- Delete this ADR; the OTel + structlog + usage_log code stays in place and keeps working.
- Remove the `STRUCTLOG_FORMAT` default in [`backend/utils/telemetry/logging_config.py`](../../backend/utils/telemetry/logging_config.py#L64) and the `OTEL_EXPORTER` default in [`backend/core/request_telemetry/instruments.py`](../../backend/core/request_telemetry/instruments.py#L33) if reverting to "no observability strategy."

No code changes, no infrastructure changes. The instrumentation is decoupled from the strategy doc.
