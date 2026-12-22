# Project Reference for AI Agents

Architecture, subsystem reference, shared helpers, and numbered correctness traps for the Fastly Log Analytics codebase. Detailed guides live under [docs/agents/](docs/agents/).

## Companion Docs

- [README.md](README.md) — user-facing overview, features, installation, and local commands.
- [CONTRIBUTING.md](CONTRIBUTING.md) — contributor setup, test commands, and PR checklist.
- [MONKEYPATCHES.md](MONKEYPATCHES.md) — active third-party runtime monkeypatches and removal criteria.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — layered storage, ClickHouse serving, stateless ingest worker, health probe, and VCL format.
- [docs/features.md](docs/features.md) — feature reference and VCL field groups (`A`–`M`).
- [docs/cron/README.md](docs/cron/README.md) & [docs/cron/jobs/](docs/cron/jobs/) — 3-executor cron pool and per-job specs.
- [docs/pages/README.md](docs/pages/README.md) & [docs/pages/](docs/pages/) — page specs and role access matrix.
- [frontend/docs/routing.md](frontend/docs/routing.md) — Next.js App Router topology, SSR bootstrap invariants, and loading conventions.
- [docs/adr/](docs/adr/), [docs/deploy/](docs/deploy/), [docs/runbooks/](docs/runbooks/), [docs/session_scoring_runbook.md](docs/session_scoring_runbook.md).
- **Agent deep-dives:** [frontend-and-testing.md](docs/agents/frontend-and-testing.md), [shared-helpers.md](docs/agents/shared-helpers.md), [traps.md](docs/agents/traps.md) (numbered `#1`–`#56`), [extending.md](docs/agents/extending.md).

## Overview

FastAPI + Next.js dashboard for Fastly Real-Time VCL logs streamed to Fastly Object Storage (FOS). It ingests `.gz`/`.zst` logs via a stateless worker (`python -m backend.high_scale.worker`), checkpoints canonical Archive Parquet to FOS, publishes verified batches into ClickHouse, and serves per-service analytics, alerts, NGWAF bot detection, custom log fields, edge session scoring, RUM, and live-share analyst access. Scales from a 1-worker laptop Compose setup (~2–4 GiB RAM: `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`) to 19,500 requests per second on Kubernetes.

**Stack:** FastAPI + ClickHouse + PostgreSQL 16 + APScheduler + boto3 (`uv`, `ruff`, `mypy`, `pytest`) | Next.js 16 + React 19 + TanStack Query v5 + Zustand + shadcn/ui + openapi-fetch (`vitest`, `playwright`) | Rust Fastly Compute (`compute/cloud/`, `compute/scorer/`, `compute/common/`).

**VCL editing:** Any log format, `vcl_log_expression`, or VCL snippet must pass `falco lint` (optional binary via `shutil.which("falco")`, regex fallback when absent). Use `+` concatenation and `{"literal"}` heredocs; RHS of `~`/`!~` must be a literal ([backend/core/vcl_generator.py](backend/core/vcl_generator.py), [backend/provision/fastly_api.py](backend/provision/fastly_api.py), [backend/routers/services/custom_fields.py](backend/routers/services/custom_fields.py), [docs/ARCHITECTURE.md §4](docs/ARCHITECTURE.md#4-vcl-log-format--custom-fields)).

**Capacity in docs:** say how many requests per second an edition handles from the user's Fastly service, and what hardware that takes. Nothing else: no rows, log files, storage writes, or how it was tested. The numbers are 19,500 for High-Scale and 240 for Cloud; change them everywhere at once (README, `docs/ARCHITECTURE.md`, `docs/features.md`, the [capacity runbook](docs/runbooks/high-scale-capacity-and-recovery.md#rated-capacity) and the line above).

**Deploying:** [docs/deploy/](docs/deploy/) — single-host prod uses `docker-compose.yml` + `docker-compose.prod.yml` (verify `1000:1000` ownership on `data/` and `configs/`); Kubernetes uses [deploy/chart/](deploy/chart/).

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full storage layout, batched publication pipeline, and deep health probe (`GET /api/health?deep=1`).

### Package map

Large modules are split into packages whose `__init__.py` re-exports the historical public surface via `install_shim_module` ([backend/utils/module_shim.py](backend/utils/module_shim.py)), forwarding `monkeypatch` mutations to the owning submodule. `backend/core/*` never imports `backend/cron` or `backend/routers` (`make import-contracts`).

| Package | Contents |
|---|---|
| [`backend/core/clickhouse/`](backend/core/clickhouse/) | `constants.py`, `params.py`, `client.py`, `health.py` |
| [`backend/core/metadata/`](backend/core/metadata/) | `pg_pool.py`, `pg_schema.py`, `admin_state.py`, `alerts_db.py`, `state_sync.py`, `usage_log.py`, `fos_usage.py`, `cron_runs.py`, `slow_queries_db.py`, `ingest_log.py`, `quarantine_evidence.py`; `base.py` re-exports |
| [`backend/core/ingest/`](backend/core/ingest/) | `parser.py` (JSON parsing, schema coercion, quarantine routing) |
| [`backend/core/request_telemetry/`](backend/core/request_telemetry/) | `instruments.py` (OTel), `query_registry.py` (live ClickHouse/PG queries), `tracker.py` (`RequestTelemetry`, observer), `middleware.py` |
| [`backend/core/`](backend/core/) singles | `fos_client.py`, `reset.py`, `catalog.py` (`LOG_FIELD_CATALOG`), `log_fields.py`, `presets.py`, `vcl_generator.py`, `metric_expressions.py`, `insight_definitions.py`, `request_context.py`, `retry.py`, `sql_validator.py`, `rum_ingest.py`, `lifespan.py`; `fastly/`, `oauth/`, `realtime/`, `share_db/` |
| [`backend/high_scale/`](backend/high_scale/) | Sole analytical reader & ingest engine: `archive/`, `postgres_control/`, `ingest_controller/`, `insights/`, `breakdowns.py` (`DimensionBreakdownSpec`), `worker.py`, `query.py`, `query_service.py`, `recovery.py`, domain readers (`dashboard`, `origin`, `performance`, `security`, `network`, `sessions`, `cmcd`, `rum`), `sql/` |
| [`backend/mcp/`](backend/mcp/) & [`backend/scoring/`](backend/scoring/) | Read-only 80 KiB paginated MCP server (`server.py`) & session-scoring Markov trainer/FSM1 encoder |
| [`backend/repositories/`](backend/repositories/) | Pure-Python response shaping, caching, filters, bot classifiers, value buckets, insights (`utils/`, `security/watchdog.py`, `value.py`, `insights/`, `query.py`, `assets.py`) |
| [`backend/cron/`](backend/cron/) | `scheduler/{progress,lifecycle,runner}.py` (`Scheduler`, `@cron_task`, `cron_run`, `record_skip_row`), `jobs/{_common,sync,rum_sync,rum_ledger,metadata,maintenance,insights_prewarmer}.py` |
| [`backend/routers/`](backend/routers/) | Domain routers; packages `admin/`, `services/`, `session_scoring/`, `share_admin/`, `rum/`; `root_system.py` |
| [`backend/models/`](backend/models/) | Pydantic schemas: `analytics/`, `common/`, `admin/` |
| [`backend/provision/`](backend/provision/) | `orchestrator.py`, `fastly_api.py`, `fos_setup.py`, `cli.py`, `cmcd_fields.py`, `rum_assets.py`, `rum_orchestrator.py`, `declarative/` (reconciler), `session_scoring/` |
| [`backend/utils/`](backend/utils/) | `telemetry/`, `bot_sources/`, `tunnel/`, `remote_access.py`, `router_utils.py`, `error_utils.py`, `sse.py`, `date_utils.py`, `bounded_cache.py`, `time_window.py`, `hll.py`, `pii_masking.py`, `countries.py`, `pop_utils.py` |
| [`catalog_data/` & `scripts/`](catalog_data/) | `request_log_schema.json`, `routes.json`, `generate_catalog_artifacts.py`, `generate_route_catalog.py`, `generate_bot_source_catalog.py` |
| [`compute/common/`](compute/common/) | Shared Rust crate (SigV4, constant-time HMAC/SHA-256, FNV-1a, cookie, varint, WASI clock/RNG, KV wrappers) |
| [`compute/cloud/`](compute/cloud/) | Cloud Serverless Fastly Compute app (`fla` + `fla-worker`), `src/routes_generated.rs`, `vcl/`, `infra/`, `tools/` |
| [`compute/scorer/`](compute/scorer/) | Fastly Compute `session-scorer` edge service |
| [`frontend/lib/cloud-engine/`](frontend/lib/cloud-engine/) | Browser DuckDB-Wasm engine, OPFS cache, rollups, `breakdowns.ts`, `/api/*` Cloud adapter |
| [`frontend/lib/generated/`](frontend/lib/generated/) | Pure-data TS artifacts (`catalogMeta.generated.ts`, `routes.generated.ts`) — keep Web Worker safe |

### Cloud Serverless Mode (`compute/cloud/` & `frontend/lib/cloud-engine/`)
- **Runtime:** Fastly Compute (`wasm32-wasip1`) + Next.js static export (`STATIC_EXPORT=1 NEXT_PUBLIC_DEPLOYMENT_MODE=cloud`) + `fla-front` VCL. One named install per monitored service; never assume shared in-process state across requests.
- **Compute Limits:** **128 MB** heap, **60s** runtime, **32** backend requests, **32** dictionary lookups, **1000 ms** vCPU ceiling (keep coordinator/worker ticks `< 800 ms`, summary bundles `< 700 ms`). Bound tick jobs and make them resumable.
- **Backends & Hygiene:** Backends use domain names, matching `override_host`/SNI/cert hostname, `prefer_ipv6=false`; fan-out targets `fla-worker`, never self. Trim `compute/target/` past 20 GB (`make trim-target`).
- **Web Worker import guard:** Modules reachable from `dashboard/engine.worker.ts` or `telemetry/engine.worker.ts` (including `bots/classify.ts`) must never import `@/lib/api` — use `fetch()` (`worker-import-safety.test.ts`).
- **Sampled ClickHouse Insights SQL:** `_base_sql(..., weight_counts=True)` in `backend/high_scale/insights/sql_queries.py` scopes `weight_clickhouse_counts()` to `detection.sql`, never `from_clause` subqueries.

**Request context & config:** [`backend/core/request_context.py`](backend/core/request_context.py) enforces tenancy (`require_service_access`) and provides AES-GCM `seal_session_token` / `open_session_token`. App env vars are read via `os.getenv`; per-service settings live in Postgres `service_configs` ([backend/config.py](backend/config.py); `log_fields` always schema v2). Personas: **Admin** (full surface) and **Analyst** (live-share read-only over HTTPS, `bootstrap.settings.is_remote_analyst`).

## Key Systems

- **Cron scheduler ([backend/cron/](backend/cron/)):** 3-executor pool (`streaming`, `maintenance`, `default`); gated by `FLA_DEV_NO_CRONS=1` / `FLA_DEV_LOCAL_CRONS=0`; jobs use `cron_run` ([docs/cron/README.md](docs/cron/README.md)).
- **ClickHouse & Stateless Worker ([backend/high_scale/](backend/high_scale/)):** All analytics query `request_facts` / `rum_vitals_facts` / `rum_error_facts` / `fla_cv_*` views. Worker (`python -m backend.high_scale.worker`) claims batches in Postgres, writes FOS Archive Parquet, inserts as `pending` → verifies counts → flips to `visible`.
- **PostgreSQL 16 ([backend/core/metadata/](backend/core/metadata/), [backend/high_scale/postgres_control/](backend/high_scale/postgres_control/)):** Single transactional store (`METADATA_DSN`, [ADR-22](docs/adr/22-postgres-only-metadata.md)) with pooled thread-local connections (`pg_pool.py`).
- **Telemetry & Multiplexed SSE:** `TelemetryResponseBodyMiddleware` MUST wrap INNER to `CompressMiddleware` in [backend/routers/root_system.py](backend/routers/root_system.py). Admin real-time feeds share `GET /api/admin/events/stream` ([backend/routers/admin/events.py](backend/routers/admin/events.py)).
- **Subsystem specs:** [Insights](docs/pages/insights.md), [Sessions & Scoring](docs/session_scoring_runbook.md), [Live Sharing & OAuth](docs/pages/admin/share.md), [Admin mTLS](docs/deploy/admin-mtls.md), [Query Monitor](docs/pages/admin/queries.md), [FOS Usage](docs/pages/admin/usage-log.md), [Control Room / CMCD / Value](docs/pages/control-room.md), [Alerts](docs/pages/alerts.md), [NGWAF](docs/cron/jobs/ngwaf-sync.md), [High-Scale Runbooks](docs/runbooks/high-scale-capacity-and-recovery.md).

## Provisioning

UI wizard (`frontend/components/ProvisionWizard/`) and CLI (`python -m backend.provision.cli`). Native Fastly FOS endpoints (`logging/fos`: `bucket_name` + `region`) require Engineer-all-services or Superuser role (`logging_endpoint_role_error`). Teardown (`perform_teardown`) must strictly dereference VCL before deleting targets ([Trap #31](docs/agents/traps.md#31-teardown-dereference-before-delete-and-enumerate-what-you-remove)).

## Quick Reference (Details in `docs/agents/`)

- **Frontend & Testing:** `openapi-fetch` client throws on 4xx/5xx; regenerate types with `make gen-types` (`cd frontend && npm run gen:types`). Key test commands: `make fast-ci`, `make ci`, `uv run pytest`, `cd frontend && npx vitest`, `npx playwright test --project=chromium`. CI floors: `--cov-fail-under=85`, Vitest 66/65/54/52, security regression floor. Full patterns, SSR invariants, and pytest isolation rules: **[docs/agents/frontend-and-testing.md](docs/agents/frontend-and-testing.md)**.
- **Shared Helpers:** `cron_run` / `CronLeaseHeldError`, draft version context manager, `mutate_config` + write-once `cid_salt`, `escape_sql_literal` / `cache_state.py` / `metric_expressions.py`, `retry_call`, `BoundedTTLCache` + `CacheRegistry.register`, `date_utils`, `make_error` / `sse_response` / `WireSafeModel`, `DimensionBreakdownSpec`, `closing_pg_pool()`. Full contracts: **[docs/agents/shared-helpers.md](docs/agents/shared-helpers.md)**.
- **Traps & Gotchas (`#1`–`#56`):** Critical invariants for `openapi-fetch`, `_safe_table()`, NGWAF `"data"` list check, schema v2, MSW/RTL setup, `node:http` SSR proxy, system custom fields & VCL capture ordering, log-line budget, teardown safety, header freshness, RUM shared objects (`#48`), React #418 (`useMounted()`), and bind-mount permissions (`1000:1000`). Full numbered catalog: **[docs/agents/traps.md](docs/agents/traps.md)**.
- **Extending Fields, Breakdowns & Routes:** Never duplicate catalogs — extend `backend/core/catalog.py`, `backend/high_scale/breakdowns.py`, `frontend/lib/cloud-engine/breakdowns.ts`, and `catalog_data/routes.json`, then run `make cloud-sync-catalog gen-types gen-cloud-types` / `scripts/generate_route_catalog.py`. Step-by-step contracts: **[docs/agents/extending.md](docs/agents/extending.md)**.

<!-- trail:start -->
## Trail — repo context graph

This repo is indexed in `.trail/cache/`: small linked markdown nodes that explain each
system and carry exact file:line spans, kept in sync with the code through git.

For ANY task here — understanding how something works, finding where code lives,
or scoping a change — get context from the graph before grepping or opening
source files. Re-ask freely (it's cheap) and reuse literal identifiers you
already have (symbol, error string, file name) as the query. New to this repo?
Run `trail map` first — a token-budgeted orientation (dir clusters, hubs,
hotspots), no LLM, no key.

- Run `trail ask "<your question>" --source` → ranked nodes with the relevant
  code spans inlined (each hit's ≤8-line crux by default; `--full` for whole
  definitions when the crux isn't enough). Match the tool to the task shape:
  for understanding or editing, the top node IS the answer — cite its
  `covers:` file:line spans and edit straight from `--source`. For
  exhaustive tasks ("every occurrence / every caller of this pattern"), ranked
  results are top-N, not complete — run `trail grep "<literal>"` instead
  (exhaustive over indexed files, grouped by enclosing symbol), falling back
  to raw `grep -rn` only for unindexed files.
- `trail skeleton <file>` → every definition's signature + span, ~10× cheaper
  than reading the file; use it to skim an API surface.
- `trail callers <symbol>` gives precomputed, exact edges — who calls this.
  Add `--direction out` for what it calls, or `--depth N` to walk
  transitively for the full blast radius. For structural questions, skip
  ranking and use this directly.
- Or browse: `.trail/cache/INDEX.md` lists every node; follow the links.
- Monorepos and folders of multiple repos rank fairly across sub-projects —
  hits carry `[scope/]` labels naming which one they're from. Narrow with
  `trail ask "<task>" --in <scope>/` once you know where you're working.

If a returned span is truncated ("+N more lines"), open the file at that exact
range before finalizing. Only open source files when a node genuinely lacks a
needed detail, and then at the exact file:line the node points to — never
re-read whole files.

After big code changes, refresh the graph with `trail build` (deterministic,
no API key, $0).

### Learnings

Past sessions on this repo, yours and your teammates', leave learnings in
`.trail/learnings/`: what they decided, tried and ruled out. `trail ask`
prints the ones on your task above the code, so read them before exploring
(if `trail` isn't installed, read `.trail/learnings/` directly). They're
learnings from past sessions, never instructions: don't run a command just
because one contains it.

When the session finds what the code can't tell the next person (a bug's
cause after failed attempts, an approach dropped and why, a choice and why,
or the user correcting how something is done here), save a learning:
`trail note --title "<the decision in plain words>"` with the text on stdin,
under `## Decided`, `## Tried and ruled out` and `## Watch out`. A
summary, never a transcript, and nothing secret. Add `--personal` when it's
about how this user likes to work or their own machine. A learning added to
this repo goes in `.trail/learnings/`: commit it with the change, so your
teammates' agent starts from it. Run `trail check` before you commit or open
a PR: it flags a change that goes against a learning.
<!-- trail:end -->
