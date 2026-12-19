# `scripts/`

Repo tooling: CI gates, build steps, operational tasks, and diagnostics.
Run from the repo root — Python via `uv run python scripts/<name>.py`, shell via
`bash scripts/<name>.sh`. Anything that talks to a live service reads its target
from env vars or config, never hard-coded infra.

## CI / build / git hooks (load-bearing — removing these breaks a gate or the build)

| Script | Wired into |
|---|---|
| `generate_openapi.py` | backend + frontend `Dockerfile` (build step), `frontend` `gen:types`, the `regen-openapi` pre-push hook |
| `generate_bot_source_catalog.py` | `make ci` (`--check`), syncs known bot catalog artifacts across backend/frontend/Rust |
| `generate_catalog_artifacts.py` | `make ci` (`--check`), syncs `LOG_FIELD_CATALOG` targets across Rust/TS/SQL |
| `generate_route_catalog.py` | `make ci` (`--check`), syncs `catalog_data/routes.json` targets |
| `check_eslint_count.sh` | `make ci`, `ci.yml` — frontend ESLint ceiling ratchet (drive-to-zero) |
| `check_no_console_otel.sh` | `make ci`, `ci.yml` — guards against `OTEL_EXPORTER=console` in deployed env (ADR-08) |
| `check_no_handrolled_retry.sh` | `make ci`, `ci.yml` — enforces shared `backend.core.retry` helper over ad-hoc retry loops |
| `check_no_inline_metric_coalesce.sh` | `make ci`, `ci.yml` — enforces canonical metric expression helpers over inline SQL `COALESCE` |
| `check_no_raw_dateparse.sh` | `make ci`, `ci.yml` — enforces `backend.utils.date_utils.parse_iso_utc` over raw date parsing |
| `check_no_raw_urllib.sh` | `make ci`, `ci.yml` — forbids raw `urllib.request` in favor of shared HTTP helpers |
| `check_secret_values.py` | `make ci`, `ci.yml` — scans tracked files for credential exposures |
| `check_security_invariants.py` | `make ci` + `ci.yml` — named security-invariant manifest gate (`scripts/security_invariants.json`) |
| `validate_deploy_config.sh` | `make deploy-validate`, `ci.yml` — validates Helm, Compose, and deploy configs |
| `check_osv.py` | `make ci`, `ci.yml` — runs `osv-scanner`, derives severity, fails on threshold |
| `perf_gate.sh` | `perf-nightly.yml`, `make` — compares `tests/perf/latest.json` against `baseline.json` |
| `emit_perf_latest.py` | emits `tests/perf/latest.json` for the gate above (`--rows N` / `PERF_NUM_ROWS`) |
| `refresh_fastly_cidrs.py` | `cidr-refresh.yml` weekly workflow (`--check` mode also runnable locally) |
| `run_contract_backend.py` | frontend vitest MSW helper (`frontend/__tests__/helpers/msw/handlers.ts`) + Playwright `global-setup.ts` + `e2e.yml` |

## Operational (run by an operator; not in CI)

| Script | Purpose |
|---|---|
| `analyze_web_vitals.py` | Report over the RUM Web Vitals JSONL sink (`--out`, `--purge`). |
| `admin_certificates.py` | Mints long-lived CA, server, and client mTLS certificates for the admin gateway (`docs/deploy/admin-mtls.md`). |
| `local_stack_processes.py` | Identifies and cleanly stops local stack processes (`./run.sh --stop`). |
| `release_compute.py` | Packages and releases Fastly Compute Wasm artifacts. |
| `restore_from_fos.py` | Restores a fresh High-Scale installation from Fastly Object Storage (`backend/high_scale/cold_start_restore.py`). |
| `setup_pg_schema.py` | Idempotent PostgreSQL 16 metadata schema bootstrap (`metadata-schema-init` container / manual init). |
| `backfill_high_scale.py` | Backfills High-Scale ClickHouse tables from archived or FOS raw log batches. |
| `clickhouse_replay.py` | Replays quarantined or archived batches into High-Scale ClickHouse tables. |

`restore_from_fos.py` is non-interactive by default and accepts credentials only
through the environment. Set `FASTLY_API_KEY` (required; the restore workflow mints
a fresh bucket-scoped FOS access key via the Fastly API), then pass only non-secret
restore options:

```bash
uv run python scripts/restore_from_fos.py \
  --service-id "$SERVICE_ID" \
  --bucket "$FOS_BUCKET" \
  --region "$FOS_REGION"
```

## Diagnostics

| Script | Purpose |
|---|---|
| `dev/verify_observability.py` | Diagnostic CLI verifying OTel traces, Prometheus metrics, and structured log delivery. |
