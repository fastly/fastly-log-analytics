# ADR-22 — PostgreSQL-Only Unified Metadata Storage

**Status:** Accepted
**Decided by:** v3.0.0 PostgreSQL unification, superseding [ADR-15](15-multi-writer-topology.md)
**Date:** 2026-09-24 (Updated 2026-11-04 for v3.0.0-beta1 unified ClickHouse architecture)

---

## Context

[ADR-15](15-multi-writer-topology.md) introduced a dual-mode storage topology: single-pod deployments used per-service SQLite files (`data/services/<id>.metadata.db`, `usage_log.db`, `remote_share.db`, `system_metrics.db`), while multi-pod deployments used PostgreSQL via `METADATA_DSN`.

In practice, maintaining dual-mode branching across every persistence layer caused severe operational and architectural liabilities:
1. **Concurrency and Lock Contention:** SQLite's file-level locking (`SQLITE_BUSY`, WAL writer locks) caused cron sync writers to block reader endpoints for seconds at a time.
2. **Dialect Divergence and Hidden Bugs:** Complex runtime SQL rewriting (`_rewrite_sql`, `_rewrite_insert_or`) was required to bridge SQLite and PostgreSQL semantics. Code tested under SQLite frequently encountered subtle PostgreSQL dialect gaps (such as `DOUBLE PRECISION` vs `REAL`, `rowid` semantics, or datetime string functions) in production.
3. **Data Integrity Risks:** SQLite triggers maintaining summary rollups (`usage_log_hourly_summary`) were absent under PostgreSQL, requiring duplicate maintenance paths.
4. **Maintenance Burden:** A custom connection pooling layer (`backend/core/sqlite_pool.py` (removed)), file-corruption quarantine logic, and ad-hoc WAL checkpointing permeated seven different packages.

As part of the breaking `v3.0.0` major release, we decided to eliminate SQLite entirely and standardize all runtime environments, automated tests, and CI pipelines exclusively on PostgreSQL 16.

---

## Decision

PostgreSQL 16 is the sole, mandatory operational metadata and control-plane storage engine across all deployments. Every deployment requires a valid `METADATA_DSN` environment variable.

### 1. File-by-File Migration Summary

- **`backend/core/metadata/base.py` & `cron_runs.py`:**
  - Deleted the SQLite connection pool, `ThreadLocalPool` references, and PRAGMA configuration.
  - `get_con()`, `get_con_readonly()`, `release_thread_connection()`, and `close_all_connections()` route directly and unconditionally to `backend.core.metadata.pg_pool`.
  - SQLite retry-on-locked error handlers were made passthroughs or updated to handle `psycopg.Error`.
- **`backend/core/metadata/usage_log.py`:**
  - Removed SQLite connection machinery from `usage_log_db.py`.
  - Replicated the historical SQLite `AFTER INSERT` and `AFTER DELETE` rollup triggers in Python:
    - `log_usage_calls` and `log_synthetic_usage` compute hourly rollups in memory and execute atomic `ON CONFLICT (service_id, hour, operation_class, operation_type) DO UPDATE SET count = ...` upserts in the same transaction as raw row inserts.
    - `reconcile_fastly_stats` calculates prior reconciliation rows, decrements them from `usage_log_hourly_summary`, inserts new reconciliation rows, and updates the summary.
  - Removed all `PRAGMA wal_checkpoint` calls.
- **`backend/core/share_db/`:**
  - Completely migrated `connection.py`, `schema.py`, `audit.py`, `invites.py`, `passcode.py`, `sessions.py`, `settings.py`, and `tos.py` to PostgreSQL.
  - Removed the SQLite file-quarantine recovery mechanism (`get_safe_share_db_connection`, `_recovery_marker`).
  - Retained `_SCHEMA` definitions so `pg_schema.py` continues to bootstrap live-share tables in PostgreSQL.
- **`backend/utils/ngwaf_bot_cache.py` (removed) & `backend/utils/rdns_cache.py` (removed):**
  - Added table and index DDL for `ngwaf_bots`, `ngwaf_sync_state`, and `rdns` to `backend/core/metadata/pg_schema.py`.
  - Replaced `sqlite_pool.open_small_cache_db` with `get_pg_thread_connection()`.
  - Replaced `aiosqlite` in `rdns_cache.py` with threaded batch execution (`asyncio.to_thread(_bulk_update_sync)`).
- **`backend/core/sqlite_pool.py` (removed):**
  - Completely deleted `sqlite_pool.py` and its unit tests (`tests/core/test_sqlite_pool.py` (test removed)).
- **`backend/config.py`:**
  - `config.validate_deployment_mode()` requires `METADATA_DSN` in all deployments.
- **Infrastructure (`docker-compose.yml`, `docker-compose.prod.yml`):**
  - Added a `postgres:16-alpine` service to local `docker-compose.yml` (on bridge network `app-network`, healthy dependency for `backend` and `worker`).
  - Added a hardened `postgres:16-alpine` service to `docker-compose.prod.yml` using `network_mode: host`, loopback-only binding (`listen_addresses=127.0.0.1`), persistent storage on `/mnt/app-data/postgres`, and no default fallback password.

---

## Consequences

### Positive
- **Complete Elimination of Database Lock Contention:** Crons and API readers run concurrently without `SQLITE_BUSY` deadlocks.
- **Unified Codebase:** Eliminated dual-mode code branches, SQLite connection pools, and WAL pragmas.
- **Dialect Consistency:** All metadata queries run against identical PostgreSQL schema and semantics across local dev, CI, and production.
- **Stateless Application Containers:** `/app/data` is no longer mounted to the host on macOS/Colima, eliminating cross-VM filesystem synchronization issues.

### Operational Changes
- **PostgreSQL Dependency:** Local development now requires a running PostgreSQL container (`docker compose up -d postgres`, `make dev`, or `make stack-up`). Zero-dependency SQLite execution is no longer supported.
- **Test Isolation:** Pytest suites (`tests/conftest.py`) automatically isolate test execution by provisioning dedicated per-worker PostgreSQL databases (`fla_test_slot<N>`, claimed via a Postgres advisory lock so concurrent runs never share one).

---

## Out of Scope & Follow-ups

1. **Typing Refinements:** Several functions currently accept `Any = None` for connection parameters; a future refactor can standardize these on `PgConnectionWrapper`.
2. **Test Shims Deprecation:** Compatibility attributes (`_DATA_DIR`, `_initialized`, `_local`) retained on modules to avoid breaking legacy fixtures can be pruned in a future cleanup cycle.
