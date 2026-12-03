# ADR-24 (ADR-024) — PostgreSQL Thread-Affinity Pool, Dialect Shim, and Multi-Pod Lease Semantics

**Status:** Accepted
**Date:** 2026-12-02

## Context

After [ADR-22](22-postgres-only-metadata.md) standardized all operational metadata and control-plane tables on PostgreSQL 16 (`METADATA_DSN`), the persistence layer in `backend/core/metadata/` retained hundreds of synchronous call sites originally written against thread-local SQLite handles (`get_con(service_id)` without explicit `.close()` calls, single-statement auto-commit expectations, `?` positional placeholders, and `INSERT OR REPLACE` / `INSERT OR IGNORE` SQL).

Running that call pattern against `psycopg_pool.ConnectionPool` under FastAPI and multi-pod Kubernetes surfaced four production failure modes that cannot be simplified away without breaking concurrency, connection lifecycle, or multi-pod safety:

1. **Pool Exhaustion Against FastAPI/anyio Thread Ceilings:** Because `get_pg_thread_connection()` binds one connection per thread for the thread's lifetime, leaving `psycopg_pool` at its default `min_size=4, max_size=None` (which caps `max_size` at `min_size=4`) or undersizing it (`32`) caused synchronous FastAPI route handlers (40-thread default `anyio` limiter) plus background scheduler and real-time poller threads (measured at 36 concurrent threads) to block for 30 seconds and raise `PoolTimeout` (`503`).
2. **Connection Leaks When `anyio` Prunes Idle Worker Threads:** FastAPI executes sync dependencies and route handlers on `anyio` worker threads that `anyio` prunes after 10 seconds idle (`WorkerThread.MAX_IDLE_TIME`), outside any single HTTP request's cleanup scope. Worse, tracking checked-out `PgConnectionWrapper` instances in a strong-reference list prevented garbage collection — a live incident found 27 wrappers pinned in `_checked_out` while only 3 owning threads were still alive.
3. **Cross-Tenant Query Attribution on Shared Per-Thread Connections:** Unlike per-service SQLite files, a single per-thread PostgreSQL connection serves every `service_id` sequentially on that thread, requiring dynamic per-call tenant tagging for the Live Query Monitor (`backend.utils.telemetry._live_register`).
4. **Multi-Pod Cron Lease Races Under `autocommit=True`:** Under `autocommit=True`, a two-step `SELECT` check followed by `INSERT` into `job_runs` is not serialized across pods, allowing concurrent pods to double-start the same `(service_id, task)` cron run.

## Decision

### 1. `autocommit=True` and Thread-Ceiling Pool Sizing (`METADATA_PG_POOL_MAX=64`)
- `get_pg_pool()` opens `psycopg_pool.ConnectionPool` with `autocommit=True` and `_compat_row_factory` (`_CompatRow`, supporting both `row["col"]`, `row[0]`, and value-yielding `__iter__`). Single-statement writes commit immediately; `PgConnectionWrapper.commit()` and `.rollback()` are safe no-ops unless the caller enters an explicit `with con.transaction():` block.
- `METADATA_PG_POOL_MAX` defaults to `64` (`METADATA_PG_POOL_MIN=2`, `METADATA_PG_POOL_TIMEOUT=30`), clearing FastAPI's 40-thread `anyio` ceiling plus scheduler/poller threads with headroom while keeping `METADATA_PG_POOL_MAX * (backend + worker processes)` safely below PostgreSQL `max_connections` (e.g., 192 of 300 across 3 processes).

### 2. `WeakSet` Tracking, `weakref.finalize`, and Non-Blocking Busy Guards
- Checked-out thread-local wrappers live in `_checked_out: weakref.WeakSet[PgConnectionWrapper]`, never a strong-reference collection, so dead threads' wrappers become unreachable immediately when their `threading.local()` dictionary is cleared.
- `PgConnectionWrapper.__init__` registers `weakref.finalize(self, _return_to_pool_once, conn, self._returned, pool)` (rather than `__del__`, avoiding object resurrection and cycle-GC delays) so CPython reference counting returns the underlying `psycopg.Connection` to the pool the instant an `anyio` worker thread exits.
- `_return_to_pool_once()` guards `returned[0]` under `_return_once_lock` so explicit `release_pg_thread_connection()`, cross-thread `close_all_pg_connections()`, and the GC finalizer can never double-return (`putconn`) the same `libpq` connection.
- `PgConnectionWrapper._busy` (`threading.RLock`) wraps every cursor execution and transaction; `close_all_pg_connections()` acquires `_busy` non-blockingly (`blocking=False`) and skips in-flight wrappers so cross-thread teardown never frees a `libpq` socket underneath a running query.

### 3. Sequential Per-Call `_service_id` Stamping
- `PgConnectionWrapper._service_id` is mutable and re-stamped on every `backend.core.metadata.base.get_con(service_id)` call before the caller executes SQL on that thread. Because execution on any single Python thread is sequential, `_live_register` reads the exact active `service_id` without cross-service attribution bleed.

### 4. Atomic Partial-Unique-Index Cron Lease Acquisition
- `start_cron_run()` in `backend/core/metadata/cron_runs.py` first marks expired `job_runs` rows (`(heartbeat_at + lease_ttl_s) < now`) as `'reaped'` and then executes an atomic single-statement lease claim:
  ```sql
  INSERT INTO job_runs (service_id, job_name, started_at, heartbeat_at, lease_ttl_s, status)
  VALUES (?, ?, ?, ?, ?, 'running')
  ON CONFLICT (service_id, job_name) WHERE status = 'running' DO NOTHING
  ```
  backed by `idx_job_runs_running_lease` in `backend/core/metadata/pg_schema.py`. Across any number of concurrent `autocommit=True` pods, at most one pod observes `lease_cur.rowcount == 1`; every contender observes `0` and raises `CronLeaseHeldError`.

## Implementation & Code Pointers

- [`backend/core/metadata/pg_pool.py`](../../backend/core/metadata/pg_pool.py) — `get_pg_pool` (`autocommit=True`, `METADATA_PG_POOL_MAX=64`), `_checked_out` (`WeakSet`), `get_pg_thread_connection`, `release_pg_thread_connection`, `close_all_pg_connections`, `_return_to_pool_once`, `PgConnectionWrapper` (`_service_id`, `weakref.finalize`, `_busy`), and `_rewrite_sql` / `_rewrite_insert_or` / `_replace_placeholders_outside_literals`.
- [`backend/core/metadata/base.py`](../../backend/core/metadata/base.py) — `get_con(service_id)` per-call `_service_id` stamping on the thread-local `PgConnectionWrapper`.
- [`backend/core/metadata/cron_runs.py`](../../backend/core/metadata/cron_runs.py) — `start_cron_run._write` expired-lease reaping followed by `ON CONFLICT (service_id, job_name) WHERE status = 'running' DO NOTHING`.
- [`backend/core/metadata/pg_schema.py`](../../backend/core/metadata/pg_schema.py) — `idx_job_runs_running_lease` partial unique index DDL.

## Consequences

- Synchronous FastAPI endpoints and background threads never exhaust the metadata pool under normal concurrency, and pruned `anyio` threads return pool slots immediately without middleware cooperation.
- Multi-statement atomic updates must use `with con.transaction():` explicitly (e.g., `insert_ingested_files`), because bare `execute()` calls commit per statement.
- New SQLite-style `INSERT OR REPLACE` / `INSERT OR IGNORE` callers must register their conflict target in `_REPLACE_ON_CONFLICT_UPDATE` or `_IGNORE_TABLES` (enforced loudly by `NotImplementedError`).
