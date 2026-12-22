"""Admin status helpers and SSE publishers.

Holds the in-process / Valkey sync-status publishers, the read-only ingest
ledger over ``high_scale_source_objects``, the in-process APScheduler schedule
and active-run snapshots, and the cached status payload served at
``/api/admin/ingest/status`` and on the ``ingest-status`` SSE channel. Ingest
runs in ``backend.high_scale.worker``.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import defaultdict, deque
from collections.abc import AsyncIterator
from typing import Any

from backend.config import SSE_BACKPLANE
from backend.utils.bounded_cache import CacheRegistry, SWRTTLCache

logger = logging.getLogger(__name__)


REPLAY_BUFFER_SIZE = 60


class _InProcessPublisher:
    def __init__(self, replay_size: int = REPLAY_BUFFER_SIZE) -> None:
        self._subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._replay_size = replay_size
        self._replay: dict[str, deque[dict]] = defaultdict(lambda: deque(maxlen=replay_size))

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Bind the publisher to the FastAPI asyncio loop.

        Must be called from inside a running event loop (typically the
        FastAPI ``lifespan`` startup phase). Cross-thread ``publish()`` calls
        before this binding are silently dropped.
        """
        self._loop = loop

    def publish(self, service_id: str, payload: dict) -> None:
        """Fan ``payload`` out to every subscriber for ``service_id``.

        Safe to call from any thread (APScheduler workers, threads spawned by
        the cron, etc.). Returns immediately; queue inserts happen on the
        asyncio loop.
        """
        with self._lock:
            self._replay[service_id].append(payload)
            queues = list(self._subscribers.get(service_id, ()))
        loop = self._loop
        if loop is None:
            return
        for q in queues:
            try:
                loop.call_soon_threadsafe(self._enqueue, q, payload)
            except RuntimeError:
                return

    @staticmethod
    def _enqueue(q: asyncio.Queue, payload: dict) -> None:
        if q.full():
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            q.put_nowait(payload)
        except asyncio.QueueFull:
            pass

    async def subscribe(self, service_id: str) -> AsyncIterator[dict]:
        """Async iterator that yields each published payload for ``service_id``
        until the caller stops iterating (e.g. SSE client disconnects → the
        endpoint generator is closed)."""
        q: asyncio.Queue = asyncio.Queue(maxsize=max(4, self._replay_size))
        with self._lock:
            replay = list(self._replay.get(service_id, ()))
            self._subscribers[service_id].add(q)
        try:
            for item in replay:
                yield item
            while True:
                yield await q.get()
        finally:
            with self._lock:
                subs = self._subscribers.get(service_id)
                if subs is not None:
                    subs.discard(q)
                    if not subs:
                        self._subscribers.pop(service_id, None)

    def subscriber_count(self, service_id: str) -> int:
        with self._lock:
            return len(self._subscribers.get(service_id, ()))

    def clear_history(self, service_id: str) -> None:
        with self._lock:
            self._replay.pop(service_id, None)


class SyncStatusPublisher(_InProcessPublisher):
    def __init__(self) -> None:
        super().__init__(replay_size=0)


publisher: Any
if SSE_BACKPLANE == "valkey":
    from backend.utils.telemetry import ValkeyPublisher

    publisher = ValkeyPublisher()
else:
    publisher = SyncStatusPublisher()


# Admin pages poll status every few seconds; the ledger totals are the slow part
# (one metadata scan per service) and move slowly, so reuse them with stale-while-revalidate.
_LEDGER_SUMMARY_CACHE: SWRTTLCache = SWRTTLCache(maxsize=1, ttl_seconds=30.0, stale_ttl_seconds=3600.0)
_LEDGER_SUMMARY_LOCK = threading.Lock()
_LEDGER_BG_GUARD = threading.Lock()
_ledger_bg_refreshing = False
CacheRegistry.register("ingest_status._LEDGER_SUMMARY_CACHE", _LEDGER_SUMMARY_CACHE)


def ingest_ledger_summary() -> dict[str, int]:
    """Aggregate High-Scale source-object status counts across all configured services."""
    global _ledger_bg_refreshing
    cached: dict[str, int] | None = _LEDGER_SUMMARY_CACHE.get("ledger")
    if cached is not None:
        return dict(cached)

    stale: dict[str, int] | None = (
        _LEDGER_SUMMARY_CACHE.get_stale("ledger") if isinstance(_LEDGER_SUMMARY_CACHE, SWRTTLCache) else None
    )
    if stale is not None:
        with _LEDGER_BG_GUARD:
            should_spawn = not _ledger_bg_refreshing
            if should_spawn:
                _ledger_bg_refreshing = True
        if should_spawn:

            def _refresh_ledger() -> None:
                global _ledger_bg_refreshing
                try:
                    with _LEDGER_SUMMARY_LOCK:
                        fresh = _read_ingest_ledger_summary()
                        _LEDGER_SUMMARY_CACHE["ledger"] = dict(fresh)
                except Exception as e:
                    logger.debug("[admin_status] background ledger refresh failed: %s", e)
                finally:
                    try:
                        from backend.core.metadata import pg_pool

                        pg_pool.release_thread_connection()
                    except Exception:
                        pass
                    with _LEDGER_BG_GUARD:
                        _ledger_bg_refreshing = False

            threading.Thread(target=_refresh_ledger, name="ingest-ledger-swr", daemon=True).start()
        return dict(stale)

    with _LEDGER_SUMMARY_LOCK:
        cached = _LEDGER_SUMMARY_CACHE.get("ledger")
        if cached is not None:
            return dict(cached)
        ledger = _read_ingest_ledger_summary()
        _LEDGER_SUMMARY_CACHE["ledger"] = dict(ledger)
        return dict(ledger)


def prewarm_ingest_status() -> None:
    """Best-effort startup pre-warm of the ingest-ledger summary."""
    try:
        ingest_ledger_summary()
    except Exception:
        logger.debug("[admin_status] ingest status pre-warm skipped", exc_info=True)
    finally:
        try:
            from backend.core.metadata import pg_pool

            pg_pool.release_thread_connection()
        except Exception:
            pass


def _read_ingest_ledger_summary() -> dict[str, int]:
    """Per-status source-object counts plus ``problem`` (see ``_LEDGER_PROBLEM_SQL``)."""
    ledger: dict[str, int] = {}
    sids = _resolve_ledger_service_ids()
    if not sids:
        return ledger
    try:
        with _control_plane().transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT status, count(*) FROM high_scale_source_objects WHERE service_id = ANY(%s) GROUP BY status",
                (sids,),
            ).fetchall()
            for status, count in rows:
                ledger[str(status)] = int(count)
            problem = connection.execute(
                f"SELECT count(*) FROM high_scale_source_objects WHERE service_id = ANY(%s) AND {_LEDGER_PROBLEM_SQL}",
                (sids,),
            ).fetchone()
            ledger["problem"] = int(problem[0]) if problem else 0
    except Exception as e:
        logger.debug("[admin_status] ledger summary failed: %s", e)
    return ledger


def inprocess_schedule_entries() -> list[dict[str, Any]]:
    """List registered in-process APScheduler jobs as {name, trigger, next_run_at} dicts."""
    entries: list[dict[str, Any]] = []
    try:
        import importlib

        sched = importlib.import_module("backend.cron.scheduler").get_scheduler()
        inner_sched = getattr(sched, "_sched", None) or getattr(sched, "scheduler", None)
        for job in inner_sched.get_jobs() if inner_sched is not None else []:
            next_run = getattr(job, "next_run_time", None)
            next_ts: float | None = None
            if next_run is not None:
                try:
                    next_ts = float(next_run.timestamp())
                except Exception:
                    next_ts = None
            entries.append(
                {
                    "name": str(job.id),
                    "trigger": str(job.trigger),
                    "next_run_at": next_ts,
                }
            )
        entries.sort(key=lambda item: item["name"])
    except Exception as e:
        logger.debug("[admin_status] inprocess_schedule_entries failed: %s", e)
    return entries


def inprocess_active_runs_entries() -> list[dict[str, Any]]:
    """Return currently executing in-process cron runs from cron_progress."""
    out: list[dict[str, Any]] = []
    try:
        from backend.cron.scheduler import list_active_runs

        for item in list_active_runs():
            run_id = item.get("run_id")
            if run_id is None:
                continue
            started_at = item.get("started_at")
            out.append(
                {
                    "run_id": int(run_id),
                    "service_id": str(item["service_id"]) if item.get("service_id") else None,
                    "task": str(item["task"]) if item.get("task") else None,
                    "started_at": float(started_at) if isinstance(started_at, (int, float)) else None,
                }
            )
    except Exception as e:
        logger.debug("[admin_status] inprocess_active_runs_entries failed: %s", e)
    return out


def get_ingest_status() -> dict[str, Any]:
    """Full status payload for the admin endpoint / SSE feeder."""
    return {
        "ledger": ingest_ledger_summary(),
        "inprocess_schedules": inprocess_schedule_entries(),
        "inprocess_active_runs": inprocess_active_runs_entries(),
    }


# A source object needs attention when its last attempt failed and it is still waiting to ingest, a worker's
# lease on it expired without releasing it, it vanished from Object Storage before it was ingested, or its raw
# object can't be deleted (``record_kept_sources``).
_LEDGER_PROBLEM_SQL = (
    "((status IN ('discovered', 'claimed') AND last_error IS NOT NULL) "
    "OR (status = 'claimed' AND lease_until < clock_timestamp()) "
    "OR status = 'source_missing' "
    "OR (status = 'acknowledged' AND last_error IS NOT NULL))"
)
_LEDGER_VALID_STATUSES = (
    "discovered",
    "claimed",
    "appended",
    "archived",
    "acknowledged",
    "source_deleted",
    "source_missing",
)


def _control_plane() -> Any:
    from backend.high_scale.postgres_control import PostgresControlPlane

    return PostgresControlPlane()


def _resolve_ledger_service_ids(service_id: str | None = None) -> list[str]:
    if service_id:
        return [service_id]
    from backend.config import list_configs

    seen: list[str] = []
    for svc in list_configs():
        sid = svc.get("service_id") or svc.get("name")
        if sid and str(sid) not in seen:
            seen.append(str(sid))
    return seen


def _epoch(value: Any) -> float | None:
    return float(value.timestamp()) if value is not None else None


def list_ingest_ledger_entries(
    status: str | None = "problem",
    service_id: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """List High-Scale source objects across configured services (or one), defaulting to problem rows."""
    sids = _resolve_ledger_service_ids(service_id)
    if not sids:
        return {"items": [], "total": 0}
    norm_status = (status or "problem").strip().lower()
    params: list[Any]
    if norm_status == "all":
        where_sql, params = "service_id = ANY(%s)", [sids]
    elif norm_status in _LEDGER_VALID_STATUSES:
        where_sql, params = "service_id = ANY(%s) AND status = %s", [sids, norm_status]
    else:
        where_sql, params = f"service_id = ANY(%s) AND {_LEDGER_PROBLEM_SQL}", [sids]
    try:
        with _control_plane().transaction(read_only=True) as connection:
            count_row = connection.execute(
                f"SELECT count(*) FROM high_scale_source_objects WHERE {where_sql}", params
            ).fetchone()
            rows = connection.execute(
                "SELECT service_id, object_key, domain, status, last_error, owner, lease_until, "
                "discovered_at, updated_at, size_bytes "
                f"FROM high_scale_source_objects WHERE {where_sql} "
                "ORDER BY updated_at DESC, object_key DESC LIMIT %s OFFSET %s",
                [*params, int(limit), int(offset)],
            ).fetchall()
    except Exception as e:
        logger.debug("[admin_status] list_ingest_ledger_entries failed: %s", e)
        return {"items": [], "total": 0}
    return {
        "items": [
            {
                "service_id": str(row[0]),
                "object_key": str(row[1]),
                "source_type": "rum" if str(row[2]).startswith("rum_") else "request",
                "status": str(row[3]),
                "last_error": row[4],
                "owner": row[5],
                "lease_until": _epoch(row[6]),
                "discovered_at": _epoch(row[7]),
                "updated_at": _epoch(row[8]),
                "size_bytes": int(row[9]) if row[9] is not None else None,
            }
            for row in rows
        ],
        "total": int(count_row[0]) if count_row else 0,
    }


_CACHE_TTL_S = 4.0
_cache: dict = {"at": 0.0, "value": None}
_lock = asyncio.Lock()


async def sample_ingest_status_cached():
    now = time.monotonic()
    if _cache["value"] is not None and now - _cache["at"] < _CACHE_TTL_S:
        return _cache["value"]
    async with _lock:
        now = time.monotonic()
        if _cache["value"] is not None and now - _cache["at"] < _CACHE_TTL_S:
            return _cache["value"]
        loop = asyncio.get_running_loop()
        value = await loop.run_in_executor(None, get_ingest_status)
        _cache["value"] = value
        _cache["at"] = time.monotonic()
        return value
