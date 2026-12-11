"""System health snapshot, system-metrics sampler, VCL health, and ingest status/ledger admin endpoints."""

from __future__ import annotations

import asyncio
import contextvars
import logging
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any
from weakref import WeakKeyDictionary

from fastapi import Depends, HTTPException, Query

from backend.core import fos_client as _db_mod
from backend.core import metadata as _meta_mod
from backend.core.request_context import require_admin
from backend.core.request_telemetry import query_registry
from backend.core.share_db import get_setting, set_setting
from backend.ingest_status import (
    get_ingest_status,
    list_ingest_ledger_entries,
    purge_ingest_ledger_entries,
    retry_ingest_ledger_entries,
)
from backend.models.admin import (
    DebugSettingsResponse,
    DebugSettingsUpdateBody,
    HealthSnapshotResponse,
    IngestLedgerActionRequest,
    IngestLedgerActionResponse,
    IngestLedgerListResponse,
    IngestStatusResponse,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.router_utils import (
    make_error,
    redact_error_text,
)

from ._helpers import attach_debug_db_snapshot
from ._router import router
from .admin_queries import _ensure_enabled

_db: Any = _db_mod
logger = logging.getLogger(__name__)


_CACHE_TTL_SECONDS = 10.0
_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=_CACHE_TTL_SECONDS)
_HEALTH_SNAPSHOT_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=16, ttl_seconds=10.0)
_INGEST_STATUS_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=8, ttl_seconds=10.0)
_INGEST_STATUS_LOCK = threading.Lock()
_LOCK_STRIPES = 64
_locks_by_loop: WeakKeyDictionary[asyncio.AbstractEventLoop, list[asyncio.Lock]] = WeakKeyDictionary()


def _metrics_lock_for(service_id: str | None) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    stripes = _locks_by_loop.get(loop)
    if stripes is None:
        stripes = [asyncio.Lock() for _ in range(_LOCK_STRIPES)]
        _locks_by_loop[loop] = stripes
    return stripes[hash(service_id) % _LOCK_STRIPES]


async def sample_system_metrics_cached(service_id: str | None) -> dict[str, Any]:
    """Short-TTL, deduped wrapper around :func:`sample_system_metrics`."""
    if _CACHE_TTL_SECONDS > 0:
        cached: dict[str, Any] | None = _cache.get(service_id)
        if cached is not None:
            return cached

    lock = _metrics_lock_for(service_id)
    async with lock:
        if _CACHE_TTL_SECONDS > 0:
            cached = _cache.get(service_id)
            if cached is not None:
                return cached
        payload = await asyncio.to_thread(sample_system_metrics, service_id)
        if _CACHE_TTL_SECONDS > 0:
            _cache.set(service_id, payload)
        return payload


def reset_metrics_cache() -> None:
    """Clear the dedup cache + per-key locks."""
    _cache.clear()
    _HEALTH_SNAPSHOT_CACHE.clear()
    _INGEST_STATUS_CACHE.clear()
    _locks_by_loop.clear()


def _run_sampler_with_pg_cleanup(fn: Callable[[], Any]) -> Any:
    try:
        return _safe(fn)
    finally:
        try:
            from backend.core.metadata import pg_pool

            pg_pool.release_thread_connection()
        except Exception:
            pass


def sample_system_metrics(service_id: str | None) -> dict[str, Any]:
    """Snapshot every admin-overview metric for ``service_id``."""
    io_tasks: tuple[tuple[str, Callable[[], Any]], ...] = (
        ("health_snapshot", _sample_health_snapshot),
        ("slow_queries_count", lambda: _sample_slow_queries_count(service_id)),
        ("log_accounting", lambda: _sample_log_accounting(service_id)),
        ("metadata_storage", lambda: _sample_metadata_storage(service_id)),
    )
    with ThreadPoolExecutor(max_workers=len(io_tasks), thread_name_prefix="admin-sys-metrics") as pool:
        futs = {
            key: pool.submit(contextvars.copy_context().run, _run_sampler_with_pg_cleanup, fn) for key, fn in io_tasks
        }
        queries_summary = _safe(_sample_queries_summary)
        system_jobs = _safe(_sample_system_jobs)
        results = {key: fut.result() for key, fut in futs.items()}
    return {
        "health_snapshot": results["health_snapshot"],
        "queries_summary": queries_summary,
        "slow_queries_count": results["slow_queries_count"],
        "log_accounting": results["log_accounting"],
        "metadata_storage": results["metadata_storage"],
        "system_jobs": system_jobs,
    }


def _safe(fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except Exception:
        logger.debug("system-metrics sampler component failed", exc_info=True)
        return None


def _sample_health_snapshot() -> dict[str, Any]:
    return health_snapshot()


def _sample_queries_summary() -> dict[str, Any] | None:
    _ensure_enabled()
    return query_registry.summary()


def _sample_slow_queries_count(service_id: str | None) -> dict[str, Any] | None:
    if not service_id:
        return None
    _ensure_enabled()
    since_utc = time.time() - 24 * 3600
    return {
        "count": _meta_mod.count_slow_queries(service_id, since_utc=since_utc, threshold_ms=1000.0),
        "since_hours": 24,
        "threshold_ms": 1000.0,
    }


def _sample_log_accounting(service_id: str | None) -> dict[str, Any] | None:
    if not service_id:
        return None
    src = _db.get_source_for_service(service_id)
    if not src:
        return None
    from backend.models.admin import LogAccountingResponse
    from backend.routers.admin.log_accounting import _resolve_compute_log_accounting

    compute_fn = _resolve_compute_log_accounting()
    result = compute_fn(src, hours=24, by="hour")
    dumped: dict[str, Any] = LogAccountingResponse.with_telemetry(**result).model_dump(mode="json")
    return dumped


def _sample_metadata_storage(service_id: str | None) -> dict[str, Any] | None:
    if not service_id:
        return None
    from backend import config as svcconfig
    from backend.core.metadata import (
        DEFAULT_METADATA_RETENTION,
        get_metadata_storage_stats,
    )

    stats = get_metadata_storage_stats(service_id)
    cfg = svcconfig.load_config(service_id) or {}
    retention = {**DEFAULT_METADATA_RETENTION, **(cfg.get("metadata_retention") or {})}
    return {**stats, "retention": retention}


def _sample_system_jobs() -> dict[str, Any]:
    from backend.cron.scheduler import get_system_jobs_snapshot

    return {"jobs": get_system_jobs_snapshot()}


_CacheRegistry.register("routers.admin.health._cache", _cache)
_CacheRegistry.register("routers.admin.health._HEALTH_SNAPSHOT_CACHE", _HEALTH_SNAPSHOT_CACHE)
_CacheRegistry.register("routers.admin.health._INGEST_STATUS_CACHE", _INGEST_STATUS_CACHE)
_CacheRegistry.register("routers.admin.health._locks_by_loop", _locks_by_loop)


@router.get("/admin/system-metrics", response_model=HealthSnapshotResponse)
@router.get("/admin/health", response_model=HealthSnapshotResponse)
@router.get("/admin/health-snapshot", response_model=HealthSnapshotResponse)
def health_snapshot(probe_fos: bool = False) -> dict[str, Any]:
    """One-shot health snapshot for the admin page system health card."""
    use_cache = "PYTEST_CURRENT_TEST" not in os.environ
    cache_key = bool(probe_fos)
    if use_cache:
        cached = _HEALTH_SNAPSHOT_CACHE.get(cache_key)
        if cached is not None:
            return dict(cached)

    out: dict[str, Any] = {}
    _collect_host_load_and_vcpus(out)
    out["memory"] = _collect_linux_memory_stats()
    _collect_disk_mount_usage(out)
    out["in_flight_runs"] = _collect_in_flight_cron_runs()

    from backend.config import config_lock_degraded

    out["config_lock_degraded"] = config_lock_degraded()
    out["observability"] = _collect_observability_mode()
    out["config_backup"] = _collect_config_backup_freshness()

    cron_out: dict[str, Any] = {"in_flight_runs": out["in_flight_runs"]}
    ch_out: dict[str, Any] = {}

    def _run_with_pg_cleanup(fn: Callable[[], Any]) -> Any:
        try:
            return fn()
        finally:
            try:
                from backend.core.metadata import pg_pool

                pg_pool.release_thread_connection()
            except Exception:
                pass

    n_workers = 3 if probe_fos else 2
    with ThreadPoolExecutor(max_workers=n_workers, thread_name_prefix="admin-health-snap") as pool:
        cron_fut = pool.submit(
            contextvars.copy_context().run,
            _run_with_pg_cleanup,
            lambda: _collect_cron_failures_and_scheduler_liveness(cron_out),
        )
        ch_fut = pool.submit(
            contextvars.copy_context().run,
            _run_with_pg_cleanup,
            lambda: _collect_clickhouse_and_high_scale_health(ch_out),
        )
        fos_fut = (
            pool.submit(
                contextvars.copy_context().run,
                _run_with_pg_cleanup,
                lambda: _probe_fos_reachability_by_service(),
            )
            if probe_fos
            else None
        )
        cron_fut.result()
        ch_fut.result()
        if fos_fut is not None:
            out["fos"] = fos_fut.result()

    cron_out.pop("in_flight_runs", None)
    out.update(cron_out)
    out.update(ch_out)

    if use_cache:
        _HEALTH_SNAPSHOT_CACHE.set(cache_key, dict(out))
    return out


def _collect_host_load_and_vcpus(out: dict[str, Any]) -> None:
    try:
        load1, load5, load15 = os.getloadavg()
        out["load"] = {"avg_1m": round(load1, 2), "avg_5m": round(load5, 2), "avg_15m": round(load15, 2)}
    except Exception:
        out["load"] = None

    try:
        import multiprocessing as _mp

        out["vcpus"] = _mp.cpu_count()
    except Exception:
        out["vcpus"] = None


def _collect_linux_memory_stats() -> dict[str, Any] | None:
    try:
        meminfo: dict[str, int] = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, _, rest = line.partition(":")
                v = rest.strip().split()
                if v and v[0].isdigit():
                    meminfo[k.strip()] = int(v[0]) * 1024
        total = meminfo.get("MemTotal", 0)
        avail = meminfo.get("MemAvailable", 0)
        return {
            "total_mb": round(total / 1024 / 1024),
            "available_mb": round(avail / 1024 / 1024),
            "used_pct": round((1 - avail / total) * 100, 1) if total else None,
        }
    except Exception:
        return None


def _collect_disk_mount_usage(out: dict[str, Any]) -> None:
    import shutil

    for path, label in (("/app/data", "data_mount"), ("/", "root_disk")):
        try:
            d = shutil.disk_usage(path)
            out[label] = {
                "total_gb": round(d.total / 1024 / 1024 / 1024, 1),
                "used_gb": round(d.used / 1024 / 1024 / 1024, 1),
                "free_gb": round(d.free / 1024 / 1024 / 1024, 1),
                "used_pct": round(d.used / d.total * 100, 1) if d.total else None,
            }
        except Exception:
            out[label] = None


def _collect_in_flight_cron_runs() -> list[dict[str, Any]]:
    try:
        from backend.cron.scheduler import list_active_runs

        in_flight = []
        for entry in list_active_runs():
            raw_started = entry.get("started_at")
            started_at = (
                datetime.fromtimestamp(raw_started, tz=UTC).isoformat()
                if isinstance(raw_started, (int, float))
                else raw_started
            )
            in_flight.append(
                {
                    "run_id": entry["run_id"],
                    "service_id": entry.get("service_id"),
                    "task": entry.get("task"),
                    "started_at": started_at,
                }
            )
        return in_flight
    except Exception:
        return []


def _collect_cron_failures_and_scheduler_liveness(out: dict[str, Any]) -> None:
    latest_run_ts: str | None = None
    try:
        from backend import config as _svcconfig
        from backend.core.metadata.usage_log import latest_cron_per_task

        failures: list[dict[str, Any]] = []
        service_ids = list(_svcconfig.list_service_ids())

        def _fetch_cron_for(sid: str) -> tuple[str, dict[str, Any] | None]:
            try:
                return sid, latest_cron_per_task(sid, exclude_error_messages=("Process interrupted by server restart",))
            except Exception:
                return sid, None
            finally:
                try:
                    from backend.core.metadata import pg_pool

                    pg_pool.release_thread_connection()
                except Exception:
                    pass

        if len(service_ids) > 1:
            with ThreadPoolExecutor(
                max_workers=min(4, len(service_ids)), thread_name_prefix="admin-cron-health"
            ) as pool:
                per_service = [
                    fut.result()
                    for fut in [
                        pool.submit(contextvars.copy_context().run, _fetch_cron_for, sid) for sid in service_ids
                    ]
                ]
        else:
            per_service = [_fetch_cron_for(sid) for sid in service_ids]

        for sid, per_task in per_service:
            if not per_task:
                continue
            for task, run in per_task.items():
                started_at = run.get("started_at")
                if isinstance(started_at, str) and started_at and (latest_run_ts is None or started_at > latest_run_ts):
                    latest_run_ts = started_at
                if run.get("status") == "error":
                    failures.append(
                        {
                            "service_id": sid,
                            "task": task,
                            "status": run.get("status"),
                            "started_at": started_at,
                            "error_message": run.get("error_message"),
                        }
                    )
        failures.sort(key=lambda f: f.get("started_at") or "", reverse=True)
        out["recent_cron_failures"] = failures[:50]
    except Exception:
        out["recent_cron_failures"] = []

    try:
        running_count = len(out.get("in_flight_runs") or [])
        for r in out.get("in_flight_runs") or []:
            sa = r.get("started_at")
            if isinstance(sa, str) and sa and (latest_run_ts is None or sa > latest_run_ts):
                latest_run_ts = sa
        sched_age_s: float | None = None
        if latest_run_ts:
            try:
                parsed_ts = datetime.fromisoformat(latest_run_ts.replace("Z", "+00:00"))
                if parsed_ts.tzinfo is None:
                    parsed_ts = parsed_ts.replace(tzinfo=UTC)
                sched_age_s = max(0.0, round((datetime.now(UTC) - parsed_ts).total_seconds(), 1))
            except Exception:
                sched_age_s = None
        out["scheduler"] = {
            "last_run_at": latest_run_ts,
            "age_s": sched_age_s,
            "running_count": running_count,
        }
    except Exception:
        out["scheduler"] = None


def _collect_observability_mode() -> dict[str, Any] | None:
    try:
        from backend.core.request_telemetry import effective_exporter
        from backend.utils.telemetry import effective_format

        return {
            "log_format": effective_format(),
            "otel_exporter": effective_exporter(),
        }
    except Exception:
        return None


def _collect_config_backup_freshness() -> dict[str, Any] | None:
    try:
        import json as _json

        from backend import config as _cfg

        marker_path = os.environ.get("CONFIG_BACKUP_MARKER") or str(
            _cfg.DATA_DIR / "system" / "last_config_backup.json"
        )
        backup: dict[str, Any] | None = None
        if os.path.exists(marker_path):
            try:
                with open(marker_path) as _f:
                    raw = _json.load(_f)
                last_at = raw.get("at")
                age_s: float | None = None
                if last_at:
                    from backend.utils.date_utils import parse_iso_utc

                    dt = parse_iso_utc(str(last_at))
                    if dt is not None:
                        age_s = max(0.0, (datetime.now(UTC) - dt).total_seconds())
                backup = {"last_backup_at": last_at, "age_s": age_s, "source": raw.get("remote")}
            except Exception:
                backup = {"last_backup_at": None, "age_s": None, "source": None}
        return backup
    except Exception:
        return None


def _probe_fos_reachability_by_service() -> dict[str, Any] | None:
    try:
        from backend import config as _svcconfig

        configs = list(_svcconfig.list_configs())

        def _probe_one(cfg: dict[str, Any]) -> tuple[str, dict[str, Any]]:
            sid = str(cfg.get("service_id") or cfg.get("name") or "")
            try:
                src = _svcconfig.config_to_source(cfg)
                return sid, _db.fos_reachable(src)
            except Exception as e:
                return sid, {"reachable": False, "error": redact_error_text(e)[:200]}

        def _probe_worker(cfg: dict[str, Any]) -> tuple[str, dict[str, Any]]:
            try:
                return _probe_one(cfg)
            finally:
                try:
                    from backend.core.metadata import pg_pool

                    pg_pool.release_thread_connection()
                except Exception:
                    pass

        if len(configs) > 1:
            with ThreadPoolExecutor(max_workers=min(4, len(configs)), thread_name_prefix="admin-fos-probe") as pool:
                return dict(
                    fut.result()
                    for fut in [pool.submit(contextvars.copy_context().run, _probe_worker, cfg) for cfg in configs]
                )
        return dict(_probe_one(cfg) for cfg in configs)
    except Exception:
        return None


def _collect_clickhouse_and_high_scale_health(out: dict[str, Any]) -> None:
    try:
        from dataclasses import asdict

        from backend.core.clickhouse import get_clickhouse_client
        from backend.high_scale.archive import (
            disk_snapshot_payload,
            topology_from_environment,
        )

        topology: dict[str, Any] | None
        try:
            topology = asdict(topology_from_environment())
        except ValueError:
            logger.warning("health snapshot: HIGH_SCALE_PROFILE is not a known topology profile")
            topology = None

        ch_health: dict[str, Any]
        try:
            ch_client = get_clickhouse_client()
            if ch_client is not None:
                ch_client.health()
                ch_health = {"reachable": True}
            else:
                ch_health = {"reachable": False}
        except Exception as ch_exc:
            ch_health = {"reachable": False, "error": redact_error_text(ch_exc)[:200]}

        out["clickhouse"] = ch_health
        out["high_scale"] = {"disk": disk_snapshot_payload(), "topology": topology, "clickhouse": ch_health}
    except Exception:
        logger.warning("health snapshot: high-scale block failed", exc_info=True)


@router.get(
    "/admin/debug-settings",
    response_model=DebugSettingsResponse,
)
def get_debug_settings() -> DebugSettingsResponse:
    """Return the debug settings for query debugging and API call panels."""
    query_vis = get_setting("query_debug_visibility") or "disabled"
    api_vis = get_setting("api_call_debug_visibility") or "disabled"
    return DebugSettingsResponse(
        query_debug_visibility=query_vis,
        api_call_debug_visibility=api_vis,
    )


@router.patch(
    "/admin/debug-settings",
    response_model=DebugSettingsResponse,
)
def update_debug_settings(body: DebugSettingsUpdateBody) -> DebugSettingsResponse:
    """Update the debug settings for query debugging and API call panels."""
    if body.query_debug_visibility is not None:
        if body.query_debug_visibility not in ("disabled", "admins", "analysts", "both"):
            raise HTTPException(
                status_code=400,
                detail=make_error("invalid_query_debug_visibility", "Invalid query_debug_visibility value"),
            )
        set_setting("query_debug_visibility", body.query_debug_visibility)

    if body.api_call_debug_visibility is not None:
        if body.api_call_debug_visibility not in ("disabled", "admins", "analysts", "both"):
            raise HTTPException(
                status_code=400,
                detail=make_error("invalid_api_call_debug_visibility", "Invalid api_call_debug_visibility value"),
            )
        set_setting("api_call_debug_visibility", body.api_call_debug_visibility)

    query_vis = get_setting("query_debug_visibility") or "disabled"
    api_vis = get_setting("api_call_debug_visibility") or "disabled"
    return DebugSettingsResponse(
        query_debug_visibility=query_vis,
        api_call_debug_visibility=api_vis,
    )


@router.get(
    "/admin/ingest/status",
    response_model=IngestStatusResponse,
    response_model_exclude_unset=True,
    dependencies=[Depends(require_admin)],
)
def api_ingest_status() -> dict[str, Any]:
    """Expose the APScheduler schedule, active in-process runs, and the
    ingest-ledger summary."""
    use_cache = "PYTEST_CURRENT_TEST" not in os.environ
    raw: dict[str, Any] | None = _INGEST_STATUS_CACHE.get("status") if use_cache else None
    if raw is None:
        with _INGEST_STATUS_LOCK:
            raw = _INGEST_STATUS_CACHE.get("status") if use_cache else None
            if raw is None:
                raw = dict(get_ingest_status())
                if use_cache:
                    _INGEST_STATUS_CACHE.set("status", dict(raw))
    return attach_debug_db_snapshot(dict(raw))


@router.get(
    "/admin/ingest/ledger",
    response_model=IngestLedgerListResponse,
    dependencies=[Depends(require_admin)],
)
def api_ingest_ledger_list(
    status: str | None = Query(
        default="problem",
        description="Filter by ledger status ('problem', 'all', 'dead_letter', 'quarantined', 'discovered', 'claimed', 'committed')",
    ),
    service_id: str | None = Query(default=None, description="Optional service_id filter"),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> IngestLedgerListResponse:
    """List entries in ``ingest_ledger`` across services (defaults to dead_letter + quarantined)."""
    return IngestLedgerListResponse(
        **list_ingest_ledger_entries(status=status, service_id=service_id, limit=limit, offset=offset)
    )


@router.post(
    "/admin/ingest/ledger/retry",
    response_model=IngestLedgerActionResponse,
    dependencies=[Depends(require_admin)],
)
def api_ingest_ledger_retry(body: IngestLedgerActionRequest) -> IngestLedgerActionResponse:
    """Reset ``dead_letter`` / ``quarantined`` ledger entries back to ``discovered``."""
    _INGEST_STATUS_CACHE.clear()
    items = [item.model_dump() for item in body.items] if body.items else None
    return IngestLedgerActionResponse(
        **retry_ingest_ledger_entries(items=items, status=body.status, service_id=body.service_id)
    )


@router.post(
    "/admin/ingest/ledger/purge",
    response_model=IngestLedgerActionResponse,
    dependencies=[Depends(require_admin)],
)
def api_ingest_ledger_purge(body: IngestLedgerActionRequest) -> IngestLedgerActionResponse:
    """Delete ``dead_letter`` / ``quarantined`` entries from ``ingest_ledger``."""
    _INGEST_STATUS_CACHE.clear()
    items = [item.model_dump() for item in body.items] if body.items else None
    return IngestLedgerActionResponse(
        **purge_ingest_ledger_entries(items=items, status=body.status, service_id=body.service_id)
    )
