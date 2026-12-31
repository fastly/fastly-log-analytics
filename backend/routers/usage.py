"""Usage and cost estimation endpoints."""

from __future__ import annotations

import contextvars
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from backend.config import get_fastly_api_key
from backend.config import get_status as _DEFAULT_GET_STATUS
from backend.core.clickhouse import get_clickhouse_client
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.fastly.client import FASTLY_LOG_FIELDS, api_key_or_mock
from backend.core.fos_client import _get_fos_client
from backend.core.request_context import get_source, require_admin
from backend.core.service_defaults import (
    DEFAULT_LOG_PERIOD_SECONDS,
    DEFAULT_SNAPSHOT_INTERVAL_MINUTES,
)
from backend.high_scale._common import visible_publication_fence_sql
from backend.high_scale.ingest_controller import get_high_scale_service_registry
from backend.models.admin import (
    CurrentStorageResponse,
    PrefillRatesResponse,
    PrefillResponse,
    RumBreakdownPoint,
    UsageBandwidthResponse,
    UsageLogActivityResponse,
    UsageOperationsResponse,
    UsageRumBreakdownResponse,
)
from backend.models.admin.operations import UsageAvailability, UsageComputePoint, UsageComputeResponse
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.repositories import assets as repo
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    bucket_time_to_minute,
    digest_cache_key,
    register_service_cache_invalidator,
)
from backend.repositories.utils.response_shaping import SectionTimer
from backend.repositories.value import logging_policy_start
from backend.utils.bounded_cache import BoundedTTLCache, SWRTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.date_utils import window_to_epoch
from backend.utils.router_utils import query_errors, raise_internal

logger = logging.getLogger(__name__)

usage_router = APIRouter(
    prefix="/api/usage",
    tags=["usage"],
    responses=DEFAULT_ERROR_RESPONSES,
    dependencies=[Depends(require_admin)],
)
router = usage_router

_USAGE_CACHE_CONTROL = "private, max-age=30, stale-while-revalidate=120"


def _build_availability(
    *,
    complete: bool,
    reason: str | None = None,
    provenance: list[str] | None = None,
    unavailable: bool = False,
) -> UsageAvailability:
    prov = list(provenance or [])
    if complete and reason is None:
        return UsageAvailability(status="ok", complete=True, reason=None, provenance=prov)
    status: Literal["partial", "unavailable"] = "unavailable" if unavailable else "partial"
    return UsageAvailability(status=status, complete=False, reason=reason, provenance=prov)


def _normalize_bucket_ts(value: str, granularity: str) -> str:
    """Normalize naive UTC bucket strings to RFC3339 ``Z`` (daily stays ``YYYY-MM-DD``)."""
    if not value or granularity == "day" or value.endswith("Z"):
        return value
    if len(value) == 13 and value[10] == "T":
        return f"{value}:00:00Z"
    if len(value) == 16 and value[10] == "T":
        return f"{value}:00Z"
    if len(value) == 19 and value[10] == "T":
        return f"{value}Z"
    return value


def _set_usage_cache_control(response: Response) -> None:
    response.headers["Cache-Control"] = _USAGE_CACHE_CONTROL


_FASTLY_STATS_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
_STORAGE_INSPECTION_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=64, ttl_seconds=60.0)
_PREFILL_META_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=64, ttl_seconds=60.0)
_PREFILL_LOG_SIZE_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=64, ttl_seconds=60.0)
_EDGE_RATIO_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=64, ttl_seconds=60.0)
_EDGE_RATIO_NONE = object()
_LOG_SIZE_NONE = object()
_RUM_BREAKDOWN_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
_USAGE_RESPONSE_MEMO = ResponseMemo(ttl=330.0, maxsize=256, prewarmer=False, invalidate_on_ingest=False)
_USAGE_ROLLING_STORAGE_CACHE: SWRTTLCache = SWRTTLCache(maxsize=64, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_USAGE_LOG_ACTIVITY_CACHE: SWRTTLCache = SWRTTLCache(maxsize=128, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_USAGE_ROLLING_LOG_ACTIVITY_CACHE: SWRTTLCache = SWRTTLCache(maxsize=128, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_SOURCE_STORAGE_WINDOW_CACHE: SWRTTLCache = SWRTTLCache(maxsize=64, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_ARCHIVE_STORAGE_SUMMARY_CACHE: SWRTTLCache = SWRTTLCache(maxsize=64, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_PG_BILLING_SUMMARY_CACHE: SWRTTLCache = SWRTTLCache(maxsize=128, ttl_seconds=330.0, stale_ttl_seconds=86400.0)
_LOG_ACTIVITY_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="usage-log-activity")
_PREWARM_LOG_ACTIVITY_WINDOWS: tuple[tuple[int, str], ...] = ((1, "minute"), (6, "minute"), (168, "hour"))
_ACTIVITY_NEVER_CACHE_KEYS = frozenset({"is_cached", "_is_cached", "response_cache", "_response_cache"})
_rolling_storage_bg_guard = threading.Lock()
_rolling_storage_bg_inflight: set[Any] = set()
_CacheRegistry.register("routers.usage._FASTLY_STATS_CACHE", _FASTLY_STATS_CACHE)
_CacheRegistry.register("routers.usage._STORAGE_INSPECTION_CACHE", _STORAGE_INSPECTION_CACHE)
_CacheRegistry.register("routers.usage._PREFILL_META_CACHE", _PREFILL_META_CACHE)
_CacheRegistry.register("routers.usage._PREFILL_LOG_SIZE_CACHE", _PREFILL_LOG_SIZE_CACHE)
_CacheRegistry.register("routers.usage._EDGE_RATIO_CACHE", _EDGE_RATIO_CACHE)
_CacheRegistry.register("routers.usage._RUM_BREAKDOWN_CACHE", _RUM_BREAKDOWN_CACHE)
_CacheRegistry.register("routers.usage._USAGE_ROLLING_STORAGE_CACHE", _USAGE_ROLLING_STORAGE_CACHE)
_CacheRegistry.register("routers.usage._USAGE_LOG_ACTIVITY_CACHE", _USAGE_LOG_ACTIVITY_CACHE)
_CacheRegistry.register("routers.usage._USAGE_ROLLING_LOG_ACTIVITY_CACHE", _USAGE_ROLLING_LOG_ACTIVITY_CACHE)
_CacheRegistry.register("routers.usage._SOURCE_STORAGE_WINDOW_CACHE", _SOURCE_STORAGE_WINDOW_CACHE)
_CacheRegistry.register("routers.usage._ARCHIVE_STORAGE_SUMMARY_CACHE", _ARCHIVE_STORAGE_SUMMARY_CACHE)
_CacheRegistry.register("routers.usage._PG_BILLING_SUMMARY_CACHE", _PG_BILLING_SUMMARY_CACHE)


def _clear_swr_for_service(cache: SWRTTLCache, service_id: str) -> int:
    if not service_id:
        n = len(cache)
        cache.clear()
        return n
    removed = 0
    with cache.lock:
        for layer in (cache._cache, cache._stale):
            keys = [
                k for k in list(layer.keys()) if k == service_id or (isinstance(k, tuple) and k and k[0] == service_id)
            ]
            for k in keys:
                layer.pop(k, None)
                removed += 1
    return removed


def _invalidate_rolling_storage_cache(service_id: str) -> int:
    removed = 0
    for cache in (
        _USAGE_ROLLING_STORAGE_CACHE,
        _USAGE_LOG_ACTIVITY_CACHE,
        _USAGE_ROLLING_LOG_ACTIVITY_CACHE,
        _SOURCE_STORAGE_WINDOW_CACHE,
        _ARCHIVE_STORAGE_SUMMARY_CACHE,
        _PG_BILLING_SUMMARY_CACHE,
    ):
        removed += _clear_swr_for_service(cache, service_id)
    return removed


register_service_cache_invalidator(_invalidate_rolling_storage_cache, on_ingest=False)


def _swr_storage_fetch(
    cache: SWRTTLCache,
    key: Any,
    fetch: Any,
    *,
    label: str,
    should_cache: Any = None,
) -> Any:
    fresh = cache.get(key)
    if fresh is not None:
        return fresh
    stale = cache.get_stale(key)
    if stale is not None:
        inflight_key = (label, key)
        with _rolling_storage_bg_guard:
            already = inflight_key in _rolling_storage_bg_inflight
            if not already:
                _rolling_storage_bg_inflight.add(inflight_key)
        if not already:

            def _refresh() -> None:
                try:
                    val = fetch()
                    if should_cache is None or should_cache(val):
                        cache[key] = val
                except Exception:
                    logger.debug("usage_current_storage: background SWR refresh (%s) failed", label, exc_info=True)
                finally:
                    try:
                        from backend.core.metadata import pg_pool

                        pg_pool.release_thread_connection()
                    except Exception:
                        logger.debug("usage_current_storage: thread connection release failed", exc_info=True)
                    with _rolling_storage_bg_guard:
                        _rolling_storage_bg_inflight.discard(inflight_key)

            threading.Thread(target=_refresh, name=f"usage-{label}-swr", daemon=True).start()
        return stale
    val = fetch()
    if should_cache is None or should_cache(val):
        cache[key] = val
    return val


SCORER_BILLING_METRICS = (
    "bandwidth",
    "compute_requests",
    "compute_execution_time_ms",
    "compute_request_time_billed_ms",
    "kv_store_class_a_operations",
    "kv_store_class_b_operations",
)


def _fastly_api(
    entity_id: str | None,
    granularity: str,
    from_epoch: int,
    to_epoch: int,
    metrics: tuple[str, ...],
    api_key: str,
    group_by: Literal["region", "datacenter"] | None = None,
) -> dict[str, Any]:
    from backend.core.fastly.client import fastly_platform_metrics

    token_scope = sha256(api_key.encode()).hexdigest()[:16]
    cache_key = (entity_id, granularity, from_epoch // 60, to_epoch // 60, metrics, group_by, token_scope)
    cached = _FASTLY_STATS_CACHE.get(cache_key)
    if cached is not None:
        return dict(cached)
    response = fastly_platform_metrics(
        entity_id=entity_id,
        granularity=granularity,
        from_epoch=from_epoch,
        to_epoch=to_epoch,
        metrics=metrics,
        token=api_key,
        group_by=group_by,
    )
    _FASTLY_STATS_CACHE[cache_key] = response
    return dict(response)


def _compute_prefill_rates(
    source: dict[str, Any], *, include_metadata_averages: bool = True
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Local-config-only prefill payload (FAST path — no Fastly, no ClickHouse)."""
    from backend import config as svcconfig

    global_rates = svcconfig.load_usage_logging_config()
    result: dict[str, Any] = {
        "avg_log_file_size_kb": None,
        "estimated_bytes_per_line": None,
        "data_days": 0,
        "log_period_seconds": None,
        "sample_rate": 100,
        "edge_only": False,
        "delete_after": True,
        "log_retention_days": 30,
        "rum_retention_days": 30,
        "snapshot_interval_minutes": DEFAULT_SNAPSHOT_INTERVAL_MINUTES,
        "class_a_rate_per_1k": float(global_rates.get("class_a_rate_per_1k", 0.0025)),
        "class_b_rate_per_10k": float(global_rates.get("class_b_rate_per_10k", 0.004)),
        "cdn_egress_rate_per_gb": float(global_rates.get("cdn_egress_rate_per_gb", 0.12)),
        "cdn_request_rate_per_10k": float(global_rates.get("cdn_request_rate_per_10k", 0.01)),
        "storage_rate_per_gb_month": float(global_rates.get("storage_rate_per_gb_month", 0.02)),
        "min_billed_days": int(global_rates.get("min_billed_days", 30)),
        "billing_zone": str(global_rates.get("billing_zone", "MBZ200")),
        "fos_region": None,
        "rum_enabled": False,
        "rum_log_period": None,
        "rum_beacons_per_day": 0,
    }
    for rate in svcconfig.SCORER_RATE_FIELDS:
        result[rate] = float(global_rates.get(rate, svcconfig._USAGE_LOGGING_DEFAULTS[rate]))

    prov: dict[str, Any] = {}
    cfg: dict[str, Any] | None = None
    cfg_loaded = False
    try:
        cfg = svcconfig.load_config(source["name"])
        cfg_loaded = True
        if cfg:
            raw_prov = cfg.get("provisioning")
            prov = raw_prov if isinstance(raw_prov, dict) else {}
            raw_cron_sync = prov.get("cron_sync")
            cron_sync = raw_cron_sync if isinstance(raw_cron_sync, dict) else {}
            fos_region = cfg.get("fos_region") or prov.get("fos_region")
            if isinstance(fos_region, str) and fos_region.strip():
                fos_region_str = fos_region.strip()
                result["fos_region"] = fos_region_str
            result["sample_rate"] = int(prov.get("sample_rate", 100))
            result["edge_only"] = svcconfig.is_edge_only(cfg)
            result["rum_enabled"] = svcconfig.is_rum_enabled(cfg)
            rum_val = cfg.get("rum")
            rum_dict = rum_val if isinstance(rum_val, dict) else {}
            rum_lp = rum_dict.get("log_period")
            if rum_lp is None:
                rum_lp = cfg.get("rum_log_period")
            if rum_lp is not None and not isinstance(rum_lp, bool):
                try:
                    result["rum_log_period"] = int(rum_lp)
                except (ValueError, TypeError):
                    pass
            result["delete_after"] = bool(cron_sync.get("delete_after", True))
            result["log_retention_days"] = int(cron_sync.get("data_retention_days", 30))
            result["rum_retention_days"] = int(cron_sync.get("rum_retention_days", result["log_retention_days"]))
            result["snapshot_interval_minutes"] = svcconfig.resolve_snapshot_interval_minutes(cfg)
            try:
                from backend.core.log_fields import estimate_log_line_bytes

                lf_cfg = cfg.get("log_fields") or prov.get("log_fields", {})
                if not lf_cfg:
                    lf_cfg = {"groups": ["A", "B", "C", "D"], "field_overrides": {}}
                result["estimated_bytes_per_line"] = estimate_log_line_bytes(lf_cfg)
            except Exception:
                logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)
            try:
                from backend.provision import parse_period

                period_val = cfg.get("log_period", prov.get("log_period", DEFAULT_LOG_PERIOD_SECONDS))
                period_secs = period_val if isinstance(period_val, int) else parse_period(str(period_val))
                result["log_period_seconds"] = period_secs
            except Exception:
                logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)
    except Exception:
        logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)

    try:
        if cfg_loaded and svcconfig.get_status is _DEFAULT_GET_STATUS:
            cached_status = svcconfig.get_status(source["name"], config=cfg) if cfg is not None else {}
        else:
            cached_status = svcconfig.get_status(source["name"])
        if cached_status:
            avg_kb = cached_status.get("avg_log_size_kb")
            if avg_kb:
                result["avg_log_file_size_kb"] = round(float(avg_kb), 2)
            earliest = cached_status.get("earliest_log_at")
            latest = cached_status.get("latest_log_at")
            if earliest and latest:
                try:
                    from backend.utils.date_utils import parse_iso_utc

                    _now = datetime.now(UTC)
                    e_dt = parse_iso_utc(earliest) or _now
                    l_dt = parse_iso_utc(latest) or _now
                    result["data_days"] = max(1, (l_dt - e_dt).days + 1)
                except Exception:
                    logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)
    except Exception:
        logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)

    if include_metadata_averages:
        avg_nodes, rum_beacons = _compute_prefill_metadata_averages(
            source, rum_retention_days=int(result["rum_retention_days"])
        )
        if avg_nodes is not None:
            result["avg_nodes_per_flush"] = avg_nodes
        result["rum_beacons_per_day"] = rum_beacons

    return result, prov


def _compute_prefill_metadata_averages(
    source: dict[str, Any], *, rum_retention_days: int
) -> tuple[int | None, int | None]:
    """Compute (avg_nodes_per_flush, rum_beacons_per_day), running independent high-scale reads concurrently."""
    svc_name = str(source.get("name") or "")
    cached_meta = _PREFILL_META_CACHE.get(svc_name) if svc_name else None
    if cached_meta is not None:
        return cached_meta

    from backend.core import metadata as metadata_db

    # Prefill values are estimates: a failed high-scale read leaves that one field unknown (None, never 0)
    # and is not cached, so the calculator keeps its own default for it and the next visit retries.
    hs_service = get_high_scale_service_registry().resolve(svc_name) if svc_name else None
    if hs_service is not None:
        # High-scale source objects live in the Postgres ledger and beacons in ClickHouse RUM facts;
        # it never writes ``ingested_files``.
        from backend.high_scale.postgres_control import PostgresControlPlane
        from backend.high_scale.rum import rum_beacons_by_date

        rum_end = datetime.now(UTC)
        rum_start = rum_end - timedelta(days=int(rum_retention_days))

        def _read_nodes() -> tuple[int | None, bool]:
            try:
                avg = PostgresControlPlane().request_files_per_flush(svc_name)
            except Exception:
                logger.warning("prefill: high-scale nodes per flush unavailable for %s", svc_name, exc_info=True)
                return None, True
            return (round(avg) if avg else None), False

        def _read_rum() -> tuple[int | None, bool]:
            try:
                per_day = rum_beacons_by_date(hs_service, rum_start.isoformat(), rum_end.isoformat())
            except Exception:
                logger.warning("prefill: high-scale RUM beacons per day unavailable for %s", svc_name, exc_info=True)
                return None, True
            today = rum_end.strftime("%Y-%m-%d")
            counts = [n for day, (n, _) in per_day.items() if day != today] or [n for n, _ in per_day.values()]
            return (round(sum(counts) / len(counts)) if counts else 0), False

        def _run_prefill_nodes() -> tuple[int | None, bool]:
            from backend.core.metadata import pg_pool

            try:
                return _read_nodes()
            finally:
                pg_pool.release_thread_connection()

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="usage-prefill-meta") as pool:
            fut_nodes = pool.submit(contextvars.copy_context().run, _run_prefill_nodes)
            fut_rum = pool.submit(contextvars.copy_context().run, _read_rum)
            avg_nodes, nodes_failed = fut_nodes.result()
            rum_beacons, rum_failed = fut_rum.result()
        if svc_name and not (nodes_failed or rum_failed):
            _PREFILL_META_CACHE[svc_name] = (avg_nodes, rum_beacons)
        return avg_nodes, rum_beacons

    avg_nodes = None
    try:
        avg = metadata_db.get_node_count_avg(source["name"])
        if avg:
            avg_nodes = round(float(avg))
    except Exception:
        logger.debug("_compute_prefill_rates: step failed (ignored)", exc_info=True)

    rum_beacons = 0
    try:
        val = metadata_db.get_rum_beacons_avg_per_day(source["name"])
        rum_beacons = round(val) if val is not None else 0
    except Exception as e:
        logger.debug("Failed to calculate rum_beacons_per_day: %s", e)

    if svc_name:
        _PREFILL_META_CACHE[svc_name] = (avg_nodes, rum_beacons)
    return avg_nodes, rum_beacons


@usage_router.get(
    "/prefill/rates",
    response_model=PrefillRatesResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def prefill_rates(source: dict[str, Any] = Depends(get_source)) -> PrefillRatesResponse:
    """Instant prefill subset for stat cards."""
    result, _prov = _compute_prefill_rates(source, include_metadata_averages=False)
    resp: PrefillRatesResponse = PrefillRatesResponse.with_telemetry(**result)
    return resp


@usage_router.get(
    "/prefill",
    response_model=PrefillResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
async def prefill(source: dict[str, Any] = Depends(get_source)) -> PrefillResponse:
    import asyncio
    import time as _time

    from backend import config as svcconfig
    from backend.config import get_fastly_logging_service_id

    timer = SectionTimer()
    section_timings = timer.entries

    fast_result, _prov = _compute_prefill_rates(source, include_metadata_averages=False)
    result: dict[str, Any] = {
        "requests_per_day": None,
        "edge_requests_per_day": None,
        "edge_ratio": None,
        **fast_result,
    }

    async def _fetch_metadata() -> tuple[int | None, int | None]:
        return await asyncio.to_thread(
            _compute_prefill_metadata_averages,
            source,
            rum_retention_days=int(result["rum_retention_days"]),
        )

    async def _fetch_log_size() -> tuple[int, int, int] | None:
        service_id = str(source.get("name") or "")
        if not service_id or get_high_scale_service_registry().resolve(service_id) is None:
            return None
        cached = _PREFILL_LOG_SIZE_CACHE.get(service_id)
        if cached is _LOG_SIZE_NONE:
            return None
        if cached is not None:
            return cached
        from backend.high_scale.postgres_control import PostgresControlPlane

        try:
            sample = await asyncio.to_thread(lambda: PostgresControlPlane().request_log_size_sample(service_id))
        except Exception:
            logger.warning("prefill: high-scale log size unavailable for %s", service_id, exc_info=True)
            return None
        _PREFILL_LOG_SIZE_CACHE[service_id] = sample if sample is not None else _LOG_SIZE_NONE
        return sample

    api_key = api_key_or_mock(get_fastly_api_key(source["service_id"]))
    now = datetime.now(UTC)

    async def _fetch_stats() -> dict[str, Any] | None:
        if not api_key:
            return None
        svc_id = (
            source.get("logging_service_id") or source.get("service_id") or get_fastly_logging_service_id() or ""
        ).strip()
        to_ts = (int(now.timestamp()) // 300) * 300
        from_ts = to_ts - 3 * 86_400
        by = "day"
        try:
            if svc_id:
                return await asyncio.to_thread(
                    _fastly_api,
                    svc_id,
                    by,
                    from_ts,
                    to_ts,
                    ("requests", "edge_requests"),
                    api_key,
                )
            return await asyncio.to_thread(
                _fastly_api,
                None,
                by,
                from_ts,
                to_ts,
                ("requests", "edge_requests"),
                api_key,
            )
        except Exception:
            logger.warning("prefill: Fastly stats request failed for %s", svc_id or "account", exc_info=True)
            return None

    cached_status = svcconfig.get_status(source["name"]) or {}
    cached_edge_ratio = cached_status.get("edge_ratio")

    async def _fetch_edge_ratio() -> float | None:
        if "edge" not in svcconfig.active_log_field_ids(source):
            return None
        if cached_edge_ratio is not None:
            return float(cached_edge_ratio)

        def _edge_ratio_blocking() -> float | None:
            service_id = str(source.get("service_id") or source["name"])
            cached_ratio = _EDGE_RATIO_CACHE.get(service_id)
            if cached_ratio is _EDGE_RATIO_NONE:
                return None
            if cached_ratio is not None:
                return float(cached_ratio)
            hs_service = get_high_scale_service_registry().resolve(service_id)
            client = hs_service.client if hs_service is not None else get_clickhouse_client()
            if client is None:
                return None
            start_dt = (
                (now - timedelta(days=7)).astimezone(UTC)
                if now.tzinfo
                else (now - timedelta(days=7)).replace(tzinfo=UTC)
            )
            end_dt = now.astimezone(UTC) if now.tzinfo else now.replace(tzinfo=UTC)
            from backend.high_scale.aggregate_query import (
                _hourly_rollup_clean_pairs_sql,
                _hourly_rollup_v2_sql,
                can_use_hourly_rollup,
                hourly_rollup_params,
            )
            from backend.high_scale.value_rollup import split_minute_window

            agg_table = request_aggregates_read_table()
            fact_table = request_facts_read_table()
            agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
            fact_fence = visible_publication_fence_sql(
                "request", client=client, service_id=service_id, table=fact_table
            )
            int_start, int_end, edges = split_minute_window(start_dt, end_dt)
            agg_select = (
                "sumIf(request_count, lower(value) IN ('true', '1')) AS edge_true, "
                "sumIf(request_count, lower(value) IN ('true', '1', 'false', '0')) AS edge_obs"
            )
            params: dict[str, Any] = {"service_id": service_id}
            union_parts: list[str] = []
            cte_prefix = ""
            if int_start < int_end:
                hourly_bounds = can_use_hourly_rollup(client, "request", int_start, int_end)
                if hourly_bounds is not None:
                    h_start, h_end = hourly_bounds
                    params.update(hourly_rollup_params(h_start, h_end))
                    cte_prefix = f"WITH _clean_pairs AS ({_hourly_rollup_clean_pairs_sql()}) "
                    union_parts.append(
                        _hourly_rollup_v2_sql(
                            select=agg_select,
                            where="dimension = 'edge'",
                            clean_pairs_sql="SELECT bucket_start, max_generation FROM _clean_pairs",
                            clean_hours_sql="SELECT bucket_start FROM _clean_pairs",
                        )
                    )
                    agg_edge_clauses: list[str] = []
                    if int_start < h_start:
                        params["agg_l_s"] = int_start
                        params["agg_l_e"] = h_start
                        agg_edge_clauses.append(
                            "(bucket_start >= {agg_l_s:DateTime64(3)} AND bucket_start < {agg_l_e:DateTime64(3)})"
                        )
                    if h_end < int_end:
                        params["agg_r_s"] = h_end
                        params["agg_r_e"] = int_end
                        agg_edge_clauses.append(
                            "(bucket_start >= {agg_r_s:DateTime64(3)} AND bucket_start < {agg_r_e:DateTime64(3)})"
                        )
                    if agg_edge_clauses:
                        union_parts.append(
                            f"SELECT {agg_select} FROM {agg_table} "
                            f"WHERE service_id={{service_id:String}} AND dimension = 'edge' "
                            f"AND ({' OR '.join(agg_edge_clauses)}) AND {agg_fence}"
                        )
                else:
                    params["int_start"] = int_start
                    params["int_end"] = int_end
                    union_parts.append(
                        f"SELECT {agg_select} FROM {agg_table} "
                        "WHERE service_id={service_id:String} AND dimension = 'edge' "
                        "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
                        f"AND {agg_fence}"
                    )
            if edges:
                edge_preds: list[str] = []
                for idx, (lo, hi) in enumerate(edges):
                    params[f"edge_{idx}_s"] = lo
                    params[f"edge_{idx}_e"] = hi
                    edge_preds.append(
                        f"(event_timestamp >= {{edge_{idx}_s:DateTime64(3)}} "
                        f"AND event_timestamp < {{edge_{idx}_e:DateTime64(3)}})"
                    )
                if fact_table == REQUEST_FACTS_V2_TABLE:
                    edge_true_expr = "ifNull(`_cf_edge` = 1, 0)"
                    edge_obs_expr = "isNotNull(`_cf_edge`)"
                else:
                    edge_true_expr = "lower(custom_fields['edge']) IN ('true', '1')"
                    edge_obs_expr = "lower(custom_fields['edge']) IN ('true', '1', 'false', '0')"
                union_parts.append(
                    f"SELECT toUInt64(countIf({edge_true_expr})) AS edge_true, "
                    f"toUInt64(countIf({edge_obs_expr})) AS edge_obs FROM {fact_table} "
                    f"WHERE service_id={{service_id:String}} AND ({' OR '.join(edge_preds)}) AND {fact_fence}"
                )
            rows = client.execute(
                f"{cte_prefix}SELECT sum(edge_true) * 100.0 / nullIf(sum(edge_obs), 0) AS edge_ratio "
                f"FROM ({' UNION ALL '.join(union_parts)})",
                params,
            )
            if rows and rows[0].get("edge_ratio") is not None:
                val = round(float(rows[0]["edge_ratio"]), 2)
                _EDGE_RATIO_CACHE[service_id] = val
                return val
            _EDGE_RATIO_CACHE[service_id] = _EDGE_RATIO_NONE
            return None

        try:
            return await asyncio.to_thread(_edge_ratio_blocking)
        except Exception:
            logger.debug("prefill: step failed (ignored)", exc_info=True)
            return None

    _t = _time.perf_counter()
    (avg_nodes, rum_beacons), payload, edge_ratio, log_size = await asyncio.gather(
        _fetch_metadata(),
        _fetch_stats(),
        _fetch_edge_ratio(),
        _fetch_log_size(),
    )
    timer.mark("prefill_parallel_io", _t)

    if avg_nodes is not None:
        result["avg_nodes_per_flush"] = avg_nodes
    result["rum_beacons_per_day"] = rum_beacons
    if log_size is not None:
        decoded, compressed, rows = log_size
        result["measured_bytes_per_line"] = decoded / rows
        result["measured_compressed_bytes_per_line"] = compressed / rows

    if api_key:
        try:
            daily_reqs: dict[str, int] = {}
            daily_edge: dict[str, int] = {}
            missing_edge_days: set[str] = set()
            if payload:
                for rec in payload.get("data", []):
                    ts = rec.get("start_time")
                    if ts is None:
                        continue
                    day = datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d")
                    if rec.get("requests") is not None:
                        daily_reqs[day] = daily_reqs.get(day, 0) + int(rec["requests"])
                    if rec.get("edge_requests") is not None:
                        daily_edge[day] = daily_edge.get(day, 0) + int(rec["edge_requests"])
                    else:
                        missing_edge_days.add(day)
            today = now.strftime("%Y-%m-%d")
            complete_days = [d for d in daily_reqs if d != today]
            avg_days = complete_days if complete_days else list(daily_reqs)
            if avg_days:
                result["requests_per_day"] = round(sum(daily_reqs[d] for d in avg_days) / len(avg_days))
                if all(d in daily_edge and d not in missing_edge_days for d in avg_days):
                    result["edge_requests_per_day"] = round(sum(daily_edge[d] for d in avg_days) / len(avg_days))
        except Exception:
            logger.debug("prefill: step failed (ignored)", exc_info=True)

    if edge_ratio is not None:
        result["edge_ratio"] = edge_ratio

    debug_queries: list[Any] = []
    resp: PrefillResponse = PrefillResponse.with_telemetry(
        debug_queries=debug_queries, section_timings=section_timings, **result
    )
    return resp


def _get_storage_stats(src: dict[str, Any], start_str: str, end_str: str) -> dict[str, Any]:
    repo_fn = getattr(repo, "get_storage_stats", None)
    if callable(repo_fn):
        return repo_fn(None, src, start_str, end_str)
    from backend.core import metadata as metadata_db

    service_id = str(src.get("name") or src.get("service_id") or "")
    if get_high_scale_service_registry().resolve(service_id) is not None:
        # High-scale ingest records each source object in its Postgres ledger; it never writes ``ingested_files``.
        from backend.high_scale.postgres_control import PostgresControlPlane
        from backend.utils.date_utils import parse_window_str_to_dt

        window = PostgresControlPlane().source_storage_window(
            service_id, parse_window_str_to_dt(start_str), parse_window_str_to_dt(end_str)
        )
        return {
            "total_files": window["files"],
            "total_bytes": window["bytes"],
            "rum_bytes": window["rum_bytes"],
            **{k: v for k, v in window.items() if k.startswith("stored_")},
            "_debug_queries": [],
            "_debug_calls": [],
        }
    total_files, total_bytes = metadata_db.get_storage_stats_window(src["name"], start_str, end_str)
    return {
        "total_files": total_files,
        "total_bytes": total_bytes,
        "_debug_queries": [],
        "_debug_calls": [],
    }


def _get_log_activity(src: dict[str, Any], start_str: str, end_str: str, by: str) -> dict[str, Any]:
    repo_fn = getattr(repo, "get_log_activity", None)
    if callable(repo_fn):
        return repo_fn(src, start_str, end_str, by)
    from backend.core import metadata as metadata_db

    service_id = str(src.get("name") or src.get("service_id") or "")
    if get_high_scale_service_registry().resolve(service_id) is not None:
        # High-scale ingest records each source object in its Postgres ledger; it never writes ``ingested_files``.
        from backend.high_scale.postgres_control import PostgresControlPlane
        from backend.utils.date_utils import parse_window_str_to_dt

        buckets = PostgresControlPlane().source_activity(
            service_id, parse_window_str_to_dt(start_str), parse_window_str_to_dt(end_str), by
        )
        points = [{"time": t, "row_count": rows, "bytes": size} for t, rows, size in buckets]
        return {
            "data": points,
            "total_rows": sum(p["row_count"] for p in points),
            "total_bytes": sum(p["bytes"] for p in points),
            "granularity": by,
            "_debug_queries": [],
            "_debug_calls": [],
        }
    out = metadata_db.get_log_activity(service_id, start_str, end_str, by)
    return {**out, "_debug_queries": [], "_debug_calls": []}


def _round_fastly_epoch_window(from_ts: int, to_ts: int, by: str) -> tuple[int, int]:
    bucket_seconds = {"minute": 60, "hour": 3600, "day": 86400}.get(by, 60)
    rounded_from = (from_ts // bucket_seconds) * bucket_seconds
    rounded_to = (to_ts // 60) * 60
    if rounded_to <= rounded_from:
        rounded_to = to_ts if to_ts > rounded_from else rounded_from + 60
    return rounded_from, rounded_to


def _rolling_window_bucket(start_dt: datetime, end_dt: datetime, now: datetime) -> int | tuple[str, int] | None:
    """Return a rolling window bucket when [start_dt, end_dt] is a live window ending near ``now``."""
    if abs((now - end_dt).total_seconds()) > 180.0:
        return None
    duration_seconds = (end_dt - start_dt).total_seconds()
    if duration_seconds < 300.0:
        return None
    if duration_seconds < 3600.0:
        bucket_5m = round(duration_seconds / 300.0)
        return ("5m", int(bucket_5m)) if bucket_5m >= 1 else None
    rounded_hours = round(duration_seconds / 3600.0)
    if rounded_hours < 1 or abs(duration_seconds - rounded_hours * 3600.0) > 180.0:
        return None
    return int(rounded_hours)


def _rolling_storage_cache_key(
    service_id: str,
    src: dict[str, Any],
    start_dt: datetime,
    end_dt: datetime,
    now: datetime,
    *,
    delete_after: bool,
    retention_days: int,
) -> tuple[Any, ...] | None:
    """Return a rolling-window SWR key when [start_dt, end_dt] is a live window ending near ``now``."""
    window_key = _rolling_window_bucket(start_dt, end_dt, now)
    if window_key is None:
        return None
    return (
        service_id,
        src.get("name"),
        src.get("bucket"),
        src.get("prefix"),
        window_key,
        bool(delete_after),
        int(retention_days),
    )


def _rolling_activity_cache_key(
    service_id: str,
    src: dict[str, Any],
    logging_svc: str,
    start_dt: datetime,
    end_dt: datetime,
    now: datetime,
    *,
    by: str,
    token_scope: str,
) -> tuple[Any, ...] | None:
    window_key = _rolling_window_bucket(start_dt, end_dt, now)
    if window_key is None:
        return None
    return (service_id, src.get("name"), logging_svc, window_key, by, token_scope)


def _is_cacheable_activity(res: dict[str, Any]) -> bool:
    return bool(res.get("data") or res.get("total_rows") or res.get("total_bytes"))


def _strip_activity_cache_meta(res: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in res.items() if k not in _ACTIVITY_NEVER_CACHE_KEYS}


def prewarm_usage_storage(service_id: str) -> None:
    """Best-effort startup pre-warm of the rolling current-storage billing summaries and log activity."""
    try:
        from backend.core import fos_client as _fos
        from backend.high_scale import postgres_control as _pg_ctrl
        from backend.utils.date_utils import iso_z

        src = _fos.get_source_for_service(service_id)
        if not src or not src.get("bucket"):
            return
        now = datetime.now(UTC)
        end_iso = iso_z(now)
        windows = (24, 6, 1, 168, 720)
        resolved_sid = str(src.get("service_id") or src["name"])
        try:
            hs_service = get_high_scale_service_registry().resolve(resolved_sid)
        except Exception:
            hs_service = None
        if hs_service is not None:
            pg_cp = _pg_ctrl.PostgresControlPlane()
            batch_fn = getattr(pg_cp, "storage_billing_summaries_multi", None)
            if callable(batch_fn):
                win_pairs = [(now - timedelta(hours=h), now) for h in windows]
                summaries = batch_fn(resolved_sid, win_pairs, minimum_days=30)
                end_min_pre = bucket_time_to_minute(end_iso)
                for pair in win_pairs:
                    res = summaries.get(pair)
                    if res is not None and "high-scale:postgres_unavailable" not in res[4]:
                        start_min_pre = bucket_time_to_minute(iso_z(pair[0]))
                        _PG_BILLING_SUMMARY_CACHE[(resolved_sid, start_min_pre, end_min_pre, 30)] = res
        for hours in windows:
            usage_current_storage(start=iso_z(now - timedelta(hours=hours)), end=end_iso, source=src)
        if hs_service is not None:
            # Stores the month's finished hours, so /log-activity never counts them from the ledger on a view.
            try:
                _pg_ctrl.PostgresControlPlane().source_activity(resolved_sid, now - timedelta(days=30), now, "day")
            except Exception:
                logger.debug("[usage] source_activity 30d pre-warm skipped for %s", service_id, exc_info=True)
            for act_hours, act_by in _PREWARM_LOG_ACTIVITY_WINDOWS:
                try:
                    usage_log_activity(
                        source=src,
                        start=iso_z(now - timedelta(hours=act_hours)),
                        end=end_iso,
                        by=act_by,
                    )
                except Exception:
                    logger.debug(
                        "[usage] log-activity %sh (%s) pre-warm skipped for %s",
                        act_hours,
                        act_by,
                        service_id,
                        exc_info=True,
                    )
    except Exception:
        logger.debug("[usage] current-storage pre-warm skipped for %s", service_id, exc_info=True)
    finally:
        try:
            from backend.core.metadata import pg_pool

            pg_pool.release_thread_connection()
        except Exception:
            logger.debug("usage_current_storage: thread connection release failed", exc_info=True)


@usage_router.get(
    "/current-storage",
    response_model=CurrentStorageResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_current_storage(
    start: str = Query(default=""),
    end: str = Query(default=""),
    include_intervals: bool = Query(default=True),
    source: dict[str, Any] = Depends(get_source),
) -> CurrentStorageResponse:
    src = source
    if not src.get("bucket"):
        raise HTTPException(status_code=400, detail={"error": "Fastly Object Storage bucket not configured."})

    from backend.core.storage_billing import StorageBillingInterval
    from backend.utils.date_utils import iso_z, parse_date_window, parse_window_str_to_dt

    want_intervals = include_intervals if isinstance(include_intervals, bool) else True

    def _shape_storage_response(data: dict[str, Any]) -> dict[str, Any]:
        if want_intervals or not data.get("storage_intervals"):
            return data
        return {**data, "storage_intervals": []}

    now = datetime.now(UTC)
    observed_at = iso_z(now)
    start_str, end_str = parse_date_window(start, end)
    start_dt = parse_window_str_to_dt(start_str)
    end_dt = parse_window_str_to_dt(end_str)
    start_ms = int(start_dt.timestamp() * 1000)
    end_ms = int(end_dt.timestamp() * 1000)

    try:
        from backend import config as svcconfig

        cfg = svcconfig.load_config(src["name"]) or {}
        cron_sync = cfg.get("provisioning", {}).get("cron_sync", {})
        delete_after = cron_sync.get("delete_after", True)
        retention_days = int(cron_sync.get("data_retention_days", 30))
        service_id = str(src.get("service_id") or src["name"])

        storage_memo_digest = digest_cache_key(
            {
                "ep": "usage_current_storage",
                "name": src.get("name"),
                "bucket": src.get("bucket"),
                "prefix": src.get("prefix"),
                "s": bucket_time_to_minute(start_str),
                "e": bucket_time_to_minute(end_str),
                "delete_after": bool(delete_after),
                "retention_days": retention_days,
            },
            {"service_id": service_id},
        )
        storage_memo_key = f"{service_id}:{storage_memo_digest}"
        cached_storage = _USAGE_RESPONSE_MEMO.get_with_telemetry(storage_memo_key)
        if cached_storage is not None:
            return CurrentStorageResponse.with_telemetry(**_shape_storage_response(cached_storage))

        rolling_key = _rolling_storage_cache_key(
            service_id,
            src,
            start_dt,
            end_dt,
            now,
            delete_after=bool(delete_after),
            retention_days=retention_days,
        )
        if rolling_key is not None:
            fresh_rolling = _USAGE_ROLLING_STORAGE_CACHE.get(rolling_key)
            if fresh_rolling is not None:
                return CurrentStorageResponse.with_telemetry(
                    **_shape_storage_response({**fresh_rolling, "start": start_str, "end": end_str, "is_cached": True})
                )

        def _compute_storage() -> dict[str, Any]:
            if (cached_inner := _USAGE_RESPONSE_MEMO.get_with_telemetry(storage_memo_key)) is not None:
                return dict(cached_inner)

            retention_end_str = now.strftime("%Y-%m-%d %H:%M:%S")
            MIN_BILLING_DAYS = 30
            cache_key = (src.get("name"), src.get("bucket"), src.get("prefix"))
            cached_insp = _STORAGE_INSPECTION_CACHE.get(cache_key)

            try:
                high_scale_service = get_high_scale_service_registry().resolve(service_id)
                archive_storage_complete = high_scale_service is None
            except Exception:
                high_scale_service = None
                archive_storage_complete = False
                logger.warning("usage_current_storage: archive applicability failed for %s", service_id, exc_info=True)

            # High-Scale counts stored raw files of any age, so its window only selects deleted ones still billed.
            query_days = MIN_BILLING_DAYS if delete_after or high_scale_service is not None else retention_days
            retention_start_str = (now - timedelta(days=query_days)).strftime("%Y-%m-%d %H:%M:%S")

            def _read_quarantine() -> tuple[int, bool]:
                try:
                    from backend.core.metadata.ingest_log import get_quarantine_storage_total

                    return get_quarantine_storage_total(src["name"]), True
                except Exception:
                    logger.warning(
                        "usage_current_storage: get_quarantine_storage_total failed for %s",
                        src["name"],
                        exc_info=True,
                    )
                    return 0, False

            def _read_storage_stats() -> dict[str, Any]:
                from backend.core.metadata import pg_pool

                try:
                    return _swr_storage_fetch(
                        _SOURCE_STORAGE_WINDOW_CACHE,
                        (service_id, src.get("name"), int(query_days)),
                        lambda: _get_storage_stats(src, retention_start_str, retention_end_str),
                        label="source-window",
                    )
                finally:
                    pg_pool.release_thread_connection()

            def _read_archive() -> tuple[int, int, int, int, int, bool]:
                def _fetch_archive() -> tuple[int, int, int, int, int, bool]:
                    try:
                        from backend.high_scale.postgres_control import PostgresControlPlane

                        summary = PostgresControlPlane().archive_storage_summary(service_id)
                        return (
                            summary["live_bytes"],
                            summary["live_objects"],
                            summary["expired_30d_bytes"],
                            int(summary.get("live_rum_bytes", 0)),
                            int(summary.get("live_rum_objects", 0)),
                            True,
                        )
                    except Exception:
                        logger.warning(
                            "usage_current_storage: archive summary failed for %s", service_id, exc_info=True
                        )
                        return 0, 0, 0, 0, 0, False

                return _swr_storage_fetch(
                    _ARCHIVE_STORAGE_SUMMARY_CACHE,
                    service_id,
                    _fetch_archive,
                    label="archive-summary",
                    should_cache=lambda res: bool(res[-1]),
                )

            start_min = bucket_time_to_minute(start_str)
            end_min = bucket_time_to_minute(end_str)

            def _read_pg_billing() -> tuple[float, float, float, bool, list[str]]:
                def _fetch_pg_billing() -> tuple[float, float, float, bool, list[str]]:
                    try:
                        from backend.high_scale.postgres_control import PostgresControlPlane

                        return PostgresControlPlane().storage_billing_summary(
                            service_id, start_dt, end_dt, minimum_days=MIN_BILLING_DAYS
                        )
                    except Exception:
                        logger.warning(
                            "usage_current_storage: storage_billing_summary failed for %s", service_id, exc_info=True
                        )
                        return 0.0, 0.0, 0.0, False, ["high-scale:postgres_unavailable"]

                return _swr_storage_fetch(
                    _PG_BILLING_SUMMARY_CACHE,
                    (service_id, start_min, end_min, MIN_BILLING_DAYS),
                    _fetch_pg_billing,
                    label="pg-billing",
                    should_cache=lambda res: "high-scale:postgres_unavailable" not in res[4],
                )

            def _read_metadata_bundle() -> tuple[int, bool]:
                try:
                    return _read_quarantine() if cached_insp is None else (0, True)
                finally:
                    try:
                        from backend.core.metadata import pg_pool

                        pg_pool.release_thread_connection()
                    except Exception:
                        logger.debug("usage_current_storage: thread connection release failed", exc_info=True)

            with ThreadPoolExecutor(max_workers=4, thread_name_prefix="usage-storage") as pool:
                fut_stats = pool.submit(contextvars.copy_context().run, _read_storage_stats)
                fut_archive = (
                    pool.submit(contextvars.copy_context().run, _read_archive)
                    if high_scale_service is not None
                    else None
                )
                fut_pg_billing = (
                    pool.submit(contextvars.copy_context().run, _read_pg_billing)
                    if high_scale_service is not None
                    else None
                )
                fut_meta = pool.submit(contextvars.copy_context().run, _read_metadata_bundle)

                stats = fut_stats.result()
                if fut_archive is not None:
                    (
                        archive_bytes,
                        archive_objects,
                        archive_expired_bytes,
                        archive_rum_bytes,
                        archive_rum_objects,
                        archive_storage_complete,
                    ) = fut_archive.result()
                else:
                    archive_bytes = archive_objects = archive_expired_bytes = 0
                    archive_rum_bytes = archive_rum_objects = 0
                pg_billing_res = fut_pg_billing.result() if fut_pg_billing is not None else None
                quarantine_from_db, quarantine_ok = fut_meta.result()

            total_files = stats["total_files"]
            total_bytes = stats["total_bytes"]
            debug_queries = stats.get("debug_queries", [])

            if cached_insp is not None:
                storage_bytes, storage_files, quarantine_bytes, rum_bytes = cached_insp
            else:
                storage_bytes = 0
                storage_files = 0
                storage_info_success = False
                cached_status = svcconfig.get_status(src["name"]) or {}
                cached_ib = cached_status.get("storage_bytes")
                cached_if = cached_status.get("storage_files")
                if cached_ib is not None and cached_if is not None:
                    storage_bytes = int(cached_ib)
                    storage_files = int(cached_if)
                    storage_info_success = True

                quarantine_bytes = quarantine_from_db

                rum_bytes = 0
                rum_from_meta = "rum_bytes" in stats
                if storage_info_success and not rum_from_meta:
                    try:
                        from backend.core.metadata.ingest_log import get_rum_storage_stats_window

                        rum_bytes = get_rum_storage_stats_window(src["name"], retention_start_str, retention_end_str)
                        rum_from_meta = True
                    except Exception:
                        logger.warning(
                            "usage_current_storage: metadata rum_bytes failed for %s", src["name"], exc_info=True
                        )

                if not rum_from_meta:
                    try:
                        s3 = _get_fos_client(src)
                        bucket = src["bucket"]
                        prefix = src.get("prefix", "").strip("/")
                        rum_prefix = f"{prefix}/raw/rum/" if prefix else "raw/rum/"
                        paginator = s3.get_paginator("list_objects_v2")
                        for page in paginator.paginate(Bucket=bucket, Prefix=rum_prefix):
                            for obj in page.get("Contents", []):
                                rum_bytes += obj.get("Size", 0)
                    except Exception:
                        logger.warning(
                            "usage_current_storage: FOS RUM storage listing failed for %s", src["name"], exc_info=True
                        )

                if quarantine_ok:
                    _STORAGE_INSPECTION_CACHE[cache_key] = (
                        storage_bytes,
                        storage_files,
                        quarantine_bytes,
                        rum_bytes,
                    )

            if "rum_bytes" in stats:
                rum_bytes = int(stats["rum_bytes"])
            regular_log_bytes = total_bytes - rum_bytes

            raw_stored_request_bytes: int | None = None
            raw_stored_rum_bytes: int | None = None
            if "stored_bytes" in stats:
                # High-Scale's ledger knows which raw files are still stored; the rest were deleted.
                stored_bytes, stored_files = int(stats["stored_bytes"]), int(stats["stored_files"])
                raw_stored_rum_bytes = int(stats["stored_rum_bytes"])
                raw_stored_request_bytes = stored_bytes - raw_stored_rum_bytes
                regular_log_bytes -= raw_stored_request_bytes
                rum_bytes -= raw_stored_rum_bytes
            else:
                stored_bytes, stored_files = (0, 0) if delete_after else (total_bytes, total_files)

            live_bytes = stored_bytes + storage_bytes + quarantine_bytes + archive_bytes
            live_files = stored_files + storage_files + archive_objects
            deleted_bytes = total_bytes - stored_bytes + archive_expired_bytes

            billed_bytes = total_bytes + storage_bytes + quarantine_bytes + archive_bytes + archive_expired_bytes
            billed_gb = billed_bytes / 1_000_000_000
            gb_hours = billed_gb * (MIN_BILLING_DAYS * 24)

            live_billed_gb_hours = 0.0
            deleted_billed_gb_hours = 0.0
            minimum_billed_gb_hours = 0.0
            storage_billing_complete = False
            storage_billing_provenance: list[str] = []
            incomplete_rows = 0
            incomplete_bytes = 0
            storage_intervals: list[StorageBillingInterval] = []

            storage_reads_ok = False
            pg_unavailable = False
            if high_scale_service is not None and isinstance(pg_billing_res, tuple) and len(pg_billing_res) == 5:
                pg_live, pg_deleted, pg_min, pg_complete, pg_provenance = pg_billing_res
                pg_unavailable = "high-scale:postgres_unavailable" in pg_provenance

                if end_ms >= start_ms:
                    live_billed_gb_hours = pg_live
                    deleted_billed_gb_hours = pg_deleted
                    minimum_billed_gb_hours = pg_min
                    gb_hours = live_billed_gb_hours + deleted_billed_gb_hours + minimum_billed_gb_hours
                    storage_reads_ok = not pg_unavailable and archive_storage_complete
                    storage_billing_complete = pg_complete and storage_reads_ok
                    storage_billing_provenance = sorted(set(pg_provenance))
                    incomplete_rows = int(getattr(pg_billing_res, "incomplete_rows", 0) or 0)
                    incomplete_bytes = int(getattr(pg_billing_res, "incomplete_bytes", 0) or 0)
                else:
                    gb_hours = 0.0
                    storage_billing_complete = False
                    storage_billing_provenance = sorted(set(pg_provenance))
            else:
                storage_reads_ok = archive_storage_complete
                storage_billing_complete = storage_reads_ok
                storage_billing_provenance = (
                    ["metadata_ledgers"] if storage_billing_complete else ["metadata_ledgers_incomplete"]
                )

            storage_reasons: list[str] = []
            if high_scale_service is not None and isinstance(pg_billing_res, tuple) and len(pg_billing_res) == 5:
                if pg_unavailable:
                    storage_reasons.append("postgres_unavailable")
                if end_ms < start_ms:
                    storage_reasons.append("invalid_window")
                elif not pg_billing_res[3] and not pg_unavailable:
                    storage_reasons.append("storage_billing_incomplete")
            if not archive_storage_complete:
                storage_reasons.append(
                    "archive_summary_unavailable" if high_scale_service is not None else "archive_applicability_failed"
                )
            if not quarantine_ok:
                storage_reasons.append("quarantine_unavailable")
            if not storage_billing_complete and not storage_reasons:
                storage_reasons.append("storage_billing_incomplete")
            storage_unavailable = bool(
                (high_scale_service is not None and pg_unavailable and not archive_storage_complete)
                or (high_scale_service is None and not archive_storage_complete)
            )
            storage_availability = _build_availability(
                complete=storage_billing_complete and not storage_reasons,
                reason=",".join(storage_reasons) if storage_reasons else None,
                provenance=storage_billing_provenance,
                unavailable=storage_unavailable,
            )

            payload: dict[str, Any] = {
                "debug_queries": debug_queries,
                "live_bytes": live_bytes,
                "live_files": live_files,
                "deleted_bytes": deleted_bytes,
                "deleted_bytes_complete": archive_storage_complete,
                "deleted_bytes_provenance": (
                    "metadata_ledgers" if archive_storage_complete else "metadata_ledgers_incomplete"
                ),
                "quarantine_bytes": quarantine_bytes,
                "total_billed_bytes": billed_bytes,
                "total_billed_gb_hours": gb_hours,
                "storage_billing_complete": storage_billing_complete,
                "storage_billing_provenance": storage_billing_provenance,
                "incomplete_rows": incomplete_rows,
                "incomplete_bytes": incomplete_bytes,
                "live_billed_gb_hours": live_billed_gb_hours,
                "deleted_billed_gb_hours": deleted_billed_gb_hours,
                "minimum_billed_gb_hours": minimum_billed_gb_hours,
                "storage_intervals": storage_intervals,
                "observed_at": observed_at,
                "archive_bytes": archive_bytes,
                "archive_objects": archive_objects,
                "archive_expired_bytes": archive_expired_bytes,
                "total_files": total_files,
                "total_bytes": total_bytes,
                "rum_bytes": rum_bytes,
                "regular_log_bytes": regular_log_bytes,
                "raw_stored_request_bytes": raw_stored_request_bytes,
                "raw_stored_rum_bytes": raw_stored_rum_bytes,
                "processed_request_bytes": archive_bytes - archive_rum_bytes,
                "processed_rum_bytes": archive_rum_bytes,
                "processed_objects": archive_objects - archive_rum_objects,
                "raw_logs_deleted": bool(delete_after),
                "start": start_str,
                "end": end_str,
                "availability": storage_availability.model_dump(),
            }
            if storage_reads_ok and quarantine_ok:
                _USAGE_RESPONSE_MEMO.put(storage_memo_key, payload)
                if rolling_key is not None:
                    _USAGE_ROLLING_STORAGE_CACHE[rolling_key] = dict(payload)
            return payload

        if rolling_key is not None:
            stale_rolling = _USAGE_ROLLING_STORAGE_CACHE.get_stale(rolling_key)
            if stale_rolling is not None:
                with _rolling_storage_bg_guard:
                    already_refreshing = rolling_key in _rolling_storage_bg_inflight
                    if not already_refreshing:
                        _rolling_storage_bg_inflight.add(rolling_key)
                if not already_refreshing:

                    def _refresh_rolling_storage() -> None:
                        try:
                            _compute_storage()
                        except Exception:
                            logger.debug("usage_current_storage: background SWR refresh failed", exc_info=True)
                        finally:
                            try:
                                from backend.core.metadata import pg_pool

                                pg_pool.release_thread_connection()
                            except Exception:
                                logger.debug("usage_current_storage: thread connection release failed", exc_info=True)
                            with _rolling_storage_bg_guard:
                                _rolling_storage_bg_inflight.discard(rolling_key)

                    threading.Thread(target=_refresh_rolling_storage, name="usage-storage-swr", daemon=True).start()
                return CurrentStorageResponse.with_telemetry(
                    **_shape_storage_response({**stale_rolling, "start": start_str, "end": end_str, "is_cached": True})
                )

        result_payload = _USAGE_RESPONSE_MEMO.coalesce(f"usage_current_storage:{storage_memo_key}", _compute_storage)
        resp: CurrentStorageResponse = CurrentStorageResponse.with_telemetry(**_shape_storage_response(result_payload))
        return resp
    except Exception as e:
        raise_internal(logger, e, code="usage_storage_failed")


def _scorer_kv_operation_buckets(
    service_id: str,
    source: dict[str, Any],
    start_str: str,
    end_str: str,
    granularity: str,
) -> tuple[dict[str, dict[str, int]] | None, str | None]:
    """Fetch hourly/daily KV Store Class A/B ops for the session-scoring Compute service, if enabled."""
    from datetime import UTC, datetime

    from backend import config as svcconfig

    cfg = svcconfig.load_config(service_id) or {}
    scorer_id = str((cfg.get("scoring") or {}).get("scoring_service_id") or "")
    if not scorer_id:
        return None, None
    token = api_key_or_mock(get_fastly_api_key(str(source.get("logging_service_id") or service_id)))
    if not token:
        logger.warning("usage_operations: missing Fastly API key for scorer KV metrics on %s", scorer_id)
        return None, "scorer_kv_missing_token"
    _, _, from_epoch, to_epoch = window_to_epoch(start_str, end_str)
    try:
        rows = _fastly_api(
            scorer_id,
            "hour",
            from_epoch,
            to_epoch,
            ("kv_store_class_a_operations", "kv_store_class_b_operations"),
            token,
        ).get("data", [])
    except Exception:
        logger.warning("usage_operations: scorer KV metrics request failed for %s", scorer_id, exc_info=True)
        return None, "scorer_kv_metrics_failed"
    if not rows:
        return None, None
    fmt = "%Y-%m-%dT%H:00:00Z" if granularity == "hour" else "%Y-%m-%d"
    buckets: dict[str, dict[str, int]] = {}
    for row in rows:
        if row.get("start_time") is None:
            continue
        key = datetime.fromtimestamp(int(row["start_time"]), UTC).strftime(fmt)
        entry = buckets.setdefault(key, {"kv_class_a": 0, "kv_class_b": 0})
        entry["kv_class_a"] += int(float(row.get("kv_store_class_a_operations") or 0))
        entry["kv_class_b"] += int(float(row.get("kv_store_class_b_operations") or 0))
    return (buckets or None), None


@usage_router.get(
    "/operations",
    response_model=UsageOperationsResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_operations(
    start: str = Query(default=""),
    end: str = Query(default=""),
    by: str = Query(default="day"),
    source: dict[str, Any] = Depends(get_source),
) -> UsageOperationsResponse:
    from typing import Literal, cast

    from backend.core.metadata.fos_usage import get_usage_operation_buckets
    from backend.utils.date_utils import parse_date_window

    requested_by = by
    granularity: Literal["hour", "day"] = "day" if by == "day" else "hour"
    clamped_from_sub_hour = requested_by != granularity

    src = source
    service_id = str(src.get("service_id") or src["name"])
    start_str, end_str = parse_date_window(start, end)

    ops_digest = digest_cache_key(
        {
            "ep": "usage_operations",
            "s": bucket_time_to_minute(start_str),
            "e": bucket_time_to_minute(end_str),
            "g": granularity,
            "clamped": clamped_from_sub_hour,
            "req_by": requested_by if clamped_from_sub_hour else granularity,
        },
        {"service_id": service_id},
    )
    ops_memo_key = f"{service_id}:{ops_digest}"
    cached_ops = _USAGE_RESPONSE_MEMO.get_with_telemetry(ops_memo_key)
    if cached_ops is not None:
        return UsageOperationsResponse.with_telemetry(**cached_ops)

    def _compute_ops() -> dict[str, Any]:
        if (cached_inner := _USAGE_RESPONSE_MEMO.get_with_telemetry(ops_memo_key)) is not None:
            return dict(cached_inner)
        try:
            local = get_usage_operation_buckets(
                service_id, start_str, end_str, cast(Literal["hour", "day"], granularity)
            )
        except Exception:
            logger.warning("usage_operations: local usage_log query failed for %s", service_id, exc_info=True)
            ops_reason = "usage_log_unavailable"
            return {
                "data": [],
                "total_class_a": 0,
                "total_class_b": 0,
                "granularity": granularity,
                "source": "local",
                "complete": False,
                "reason": ops_reason,
                "provenance": [],
                "note": "Local Object Storage operation ledger is unavailable for this service.",
                "fos_fields_found": [],
                "availability": _build_availability(
                    complete=False, reason=ops_reason, provenance=[], unavailable=True
                ).model_dump(),
            }

        data_points = [{**p, "date": _normalize_bucket_ts(str(p["date"]), granularity)} for p in local["data"]]
        provenance = ["high-scale:usage_log"]
        fos_fields_found = ["usage_log.class_a", "usage_log.class_b"]
        note = "Measured from this service's local Object Storage operation ledger."
        kv_buckets, kv_reason = _scorer_kv_operation_buckets(service_id, src, start_str, end_str, granularity)
        if kv_buckets is not None:
            by_date: dict[str, dict[str, Any]] = {str(p["date"]): dict(p) for p in data_points}
            for date_key, kv in kv_buckets.items():
                entry = by_date.setdefault(date_key, {"date": date_key, "class_a": 0, "class_b": 0})
                entry["kv_class_a"] = kv["kv_class_a"]
                entry["kv_class_b"] = kv["kv_class_b"]
            data_points = [by_date[k] for k in sorted(by_date)]
            provenance.append("fastly:platform-metrics")
            fos_fields_found.extend(["kv_store_class_a_operations", "kv_store_class_b_operations"])
            note += " Includes session-scoring Compute KV Store operations from Fastly Platform Metrics."
        elif kv_reason is not None:
            note += " Session-scoring Compute KV Store operations could not be fetched from Fastly Platform Metrics."
        if clamped_from_sub_hour:
            note += f" Granularity '{requested_by}' normalized to '{granularity}'."
        ops_complete = kv_reason is None
        ops_availability = _build_availability(
            complete=ops_complete,
            reason=kv_reason,
            provenance=provenance,
            unavailable=False,
        )
        payload = {
            "data": data_points,
            "total_class_a": local["total_class_a"],
            "total_class_b": local["total_class_b"],
            "granularity": granularity,
            "source": "local",
            "complete": ops_complete,
            "reason": kv_reason,
            "provenance": provenance,
            "note": note,
            "fos_fields_found": fos_fields_found,
            "availability": ops_availability.model_dump(),
        }
        if payload.get("complete") is not False and (payload["total_class_a"] != 0 or payload["total_class_b"] != 0):
            _USAGE_RESPONSE_MEMO.put(ops_memo_key, payload)
        return payload

    ops_payload = _USAGE_RESPONSE_MEMO.coalesce(f"usage_operations:{ops_memo_key}", _compute_ops)
    resp: UsageOperationsResponse = UsageOperationsResponse.with_telemetry(**ops_payload)
    return resp


@usage_router.get(
    "/bandwidth",
    response_model=UsageBandwidthResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_bandwidth(
    start: str = Query(default=""),
    end: str = Query(default=""),
    by: str = Query(default="hour"),
    source: dict[str, Any] = Depends(get_source),
) -> UsageBandwidthResponse:
    src = source
    api_key = api_key_or_mock(get_fastly_api_key(src["logging_service_id"]))
    if not api_key:
        raise HTTPException(status_code=403, detail={"error": "Fastly API key is not configured."})

    if by not in ("hour", "minute", "day"):
        by = "hour"

    start_str, end_str, from_ts, to_ts = window_to_epoch(start, end)
    service_id = str(src.get("service_id") or src.get("name") or "")
    logging_svc = str(src.get("logging_service_id") or "").strip()
    cdn_svc = (src.get("cdn_service_id") or "").strip()
    cdn_reason: str | None = None
    if cdn_svc and cdn_svc in {service_id, logging_svc}:
        logger.warning(
            "usage_bandwidth: ignoring cdn_service_id %s because it matches the logged service",
            cdn_svc,
        )
        cdn_svc = ""
        cdn_reason = "cdn_service_id_matches_logged_service"
    elif not cdn_svc:
        logger.warning("usage_bandwidth: cdn_service_id is not configured for %s", service_id)
        cdn_reason = "cdn_service_id_missing"
    token_scope = sha256(str(api_key).encode()).hexdigest()[:16]

    bw_digest = digest_cache_key(
        {
            "ep": "usage_bandwidth",
            "cdn_svc": cdn_svc,
            "s": bucket_time_to_minute(start_str),
            "e": bucket_time_to_minute(end_str),
            "by": by,
            "tok": token_scope,
        },
        {"service_id": service_id},
    )
    bw_memo_key = f"{service_id}:{bw_digest}"

    def _compute_bandwidth() -> dict[str, Any]:
        from backend.core.fastly.client import is_fastly_auth_error

        bucket_seconds = {"minute": 60, "hour": 3600, "day": 86400}[by]
        agg: dict[int, dict[str, int]] = {}
        complete = bool(cdn_svc)
        reason = cdn_reason
        primary_ok = False

        def _merge(
            payload: dict[str, Any],
            *,
            target_seconds: int,
            skip_days: set[int] | None = None,
            skip_hours: set[int] | None = None,
            seen_hours: set[int] | None = None,
        ) -> None:
            for record in payload.get("data", []):
                ts = record.get("start_time")
                if ts is None:
                    continue
                epoch = int(ts)
                if skip_days and (epoch // 86400) * 86400 in skip_days:
                    continue
                hour_ts = (epoch // 3600) * 3600
                if skip_hours and hour_ts in skip_hours:
                    continue
                if seen_hours is not None:
                    seen_hours.add(hour_ts)
                bucket_ts = (epoch // target_seconds) * target_seconds
                entry = agg.setdefault(bucket_ts, {"bandwidth_bytes": 0, "requests": 0})
                entry["bandwidth_bytes"] += int(record.get("bandwidth") or 0)
                entry["requests"] += int(record.get("requests") or 0)

        api_from_ts, api_to_ts = _round_fastly_epoch_window(from_ts, to_ts, by)
        if cdn_svc:
            try:
                payload = _fastly_api(
                    cdn_svc,
                    by,
                    api_from_ts,
                    api_to_ts,
                    ("bandwidth", "requests"),
                    api_key,
                )
                _merge(payload, target_seconds=bucket_seconds)
                primary_ok = True
            except Exception as e:
                if is_fastly_auth_error(e):
                    complete = False
                    reason = "fastly_auth_failed"
                    logger.warning(
                        "usage_bandwidth: Fastly stats auth failed for %s; returning empty series",
                        cdn_svc,
                    )
                else:
                    raise_internal(logger, e, code="fastly_stats_service_failed", status=502)

        if primary_ok and by in ("day", "hour"):
            base_buckets = set(agg.keys())
            now_ts = int(datetime.now(UTC).timestamp())
            tail_to = min(api_to_ts, (now_ts // 60) * 60)
            cur_day_start = (now_ts // 86400) * 86400
            cur_hour_start = (now_ts // 3600) * 3600

            if by == "day":
                hour_tail_from = max(api_from_ts, cur_day_start)
                if (
                    base_buckets
                    and max(base_buckets) + 86400 == cur_day_start - 86400
                    and cur_day_start - 86400 >= api_from_ts
                ):
                    hour_tail_from = max(api_from_ts, cur_day_start - 86400)
                stitched_hours: set[int] = set()
                hour_auth_failed = False
                if tail_to > hour_tail_from and not (hour_tail_from >= cur_day_start and cur_day_start in base_buckets):
                    try:
                        hour_payload = _fastly_api(
                            cdn_svc,
                            "hour",
                            hour_tail_from,
                            tail_to,
                            ("bandwidth", "requests"),
                            api_key,
                        )
                        _merge(hour_payload, target_seconds=86400, skip_days=base_buckets, seen_hours=stitched_hours)
                    except Exception as e:
                        complete = False
                        hour_auth_failed = is_fastly_auth_error(e)
                        reason = "fastly_auth_failed" if hour_auth_failed else "tail_hour_failed"
                        logger.warning("usage_bandwidth: tail hour fetch failed for %s: %s", cdn_svc, e)
                min_tail_from = max(api_from_ts, cur_hour_start)
                if (
                    not hour_auth_failed
                    and tail_to > min_tail_from
                    and cur_day_start not in base_buckets
                    and cur_hour_start not in stitched_hours
                ):
                    try:
                        min_payload = _fastly_api(
                            cdn_svc,
                            "minute",
                            min_tail_from,
                            tail_to,
                            ("bandwidth", "requests"),
                            api_key,
                        )
                        _merge(min_payload, target_seconds=86400, skip_days=base_buckets, skip_hours=stitched_hours)
                    except Exception as e:
                        complete = False
                        reason = reason or ("fastly_auth_failed" if is_fastly_auth_error(e) else "tail_minute_failed")
                        logger.warning("usage_bandwidth: tail minute fetch failed for %s: %s", cdn_svc, e)
            else:
                min_tail_from = max(api_from_ts, cur_hour_start)
                if (
                    base_buckets
                    and max(base_buckets) + 3600 == cur_hour_start - 3600
                    and cur_hour_start - 3600 >= api_from_ts
                ):
                    min_tail_from = max(api_from_ts, cur_hour_start - 3600)
                if tail_to > min_tail_from and not (min_tail_from >= cur_hour_start and cur_hour_start in base_buckets):
                    try:
                        min_payload = _fastly_api(
                            cdn_svc,
                            "minute",
                            min_tail_from,
                            tail_to,
                            ("bandwidth", "requests"),
                            api_key,
                        )
                        _merge(min_payload, target_seconds=3600, skip_hours=base_buckets)
                    except Exception as e:
                        complete = False
                        reason = "fastly_auth_failed" if is_fastly_auth_error(e) else "tail_minute_failed"
                        logger.warning("usage_bandwidth: tail minute fetch failed for %s: %s", cdn_svc, e)

        fmt = "%Y-%m-%dT%H:00:00Z" if by == "hour" else "%Y-%m-%dT%H:%M:00Z" if by == "minute" else "%Y-%m-%d"
        points = [{"time": datetime.fromtimestamp(ts, tz=UTC).strftime(fmt), **v} for ts, v in sorted(agg.items())]
        covered_from = min(agg) if agg else from_ts if complete else None
        covered_to = max(agg) + bucket_seconds if agg else to_ts if complete else None
        bw_provenance = ["fastly:platform-metrics"] if primary_ok else []
        bw_availability = _build_availability(
            complete=complete,
            reason=reason,
            provenance=bw_provenance,
            unavailable=not primary_ok,
        )
        result_payload = {
            "data": points,
            "total_bytes": sum(v["bandwidth_bytes"] for v in agg.values()),
            "total_requests": sum(v["requests"] for v in agg.values()),
            "total_log_bytes": 0,
            "granularity": by,
            "complete": complete,
            "reason": reason,
            "covered_from": covered_from,
            "covered_to": covered_to,
            "availability": bw_availability.model_dump(),
        }
        return result_payload

    def _build_bandwidth() -> dict[str, Any]:
        if (inner := _USAGE_RESPONSE_MEMO.get_with_telemetry(bw_memo_key)) is not None:
            return inner
        payload = _compute_bandwidth()
        if payload.get("reason") not in ("fastly_auth_failed", "tail_hour_failed", "tail_minute_failed"):
            _USAGE_RESPONSE_MEMO.put(bw_memo_key, payload)
        return payload

    if (cached_bw := _USAGE_RESPONSE_MEMO.get_with_telemetry(bw_memo_key)) is not None:
        bw_payload = cached_bw
    else:
        bw_payload = _USAGE_RESPONSE_MEMO.coalesce(f"usage_bandwidth:{bw_memo_key}", _build_bandwidth)
    resp: UsageBandwidthResponse = UsageBandwidthResponse.with_telemetry(**bw_payload)
    return resp


@usage_router.get(
    "/log-activity",
    response_model=UsageLogActivityResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_log_activity(
    source: dict[str, Any] = Depends(get_source),
    start: str = Query(default=""),
    end: str = Query(default=""),
    by: str = Query(default="hour"),
) -> UsageLogActivityResponse:
    if by not in ("second", "minute", "hour", "day"):
        by = "hour"

    from backend.utils.date_utils import parse_date_window, parse_window_str_to_dt

    start_str, end_str = parse_date_window(start, end)
    start_dt = parse_window_str_to_dt(start_str)
    end_dt = parse_window_str_to_dt(end_str)
    start_min = bucket_time_to_minute(start_str)
    end_min = bucket_time_to_minute(end_str)

    service_id = str(source.get("service_id") or source.get("name") or "")
    api_key = api_key_or_mock(get_fastly_api_key(source.get("logging_service_id", "")))
    logging_svc = source.get("logging_service_id", "").strip()
    can_fetch_fastly = bool(api_key and logging_svc and by in ("minute", "hour", "day"))
    token_scope = sha256(str(api_key).encode()).hexdigest()[:16] if api_key else ""

    act_digest = digest_cache_key(
        {
            "ep": "usage_log_activity",
            "name": source.get("name"),
            "log_svc": logging_svc,
            "s": start_min,
            "e": end_min,
            "by": by,
            "tok": token_scope,
        },
        {"service_id": service_id},
    )
    act_memo_key = f"{service_id}:{act_digest}"
    act_swr_key = (service_id, source.get("name"), logging_svc, start_min, end_min, by, token_scope)
    rolling_act_key = _rolling_activity_cache_key(
        service_id,
        source,
        logging_svc,
        start_dt,
        end_dt,
        datetime.now(UTC),
        by=by,
        token_scope=token_scope,
    )

    cached_act = _USAGE_RESPONSE_MEMO.get_with_telemetry(act_memo_key)
    if cached_act is not None:
        return UsageLogActivityResponse.with_telemetry(**cached_act)
    if rolling_act_key is not None:
        fresh_rolling = _USAGE_ROLLING_LOG_ACTIVITY_CACHE.get(rolling_act_key)
        if fresh_rolling is not None:
            return UsageLogActivityResponse.with_telemetry(**{**fresh_rolling, "is_cached": True})
    fresh_swr = _USAGE_LOG_ACTIVITY_CACHE.get(act_swr_key)
    if fresh_swr is not None:
        return UsageLogActivityResponse.with_telemetry(**{**fresh_swr, "is_cached": True})

    def _compute_activity() -> dict[str, Any]:
        payload: dict[str, Any] | None = None
        activity_reason: str | None = None
        if can_fetch_fastly:
            api_from_ts, api_to_ts = _round_fastly_epoch_window(int(start_dt.timestamp()), int(end_dt.timestamp()), by)
            ctx_repo = contextvars.copy_context()
            ctx_api = contextvars.copy_context()

            def _run_log_activity() -> dict[str, Any]:
                from backend.core.metadata import pg_pool

                try:
                    return _get_log_activity(source, start_str, end_str, by)
                finally:
                    pg_pool.release_thread_connection()

            fut_repo = _LOG_ACTIVITY_POOL.submit(ctx_repo.run, _run_log_activity)
            fut_api = _LOG_ACTIVITY_POOL.submit(
                ctx_api.run,
                _fastly_api,
                logging_svc,
                by,
                api_from_ts,
                api_to_ts,
                ("requests", *FASTLY_LOG_FIELDS),
                str(api_key),
            )
            res = fut_repo.result()
            try:
                payload = fut_api.result()
            except Exception as exc:
                from backend.core.fastly.client import is_fastly_auth_error

                activity_reason = (
                    "platform_metrics_auth_failed" if is_fastly_auth_error(exc) else "platform_metrics_failed"
                )
                logger.warning("usage_log_activity: Fastly Platform Metrics failed for %s: %s", logging_svc, exc)
                payload = None
        else:
            res = _get_log_activity(source, start_str, end_str, by)
            if by in ("minute", "hour", "day"):
                activity_reason = "fastly_api_key_missing" if not api_key else "logging_service_id_missing"

        res["data"] = [{**p, "time": _normalize_bucket_ts(str(p["time"]), by)} for p in res.get("data", [])]
        local_provenance = (
            ["high-scale:source_objects"]
            if get_high_scale_service_registry().resolve(service_id) is not None
            else ["metadata_ledgers"]
        )
        overlay_ok = False
        if payload is not None:
            try:
                fmt = "%Y-%m-%dT%H:00:00Z" if by == "hour" else "%Y-%m-%dT%H:%M:00Z" if by == "minute" else "%Y-%m-%d"
                stats_lookup: dict[str, int] = {}
                log_records_lookup: dict[str, int] = {}
                for record in payload.get("data", []):
                    ts = record.get("start_time")
                    if ts is None:
                        continue
                    time_key = datetime.fromtimestamp(ts, tz=UTC).strftime(fmt)
                    stats_lookup[time_key] = stats_lookup.get(time_key, 0) + int(record.get("requests") or 0)
                    log_count = 0
                    for fname in FASTLY_LOG_FIELDS:
                        v = record.get(fname)
                        if v:
                            log_count = int(v)
                            break
                    if log_count:
                        log_records_lookup[time_key] = log_records_lookup.get(time_key, 0) + log_count

                total_api_requests = 0
                total_log_records = 0
                existing_points = {p["time"]: p for p in res["data"]}
                all_times = sorted(set(existing_points.keys()) | set(stats_lookup.keys()))

                new_data = []
                for t in all_times:
                    p = existing_points.get(t, {"time": t, "row_count": 0, "bytes": 0})
                    api_reqs = stats_lookup.get(t, 0)
                    p["api_requests"] = api_reqs
                    total_api_requests += api_reqs
                    log_recs = log_records_lookup.get(t, 0)
                    p["fastly_log_records"] = log_recs
                    total_log_records += log_recs
                    new_data.append(p)

                res["data"] = new_data
                res["total_api_requests"] = total_api_requests
                res["total_fastly_log_records"] = total_log_records
                overlay_ok = True

            except Exception as exc:
                activity_reason = "platform_metrics_parse_failed"
                logger.warning(
                    "usage_log_activity: failed to merge Fastly Platform Metrics for %s: %s", logging_svc, exc
                )

        if activity_reason is not None:
            res["reason"] = activity_reason
        act_provenance = [*local_provenance, "fastly:platform-metrics"] if overlay_ok else local_provenance
        res["availability"] = _build_availability(
            complete=activity_reason is None,
            reason=activity_reason,
            provenance=act_provenance,
            unavailable=False,
        ).model_dump()

        if _is_cacheable_activity(res):
            clean = _strip_activity_cache_meta(res)
            _USAGE_RESPONSE_MEMO.put(act_memo_key, res)
            _USAGE_LOG_ACTIVITY_CACHE[act_swr_key] = clean
            if rolling_act_key is not None:
                _USAGE_ROLLING_LOG_ACTIVITY_CACHE[rolling_act_key] = clean
            return clean
        return res

    if rolling_act_key is not None and _USAGE_ROLLING_LOG_ACTIVITY_CACHE.get_stale(rolling_act_key) is not None:
        stale_payload = _swr_storage_fetch(
            _USAGE_ROLLING_LOG_ACTIVITY_CACHE,
            rolling_act_key,
            _compute_activity,
            label="log-activity-rolling",
            should_cache=_is_cacheable_activity,
        )
        return UsageLogActivityResponse.with_telemetry(**{**stale_payload, "is_cached": True})

    if _USAGE_LOG_ACTIVITY_CACHE.get_stale(act_swr_key) is not None:
        stale_payload = _swr_storage_fetch(
            _USAGE_LOG_ACTIVITY_CACHE,
            act_swr_key,
            _compute_activity,
            label="log-activity",
            should_cache=_is_cacheable_activity,
        )
        return UsageLogActivityResponse.with_telemetry(**{**stale_payload, "is_cached": True})

    def _compute_coalesced() -> dict[str, Any]:
        if (cached_inner := _USAGE_RESPONSE_MEMO.get_with_telemetry(act_memo_key)) is not None:
            return dict(cached_inner)
        if rolling_act_key is not None:
            if (rolling_inner := _USAGE_ROLLING_LOG_ACTIVITY_CACHE.get(rolling_act_key)) is not None:
                return {**rolling_inner, "is_cached": True}
        if (swr_inner := _USAGE_LOG_ACTIVITY_CACHE.get(act_swr_key)) is not None:
            return {**swr_inner, "is_cached": True}
        return _compute_activity()

    flight_key = (
        f"usage_log_activity_rolling:{rolling_act_key}"
        if rolling_act_key is not None
        else f"usage_log_activity:{act_memo_key}"
    )
    act_payload = _USAGE_RESPONSE_MEMO.coalesce(flight_key, _compute_coalesced)
    resp: UsageLogActivityResponse = UsageLogActivityResponse.with_telemetry(**act_payload)
    return resp


@usage_router.get(
    "/rum-breakdown",
    response_model=UsageRumBreakdownResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_rum_breakdown(
    start: str = Query(default=""),
    end: str = Query(default=""),
    by: str = Query(default="day"),
    source: dict[str, Any] = Depends(get_source),
) -> UsageRumBreakdownResponse:
    """Calculate RUM beacon volume and estimated FOS Class A operations cost."""
    from backend.core import metadata as metadata_db

    requested_by = by
    if by not in ("hour", "day"):
        by = "day"
    clamped_from_sub_hour = requested_by != by

    src = source
    service_id = src.get("name") or src.get("service_id")
    if not service_id or not isinstance(service_id, str):
        empty_resp: UsageRumBreakdownResponse = UsageRumBreakdownResponse.with_telemetry(
            data=[],
            total_beacons=0,
            total_estimated_class_a=0,
            total_estimated_cost_usd=0.0,
            class_a_rate_per_1k=0.0,
            average_beacons_per_day=0.0,
            note="Service not found.",
            availability=_build_availability(
                complete=False, reason="service_not_found", provenance=[], unavailable=True
            ),
        )
        return empty_resp

    start_str, end_str, from_ts, to_ts = window_to_epoch(start, end)

    from backend import config as svcconfig

    global_rates = svcconfig.load_usage_logging_config()
    class_a_rate = float(global_rates.get("class_a_rate_per_1k", 0.0025))

    hs_service = get_high_scale_service_registry().resolve(service_id)
    rum_digest = digest_cache_key(
        {
            "ep": "usage_rum_breakdown",
            "mode": "high_scale" if hs_service is not None else "legacy",
            "s": bucket_time_to_minute(start_str),
            "e": bucket_time_to_minute(end_str),
            "by": by,
            "req_by": requested_by if clamped_from_sub_hour else by,
            "rate": class_a_rate,
        },
        {"service_id": service_id},
    )
    rum_memo_key = f"{service_id}:{rum_digest}"
    cached_rum = _USAGE_RESPONSE_MEMO.get_with_telemetry(rum_memo_key)
    if cached_rum is not None:
        return UsageRumBreakdownResponse.with_telemetry(**cached_rum)

    def _compute_rum() -> dict[str, Any]:
        if (cached_inner := _USAGE_RESPONSE_MEMO.get_with_telemetry(rum_memo_key)) is not None:
            return dict(cached_inner)

        ops_by_date: dict[str, tuple[int, int]]  # {date: (beacons, Class A operations)}
        cacheable = True
        covered_from, covered_to = float(from_ts), float(to_ts)
        older_days_expired = False
        rum_failed = False
        if hs_service is not None:
            # High-scale ingest records RUM in ClickHouse facts only; it never writes ``ingested_files``.
            from backend.high_scale.rum import RUM_FACT_RETENTION_DAYS, rum_beacons_by_date

            ops_by_date = rum_beacons_by_date(hs_service, start_str, end_str)
            now_ts = datetime.now(UTC).timestamp()
            horizon = now_ts - RUM_FACT_RETENTION_DAYS * 86400
            covered_from, covered_to = max(covered_from, horizon), min(covered_to, now_ts)
            # A day of slack keeps the 30d preset, whose start drifts past the horizon, unflagged.
            older_days_expired = from_ts < horizon - 86400
        else:
            beacons_by_date: dict[str, int]
            try:
                start_date = start_str.split("T")[0]
                end_date = end_str.split("T")[0]
                rum_cache_key = (service_id, start_date, end_date)
                cached_beacons = _RUM_BREAKDOWN_CACHE.get(rum_cache_key)
                if cached_beacons is not None:
                    beacons_by_date = dict(cached_beacons)
                else:
                    beacons_by_date = metadata_db.get_rum_beacons_by_date(service_id, start_date, end_date)
                    if beacons_by_date:
                        _RUM_BREAKDOWN_CACHE[rum_cache_key] = dict(beacons_by_date)
                    else:
                        cacheable = False
            except Exception:
                logger.warning(
                    "usage_rum_breakdown: metadata RUM breakdown query failed for %s", service_id, exc_info=True
                )
                beacons_by_date = {}
                cacheable = False
                rum_failed = True
            ops_by_date = {date: (count, count) for date, count in beacons_by_date.items()}

        data: list[RumBreakdownPoint] = []
        total_beacons = 0
        total_class_a = 0
        total_cost = 0.0

        for date_str in sorted(ops_by_date):
            beacon_count, class_a_ops = ops_by_date[date_str]
            cost = (class_a_ops / 1000.0) * class_a_rate

            data.append(
                RumBreakdownPoint(
                    date=date_str,
                    beacon_count=beacon_count,
                    estimated_class_a_ops=class_a_ops,
                    estimated_cost_usd=round(cost, 6),
                )
            )

            total_beacons += beacon_count
            total_class_a += class_a_ops
            total_cost += cost

        days = (covered_to - covered_from) / 86400.0
        avg_beacons_per_day = total_beacons / days if days > 0 else 0

        if hs_service is not None:
            note = (
                "Each beacon request is one RUM log line. Fastly batches lines into log objects, and each object "
                "written to FOS is one Class A operation. These operations are also included in the total FOS "
                "Class A operations shown elsewhere."
            )
            if older_days_expired:
                note += " RUM records are kept for 30 days, so earlier days in this range aren't counted."
        else:
            note = (
                "RUM beacon volume is tracked separately. Each beacon is one FOS Class A operation. "
                "This estimate assumes current beacon volume; actual costs depend on user traffic. "
                "These operations are also included in the total FOS Class A operations shown elsewhere."
            )
            if rum_failed:
                note += " RUM beacon history is unavailable for this service."
        if clamped_from_sub_hour:
            note += (
                f" The chart interval you selected ({requested_by}) was adjusted to daily granularity "
                "for RUM data (FOS doesn't provide sub-daily beacon breakdown)."
            )

        if rum_failed:
            rum_availability = _build_availability(
                complete=False, reason="rum_metadata_unavailable", provenance=[], unavailable=True
            )
        elif hs_service is not None:
            rum_availability = _build_availability(
                complete=not older_days_expired,
                reason="retention_window_truncated" if older_days_expired else None,
                provenance=["high-scale:rum_facts"],
                unavailable=False,
            )
        else:
            rum_availability = _build_availability(
                complete=True,
                reason=None,
                provenance=["metadata_ledgers"],
            )

        payload: dict[str, Any] = {
            "data": data,
            "total_beacons": total_beacons,
            "total_estimated_class_a": total_class_a,
            "total_estimated_cost_usd": round(total_cost, 6),
            "class_a_rate_per_1k": class_a_rate,
            "average_beacons_per_day": round(avg_beacons_per_day, 2),
            "note": note,
            "availability": rum_availability.model_dump(),
        }
        if cacheable:
            _USAGE_RESPONSE_MEMO.put(rum_memo_key, payload)
        return payload

    rum_payload = _USAGE_RESPONSE_MEMO.coalesce(f"usage_rum_breakdown:{rum_memo_key}", _compute_rum)
    resp: UsageRumBreakdownResponse = UsageRumBreakdownResponse.with_telemetry(**rum_payload)
    return resp


def _iso_epoch(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, UTC).isoformat().replace("+00:00", "Z")


def _logged_scorer_hours(service_id: str, start_epoch: int, end_epoch: int) -> list[tuple[int, int]]:
    """Hourly counts of logged requests that went through the scorer preflight (fail-opens included)."""
    hs_service = get_high_scale_service_registry().resolve(service_id)
    client = hs_service.client if hs_service is not None else get_clickhouse_client()
    if client is None:
        raise RuntimeError("ClickHouse client unavailable")
    table = request_facts_read_table()
    fence = visible_publication_fence_sql("request", client=client, service_id=service_id, table=table)
    score_pred = (
        "isNotNull(`_cf_edge_score`)"
        if table == REQUEST_FACTS_V2_TABLE
        else "isNotNull(toFloat64OrNull(nullIf(custom_fields['edge_score'], '')))"
    )
    rows = client.execute(
        "SELECT toUnixTimestamp(toStartOfHour(event_timestamp)) AS hour, count() AS requests "
        f"FROM {table} WHERE service_id = {{service_id:String}} "
        "AND event_timestamp >= {start_time:DateTime64(3, 'UTC')} "
        "AND event_timestamp < {end_time:DateTime64(3, 'UTC')} "
        f"AND {score_pred} "
        f"AND {fence} GROUP BY hour ORDER BY hour",
        {
            "service_id": service_id,
            "start_time": datetime.fromtimestamp(start_epoch, UTC),
            "end_time": datetime.fromtimestamp(end_epoch, UTC),
        },
    )
    return [(int(row["hour"]), int(row["requests"])) for row in rows or []]


def _logged_scorer_compute(
    service_id: str, cfg: dict[str, Any], from_epoch: int, to_epoch: int, reason: str
) -> UsageComputeResponse:
    try:
        policy_start = logging_policy_start(
            service_id, cfg, datetime.fromtimestamp(from_epoch, UTC), datetime.fromtimestamp(to_epoch, UTC)
        )
        from_epoch = int(policy_start.timestamp())
        if from_epoch >= to_epoch:
            return UsageComputeResponse.with_telemetry(
                source="unavailable",
                reason="sampling_history",
                scope="scorer",
                availability=_build_availability(
                    complete=False, reason="sampling_history", provenance=[], unavailable=True
                ),
            )
        hours = _logged_scorer_hours(service_id, from_epoch, to_epoch)
    except Exception:
        logger.warning(
            "[usage] logged scorer request count failed for %s (upstream_reason=%s)",
            service_id,
            reason,
            exc_info=True,
        )
        return UsageComputeResponse.with_telemetry(
            source="unavailable",
            reason=reason,
            scope="scorer",
            availability=_build_availability(
                complete=False,
                reason=f"{reason}:logged_count_failed",
                provenance=[],
                unavailable=True,
            ),
        )
    sample_rate = int((cfg.get("provisioning") or {}).get("sample_rate", cfg.get("sample_rate")) or 100)
    # Sampled logging keeps sample_rate% of requests; scale back up to the requests the scorer served.
    scale = 100 / sample_rate if 0 < sample_rate < 100 else 1
    points = [UsageComputePoint(time=_iso_epoch(start), app_requests=round(count * scale)) for start, count in hours]
    requests = sum(point.app_requests for point in points)
    return UsageComputeResponse.with_telemetry(
        source="logged",
        scope="scorer",
        reason=reason,
        sample_rate=sample_rate,
        requests=requests,
        app_requests=requests,
        covered_from=_iso_epoch(hours[0][0]) if hours else None,
        covered_to=_iso_epoch(hours[-1][0] + 3600) if hours else None,
        data=points,
        availability=_build_availability(
            complete=False, reason=reason, provenance=["high-scale:request_facts"], unavailable=False
        ),
    )


@usage_router.get(
    "/compute",
    response_model=UsageComputeResponse,
    dependencies=[Depends(_set_usage_cache_control)],
)
@query_errors()
def usage_compute(
    start_time: str = Query(default=""),
    end_time: str = Query(default=""),
    source: dict[str, Any] = Depends(get_source),
) -> UsageComputeResponse:
    """Report the session-scoring Compute service's usage, the only Compute High-Scale runs.

    Fastly Platform Metrics give the billed requests, vCPU and KV operations. Without them, every
    logged request the scorer preflighted counts as one Compute request (vCPU and KV aren't logged).
    """
    from backend import config as svcconfig

    service_id = str(source.get("service_id") or "")
    cfg = svcconfig.load_config(service_id) or {}
    scorer_id = str((cfg.get("scoring") or {}).get("scoring_service_id") or "")
    if not scorer_id:
        return UsageComputeResponse.with_telemetry(
            source="not_applicable",
            data=[],
            availability=_build_availability(complete=True, reason=None, provenance=[]),
        )
    _, _, from_epoch, to_epoch = window_to_epoch(start_time, end_time)
    token = api_key_or_mock(get_fastly_api_key(str(source.get("logging_service_id") or service_id)))
    if not token:
        return _logged_scorer_compute(service_id, cfg, from_epoch, to_epoch, "missing_token")
    try:
        rows = _fastly_api(scorer_id, "hour", from_epoch, to_epoch, SCORER_BILLING_METRICS, token).get("data", [])
    except Exception:
        logger.warning("[usage] scorer Compute metrics request failed for %s", scorer_id, exc_info=True)
        return _logged_scorer_compute(service_id, cfg, from_epoch, to_epoch, "request_failed")

    _iso = _iso_epoch
    hours = sorted(
        ((int(row["start_time"]), row) for row in rows if row.get("start_time") is not None), key=lambda h: h[0]
    )
    if not hours:
        return UsageComputeResponse.with_telemetry(
            source="unavailable",
            reason="no_metrics",
            scope="scorer",
            availability=_build_availability(
                complete=False, reason="no_metrics", provenance=["fastly:platform-metrics"], unavailable=True
            ),
        )

    def _total(field: str) -> float:
        return sum(float(row.get(field) or 0) for _, row in hours)

    requests = int(_total("compute_requests"))
    vcpu_ms = _total("compute_execution_time_ms")
    return UsageComputeResponse.with_telemetry(
        source="fastly",
        scope="scorer",
        requests=requests,
        vcpu_ms=vcpu_ms,
        billed_ms=_total("compute_request_time_billed_ms"),
        bandwidth_bytes=int(_total("bandwidth")),
        kv_class_a=int(_total("kv_store_class_a_operations")),
        kv_class_b=int(_total("kv_store_class_b_operations")),
        app_requests=requests,
        app_vcpu_ms=vcpu_ms,
        covered_from=_iso(hours[0][0]) if hours else None,
        covered_to=_iso(hours[-1][0] + 3600) if hours else None,
        data=[
            UsageComputePoint(
                time=_iso(start),
                app_requests=int(row.get("compute_requests") or 0),
                app_vcpu_ms=float(row.get("compute_execution_time_ms") or 0),
                billed_ms=float(row.get("compute_request_time_billed_ms") or 0),
            )
            for start, row in hours
        ],
        availability=_build_availability(complete=True, reason=None, provenance=["fastly:platform-metrics"]),
    )
