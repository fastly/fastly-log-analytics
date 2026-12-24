"""Control Room router — passive observation with real data.

Overview and Cost tabs are backed by the rt.fastly.com polling stream.
Correlator and error-stream endpoints provide ClickHouse-driven data.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sse_starlette.sse import EventSourceResponse

from backend.core.fos_client import get_source_for_service
from backend.core.request_context import ServiceId, require_service_access
from backend.core.share_db import (
    PII_IP_KEYS,
    SESSION_ID_KEYS,
    _canon_pii_key,
    apply_pii_policy,
    is_saved_view_pii_key,
    mask_ip,
    scrub_ip_text,
)
from backend.high_scale.ingest_controller import HighScaleServiceRegistryProtocol, get_high_scale_service_registry
from backend.models.common import (
    DEFAULT_ERROR_RESPONSES,
    CorrelateRequest,
    CorrelateResponse,
    CorrelatorFreshness,
    CorrelatorTopRow,
    RealtimeSeedResponse,
)
from backend.repositories.control_room import (
    HIGH_SCALE_CORRELATE_CSV_TOP_VALUES,
    HIGH_SCALE_CORRELATE_TOP_VALUES,
    RECENT_HIGH_SCALE_ERRORS,
    recent_high_scale_error_events,
)
from backend.utils.auth import mask_ips_for
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.date_utils import parse_iso_utc
from backend.utils.http_cache import NO_STORE_CACHE_CONTROL, REALTIME_SEED_CACHE_CONTROL, is_fresh_request
from backend.utils.router_utils import make_error, query_errors
from backend.utils.sse import sse_response

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api", tags=["control-room"], responses=DEFAULT_ERROR_RESPONSES)
control_room_router = router


_SEED_CACHE_TTL_S = 8.0
_SEED_CACHE_MAX_ENTRIES = 128


@dataclass
class _InflightSeed:
    event: threading.Event = field(default_factory=threading.Event)
    ticks: list[dict[str, Any]] | None = None


_seed_cache: BoundedTTLCache[tuple[str, str], list[dict[str, Any]]] = BoundedTTLCache(
    maxsize=_SEED_CACHE_MAX_ENTRIES,
    ttl_seconds=_SEED_CACHE_TTL_S,
    name="realtime_seed_ticks",
)
_seed_inflight_lock = threading.Lock()
_seed_inflight: dict[tuple[str, str], _InflightSeed] = {}
_seed_cache_gen = 0


def clear_seed_cache() -> None:
    """Drop cached real-time seed ticks (prevents pre-clear in-flight writes)."""
    global _seed_cache_gen
    with _seed_inflight_lock:
        _seed_cache_gen += 1
        _seed_cache.clear()


def _fetch_seed_ticks(service_id: str, count: int = 60) -> list[dict[str, Any]]:
    from backend import config
    from backend.core.realtime import transform_single_second

    api_key = config.get_fastly_api_key(service_id)
    fastly_service_id = config.get_fastly_service_id(service_id)
    if not api_key or not fastly_service_id:
        return []

    cache_key = (service_id, fastly_service_id)
    with _seed_inflight_lock:
        cached = _seed_cache.get(cache_key)
        if cached is not None:
            return [dict(t) for t in cached[-count:]] if count > 0 else []
        flight = _seed_inflight.get(cache_key)
        leader = flight is None
        if flight is None:
            flight = _InflightSeed()
            _seed_inflight[cache_key] = flight
            gen = _seed_cache_gen

    if not leader:
        flight.event.wait(timeout=15.0)
        ticks = flight.ticks or []
        return [dict(t) for t in ticks[-count:]] if count > 0 else []

    ticks = []
    try:
        from backend.core.fastly.client import fastly_rt

        try:
            rt_json = fastly_rt(f"/v1/channel/{fastly_service_id}/ts/h/limit/60", token=api_key)
        except Exception:
            logger.warning("RT seed fetch failed for %s", service_id)
            return []

        data_points = rt_json.get("Data") or []
        if not data_points:
            return []

        cursor = rt_json.get("Timestamp", 0)
        base_ts = cursor - len(data_points)
        for i, point in enumerate(data_points):
            try:
                ts = datetime.fromtimestamp(base_ts + i, tz=UTC).isoformat()
                ticks.append(transform_single_second(point, ts))
            except Exception:
                continue

        if ticks:
            with _seed_inflight_lock:
                if _seed_cache_gen == gen:
                    _seed_cache[cache_key] = [dict(t) for t in ticks]
        return [dict(t) for t in ticks[-count:]] if count > 0 else []
    finally:
        flight.ticks = ticks
        with _seed_inflight_lock:
            _seed_inflight.pop(cache_key, None)
        flight.event.set()


def _parse_session_bound_utc(raw: str | None) -> datetime | None:
    if not raw or not str(raw).strip():
        return None
    dt = parse_iso_utc(str(raw).strip())
    if dt is None:
        raise HTTPException(
            status_code=403,
            detail=make_error("time_window_invalid", "Analyst session time window is invalid"),
        )
    return dt


def _enforce_live_stream_window(request: Request | None) -> None:
    if request is None:
        return
    state = getattr(request, "state", None)
    session = getattr(state, "analyst_session", None)
    if session is None:
        return
    now = datetime.now(UTC)
    end_bound = _parse_session_bound_utc(getattr(session, "query_end_time", None))
    if end_bound is not None and end_bound < now:
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "time_window_expired",
                "Real-time streams are unavailable for historical analyst time windows",
            ),
        )
    start_bound = _parse_session_bound_utc(getattr(session, "query_start_time", None))
    if start_bound is not None and start_bound > now:
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "time_window_future",
                "Real-time streams are unavailable before the analyst time window starts",
            ),
        )


def _scrub_embedded_ips_recursive(obj: Any) -> Any:
    if isinstance(obj, str):
        return scrub_ip_text(obj) if obj and obj != "[redacted]" else obj
    if isinstance(obj, dict):
        return {k: _scrub_embedded_ips_recursive(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_scrub_embedded_ips_recursive(v) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_scrub_embedded_ips_recursive(v) for v in obj)
    return obj


def _sanitize_realtime_tick(tick: dict[str, Any], request: Request | None) -> dict[str, Any]:
    state = getattr(request, "state", None) if request is not None else None
    if not mask_ips_for(getattr(state, "analyst_session", None)):
        return tick
    sanitized = apply_pii_policy(dict(tick), {"mask_ips": True})
    if "top_ips" in sanitized:
        sanitized["top_ips"] = []
    res: dict[str, Any] = _scrub_embedded_ips_recursive(sanitized)
    return res


def _has_contiguous_recent_ticks(ticks: list[dict[str, Any]]) -> bool:
    if len(ticks) < 60:
        return False
    parsed: list[datetime] = []
    for tick in ticks:
        dt = parse_iso_utc(str(tick.get("timestamp") or ""))
        if dt is None:
            return False
        parsed.append(dt)
    if (parsed[-1] - parsed[0]).total_seconds() > 90.0:
        return False
    for prev, curr in zip(parsed, parsed[1:], strict=False):
        delta = (curr - prev).total_seconds()
        if delta < 0 or delta > 15.0:
            return False
    return True


@control_room_router.get(
    "/services/{service_id}/realtime-seed", response_model=RealtimeSeedResponse, response_model_exclude_unset=True
)
@query_errors()
async def realtime_seed(
    request: Request,
    response: Response,
    service_id: ServiceId,
    _access: str | None = Depends(require_service_access),
) -> RealtimeSeedResponse:
    """Return the last 60 metrics ticks for instant chart hydration."""
    _enforce_live_stream_window(request)
    response.headers["Cache-Control"] = (
        NO_STORE_CACHE_CONTROL if is_fresh_request(request) else REALTIME_SEED_CACHE_CONTROL
    )
    from backend.core.realtime import poller
    from backend.core.realtime import publisher as rt_publisher

    ticks = await asyncio.to_thread(rt_publisher.get_recent_ticks, service_id, 60)
    if _has_contiguous_recent_ticks(ticks):
        poller.ensure_polling(service_id)
        return RealtimeSeedResponse(ticks=[_sanitize_realtime_tick(t, request) for t in ticks])

    ticks = await asyncio.to_thread(_fetch_seed_ticks, service_id)

    poller.ensure_polling(service_id)

    return RealtimeSeedResponse(ticks=[_sanitize_realtime_tick(t, request) for t in ticks])


@control_room_router.get("/services/{service_id}/realtime-stream")
async def realtime_stream(
    request: Request,
    service_id: ServiceId,
    _access: str | None = Depends(require_service_access),
) -> EventSourceResponse:
    """Real-time metrics stream powered by rt.fastly.com polling."""
    _enforce_live_stream_window(request)
    from backend.core.realtime import poller
    from backend.core.realtime import publisher as rt_publisher
    from backend.utils.sse import iter_with_disconnect_ping

    poller.ensure_polling(service_id)

    async def stream() -> AsyncIterator[str | dict[str, Any]]:
        yield {"comment": "connected"}
        async for payload in iter_with_disconnect_ping(rt_publisher.subscribe(service_id), request, ping_seconds=15):
            try:
                _enforce_live_stream_window(request)
            except HTTPException:
                break
            safe_payload = _sanitize_realtime_tick(payload, request) if isinstance(payload, dict) else payload
            yield json.dumps(safe_payload)

    return sse_response(stream())


def _recent_high_scale_errors(service: Any) -> list[dict[str, Any]]:
    return recent_high_scale_error_events(service.client, service.service_id)


def _mask_ip_field(value: str) -> str:
    if "," in value:
        return ", ".join(mask_ip(part.strip()) for part in value.split(",") if part.strip())
    return mask_ip(value.strip())


def _mask_error_events(events: list[dict[str, Any]], request: Request) -> list[dict[str, Any]]:
    state = getattr(request, "state", None) if request is not None else None
    if not mask_ips_for(getattr(state, "analyst_session", None)):
        return events
    masked_events = apply_pii_policy(events, {"mask_ips": True})
    out: list[dict[str, Any]] = []
    for orig_ev, ev in zip(events, masked_events, strict=False):
        row: dict[str, Any] = _scrub_embedded_ips_recursive(dict(ev))
        for k, orig_v in orig_ev.items():
            if isinstance(orig_v, str) and orig_v and k.strip().lower() in PII_IP_KEYS:
                row[k] = _mask_ip_field(orig_v)
        out.append(row)
    return out


@control_room_router.get("/services/{service_id}/control-room/error-stream")
async def control_room_error_stream(
    request: Request,
    service_id: ServiceId,
    _access: str | None = Depends(require_service_access),
    registry: HighScaleServiceRegistryProtocol = Depends(get_high_scale_service_registry),
) -> EventSourceResponse:
    """Stream bounded recent 4xx/5xx request events."""
    _enforce_live_stream_window(request)
    high_scale_service = registry.resolve(service_id)

    async def stream() -> AsyncIterator[dict[str, Any]]:
        yield {"comment": "connected"}
        seen: set[str] = set()
        seen_order: deque[str] = deque()
        while not await request.is_disconnected():
            try:
                _enforce_live_stream_window(request)
            except HTTPException:
                break
            try:
                if high_scale_service is not None:
                    events = await asyncio.to_thread(_recent_high_scale_errors, high_scale_service)
                else:
                    events = []
                for event in reversed(_mask_error_events(events, request)):
                    event_id = event["event_id"]
                    if event_id in seen:
                        continue
                    while len(seen_order) >= 200:
                        seen.discard(seen_order.popleft())
                    seen.add(event_id)
                    seen_order.append(event_id)
                    yield {"event": "error_event", "data": json.dumps({"event": "error_event", **event})}
            except Exception:
                logger.warning("Control Room error stream query failed for %s", service_id, exc_info=True)
            await asyncio.sleep(2)

    return sse_response(stream())


@control_room_router.post(
    "/services/{service_id}/control-room/correlate", response_model=CorrelateResponse, response_model_exclude_unset=True
)
@query_errors()
async def control_room_correlate(
    body: CorrelateRequest,
    service_id: ServiceId,
    request: Request,
    _access: str | None = Depends(require_service_access),
    registry: HighScaleServiceRegistryProtocol = Depends(get_high_scale_service_registry),
) -> dict[str, Any]:
    """Top-N breakdown by a log field within a recent time window."""
    _enforce_live_stream_window(request)
    from backend.core import log_fields as field_registry
    from backend.high_scale._common import visible_publication_fence_sql
    from backend.high_scale.aggregate_query import _FACT_DIMENSION_EXPRESSIONS

    state = getattr(request, "state", None)
    analyst_session = getattr(state, "analyst_session", None)
    should_mask_ips = mask_ips_for(analyst_session)
    raw_dim_lc = body.dimension.strip().lower()
    canon_dim = _canon_pii_key(body.dimension)
    if (
        should_mask_ips
        and raw_dim_lc != "oip"
        and canon_dim != "oip"
        and (raw_dim_lc in SESSION_ID_KEYS or is_saved_view_pii_key(body.dimension) or canon_dim == "origin_ip")
    ):
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "pii_policy_violation",
                f"Correlating by {body.dimension!r} is disabled when IP masking is active.",
                field=body.dimension,
            ),
        )

    field_def = field_registry.try_get(body.dimension)
    if field_def is not None:
        col = field_def.code
    else:
        from backend import config as _cfg
        from backend.core.catalog import VALID_NAME_RE, get_canonical_system_field_names

        dim_name = body.dimension.strip()
        if not VALID_NAME_RE.match(dim_name):
            raise HTTPException(
                status_code=400,
                detail={"error": "unknown_dimension", "dimension": body.dimension},
            )
        svc_cfg = _cfg.load_config(service_id) or {}
        configured_cf = {
            str(cf["name"])
            for cf in ((svc_cfg.get("log_fields") or {}).get("custom_fields") or [])
            if isinstance(cf, dict) and cf.get("name")
        }
        if dim_name in get_canonical_system_field_names() or dim_name in configured_cf:
            col = dim_name
        else:
            raise HTTPException(
                status_code=400,
                detail={"error": "unknown_dimension", "dimension": body.dimension},
            )
    if (
        should_mask_ips
        and col != "oip"
        and (col in SESSION_ID_KEYS or is_saved_view_pii_key(col) or _canon_pii_key(col) == "origin_ip")
    ):
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "pii_policy_violation",
                f"Correlating by {body.dimension!r} is disabled when IP masking is active.",
                field=body.dimension,
            ),
        )

    window_minutes = body.window_minutes
    limit = body.limit

    high_scale_service = registry.resolve(service_id)
    if high_scale_service is None:
        source = await asyncio.to_thread(get_source_for_service, service_id)
        if source is None:
            raise HTTPException(
                status_code=404,
                detail={"error": "no_data_source", "service_id": service_id},
            )
        raise HTTPException(
            status_code=503,
            detail={"error": "high_scale_unavailable", "service_id": service_id},
        )

    now_utc = datetime.now(UTC)
    start = now_utc - timedelta(minutes=window_minutes)
    if analyst_session is not None:
        start_bound = _parse_session_bound_utc(getattr(analyst_session, "query_start_time", None))
        if start_bound is not None and start_bound > start:
            start = start_bound
        tw_hours = getattr(analyst_session, "query_window_hours", None)
        if tw_hours is None:
            tw_hours = getattr(analyst_session, "time_window_hours", None)
        if (
            isinstance(tw_hours, (int, float))
            and tw_hours > 0
            and getattr(analyst_session, "window_mode", None) != "historical"
        ):
            start = max(start, now_utc - timedelta(hours=float(tw_hours)))
    aggregate_dimension = field_registry.get_hs_field_dimensions().get(col, col)
    dim_expr = _FACT_DIMENSION_EXPRESSIONS["request"].get(
        aggregate_dimension,
        "custom_fields[{dimension:String}]",
    )
    watermark = high_scale_service.watermark_for("request")
    watermark.validate()
    csv_correlate_cols = frozenset({"waf_sig", "ngwaf_signals"})
    is_csv_dim = col in csv_correlate_cols or aggregate_dimension in csv_correlate_cols
    template = HIGH_SCALE_CORRELATE_CSV_TOP_VALUES if is_csv_dim else HIGH_SCALE_CORRELATE_TOP_VALUES
    sql = template.replace("{dim_expr}", dim_expr).replace("{fence}", visible_publication_fence_sql("request"))
    params: dict[str, Any] = {
        "service_id": service_id,
        "dimension": aggregate_dimension,
        "start": start,
        "end": now_utc,
        "limit": int(limit),
    }
    hs_rows = await asyncio.to_thread(high_scale_service.client.execute, sql, params)
    if is_csv_dim:
        token_counts: dict[str, int] = {}
        for row in hs_rows:
            raw_val = str(row.get("value") or "")
            count = max(0, int(row.get("aggregate_count") or row.get("count") or 0))
            if not raw_val or count <= 0:
                continue
            for part in raw_val.split(","):
                token = part.strip()
                if token:
                    token_counts[token] = token_counts.get(token, 0) + count
        top_values = sorted(token_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
    else:
        top_values = [
            (str(row["value"]), max(0, int(row.get("aggregate_count") or row.get("count") or 0)))
            for row in hs_rows
            if str(row.get("value") or "") != ""
        ][:limit]
    if should_mask_ips:
        is_ip_col = is_saved_view_pii_key(col) or is_saved_view_pii_key(body.dimension)
        merged_counts: dict[str, int] = {}
        for value, count in top_values:
            masked_val = _mask_ip_field(value) if is_ip_col else scrub_ip_text(value)
            merged_counts[masked_val] = merged_counts.get(masked_val, 0) + count
        top_values = sorted(merged_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
    freshness_lag = (
        max(0.0, (now_utc - watermark.coverage_end.astimezone(UTC)).total_seconds())
        if watermark.coverage_end is not None
        else 0.0
    )
    return CorrelateResponse(
        dimension=body.dimension,
        top=[CorrelatorTopRow(value=value, count=count) for value, count in top_values],
        freshness=CorrelatorFreshness(
            latest_log_at=(watermark.coverage_end.isoformat() if watermark.coverage_end else None),
            lag_seconds=int(freshness_lag),
        ),
    ).model_dump()


__all__ = [
    "HIGH_SCALE_CORRELATE_CSV_TOP_VALUES",
    "HIGH_SCALE_CORRELATE_TOP_VALUES",
    "RECENT_HIGH_SCALE_ERRORS",
    "control_room_correlate",
    "control_room_error_stream",
    "control_room_router",
    "realtime_seed",
    "realtime_stream",
    "recent_high_scale_error_events",
    "router",
]
