"""RUM analytics and live events endpoints."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from types import SimpleNamespace
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from backend.core.request_context import (
    RequestContext,
    build_request_context,
)
from backend.high_scale._common import normalize_cache_bound
from backend.models.analytics import (
    RumAnalyticsResponse,
    RumLiveEventItem,
    RumRequestLogResponse,
    RumWaterfallResponse,
)
from backend.repositories.utils.response_cache import bucket_time_to_minute, cache_get, cache_put, digest_cache_key
from backend.utils.auth import mask_ips_for
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.router_utils import make_error, redact_error_text

logger = logging.getLogger(__name__)

_RUM_FILTERS_MESSAGE = (
    "filters must be a JSON object over browser, os, device, country, pathname, city, region, pop or tls"
)

rum_analytics_router = APIRouter()

_analytics_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=60)
CacheRegistry.register("rum._analytics_cache", _analytics_cache)


def _inject_telemetry(res: dict, *, is_cached: bool = False) -> dict:
    from backend.models.common import _debug_responses_enabled
    from backend.utils.telemetry import debug_envelope

    payload = dict(res)
    if not _debug_responses_enabled():
        return payload
    return debug_envelope(payload, gated=False, is_cached=is_cached)


@rum_analytics_router.get(
    "/{service_id}/rum/analytics", response_model=RumAnalyticsResponse, response_model_exclude_unset=True
)
async def rum_analytics(
    request: Request,
    start_time: str | None = Query(None),
    end_time: str | None = Query(None),
    filters: str | None = Query(None),
    ctx: RequestContext = Depends(build_request_context),
    range_token: Annotated[str | None, Query()] = None,
    anchor: Annotated[str | None, Query()] = None,
) -> dict[str, Any]:
    """Retrieve parsed RUM analytics from ClickHouse."""
    window = SimpleNamespace(range_token=range_token, anchor=anchor, start_time=start_time, end_time=end_time)
    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        raise HTTPException(
            status_code=503,
            detail=make_error("high_scale_unavailable", "ClickHouse query service is not available for this service."),
        )
    from backend.high_scale.rum import parse_rum_filters
    from backend.high_scale.rum import rum_analytics as hs_rum_analytics

    start_time, end_time = ctx.resolve_window(window)
    try:
        parsed_hs_filters = parse_rum_filters(filters)
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=make_error("rum_filters_unsupported", _RUM_FILTERS_MESSAGE)
        ) from exc
    bound_fn = normalize_cache_bound if ctx.analyst_session is not None else bucket_time_to_minute
    hs_cache_key = digest_cache_key(
        {
            "mode": "hs",
            "svc": ctx.service_id,
            "s": bound_fn(start_time) if start_time else "",
            "e": bound_fn(end_time) if end_time else "",
            "f": parsed_hs_filters,
            "fn": id(hs_rum_analytics),
            "cl": id(getattr(high_scale_service, "client", None)),
        },
        ctx.source,
    )
    should_mask = mask_ips_for(ctx.analyst_session)
    cached_hs = cache_get(_analytics_cache, hs_cache_key, prewarmer=False)
    if cached_hs is not None:
        payload = _scrub_rum_live_events([dict(cached_hs)])[0] if should_mask else cached_hs
        return _inject_telemetry(payload, is_cached=True)
    try:
        hs_result = await asyncio.to_thread(
            hs_rum_analytics, high_scale_service, start_time, end_time, parsed_hs_filters
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=make_error("rum_filters_unsupported", _RUM_FILTERS_MESSAGE)
        ) from exc
    if not hs_result.get("no_data") and (hs_result.get("beacon_count") or 0) > 0:
        cache_put(_analytics_cache, hs_cache_key, hs_result)
    out = _scrub_rum_live_events([dict(hs_result)])[0] if should_mask else hs_result
    return _inject_telemetry(out, is_cached=bool(hs_result.get("is_cached") or hs_result.get("_is_cached")))


_live_events_cache: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=15)
CacheRegistry.register("rum._live_events_cache", _live_events_cache)


def _scrub_rum_live_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    from backend.core.share_db import apply_pii_policy, scrub_ip_text

    def _walk(node: Any) -> Any:
        if isinstance(node, str):
            return scrub_ip_text(node) if node and node != "[redacted]" else node
        if isinstance(node, dict):
            return {k: _walk(v) for k, v in node.items()}
        if isinstance(node, list):
            return [_walk(v) for v in node]
        if isinstance(node, tuple):
            return tuple(_walk(v) for v in node)
        return node

    masked = apply_pii_policy(events, {"mask_ips": True})
    return _walk(masked)


@rum_analytics_router.get("/{service_id}/rum/live-events", response_model=list[RumLiveEventItem])
async def rum_live_events(
    start_time: str | None = None,
    end_time: str | None = None,
    filters: str | None = None,
    ctx: RequestContext = Depends(build_request_context),
    range_token: Annotated[str | None, Query()] = None,
    anchor: Annotated[str | None, Query()] = None,
) -> list[dict[str, Any]]:
    """Fetch recent live beacons stream to feed frontend ticker."""
    window = SimpleNamespace(range_token=range_token, anchor=anchor, start_time=start_time, end_time=end_time)
    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        return []
    from backend.high_scale.rum import parse_rum_filters
    from backend.high_scale.rum import rum_live_events as hs_rum_live

    start_time, end_time = ctx.resolve_window(window)
    try:
        parsed_hs_filters = parse_rum_filters(filters)
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=make_error("rum_filters_unsupported", _RUM_FILTERS_MESSAGE)
        ) from exc
    hs_wm = getattr(high_scale_service, "watermark", None)
    bound_fn = normalize_cache_bound if ctx.analyst_session is not None else bucket_time_to_minute
    hs_live_key = digest_cache_key(
        {
            "mode": "hs_live",
            "svc": ctx.service_id,
            "s": bound_fn(start_time) if start_time else "",
            "e": bound_fn(end_time) if end_time else "",
            "f": parsed_hs_filters,
            "fn": id(hs_rum_live),
            "cl": id(getattr(high_scale_service, "client", None)),
            "wm": repr(hs_wm),
        },
        ctx.source,
    )
    cached_hs_live = _live_events_cache.get(hs_live_key)
    if cached_hs_live:
        out_cached = list(cached_hs_live)
        return _scrub_rum_live_events(out_cached) if mask_ips_for(ctx.analyst_session) else out_cached
    try:
        hs_events = await asyncio.to_thread(
            hs_rum_live, high_scale_service, start_time, end_time, 50, parsed_hs_filters
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=make_error("rum_filters_unsupported", _RUM_FILTERS_MESSAGE)
        ) from exc
    if hs_events:
        _live_events_cache[hs_live_key] = hs_events
    return _scrub_rum_live_events(hs_events) if mask_ips_for(ctx.analyst_session) else hs_events


@rum_analytics_router.get(
    "/{service_id}/rum/waterfall",
    response_model=RumWaterfallResponse,
    response_model_exclude_unset=True,
)
async def rum_waterfall(
    rid: str | None = Query(None, max_length=128),
    trace_id: str | None = Query(None, max_length=128),
    edge_sid: str | None = Query(None, max_length=128),
    url: str | None = Query(None, max_length=4096),
    timestamp: str | None = Query(None),
    ctx: RequestContext = Depends(build_request_context),
) -> dict[str, Any]:
    """Fetch the interleaved span timeline and related data for a RUM waterfall."""
    from backend.utils.auth import mask_ips_for

    if not (rid or trace_id or edge_sid or (url and timestamp)):
        raise HTTPException(
            status_code=400,
            detail=make_error("missing_query", "Must provide one of rid, trace_id, edge_sid, or url+timestamp"),
        )
    if edge_sid and mask_ips_for(ctx.analyst_session):
        raise HTTPException(
            status_code=403,
            detail=make_error("edge_sid_restricted", "edge_sid lookup is not permitted when PII masking is enabled"),
        )

    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        return {"found": False, "waterfall": None}

    from backend.high_scale.rum import hs_rum_waterfall
    from backend.utils.remote_access import resolve_rum_lookup_window

    try:
        start_time, end_time = resolve_rum_lookup_window(
            ctx.clamp,
            timestamp,
            half_window=timedelta(minutes=5),
            default_lookback=timedelta(hours=24),
        )
        res = await asyncio.to_thread(
            hs_rum_waterfall,
            high_scale_service,
            rid,
            trace_id,
            edge_sid,
            url,
            timestamp,
            start_time=start_time,
            end_time=end_time,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=make_error("invalid_query", redact_error_text(str(exc)))) from exc

    if res.get("found") and isinstance(res.get("waterfall"), dict) and mask_ips_for(ctx.analyst_session):
        res["waterfall"] = _scrub_rum_live_events([res["waterfall"]])[0]

    return res


@rum_analytics_router.get("/{service_id}/rum/request-log", response_model=RumRequestLogResponse)
async def rum_request_log(
    req_id: str = Query(..., min_length=1, max_length=128),
    timestamp: str | None = Query(default=None),
    ctx: RequestContext = Depends(build_request_context),
) -> dict[str, Any]:
    """Fetch the edge request log row matching a RUM event or resource timing `req_id`."""
    from backend.utils.auth import mask_ips_for

    clean_rid = req_id.strip()
    if not clean_rid or len(clean_rid) > 128 or any(ch.isspace() or ord(ch) < 32 for ch in clean_rid):
        raise HTTPException(
            status_code=400, detail=make_error("invalid_req_id", "req_id must be a non-empty request ID token")
        )
    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        return {"found": False, "req_id": clean_rid, "request": None}

    from backend.high_scale.rum import rum_request_log as hs_rum_request_log
    from backend.utils.remote_access import resolve_rum_lookup_window

    try:
        start_time, end_time = resolve_rum_lookup_window(
            ctx.clamp,
            timestamp,
            half_window=timedelta(hours=2),
            default_lookback=timedelta(days=7),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=make_error("invalid_query", redact_error_text(str(exc)))) from exc

    try:
        res = await asyncio.to_thread(
            hs_rum_request_log,
            high_scale_service,
            clean_rid,
            timestamp,
            start_time=start_time,
            end_time=end_time,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=make_error("invalid_req_id", "Invalid request ID")) from exc

    if res.get("found") and isinstance(res.get("request"), dict) and mask_ips_for(ctx.analyst_session):
        masked = _scrub_rum_live_events([res["request"]])[0]
        if "client_ip" in masked:
            masked["client_ip"] = "[redacted]"
        res = {**res, "request": masked}
    return res
