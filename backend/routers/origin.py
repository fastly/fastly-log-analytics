"""Origin router — origin aggregates, latency timeseries, and slow URLs."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends

from backend.core.request_context import RequestContext, build_request_context
from backend.high_scale.origin import (
    aggregates as high_scale_aggregates,
)
from backend.high_scale.origin import (
    origin_section as hs_origin_section,
)
from backend.models.analytics import (
    OriginAggregatesRequest,
    OriginAggregatesResponse,
    OriginSlowUrlsRequest,
    OriginSlowUrlsResponse,
    OriginTimeseriesRequest,
    OriginTimeseriesResponse,
)
from backend.models.analytics import (
    SectionName as OriginSectionName,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.repositories.utils.response_cache import cache_result
from backend.utils.router_utils import make_section_expander, query_errors, require_high_scale

router = APIRouter(prefix="/api/origin", tags=["origin"], responses=DEFAULT_ERROR_RESPONSES)
origin_router = router

_TS_STATUS_PATH_TRIPLE: frozenset[str] = frozenset({"timeseries", "status_codes", "path_breakdown"})
_POP_IP_PAIR: frozenset[str] = frozenset({"pop_latency", "ip_health"})

_expand_origin_sections = make_section_expander(OriginSectionName, union_groups=(_TS_STATUS_PATH_TRIPLE, _POP_IP_PAIR))


@router.post("/aggregates", response_model=OriginAggregatesResponse)
@query_errors()
async def origin_aggregates(
    req: OriginAggregatesRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    """Composite of the seven origin cards."""
    start_time, end_time = ctx.resolve_window(req)
    sections = _expand_origin_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    res = await asyncio.to_thread(
        high_scale_aggregates, high_scale_service, req, start_time, end_time, sections=sections
    )
    return OriginAggregatesResponse.with_telemetry(
        **(res if "_response_cache" in res else cache_result(res, state="bypass", prewarmer=False))
    )


@router.post("/timeseries", response_model=OriginTimeseriesResponse)
@query_errors()
def origin_timeseries(
    req: OriginTimeseriesRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.clamp(req.start_time, req.end_time)
    high_scale_service = require_high_scale(ctx)
    return OriginTimeseriesResponse.with_telemetry(
        **hs_origin_section(high_scale_service, req, start_time, end_time, "timeseries")
    )


@router.post("/slow-urls", response_model=OriginSlowUrlsResponse)
@query_errors()
def origin_slow_urls(
    req: OriginSlowUrlsRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.clamp(req.start_time, req.end_time)
    high_scale_service = require_high_scale(ctx)
    return OriginSlowUrlsResponse.with_telemetry(
        **hs_origin_section(high_scale_service, req, start_time, end_time, "slow_urls")
    )
