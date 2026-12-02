"""Performance, Assets & Shield, Fastly Value, and CMCD streaming QoE router."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from backend.core.request_context import RequestContext, build_request_context
from backend.high_scale.cmcd import cmcd_aggregates as hs_cmcd
from backend.high_scale.ingest_controller import assets_aggregates as hs_assets_aggregates
from backend.high_scale.performance import (
    performance_aggregates as hs_performance,
)
from backend.high_scale.performance import (
    value_summary as hs_value_summary,
)
from backend.models.analytics import (
    AssetsAggregatesResponse,
    AssetsRequest,
    CmcdAggregatesResponse,
    CmcdRequest,
    CmcdSectionName,
    PerformanceAggregatesResponse,
    PerformanceRequest,
    PerformanceSectionName,
    ValueSectionName,
    ValueSummaryRequest,
    ValueSummaryResponse,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.utils.auth import mask_ips_for
from backend.utils.router_utils import (
    make_section_expander,
    query_errors,
    require_high_scale,
)
from backend.utils.telemetry import process_context_scope

router = APIRouter(prefix="/api", responses=DEFAULT_ERROR_RESPONSES)
performance_router = router

_TOP_N_PAIR: frozenset[str] = frozenset({"top_urls", "top_asns"})
_WATERFALL_SCATTER_PAIR: frozenset[str] = frozenset({"waterfall", "scatter"})

_expand_performance_sections = make_section_expander(
    PerformanceSectionName, union_groups=(_TOP_N_PAIR, _WATERFALL_SCATTER_PAIR)
)
_expand_cmcd_sections = make_section_expander(CmcdSectionName)
_expand_value_sections = make_section_expander(ValueSectionName)


@router.post("/performance/aggregates", tags=["performance"], response_model=PerformanceAggregatesResponse)
@query_errors()
def performance_aggregates(
    req: PerformanceRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    sections = _expand_performance_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    return hs_performance(high_scale_service, req, start_time, end_time, sections=sections)


def _assets_aggregates_impl(
    req: AssetsRequest,
    ctx: RequestContext,
) -> AssetsAggregatesResponse:
    with process_context_scope("assets:aggregates"):
        start_time, end_time = ctx.resolve_window(req)
        high_scale_service = require_high_scale(ctx)
        return hs_assets_aggregates(high_scale_service, req, start_time, end_time)


@router.post("/assets/aggregates", tags=["assets"], response_model=AssetsAggregatesResponse)
@query_errors()
def assets_aggregates(
    req: AssetsRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    return _assets_aggregates_impl(req, ctx)


@router.get("/assets/aggregates", tags=["assets"], response_model=AssetsAggregatesResponse)
@query_errors()
def assets_aggregates_get(
    start_time: str | None = None,
    end_time: str | None = None,
    range_token: str | None = None,
    anchor: str | None = None,
    ctx: RequestContext = Depends(build_request_context),
):
    req = AssetsRequest(
        start_time=start_time,
        end_time=end_time,
        range_token=range_token,
        anchor=anchor,
    )
    return _assets_aggregates_impl(req, ctx)


@router.post("/cmcd/aggregates", tags=["cmcd"], response_model=CmcdAggregatesResponse)
@query_errors()
def cmcd_aggregates(
    req: CmcdRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    sections = _expand_cmcd_sections(req.sections)
    mask_ips = mask_ips_for(ctx.analyst_session)
    high_scale_service = require_high_scale(ctx)
    res = hs_cmcd(high_scale_service, req, start_time, end_time, sections, mask_ips)
    return CmcdAggregatesResponse.with_telemetry(**res)


@router.post("/value/summary", tags=["value"], response_model=ValueSummaryResponse)
@query_errors()
def value_summary(
    req: ValueSummaryRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    sections = _expand_value_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    return hs_value_summary(high_scale_service, req, start_time, end_time, sections=sections)
