"""Dashboard router — aggregates, raw logs, field value picker."""

from __future__ import annotations

import asyncio
import logging

from fastapi import APIRouter, Depends

from backend.core.request_context import RequestContext, build_request_context
from backend.high_scale import dashboard as hs_dashboard
from backend.models.analytics import (
    AggregatesRequest,
    AggregatesResponse,
    BubbleUpRequest,
    BubbleUpResponse,
    BundleResponse,
    DashboardSectionName,
    FieldValuesRequest,
    FieldValuesResponse,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.utils.router_utils import (
    make_section_expander,
    query_errors,
    require_high_scale,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/dashboard", tags=["dashboard"], responses=DEFAULT_ERROR_RESPONSES)
dashboard_router = router

# No coupling — every dashboard section is independent.
_expand_sections = make_section_expander(DashboardSectionName)


@router.post("/aggregates", response_model=AggregatesResponse)
@query_errors()
def dashboard_aggregates(
    req: AggregatesRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    _expand_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    return hs_dashboard.aggregates(high_scale_service, req, start_time, end_time)


@router.post("/bundle", response_model=BundleResponse)
@query_errors()
async def dashboard_bundle(
    req: AggregatesRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    """Composite endpoint returning /api/dashboard/aggregates + top_bots."""
    start_time, end_time = ctx.resolve_window(req)
    _expand_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    return await asyncio.to_thread(hs_dashboard.bundle, high_scale_service, req, start_time, end_time)


@router.post("/field-values", response_model=FieldValuesResponse)
@query_errors()
def dashboard_field_values(
    req: FieldValuesRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.clamp(req.start_time, req.end_time)
    high_scale_service = require_high_scale(ctx)
    return hs_dashboard.field_values(high_scale_service, req, start_time, end_time)


@router.post("/bubbleup", response_model=BubbleUpResponse)
@query_errors()
def dashboard_bubbleup(
    req: BubbleUpRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    from backend.high_scale import bubbleup as hs_bubbleup

    start_time, end_time = ctx.resolve_window(req)
    _, _, base_start, base_end = hs_bubbleup.resolve_baseline_bounds(req, ctx, start_time, end_time)
    high_scale_service = require_high_scale(ctx)
    return hs_bubbleup.bubbleup(
        high_scale_service,
        req,
        ctx,
        start_time,
        end_time,
        baseline_start_time=base_start,
        baseline_end_time=base_end,
    )
