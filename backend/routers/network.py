"""Network router — network health, quality, POP health, and bundle endpoints."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from backend.core.request_context import RequestContext, build_request_context
from backend.high_scale.network import (
    network_bundle as hs_network_bundle,
)
from backend.high_scale.network import (
    network_health as hs_network_health,
)
from backend.high_scale.network import (
    network_quality as hs_network_quality,
)
from backend.models.analytics import (
    NetworkBundleRequest,
    NetworkBundleResponse,
    NetworkHealthRequest,
    NetworkHealthResponse,
    NetworkQualityRequest,
    NetworkQualityResponse,
    NetworkSectionName,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.utils.router_utils import make_section_expander, query_errors, require_high_scale
from backend.utils.telemetry import process_context_scope

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api", tags=["network"], responses=DEFAULT_ERROR_RESPONSES)
network_router = router

_expand_network_sections = make_section_expander(NetworkSectionName)


@router.post("/network-health", response_model=NetworkHealthResponse)
@query_errors()
def network_health(
    req: NetworkHealthRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    _expand_network_sections(req.sections)
    high_scale_service = require_high_scale(ctx)
    resp = hs_network_health(high_scale_service, req, start_time, end_time)
    if (cached_json := getattr(resp, "_cached_json_dict", None)) is not None:
        return JSONResponse(content=cached_json)
    return resp


@router.post("/network-quality", response_model=NetworkQualityResponse)
@query_errors()
def network_quality(
    req: NetworkQualityRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    high_scale_service = require_high_scale(ctx)
    return hs_network_quality(high_scale_service, req, start_time, end_time)


def _network_bundle_impl(
    req: NetworkBundleRequest,
    ctx: RequestContext,
) -> Any:
    with process_context_scope("network:bundle"):
        start_time, end_time = ctx.resolve_window(req)
        if req.sections:
            _expand_network_sections(req.sections)
        high_scale_service = require_high_scale(ctx)
        bundle_resp = hs_network_bundle(high_scale_service, req, start_time, end_time)
        if (cached_json := getattr(bundle_resp, "_cached_json_dict", None)) is not None:
            return JSONResponse(content=cached_json)
        return bundle_resp


@router.post("/network/bundle", response_model=NetworkBundleResponse)
@query_errors()
def network_bundle(
    req: NetworkBundleRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    return _network_bundle_impl(req, ctx)
