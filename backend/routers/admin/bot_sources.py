"""Bot sources, NGWAF bot sync, POP locations, and rDNS admin endpoints."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import Depends, HTTPException, Query, Request, Response

from backend.core.request_context import get_source
from backend.models.admin import (
    BotSourcesResponse,
    NgwafStatusResponse,
    PopLocationsResponse,
    RdnsStatsResponse,
    RefreshPopLocationsRequest,
)
from backend.models.analytics import (
    BotSourceRefreshResponse,
    BotSourcesRefreshResponse,
    NgwafSyncResponse,
    RdnsEnrichResponse,
)
from backend.routers.admin._router import router
from backend.utils.http_cache import (
    CATALOG_FALLBACK_CACHE_CONTROL,
    CATALOG_FALLBACK_SURROGATE_CONTROL,
    cached_json_response,
)
from backend.utils.router_utils import (
    bad_request,
    load_service_config,
    not_found,
    query_errors,
    raise_internal,
    validation_failed,
)

logger = logging.getLogger(__name__)


@router.get("/admin/pop-locations", response_model=PopLocationsResponse)
def get_pop_locations(request: Request) -> Response:
    """Return the cached POP locations (code, name, coordinates)."""
    from backend.utils.pop_utils import get_pop_locations

    return cached_json_response(
        request,
        PopLocationsResponse.with_telemetry(pops=get_pop_locations()),
        cache_control=CATALOG_FALLBACK_CACHE_CONTROL,
        surrogate_control=CATALOG_FALLBACK_SURROGATE_CONTROL,
        surrogate_key="fla-pop-locations",
    )


@router.post("/admin/pop-locations/refresh", response_model=PopLocationsResponse)
def refresh_pop_locations(
    req: RefreshPopLocationsRequest | None = None,
    source: dict[str, Any] = Depends(get_source),
) -> PopLocationsResponse:
    """Refresh the POP locations cache from the Fastly API."""
    api_key = ""
    if req is not None:
        api_key = req.token.strip()

    if not api_key:
        raise HTTPException(status_code=422, detail=validation_failed("token_required", ["token is required"]))

    from backend.utils.pop_utils import fetch_pop_locations, get_pop_locations

    ok = fetch_pop_locations(api_key, str(source["name"]))
    if not ok:
        raise HTTPException(
            status_code=502,
            detail={
                "error": "Failed to fetch POP data from Fastly API. Check your API key.",
                "code": "fastly_pop_fetch_failed",
            },
        )
    return PopLocationsResponse.with_telemetry(pops=get_pop_locations())


@router.post("/admin/ngwaf/sync/{service_id}", response_model=NgwafSyncResponse, response_model_exclude_unset=True)
@query_errors(502, code="ngwaf_sync_failed", logger_obj=logger)
def trigger_ngwaf_sync_endpoint(service_id: str) -> NgwafSyncResponse:
    """Trigger manual NGWAF bot sync for a service."""
    from backend import config as svcconfig
    from backend.cron.jobs.metadata import _run_ngwaf_bot_sync, get_cache_stats

    load_service_config(service_id)

    workspace_id = svcconfig.get_ngwaf_workspace_id(service_id)
    if not workspace_id:
        raise HTTPException(status_code=400, detail=bad_request("NGWAF workspace not configured for this service"))

    _run_ngwaf_bot_sync(service_id)
    return NgwafSyncResponse(ok=True, service_id=service_id, workspace_id=workspace_id, stats=get_cache_stats())


@router.get("/admin/ngwaf/status", response_model=NgwafStatusResponse, response_model_exclude_unset=True)
def get_ngwaf_status_endpoint(
    service_id: str | None = Query(None, description="Optional service ID"),
) -> NgwafStatusResponse:
    """Return NGWAF cache statistics and workspace sync watermarks."""
    from backend import config as svcconfig
    from backend.cron.jobs.metadata import get_cache_stats

    stats = get_cache_stats()
    if service_id:
        workspace_id = svcconfig.get_ngwaf_workspace_id(service_id)
        stats["service_workspace_id"] = workspace_id
        stats["service_configured"] = bool(workspace_id)
    return NgwafStatusResponse(ok=True, **stats)


@router.get("/admin/bot-sources", response_model=BotSourcesResponse)
def get_bot_sources_endpoint() -> BotSourcesResponse:
    """Return metadata for all bot sources plus rDNS cache stats."""
    from backend.utils.bot_sources import get_all_sources_meta
    from backend.utils.bot_sources import get_stats as rdns_stats

    return BotSourcesResponse.with_telemetry(sources=get_all_sources_meta(), rdns=rdns_stats())


@router.post(
    "/admin/bot-sources/{source_id}/refresh", response_model=BotSourceRefreshResponse, response_model_exclude_unset=True
)
def refresh_bot_source_endpoint(source_id: str) -> BotSourceRefreshResponse:
    """Fetch and re-cache a single bot source."""
    from backend.utils.bot_sources import fetch_and_cache_source

    try:
        meta = fetch_and_cache_source(source_id)
    except ValueError:
        raise HTTPException(status_code=404, detail=not_found("bot_source_not_found"))
    except Exception as e:
        raise_internal(logger, e, code="bot_source_fetch_failed", status=502)
    return BotSourceRefreshResponse(ok=True, source=meta)


@router.post("/admin/bot-sources/refresh", response_model=BotSourcesRefreshResponse, response_model_exclude_unset=True)
@router.post("/admin/bots/refresh", response_model=BotSourcesRefreshResponse, response_model_exclude_unset=True)
def refresh_all_bot_sources_endpoint() -> BotSourcesRefreshResponse:
    """Fetch and re-cache all enabled bot sources."""
    from backend.utils.bot_sources import refresh_all_sources

    try:
        results = refresh_all_sources()
        failed = [r for r in results if r.get("failed")]
        succeeded = [r for r in results if not r.get("failed")]
        return BotSourcesRefreshResponse(
            ok=len(failed) == 0,
            sources=results,
            updated_count=len(succeeded),
            failed_count=len(failed),
        )
    except Exception as e:
        raise_internal(logger, e, code="bot_sources_refresh_failed", status=502)


@router.post("/admin/rdns/enrich", response_model=RdnsEnrichResponse, response_model_exclude_unset=True)
def trigger_rdns_enrich_endpoint(
    limit: int | None = Query(None, description="Optional override for batch limit"),
) -> RdnsEnrichResponse:
    """Trigger manual rDNS enrichment batch."""
    from backend.utils.bot_sources import enrich_batch

    summary: Any = enrich_batch(limit=limit)
    return RdnsEnrichResponse(ok=True, summary=summary)


@router.get("/admin/rdns/stats", response_model=RdnsStatsResponse, response_model_exclude_unset=True)
def get_rdns_stats_endpoint() -> RddnsStatsResponseAlias:
    """Return rDNS cache stats."""
    from backend.utils.bot_sources import get_stats as rdns_stats

    return RdnsStatsResponse(ok=True, stats=rdns_stats())


RddnsStatsResponseAlias = RdnsStatsResponse


@router.get(
    "/admin/rdns/export",
    response_class=Response,
    responses={200: {"content": {"text/csv": {"schema": {"type": "string"}}}, "description": "rDNS cache as CSV"}},
)
def export_rdns_csv_endpoint() -> Response:
    """Download the rDNS cache (ip, hostname, status, FCrDNS verification, lookup time) as CSV."""
    import csv
    import io

    from backend.utils.bot_sources import export_rows
    from backend.utils.csv_sanitization import sanitize_csv_cell

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["ip", "hostname", "status", "fcrdns_verified", "looked_up_at"])
    for ip, hostname, status, verified, looked_up_at in export_rows():
        writer.writerow(
            [
                sanitize_csv_cell(str(ip)),
                sanitize_csv_cell(hostname or ""),
                sanitize_csv_cell(str(status or "")),
                "true" if verified else "false",
                looked_up_at.isoformat() if hasattr(looked_up_at, "isoformat") else (looked_up_at or ""),
            ]
        )
    return Response(
        content=buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="rdns_cache.csv"'},
    )
