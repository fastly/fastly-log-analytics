"""Security router — WAF, bots, proxy/VPN detection, and threat intelligence endpoints."""

from __future__ import annotations

import csv
import io
import json
import re
from types import SimpleNamespace
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from fastapi.responses import StreamingResponse

from backend.core.request_context import RequestContext, build_request_context
from backend.high_scale.security import (
    get_proxies_data as hs_proxies,
)
from backend.high_scale.security import (
    get_security_threat_intel as hs_threat_intel,
)
from backend.high_scale.security import (
    security_aggregates as hs_aggregates,
)
from backend.models.analytics import (
    SecurityAggregatesRequest,
    SecurityAggregatesResponse,
    SecuritySectionName,
    ThreatIntelListResponse,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.utils.auth import mask_ips_for
from backend.utils.router_utils import (
    make_error,
    make_section_expander,
    query_errors,
    require_high_scale,
)

router = APIRouter(prefix="/api/security", tags=["network", "security"], responses=DEFAULT_ERROR_RESPONSES)
security_router = router

_FINGERPRINT_CARDS: frozenset[str] = frozenset({"tls_fingerprints"})
_NGWAF_BOT_PAIR: frozenset[str] = frozenset({"ngwaf_verified_bots", "ngwaf_verified_bots_ts"})

_expand_security_sections = make_section_expander(
    SecuritySectionName,
    union_groups=(_NGWAF_BOT_PAIR,),
    implies=((_FINGERPRINT_CARDS, "fingerprint_coverage"),),
)


_SECURITY_CACHE_CONTROL = "private, max-age=30, stale-while-revalidate=120"


def _set_security_cache_control(response: Response) -> None:
    response.headers["Cache-Control"] = _SECURITY_CACHE_CONTROL


@router.post("/aggregates", response_model=SecurityAggregatesResponse)
@router.post("/bundle", response_model=SecurityAggregatesResponse)
@query_errors()
def security_aggregates(
    req: SecurityAggregatesRequest,
    response: Response,
    ctx: RequestContext = Depends(build_request_context),
):
    start_time, end_time = ctx.resolve_window(req)
    sections = _expand_security_sections(req.sections)
    mask_ips = mask_ips_for(ctx.analyst_session)
    high_scale_service = require_high_scale(ctx)
    response.headers["Cache-Control"] = _SECURITY_CACHE_CONTROL
    return hs_aggregates(high_scale_service, req, start_time, end_time, sections=sections, mask_ips=mask_ips)


@router.get("/bundle", response_model=SecurityAggregatesResponse)
@query_errors()
def security_bundle_get(
    response: Response,
    start_time: str | None = None,
    end_time: str | None = None,
    range_token: str | None = None,
    anchor: str | None = None,
    bucket_seconds: int = Query(default=300, ge=1, le=14400),
    sections: list[SecuritySectionName] | None = Query(default=None),
    ctx: RequestContext = Depends(build_request_context),
):
    req = SecurityAggregatesRequest(
        start_time=start_time,
        end_time=end_time,
        range_token=range_token,
        anchor=anchor,
        bucket_seconds=bucket_seconds,
        sections=sections,
    )
    return security_aggregates(req, response, ctx)


def _safe_csv_cell(value: str) -> str:
    """Neutralize spreadsheet formula-injection prefixes on exported CSV cells."""
    if value and value[0] in ("=", "+", "-", "@", "\t", "\r"):
        return f"'{value}"
    return value


def _parse_security_filters(raw: str | None) -> dict[str, Any] | None:
    if not raw or not raw.strip():
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=make_error("bad_request", "filters must be valid JSON")) from exc
    if not isinstance(parsed, dict):
        raise HTTPException(status_code=400, detail=make_error("bad_request", "filters must be a JSON object"))
    return parsed


@router.get("/proxies/export")
@query_errors()
def export_proxies_csv(
    start_time: str,
    end_time: str,
    threshold: str = "High",
    format: str = "fastly-acl",
    filters: str | None = Query(default=None),
    ctx: RequestContext = Depends(build_request_context),
):
    norm_threshold = threshold.strip().lower()
    if norm_threshold not in {"high", "medium", "low"}:
        raise HTTPException(status_code=400, detail=make_error("bad_request", "threshold must be High, Medium, or Low"))
    norm_format = format.strip().lower()
    if norm_format not in {"fastly-acl", "csv", "txt", "plain", "ip-list"}:
        raise HTTPException(status_code=400, detail=make_error("bad_request", "Unsupported export format"))

    parsed_filters = _parse_security_filters(filters)
    resolved_start, resolved_end = ctx.clamp(start_time, end_time)
    mask_ips = mask_ips_for(ctx.analyst_session)
    high_scale_service = require_high_scale(ctx)
    req = SimpleNamespace(filters=parsed_filters) if parsed_filters else None
    res_raw = hs_proxies(high_scale_service, req, resolved_start, resolved_end, mask_ips=mask_ips)
    res = res_raw.model_dump() if hasattr(res_raw, "model_dump") else res_raw

    clients = res.get("active_clients", [])
    if norm_threshold == "high":
        filtered_clients = [c for c in clients if c.get("risk_level") == "High"]
    elif norm_threshold == "medium":
        filtered_clients = [c for c in clients if c.get("risk_level") in ("High", "Medium")]
    else:
        filtered_clients = [c for c in clients if c.get("risk_level") in ("High", "Medium", "Low")]

    seen_ips = set()
    unique_clients = []
    for c in filtered_clients:
        raw_ip = c.get("ip")
        if not raw_ip:
            continue
        ip = str(raw_ip)
        if ip not in seen_ips:
            seen_ips.add(ip)
            item = dict(c)
            item["ip"] = ip
            unique_clients.append(item)
    filtered_clients = unique_clients

    output = io.StringIO()
    writer = csv.writer(output)
    is_csv = norm_format in {"fastly-acl", "csv"}

    if is_csv:
        writer.writerow(["ip", "comment"])
        for client in filtered_clients:
            reason = (
                "Impossible distance mismatch" if client.get("impossible_distance") else "Behavioral VPN/Proxy tunnel"
            )
            writer.writerow([_safe_csv_cell(str(client["ip"])), _safe_csv_cell(f"Watchdog block: {reason}")])
    else:
        for client in filtered_clients:
            output.write(f"{client['ip']}\n")

    output.seek(0)
    filename = f"watchdog_blocklist_{norm_threshold}_{norm_format}.csv" if is_csv else f"blocklist_{norm_threshold}.txt"
    safe_filename = re.sub(r"[^A-Za-z0-9._-]", "_", filename)
    media_type = "text/csv" if is_csv else "text/plain"

    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8")),
        media_type=media_type,
        headers={"Content-Disposition": f'attachment; filename="{safe_filename}"'},
    )


@router.get(
    "/threat-intel",
    response_model=ThreatIntelListResponse,
    dependencies=[Depends(_set_security_cache_control)],
)
@query_errors()
def get_security_threat_intel(
    ctx: RequestContext = Depends(build_request_context),
    start_time: str | None = Query(default=None),
    end_time: str | None = Query(default=None),
    filters: str | None = Query(default=None),
):
    """Correlate client TLS fingerprints with active WAF triggers and proxy flags."""
    parsed_filters = _parse_security_filters(filters)
    resolved_start, resolved_end = ctx.clamp(start_time, end_time)
    high_scale_service = require_high_scale(ctx)
    if parsed_filters is not None:
        return hs_threat_intel(high_scale_service, resolved_start, resolved_end, filters=parsed_filters)
    return hs_threat_intel(high_scale_service, resolved_start, resolved_end)
