"""High-scale control plane, request-facts, and cold-start restore endpoints."""

from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from backend import config as svcconfig
from backend.core.request_context import RequestContext, build_request_context, require_admin
from backend.core.share_db import (
    PII_IP_KEYS,
    apply_pii_policy,
    mask_ip_or_chain,
    scrub_ip_text,
)
from backend.high_scale import cold_start_restore
from backend.high_scale._common import normalize_cache_bound
from backend.high_scale.ingest_controller import (
    HighScaleServiceRegistryProtocol,
    get_high_scale_service_registry,
)
from backend.high_scale.query_service import query_request_facts
from backend.models.admin import (
    HighScaleRequestFactRequest,
    HighScaleRequestFactResponse,
    HighScaleRestoreFromFosRequest,
    HighScaleRestoreFromFosResponse,
    QueryResponseMetadataResponse,
    ServingWatermarkResponse,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES, ErrorEnvelope
from backend.repositories.utils.response_cache import ResponseMemo, client_cache_token, service_digest_key
from backend.utils.auth import mask_ips_for
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import parse_iso_utc
from backend.utils.router_utils import make_error, query_errors

high_scale_router = APIRouter(prefix="/api/high-scale", tags=["high-scale"], responses=DEFAULT_ERROR_RESPONSES)

_request_facts_memo = ResponseMemo(ttl=60.0, maxsize=256, prewarmer=False, invalidate_on_ingest=True)
_REQUEST_FACTS_CACHE: BoundedTTLCache = _request_facts_memo.cache
CacheRegistry.register("high_scale._REQUEST_FACTS_CACHE", _REQUEST_FACTS_CACHE)


def _clamp_and_parse_window(
    ctx: RequestContext, start_time: str | None, end_time: str | None
) -> tuple[datetime, datetime]:
    start_raw, end_raw = ctx.clamp(start_time, end_time)
    start = parse_iso_utc(start_raw)
    end = parse_iso_utc(end_raw)
    if start is None or end is None:
        raise ValueError("start_time and end_time are required ISO-8601 timestamps")
    return start, end


def _execute_request_facts_query(
    ctx: RequestContext,
    req: HighScaleRequestFactRequest,
    registry: HighScaleServiceRegistryProtocol,
    *,
    default_window_if_missing: bool,
) -> HighScaleRequestFactResponse:
    from datetime import UTC, timedelta

    from backend.utils.date_utils import iso_z

    req_start = req.start_time
    req_end = req.end_time
    if default_window_if_missing and (not req_start or not req_end):
        now_dt = datetime.now(UTC).replace(second=0, microsecond=0)
        if not req_end:
            req_end = iso_z(now_dt)
        if not req_start:
            req_start = iso_z(now_dt - timedelta(hours=24))

    start, end = _clamp_and_parse_window(ctx, req_start, req_end)

    service = registry.resolve(ctx.service_id)
    if service is None:
        raise HTTPException(
            status_code=404,
            detail=make_error("high_scale_service_not_configured", "Service is not registered for high-scale queries"),
        )
    if service.service_id != ctx.service_id:
        raise HTTPException(
            status_code=409,
            detail=make_error(
                "high_scale_service_mismatch", "High-scale service binding does not match the requested service"
            ),
        )

    filters = {"host": req.domain, "pop": req.pop, "country": req.country}
    requested = {field for field, value in filters.items() if value and value.strip()}
    if requested and (missing := requested.difference(svcconfig.active_log_field_ids(ctx.source))):
        raise HTTPException(
            status_code=400, detail=make_error("bad_request", f"Disabled log fields: {', '.join(sorted(missing))}")
        )

    use_cache = "PYTEST_CURRENT_TEST" not in os.environ
    cache_key = service_digest_key(
        ctx.service_id,
        {
            "ep": "hs_request_facts",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(start),
            "e": normalize_cache_bound(end),
            "limit": int(req.limit),
            "cursor": req.cursor or "",
            "status": str(req.status if req.status is not None else ""),
            "domain": str(req.domain or "").strip(),
            "pop": str(req.pop or "").strip(),
            "country": str(req.country or "").strip(),
            "batch_id": str(req.batch_id or "").strip(),
            "mask_ips": bool(mask_ips_for(ctx.analyst_session)),
            "mode": "clickhouse",
        },
    )
    if use_cache and (cached := _request_facts_memo.get_with_telemetry(cache_key)) is not None:
        return HighScaleRequestFactResponse.with_telemetry(**cached)

    def _compute_ch() -> dict[str, Any]:
        if use_cache and (cached_inner := _request_facts_memo.get_with_telemetry(cache_key)) is not None:
            return cached_inner
        page = query_request_facts(
            service.client,
            service_id=ctx.service_id,
            start=start,
            end=end,
            cursor_secret=service.cursor_secret,
            watermark=service.watermark(),
            limit=req.limit,
            cursor=req.cursor,
            status=req.status,
            domain_filter=req.domain,
            pop=req.pop,
            country=req.country,
            batch_id=req.batch_id,
        )
        rows = [dict(row) for row in page.rows]
        for row in rows:
            cf = row.get("custom_fields")
            if isinstance(cf, dict):
                for k in ("status", "pop", "host"):
                    if k not in row and cf.get(k) is not None:
                        row[k] = cf[k]
        _mask_client_ip_rows(rows, ctx)

        payload: dict[str, Any] = {
            "rows": rows,
            "next_cursor": page.next_cursor,
            "metadata": _build_query_metadata_response(page.metadata, mode="clickhouse"),
        }
        if use_cache:
            _request_facts_memo.put(cache_key, payload)
        return payload

    if use_cache:
        return HighScaleRequestFactResponse.with_telemetry(
            **_request_facts_memo.coalesce(f"hs_req_facts:{cache_key}", _compute_ch)
        )
    return HighScaleRequestFactResponse.with_telemetry(**_request_facts_memo.result(_compute_ch(), state="bypass"))


@high_scale_router.post(
    "/services/{service_id}/request-facts",
    response_model=HighScaleRequestFactResponse,
    responses={409: {"model": ErrorEnvelope, "description": "Service binding conflict"}},
)
@query_errors()
def request_facts(
    service_id: str,
    req: HighScaleRequestFactRequest,
    ctx: RequestContext = Depends(build_request_context),
    registry: HighScaleServiceRegistryProtocol = Depends(get_high_scale_service_registry),
) -> HighScaleRequestFactResponse:
    if service_id != ctx.service_id:
        raise HTTPException(status_code=403, detail=make_error("service_access_denied", "Service access denied"))
    return _execute_request_facts_query(
        ctx,
        req,
        registry,
        default_window_if_missing=False,
    )


def _build_query_metadata_response(
    metadata_obj: Any,
    *,
    mode: str | None = None,
) -> QueryResponseMetadataResponse:
    kwargs: dict[str, Any] = {
        "status": metadata_obj.status,
        "exact": metadata_obj.exact,
        "coverage": metadata_obj.coverage,
        "freshness_lag_seconds": metadata_obj.freshness_lag_seconds,
        "watermark": ServingWatermarkResponse(
            service_id=metadata_obj.watermark.service_id,
            domain=metadata_obj.watermark.domain,
            owner_epoch=metadata_obj.watermark.owner_epoch,
            coverage_start=metadata_obj.watermark.coverage_start,
            coverage_end=metadata_obj.watermark.coverage_end,
            last_accepted_cursor=metadata_obj.watermark.last_accepted_cursor,
            last_archived_event_id=metadata_obj.watermark.last_archived_event_id,
            last_visible_event_id=metadata_obj.watermark.last_visible_event_id,
            exact=metadata_obj.watermark.exact,
        ),
        "approximation_error": metadata_obj.approximation_error,
        "error": metadata_obj.error,
    }
    if mode is not None:
        kwargs["mode"] = mode
    return QueryResponseMetadataResponse(**kwargs)


def _scrub_row_embedded_ips(obj: Any) -> Any:
    if isinstance(obj, str):
        return scrub_ip_text(obj) if obj and obj != "[redacted]" else obj
    if isinstance(obj, dict):
        return {k: _scrub_row_embedded_ips(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_scrub_row_embedded_ips(v) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_scrub_row_embedded_ips(v) for v in obj)
    return obj


def _mask_client_ip_rows(rows: list[dict[str, Any]], ctx: RequestContext) -> list[dict[str, Any]]:
    if not mask_ips_for(ctx.analyst_session):
        return rows
    masked_rows = apply_pii_policy(rows, {"mask_ips": True})
    scrubbed_rows: list[dict[str, Any]] = []
    for row in masked_rows:
        row_copy = dict(row)
        for k, val in list(row_copy.items()):
            if isinstance(val, str) and val and k.strip().lower() in PII_IP_KEYS:
                row_copy[k] = mask_ip_or_chain(val)
        scrubbed_rows.append(_scrub_row_embedded_ips(row_copy))
    rows[:] = scrubbed_rows
    return rows


_restore_logger = logging.getLogger(__name__)


@high_scale_router.post(
    "/restore-from-fos",
    response_model=HighScaleRestoreFromFosResponse,
    dependencies=[Depends(require_admin)],
)
def restore_from_fos_endpoint(
    req: HighScaleRestoreFromFosRequest,
) -> HighScaleRestoreFromFosResponse:
    secrets_to_hide = (req.fastly_api_key,)
    pending_http_exc: HTTPException | None = None
    result: cold_start_restore.ColdStartRestoreResult | None = None
    try:
        result = cold_start_restore.restore_from_fos(
            service_id=req.service_id,
            bucket=req.bucket,
            region=req.region,
            prefix=req.prefix,
            archive_prefix=req.archive_prefix,
            fastly_api_key=req.fastly_api_key,
            restore_serving_state=req.restore_serving_state,
        )
    except HTTPException:
        raise
    except ValueError as exc:
        safe_msg = cold_start_restore.scrub_secrets(str(exc), secrets_to_hide)
        _restore_logger.warning("Cold-start restore validation error for %s: %s", req.service_id, safe_msg)
        pending_http_exc = HTTPException(
            status_code=400,
            detail=make_error("restore_from_fos_invalid", safe_msg),
        )
    except Exception as exc:
        safe_msg = cold_start_restore.scrub_secrets(str(exc), secrets_to_hide)
        _restore_logger.error(
            "Cold-start restore failed for %s (%s): %s",
            req.service_id,
            type(exc).__name__,
            safe_msg,
        )
        pending_http_exc = HTTPException(
            status_code=500,
            detail=make_error("restore_from_fos_failed", f"Cold-start restore failed: {safe_msg}"),
        )

    if pending_http_exc is not None:
        raise pending_http_exc
    if result is None:
        raise HTTPException(
            status_code=500,
            detail=make_error("restore_from_fos_failed", "Cold-start restore produced no result"),
        )

    return HighScaleRestoreFromFosResponse(
        status="ok",
        service_id=result.service_id,
        dr_state_restored=result.dr_state_restored,
        views_restored=result.views_restored,
        alerts_restored=result.alerts_restored,
        scoring_labels_restored=result.scoring_labels_restored,
        audit_logs_restored=result.audit_logs_restored,
        manifests_registered=result.manifests_registered,
        domains_rebuilt=result.domains_rebuilt,
    )


router = high_scale_router
