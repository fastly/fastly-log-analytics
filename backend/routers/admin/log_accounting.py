"""Log accounting & usage reconciliation admin endpoints."""

from __future__ import annotations

import sys
from typing import Any

from fastapi import Depends, Query, Response

from backend.core.request_context import get_source
from backend.models.admin import LogAccountingResponse
from backend.services.log_accounting import (  # noqa: F401
    _CLICKHOUSE_COUNTS_CACHE,
    _CLICKHOUSE_COUNTS_STALE_TTL,
    _CLICKHOUSE_COUNTS_TTL,
    _FASTLY_COUNTS_CACHE,
    _FASTLY_COUNTS_STALE_TTL,
    _FASTLY_COUNTS_TTL,
    _LATEST_INGEST_CACHE,
    _LATEST_INGEST_STALE_TTL,
    _LATEST_INGEST_TTL,
    _LOCAL_COUNTS_CACHE,
    _LOCAL_COUNTS_STALE_TTL,
    _LOCAL_COUNTS_TTL,
    LOG_ACCOUNTING_LOSS_THRESHOLD,
    LOG_ACCOUNTING_MIN_RUN,
    _clickhouse_row_counts_per_bucket,
    _fetch_fastly_request_counts,
    _invalidate_log_accounting_caches,
    _swr_fetch,
    compute_log_accounting,
    prewarm_log_accounting,
)

from ._router import router

_ORIG_COMPUTE_LOG_ACCOUNTING = compute_log_accounting


def _resolve_compute_log_accounting() -> Any:
    if compute_log_accounting is not _ORIG_COMPUTE_LOG_ACCOUNTING:
        return compute_log_accounting
    admin_pkg = sys.modules.get("backend.routers.admin")
    if admin_pkg is not None:
        pkg_fn = getattr(admin_pkg, "compute_log_accounting", None)
        if pkg_fn is not None and pkg_fn is not _ORIG_COMPUTE_LOG_ACCOUNTING:
            return pkg_fn
    svc_mod = sys.modules.get("backend.services.log_accounting")
    if svc_mod is not None:
        svc_fn = getattr(svc_mod, "compute_log_accounting", None)
        if svc_fn is not None and svc_fn is not _ORIG_COMPUTE_LOG_ACCOUNTING:
            return svc_fn
    return compute_log_accounting


@router.get("/admin/log-accounting", response_model=LogAccountingResponse)
@router.get("/admin/log-accounting/{service_id}", response_model=LogAccountingResponse)
def api_log_accounting(
    response: Response,
    service_id: str | None = None,
    source: dict[str, Any] = Depends(get_source),
    hours: int = Query(24, ge=1, le=720),
    by: str = Query("hour", pattern="^(hour|day)$"),
) -> LogAccountingResponse:
    """Reconcile Fastly's authoritative ``requests`` count against our
    locally-ingested row counts to surface any gap between what Fastly served
    and what we ingested.
    """
    compute_fn = _resolve_compute_log_accounting()
    result = compute_fn(source, hours=hours, by=by)
    payload: LogAccountingResponse = LogAccountingResponse.with_telemetry(**result)
    response.headers["Cache-Control"] = "private, max-age=30"
    response.headers["Vary"] = "x-service-id"
    return payload
