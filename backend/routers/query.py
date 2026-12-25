"""SQL console router — ad-hoc query execution, schema reflection, and preset queries."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from backend import config as svcconfig
from backend.core.catalog import iter_logged_catalog_entries
from backend.core.fos_client import _safe_table_name, get_source_for_service
from backend.core.request_context import (
    RequestContext,
    build_request_context,
    get_service_id,
    require_service_access,
)
from backend.models.analytics import (
    PresetQuery,
    QueryRequest,
    QueryResponse,
)
from backend.models.analytics.dashboard import PipeQueryRequest
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.repositories.query import get_cached_presets, set_cached_presets
from backend.utils.auth import mask_ips_for
from backend.utils.http_cache import (
    NO_STORE_CACHE_CONTROL,
    NO_STORE_SURROGATE_CONTROL,
    PRESETS_CACHE_CONTROL,
    PRESETS_SURROGATE_CONTROL,
    SERVICE_VARY,
    cached_json_response,
)
from backend.utils.router_utils import make_error, redact_error_text
from catalog_data import CATALOGS

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api", tags=["query"], responses=DEFAULT_ERROR_RESPONSES)
query_router = router


_HIGH_SCALE_PRESETS: list[dict[str, str]] = [
    {
        "name": "Archive logs (FOS S3 direct)",
        "description": "Query historical archived Parquet request logs directly in FOS S3",
        "sql": "SELECT * FROM archive_logs LIMIT 100",
        "category": "Archive",
    },
    {
        "name": "SLO 5m error budget burn",
        "description": "5-minute request and 5xx error counts from request_facts",
        "sql": (
            "SELECT toStartOfFiveMinutes(event_timestamp) AS window_start, "
            "count() AS requests, "
            "countIf(toInt32OrZero(custom_fields['status']) >= 500) AS errors, "
            "round(if(requests > 0, errors * 100.0 / requests, 0), 3) AS error_pct "
            "FROM request_facts GROUP BY window_start ORDER BY window_start DESC LIMIT 100"
        ),
        "category": "Reliability",
    },
]


_LOG_FIELDS = {entry["id"] for entry in iter_logged_catalog_entries()}


def _preset_fields(sql: str) -> set[str]:
    # The fixed catalog uses bare identifiers. Output aliases (notably "hits") aren't log inputs.
    aliases = set(re.findall(r"\bAS\s+(\w+)", sql, re.IGNORECASE))
    return _LOG_FIELDS.intersection(re.findall(r"\b\w+\b", sql)) - aliases


def _get_presets(src: dict | None) -> list[dict]:
    if not src:
        return []
    table_name = _safe_table_name(src["name"])
    active = set(svcconfig.active_log_field_ids(src)) if "log_fields" in src or "active_log_field_ids" in src else None
    return [
        {**preset, "sql": preset["sql"].replace("{table}", table_name)}
        for preset in CATALOGS["query_presets"]
        if active is None or _preset_fields(preset["sql"]) <= active
    ]


def _redact_paths(msg: str) -> str:
    return redact_error_text(msg)


def _resolve_query_client_and_tables(
    analyst_session: object | None,
    high_scale_service: object,
    sql: str,
) -> tuple[Any | None, Mapping[str, str] | None]:
    from backend.high_scale.query import ConsoleUnavailableError, resolve_console_query_client

    try:
        return resolve_console_query_client(analyst_session, high_scale_service, sql)
    except ConsoleUnavailableError as exc:
        logger.warning("analyst console identity unavailable: %s", exc)
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "console_unavailable_for_analysts",
                "Analyst console identity is unavailable.",
            ),
        ) from exc


@router.post("/query", response_model=QueryResponse, response_model_exclude_unset=True)
def query_endpoint(
    req: QueryRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    sql = req.sql.strip()
    if not sql:
        raise HTTPException(status_code=400, detail=make_error("empty_sql", "No SQL provided"))

    analyst_session = ctx.analyst_session
    audit_session_id = getattr(analyst_session, "session_id", "admin") if analyst_session else "admin"

    start_time, end_time = ctx.clamp(req.start_time, req.end_time)
    mask_ips = mask_ips_for(analyst_session)

    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        raise HTTPException(
            status_code=503,
            detail=make_error("high_scale_unavailable", "ClickHouse query service is not available for this service."),
        )

    query_client, query_tables = _resolve_query_client_and_tables(analyst_session, high_scale_service, sql)
    from backend.high_scale.query import query_endpoint as hs_query

    try:
        return hs_query(
            high_scale_service,
            req,
            start_time,
            end_time,
            mask_ips,
            session_id=audit_session_id,
            client=query_client,
            tables=query_tables,
        )
    except PermissionError as e:
        raise HTTPException(status_code=403, detail=make_error("sql_not_permitted", _redact_paths(str(e))))
    except Exception as e:
        raise HTTPException(
            status_code=400,
            detail=make_error("query_failed", _redact_paths(str(e))),
        )


@router.post("/query/pipe", response_model=QueryResponse, response_model_exclude_unset=True)
def query_pipe_endpoint(
    req: PipeQueryRequest,
    ctx: RequestContext = Depends(build_request_context),
):
    pipe = req.pipe.strip()
    if not pipe:
        raise HTTPException(status_code=400, detail=make_error("empty_pipe", "No pipe provided"))

    analyst_session = ctx.analyst_session
    audit_session_id = getattr(analyst_session, "session_id", "admin") if analyst_session else "admin"

    start_time, end_time = ctx.clamp(req.start_time, req.end_time)
    mask_ips = mask_ips_for(analyst_session)

    high_scale_service = ctx.high_scale
    if high_scale_service is None:
        raise HTTPException(
            status_code=503,
            detail=make_error("high_scale_unavailable", "ClickHouse query service is not available for this service."),
        )

    from backend.high_scale.pipe_compiler import PipeCompilerError, compile_pipe_to_clickhouse_sql
    from backend.high_scale.query import query_endpoint as hs_query

    try:
        table_name = _safe_table_name(ctx.source["name"]) if ctx.source else "logs"
        sql = compile_pipe_to_clickhouse_sql(pipe, default_table=table_name)
    except PipeCompilerError as e:
        raise HTTPException(status_code=400, detail=make_error("invalid_pipe", redact_error_text(str(e))))

    query_client, query_tables = _resolve_query_client_and_tables(analyst_session, high_scale_service, sql)

    from backend.models.analytics import QueryRequest

    sql_req = QueryRequest(sql=sql, dataset=req.dataset, max_rows=req.max_rows, explain=req.explain)

    try:
        return hs_query(
            high_scale_service,
            sql_req,
            start_time,
            end_time,
            mask_ips,
            session_id=audit_session_id,
            client=query_client,
            tables=query_tables,
        )
    except PermissionError as e:
        raise HTTPException(status_code=403, detail=make_error("sql_not_permitted", _redact_paths(str(e))))
    except Exception as e:
        raise HTTPException(
            status_code=400,
            detail=make_error("query_failed", _redact_paths(str(e))),
        )


@router.get("/presets", response_model=list[PresetQuery], response_model_exclude_unset=True)
def presets_endpoint(
    request: Request,
    service_id: str | None = Depends(get_service_id),
    _scope: str | None = Depends(require_service_access),
):
    if not service_id:
        return cached_json_response(
            request,
            [],
            cache_control=NO_STORE_CACHE_CONTROL,
            surrogate_control=NO_STORE_SURROGATE_CONTROL,
            vary=SERVICE_VARY,
            exclude_unset=True,
        )

    src = get_source_for_service(service_id)
    if not src:
        return cached_json_response(
            request,
            [],
            cache_control=NO_STORE_CACHE_CONTROL,
            surrogate_control=NO_STORE_SURROGATE_CONTROL,
            vary=SERVICE_VARY,
            exclude_unset=True,
        )

    format_hash = (src.get("log_fields") or {}).get("format_hash")
    result = get_cached_presets(service_id, format_hash)
    if result is None:
        result = _get_presets(src=src)
        from backend.high_scale.ingest_controller import get_high_scale_service_registry

        if get_high_scale_service_registry().resolve(service_id) is not None:
            result = [*result, *[dict(p) for p in _HIGH_SCALE_PRESETS]]
        set_cached_presets(service_id, format_hash, result)
    if getattr(request.state, "analyst_session", None) is not None:
        from backend.high_scale.query import references_archive_table

        result = [p for p in result if not references_archive_table(str(p.get("sql") or ""))]
    return cached_json_response(
        request,
        result,
        cache_control=PRESETS_CACHE_CONTROL,
        surrogate_control=PRESETS_SURROGATE_CONTROL,
        surrogate_key=f"fla-presets-{service_id}",
        vary=SERVICE_VARY,
        exclude_unset=True,
    )
