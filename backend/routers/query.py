"""SQL console router — ad-hoc query execution, schema reflection, and preset queries."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from backend.core.fos_client import _safe_table_name, get_source_for_service
from backend.core.request_context import (
    RequestContext,
    ServiceId,
    build_request_context,
    get_service_id,
    require_service_access,
)
from backend.models.analytics import (
    PresetQuery,
    QueryRequest,
    QueryResponse,
    QuerySchemaResponse,
)
from backend.models.analytics.dashboard import PipeQueryRequest
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.repositories.query import get_cached_presets, set_cached_presets
from backend.utils.auth import mask_ips_for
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
        "description": "5-minute request and 5xx error counts from the SLO burn materialized view",
        "sql": (
            "SELECT window_start, sum(total_requests) AS requests, "
            "sum(error_requests) AS errors, "
            "round(if(requests > 0, errors * 100.0 / requests, 0), 3) AS error_pct "
            "FROM slo_burn_5m GROUP BY window_start ORDER BY window_start DESC LIMIT 100"
        ),
        "category": "Reliability",
    },
]

_SLO_MV_SCHEMA_COLUMNS: list[dict[str, str]] = [
    {"name": "service_id", "column": "service_id", "type": "LowCardinality(String)"},
    {"name": "window_start", "column": "window_start", "type": "DateTime('UTC')"},
    {"name": "total_requests", "column": "total_requests", "type": "UInt64"},
    {"name": "error_requests", "column": "error_requests", "type": "UInt64"},
]


def _get_presets(src: dict | None) -> list[dict]:
    if not src:
        return []
    table_name = _safe_table_name(src["name"])
    return [{**preset, "sql": preset["sql"].replace("{table}", table_name)} for preset in CATALOGS["query_presets"]]


def _redact_paths(msg: str) -> str:
    return redact_error_text(msg)


def _console_masked(analyst_session: object) -> bool:
    """Masked identity unless the role or legacy policy explicitly allows unmasked access."""
    from backend.high_scale.query import console_masked

    return console_masked(analyst_session)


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

    start_time, end_time = ctx.clamp(None, None)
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

    start_time, end_time = ctx.clamp(None, None)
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


_REQUEST_LOG_SCHEMA = json.loads(
    (Path(__file__).resolve().parents[2] / "catalog_data" / "request_log_schema.json").read_text()
)
_FALLBACK_SCHEMA_COLUMNS: list[dict[str, object]] = [
    {"column": column["name"], **column}
    for column in (_REQUEST_LOG_SCHEMA["shared"] + _REQUEST_LOG_SCHEMA["extensions"]["high_scale"])
]


@router.get("/query/schema/{service_id}", response_model=QuerySchemaResponse)
def query_schema_endpoint(
    service_id: ServiceId,
    ctx: RequestContext = Depends(build_request_context),
):
    """Reflect schema columns and types for the active service."""
    del service_id
    from backend import config as svcconfig

    source_name = ctx.source["name"]
    status = svcconfig.get_status(source_name) or {}
    runtime_schema = status.get("schema")
    schema = (
        list(runtime_schema) if isinstance(runtime_schema, list) and runtime_schema else list(_FALLBACK_SCHEMA_COLUMNS)
    )

    if mask_ips_for(ctx.analyst_session):
        from backend.core.share_db import is_saved_view_pii_key

        schema = [
            col
            for col in schema
            if not is_saved_view_pii_key(str(col.get("name") or col.get("column") or ""))
            and str(col.get("name") or col.get("column") or "").strip().lower() != "origin_ip"
        ]

    result = {
        "source": source_name,
        "schema": schema,
        "debug_queries": [],
        "debug_calls": [],
    }
    if ctx.high_scale is not None:
        result["auxiliary_tables"] = {
            "archive_logs": [dict(c) for c in schema],
            "slo_burn_5m": [dict(c) for c in _SLO_MV_SCHEMA_COLUMNS],
            "slo_burn_hourly": [dict(c) for c in _SLO_MV_SCHEMA_COLUMNS],
        }
    return result


@router.get("/presets", response_model=list[PresetQuery], response_model_exclude_unset=True)
def presets_endpoint(
    service_id: str | None = Depends(get_service_id),
    _scope: str | None = Depends(require_service_access),
):
    if not service_id:
        return []

    src = get_source_for_service(service_id)
    if not src:
        return []

    format_hash = (src.get("log_fields") or {}).get("format_hash")
    cached = get_cached_presets(service_id, format_hash)
    if cached is not None:
        return cached

    result = _get_presets(src=src)
    from backend.high_scale.ingest_controller import get_high_scale_service_registry

    if get_high_scale_service_registry().resolve(service_id) is not None:
        result = [*result, *[dict(p) for p in _HIGH_SCALE_PRESETS]]
    set_cached_presets(service_id, format_hash, result)
    return result
