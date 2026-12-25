"""Read-only Model Context Protocol (MCP) server for FLA with 80 KiB pagination and PII/secret redaction."""

from __future__ import annotations

import base64
import json
import sys
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from backend import config as svcconfig
from backend.core.share_db import scrub_ip_text
from backend.core.sql_validator import validate_user_sql
from backend.models.analytics import QueryRequest
from backend.models.common.mcp import (
    McpError,
    McpJsonRpcRequest,
    McpJsonRpcResponse,
    McpToolInfo,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import parse_iso_utc
from backend.utils.router_utils import redact_error_text

_MAX_PAGE_BYTES = 81_920
_ADMIN_ONLY_TOOLS = frozenset({"fla_health_summary", "fla_log_accounting", "fla_storage_billing"})

_MCP_RESULT_CACHE: BoundedTTLCache[tuple[str, str, bool, str], list[Any]] = BoundedTTLCache(
    maxsize=128, ttl_seconds=900.0, name="mcp._MCP_RESULT_CACHE"
)
CacheRegistry.register("mcp._MCP_RESULT_CACHE", _MCP_RESULT_CACHE)


def _session_cache_key(analyst_session: Any) -> str:
    if analyst_session is None:
        return ""
    return "|".join(
        [
            str(getattr(analyst_session, "session_id", None) or ""),
            str(getattr(analyst_session, "query_start_time", None) or ""),
            str(getattr(analyst_session, "query_end_time", None) or ""),
            str(getattr(analyst_session, "query_window_hours", None) or ""),
        ]
    )


def _session_window_bounds(
    analyst_session: Any,
    req_start: str | None = None,
    req_end: str | None = None,
) -> tuple[str | None, str | None]:
    if analyst_session is None:
        return req_start, req_end
    from backend.utils.remote_access import _time_bounds_from_params, clamp_or_400

    tb = _time_bounds_from_params(
        getattr(analyst_session, "query_start_time", None),
        getattr(analyst_session, "query_end_time", None),
        getattr(analyst_session, "query_window_hours", None),
    )
    return clamp_or_400(tb, req_start, req_end, analyst_session=analyst_session)


COMMON_PROPS = {
    "service_id": {"type": "string", "description": "Fastly service ID"},
    "detail": {"type": "string", "enum": ["summary", "complete"], "default": "summary"},
    "cursor": {"type": "string", "description": "Opaque UTF-8 80 KiB pagination cursor"},
}

TOOLS = [
    McpToolInfo(
        name="fla_health_summary",
        description="Read-only service configuration and ClickHouse health summary",
        inputSchema={"type": "object", "properties": COMMON_PROPS},
    ),
    McpToolInfo(
        name="fla_insights_list",
        description="Read-only list of active insights and rollup coverage",
        inputSchema={
            "type": "object",
            "properties": {
                "window_size_hrs": {"type": "number"},
                "baseline_hours": {"type": "number"},
                **COMMON_PROPS,
            },
        },
    ),
    McpToolInfo(
        name="fla_bubbleup_diff",
        description="Read-only BubbleUp anomalies vs baseline diff summary",
        inputSchema={
            "type": "object",
            "properties": {
                "start_time": {"type": "string"},
                "end_time": {"type": "string"},
                "baseline_start_time": {"type": "string"},
                "baseline_end_time": {"type": "string"},
                "dimensions": {"type": "array", "items": {"type": "string"}},
                **COMMON_PROPS,
            },
        },
    ),
    McpToolInfo(
        name="fla_query_sql",
        description="Execute a strictly read-only SELECT or WITH SQL query",
        inputSchema={"type": "object", "properties": {"query": {"type": "string"}, **COMMON_PROPS}},
    ),
    McpToolInfo(
        name="fla_rum_request_pivot",
        description="Read-only RUM-to-request correlation pivot summary",
        inputSchema={
            "type": "object",
            "properties": {
                "rid": {"type": "string"},
                "trace_id": {"type": "string"},
                "edge_sid": {"type": "string"},
                "url": {"type": "string"},
                "timestamp": {"type": "string"},
                "start_time": {"type": "string"},
                "end_time": {"type": "string"},
                "limit": {"type": "integer"},
                **COMMON_PROPS,
            },
        },
    ),
    McpToolInfo(
        name="fla_log_accounting",
        description="Read-only ingested log byte and row accounting summary",
        inputSchema={
            "type": "object",
            "properties": {
                "start_time": {"type": "string"},
                "end_time": {"type": "string"},
                "hours": {"type": "integer"},
                **COMMON_PROPS,
            },
        },
    ),
    McpToolInfo(
        name="fla_storage_billing",
        description="Read-only FOS object storage byte and retention summary",
        inputSchema={
            "type": "object",
            "properties": {
                "days": {"type": "integer"},
                **COMMON_PROPS,
            },
        },
    ),
    McpToolInfo(
        name="fla_result_browse",
        description="Browse cached paginated rows from a previous MCP tool call by result_id",
        inputSchema={
            "type": "object",
            "properties": {"result_id": {"type": "string"}, **COMMON_PROPS},
            "required": ["result_id"],
        },
    ),
]


def make_error(code: int, message: str) -> McpError:
    return McpError(code=code, message=redact_error_text(message))


def _decode_cursor_offset(cursor: str | None) -> int:
    if not cursor:
        return 0
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        offset = int(json.loads(raw.decode("utf-8")).get("offset", 0))
        return max(0, offset)
    except Exception:
        return 0


def _encode_cursor_offset(offset: int) -> str:
    return base64.urlsafe_b64encode(json.dumps({"offset": offset}).encode("utf-8")).decode("ascii")


def paginate_items_80kib(
    items: list[Any],
    cursor: str | None,
    *,
    max_bytes: int = _MAX_PAGE_BYTES,
) -> tuple[list[Any], str | None]:
    """Slice ``items`` so serialized JSON stays within ``max_bytes`` (default 80 KiB)."""
    offset = _decode_cursor_offset(cursor)
    if offset >= len(items):
        return [], None

    budget = max(1024, max_bytes - 512)
    encoded_items: list[Any] = []
    current_bytes = 2
    for i, item in enumerate(items[offset:]):
        item_bytes = len(json.dumps(item, default=str).encode("utf-8")) + 1
        if current_bytes + item_bytes > budget and encoded_items:
            return encoded_items, _encode_cursor_offset(offset + i)
        encoded_items.append(item)
        current_bytes += item_bytes
    return encoded_items, None


def _analyst_clamp_bounds(
    analyst_session: Any,
    *,
    baseline_hours: float = 168.0,
    window_hours: float = 24.0,
) -> tuple[str | None, str | None, str | None]:
    if analyst_session is None:
        return None, None, None
    from backend.utils.remote_access import resolve_analyst_insights_clamp

    return resolve_analyst_insights_clamp(
        getattr(analyst_session, "query_start_time", None),
        getattr(analyst_session, "query_end_time", None),
        getattr(analyst_session, "query_window_hours", None),
        baseline_hours=baseline_hours,
        window_hours=window_hours,
    )


def _dispatch_tool(
    name: str,
    service_id: str | None,
    params: dict[str, Any],
    *,
    mask_ips: bool,
    analyst_session: Any = None,
) -> tuple[list[Any], str, str]:
    detail = "complete" if params.get("detail") == "complete" else "summary"
    if not service_id:
        return [], "partial", "missing_service_id"

    if name == "fla_result_browse":
        result_id = str(params.get("result_id") or "").strip()
        if not result_id:
            raise ValueError("result_id is required")
        cached = _MCP_RESULT_CACHE.get((result_id, service_id, mask_ips, _session_cache_key(analyst_session)))
        if cached is None:
            return [], "partial", "result_not_found"
        return list(cached), "complete", "none"

    if name == "fla_query_sql":
        query = str(params.get("query") or "").strip()
        if not query:
            raise ValueError("Query is required")
        validate_user_sql(query, service_id=service_id)
        from backend.high_scale.ingest_controller import get_high_scale_service_registry
        from backend.high_scale.query import query_endpoint, resolve_console_query_client

        hs_service = get_high_scale_service_registry().resolve(service_id)
        if hs_service is None or getattr(hs_service, "client", None) is None:
            return [], "partial", "clickhouse_unconfigured"
        eff_session = analyst_session or (
            SimpleNamespace(role="analyst_masked", pii_policy={"mask_ips": True}) if mask_ips else None
        )
        clamp_start, clamp_end = _session_window_bounds(analyst_session)
        query_client, query_tables = resolve_console_query_client(eff_session, hs_service, query)
        max_rows = 200 if detail == "complete" else 20
        res = query_endpoint(
            hs_service,
            QueryRequest(sql=query, max_rows=max_rows),
            clamp_start,
            clamp_end,
            mask_ips=mask_ips,
            client=query_client,
            tables=query_tables,
        )
        rows = list(res.get("data") or [])
        cov = "partial" if res.get("truncated") else "complete"
        lim = "truncated" if res.get("truncated") else "none"
        return rows, cov, lim

    if name == "fla_health_summary":
        cfg = svcconfig.load_config(service_id)
        from backend.core.clickhouse import get_clickhouse_client
        from backend.high_scale.ingest_controller import get_high_scale_service_registry

        hs_service = get_high_scale_service_registry().resolve(service_id)
        ch_client = getattr(hs_service, "client", None) if hs_service is not None else get_clickhouse_client()
        summary: dict[str, Any] = {
            "service_id": service_id,
            "configured": cfg is not None,
            "name": (cfg or {}).get("name") or service_id,
            "clickhouse_available": ch_client is not None,
            "log_period": (cfg or {}).get("log_period"),
            "sample_rate": (cfg or {}).get("sample_rate", 100),
            "detail": detail,
        }
        if ch_client is None:
            return [summary], "partial", "clickhouse_unconfigured"
        try:
            from backend.core.clickhouse.constants import request_facts_read_table
            from backend.high_scale._common import visible_publication_fence_sql

            table = request_facts_read_table()
            fence = visible_publication_fence_sql("request", client=ch_client, service_id=service_id, table=table)
            ch_rows = ch_client.execute(
                "SELECT count() AS total_rows, max(event_timestamp) AS latest_event "
                f"FROM {table} WHERE service_id = {{service_id:String}} AND {fence}",
                {"service_id": service_id},
            )
            if ch_rows:
                summary["total_rows"] = int(ch_rows[0].get("total_rows") or 0)
                latest_ev = ch_rows[0].get("latest_event")
                summary["latest_event"] = (
                    latest_ev.isoformat() if latest_ev is not None and hasattr(latest_ev, "isoformat") else latest_ev
                )
        except Exception:
            summary["clickhouse_query_ok"] = False
        return [summary], "complete", "none"

    if name == "fla_log_accounting":
        from backend.core.clickhouse import get_clickhouse_client
        from backend.core.metadata.ingest_log import get_ingested_files_status_summary
        from backend.high_scale.ingest_controller import get_high_scale_service_registry
        from backend.high_scale.postgres_control import PostgresControlPlane

        now = datetime.now(UTC)
        hours = max(1, min(168, int(params.get("hours") or 24)))
        parsed_start = parse_iso_utc(str(params["start_time"])) if params.get("start_time") else None
        parsed_end = parse_iso_utc(str(params["end_time"])) if params.get("end_time") else None
        start_dt: datetime = parsed_start if parsed_start is not None else (now - timedelta(hours=hours))
        end_dt: datetime = parsed_end if parsed_end is not None else now

        pg_buckets: dict[str, tuple[int, int]] = {}
        acct_limitations: list[str] = []
        try:
            pg_buckets = PostgresControlPlane().request_flush_accounting(service_id, start_dt, end_dt, 13)
        except Exception:
            acct_limitations.append("postgres_unavailable")

        ch_buckets: dict[str, int] = {}
        hs_service = get_high_scale_service_registry().resolve(service_id)
        ch_client = getattr(hs_service, "client", None) if hs_service is not None else get_clickhouse_client()
        if ch_client is None:
            acct_limitations.append("clickhouse_unconfigured")
        else:
            try:
                from backend.core.clickhouse.constants import request_facts_read_table
                from backend.high_scale._common import visible_publication_fence_sql

                table = request_facts_read_table()
                fence = visible_publication_fence_sql("request", client=ch_client, service_id=service_id, table=table)
                ch_rows = ch_client.execute(
                    "SELECT formatDateTime(toStartOfHour(event_timestamp), '%Y-%m-%dT%H') AS bucket, "
                    f"count() AS cnt FROM {table} "
                    f"WHERE service_id = {{service_id:String}} AND {fence} "
                    "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp <= {end:DateTime64(3)} "
                    "GROUP BY bucket ORDER BY bucket ASC",
                    {"service_id": service_id, "start": start_dt, "end": end_dt},
                )
                ch_buckets = {str(r.get("bucket") or ""): int(r.get("cnt") or 0) for r in (ch_rows or [])}
            except Exception:
                acct_limitations.append("clickhouse_query_failed")

        try:
            ingest_summary = get_ingested_files_status_summary(service_id)
        except Exception:
            ingest_summary = {}

        all_keys = sorted(set(pg_buckets) | set(ch_buckets))
        hourly = [
            {
                "bucket": b,
                "pg_rows": pg_buckets.get(b, (0, 0))[0],
                "pg_files": pg_buckets.get(b, (0, 0))[1],
                "ch_rows": ch_buckets.get(b, 0),
            }
            for b in all_keys
        ]
        item = {
            "service_id": service_id,
            "start_time": start_dt.isoformat(),
            "end_time": end_dt.isoformat(),
            "pg_total_rows": sum(v[0] for v in pg_buckets.values()),
            "pg_total_files": sum(v[1] for v in pg_buckets.values()),
            "ch_total_rows": sum(ch_buckets.values()),
            "ingested_files_summary": ingest_summary,
            "hourly": hourly if detail == "complete" else hourly[-24:],
        }
        cov = "partial" if acct_limitations else "complete"
        lim = ",".join(acct_limitations) if acct_limitations else "none"
        return [item], cov, lim

    if name == "fla_storage_billing":
        from backend.core.metadata.ingest_log import get_quarantine_storage_total
        from backend.high_scale.postgres_control import PostgresControlPlane

        now = datetime.now(UTC)
        days = max(1, min(90, int(params.get("days") or 30)))
        start_dt = now - timedelta(days=days)
        bill_limitations: list[str] = []

        ctrl = PostgresControlPlane()
        try:
            archive_summary = ctrl.archive_storage_summary(service_id)
        except Exception:
            archive_summary = {
                "live_bytes": 0,
                "live_objects": 0,
                "expired_30d_bytes": 0,
                "live_rum_bytes": 0,
                "live_rum_objects": 0,
            }
            bill_limitations.append("archive_summary_unavailable")

        try:
            live_gbh, deleted_gbh, minimum_gbh, billing_complete, billing_sources = ctrl.storage_billing_summary(
                service_id, start_dt, now, minimum_days=30
            )
        except Exception:
            live_gbh, deleted_gbh, minimum_gbh, billing_complete, billing_sources = (
                0.0,
                0.0,
                0.0,
                False,
                ["postgres_unavailable"],
            )
            bill_limitations.append("storage_billing_unavailable")

        try:
            quarantine_bytes = int(get_quarantine_storage_total(service_id) or 0)
        except Exception:
            quarantine_bytes = 0

        cfg = svcconfig.load_config(service_id)
        retention = {
            "log_retention_days": (cfg or {}).get("log_retention_days", 90),
            "high_scale_archive_retention_days": (cfg or {}).get("high_scale_archive_retention_days"),
            "metadata_retention": (cfg or {}).get("metadata_retention"),
        }
        item = {
            "service_id": service_id,
            "window_days": days,
            "archive_storage": archive_summary,
            "billing_summary": {
                "live_gb_hours": live_gbh,
                "deleted_gb_hours": deleted_gbh,
                "minimum_gb_hours": minimum_gbh,
                "total_gb_hours": live_gbh + deleted_gbh + minimum_gbh,
                "complete": billing_complete,
                "sources": billing_sources,
            },
            "quarantine_bytes": quarantine_bytes,
            "retention": retention,
        }
        cov = "partial" if (bill_limitations or not billing_complete) else "complete"
        lim = (
            ",".join(bill_limitations)
            if bill_limitations
            else ("incomplete_billing" if not billing_complete else "none")
        )
        return [item], cov, lim

    from backend.high_scale.ingest_controller import get_high_scale_service_registry

    hs_service = get_high_scale_service_registry().resolve(service_id)
    if hs_service is None or getattr(hs_service, "client", None) is None:
        return [], "partial", "clickhouse_unconfigured"

    if name == "fla_insights_list":
        from backend.high_scale.insights import insights_endpoint
        from backend.models.analytics import InsightsRequest

        window_hrs = float(params.get("window_size_hrs") or 24.0)
        baseline_hrs = float(params.get("baseline_hours") or 168.0)
        req_obj = InsightsRequest(window_size_hrs=window_hrs, baseline_hours=baseline_hrs)
        clamp_start, clamp_end, clamp_cache_key = _analyst_clamp_bounds(
            analyst_session, baseline_hours=baseline_hrs, window_hours=window_hrs
        )
        ins_res = insights_endpoint(
            hs_service, req_obj, clamp_start, clamp_end, mask_ips=mask_ips, clamp_cache_key=clamp_cache_key
        )
        dumped = ins_res.model_dump() if hasattr(ins_res, "model_dump") else dict(ins_res)
        cards = list(dumped.get("insights") or [])
        if detail == "summary":
            cards = [
                {
                    **{k: v for k, v in c.items() if k != "items"},
                    "items": list(c.get("items") or [])[:3],
                    "total_items": len(c.get("items") or []),
                }
                for c in cards
            ]
        is_pending = bool(dumped.get("pending"))
        return cards, ("partial" if is_pending else "complete"), ("pending_evaluation" if is_pending else "none")

    if name == "fla_bubbleup_diff":
        from backend.high_scale.bubbleup import bubbleup
        from backend.models.analytics import BubbleUpRequest

        now = datetime.now(UTC)
        req_start = str(params["start_time"]) if params.get("start_time") else None
        req_end = str(params["end_time"]) if params.get("end_time") else None
        start_time, end_time = _session_window_bounds(analyst_session, req_start, req_end)
        if not start_time:
            start_time = (now - timedelta(hours=1)).isoformat()
        if not end_time:
            end_time = now.isoformat()
        sel_start_dt = parse_iso_utc(start_time) or (now - timedelta(hours=1))
        sel_end_dt = parse_iso_utc(end_time) or now
        sel_span = sel_end_dt - sel_start_dt if sel_end_dt > sel_start_dt else timedelta(hours=1)
        default_base_end = sel_start_dt.isoformat()
        default_base_start = (sel_start_dt - sel_span).isoformat()
        raw_base_end = str(params["baseline_end_time"]) if params.get("baseline_end_time") else default_base_end
        raw_base_start = str(params["baseline_start_time"]) if params.get("baseline_start_time") else default_base_start
        base_start, base_end = _session_window_bounds(analyst_session, raw_base_start, raw_base_end)
        dims_arg = params.get("dimensions")
        req_bu = BubbleUpRequest(
            start_time=start_time,
            end_time=end_time,
            baseline_start_time=str(base_start or raw_base_start),
            baseline_end_time=str(base_end or raw_base_end),
            dimensions=list(dims_arg) if isinstance(dims_arg, list) else None,
        )
        eff_session = analyst_session or (
            SimpleNamespace(role="analyst_masked", pii_policy={"mask_ips": True}) if mask_ips else None
        )
        bu_res = bubbleup(hs_service, req_bu, SimpleNamespace(analyst_session=eff_session), start_time, end_time)  # type: ignore[arg-type]
        dims = [d.model_dump() if hasattr(d, "model_dump") else dict(d) for d in (bu_res.dimensions or [])]
        if detail == "summary":
            dims = [{**d, "values": list(d.get("values") or [])[:10]} for d in dims]
        return dims, "complete", "none"

    if name == "fla_rum_request_pivot":
        from backend.high_scale.rum import hs_rum_waterfall, rum_live_events
        from backend.utils.remote_access import resolve_rum_lookup_window

        rid = params.get("rid")
        trace_id = params.get("trace_id")
        edge_sid = params.get("edge_sid")
        url = params.get("url")
        timestamp = params.get("timestamp")
        ts_str = str(timestamp) if timestamp is not None else None
        if edge_sid and mask_ips:
            raise ValueError("edge_sid lookup is not permitted when PII masking is enabled")
        if rid or trace_id or edge_sid or (url and ts_str):
            w_start, w_end = resolve_rum_lookup_window(
                lambda s, e: _session_window_bounds(analyst_session, s, e),
                ts_str,
                half_window=timedelta(minutes=5),
                default_lookback=timedelta(hours=24),
            )
            wf = hs_rum_waterfall(
                hs_service,
                rid=str(rid) if rid else None,
                trace_id=str(trace_id) if trace_id else None,
                edge_sid=str(edge_sid) if edge_sid else None,
                url=str(url) if url else None,
                timestamp=ts_str,
                start_time=w_start,
                end_time=w_end,
            )
            found = bool(wf.get("found"))
            return [wf], ("complete" if found else "partial"), ("none" if found else "not_found")
        limit = max(1, min(int(params.get("limit") or (100 if detail == "complete" else 20)), 1000))
        r_start, r_end = _session_window_bounds(
            analyst_session,
            str(params["start_time"]) if params.get("start_time") else None,
            str(params["end_time"]) if params.get("end_time") else None,
        )
        events = rum_live_events(
            hs_service,
            r_start,
            r_end,
            limit=limit,
        )
        return list(events), "complete", "none"

    return [], "partial", "unknown_tool"


def handle_mcp_request(
    req: McpJsonRpcRequest,
    mask_ips: bool = False,
    allowed_services: set[str] | frozenset[str] | None = None,
    *,
    is_admin: bool | None = None,
    analyst_session: Any = None,
) -> McpJsonRpcResponse:
    """Process a single read-only JSON-RPC MCP request."""
    try:
        return _handle_mcp_request_inner(
            req,
            mask_ips,
            allowed_services,
            is_admin=is_admin,
            analyst_session=analyst_session,
        )
    except Exception as exc:
        return McpJsonRpcResponse(
            id=req.id,
            error=make_error(-32603, f"Internal error: {redact_error_text(str(exc))}"),
        )


def _handle_mcp_request_inner(
    req: McpJsonRpcRequest,
    mask_ips: bool,
    allowed_services: set[str] | frozenset[str] | None,
    *,
    is_admin: bool | None = None,
    analyst_session: Any = None,
) -> McpJsonRpcResponse:
    if req.method == "initialize":
        return McpJsonRpcResponse(
            id=req.id,
            result={"capabilities": {"tools": {}}, "serverInfo": {"name": "fla-mcp", "version": "1.0"}},
        )
    if req.method == "ping":
        return McpJsonRpcResponse(id=req.id, result={})
    if req.method == "tools/list":
        return McpJsonRpcResponse(id=req.id, result={"tools": [t.model_dump() for t in TOOLS]})
    if req.method != "tools/call":
        return McpJsonRpcResponse(id=req.id, error=make_error(-32601, "Method not found"))

    raw_params = req.params or {}
    args = raw_params.get("arguments")
    params = {**args, **raw_params} if isinstance(args, dict) else raw_params
    name = str(params.get("name") or "")
    valid_tools = {t.name for t in TOOLS}
    if name not in valid_tools:
        return McpJsonRpcResponse(id=req.id, error=make_error(-32601, f"Method not found: {name}"))

    effective_admin = (
        bool(is_admin) and analyst_session is None
        if is_admin is not None
        else (analyst_session is None and allowed_services is None)
    )
    if name in _ADMIN_ONLY_TOOLS and not effective_admin:
        return McpJsonRpcResponse(id=req.id, error=make_error(-32603, "Admin access required"))

    service_id = params.get("service_id")
    if service_id is not None and not isinstance(service_id, str):
        return McpJsonRpcResponse(id=req.id, error=make_error(-32602, "service_id must be a string"))
    if service_id and allowed_services is not None and service_id not in allowed_services:
        return McpJsonRpcResponse(id=req.id, error=make_error(-32603, "Service not authorized"))

    if analyst_session is not None:
        from backend.utils.auth import mask_ips_for

        mask_ips = bool(mask_ips or mask_ips_for(analyst_session))

    try:
        items, coverage, limitation = _dispatch_tool(
            name,
            service_id,
            params,
            mask_ips=mask_ips,
            analyst_session=analyst_session,
        )
    except (ValueError, PermissionError) as exc:
        return McpJsonRpcResponse(id=req.id, error=make_error(-32602, str(exc)))
    except Exception as exc:
        err_name = type(exc).__name__.lower()
        if "validationerror" in err_name or "sqlvalidationerror" in err_name or "httpexception" in err_name:
            return McpJsonRpcResponse(id=req.id, error=make_error(-32602, redact_error_text(str(exc))))
        items, coverage, limitation = [], "partial", redact_error_text(str(exc) or "query_failed")

    if mask_ips:
        from backend.high_scale.query import scrub_console_output

        dict_items = [x if isinstance(x, dict) else {"value": x} for x in items]
        scrubbed_dicts = scrub_console_output(dict_items)
        items = [sb if isinstance(orig, dict) else sb["value"] for orig, sb in zip(items, scrubbed_dicts, strict=False)]

    metadata: dict[str, Any] = {"coverage": coverage, "limitation": limitation}
    if name != "fla_result_browse" and items:
        result_id = uuid.uuid4().hex[:16]
        _MCP_RESULT_CACHE[(result_id, service_id or "", mask_ips, _session_cache_key(analyst_session))] = list(items)
        metadata["result_id"] = result_id

    cursor = params.get("cursor")
    page_items, next_cursor = paginate_items_80kib(items, cursor if isinstance(cursor, str) else None)

    res: dict[str, Any] = {
        "content": [{"type": "text", "text": json.dumps(page_items, default=str)}],
        "metadata": metadata,
    }
    if next_cursor is not None:
        res["next_cursor"] = next_cursor

    res_str = redact_error_text(json.dumps(res))
    if mask_ips:
        res_str = scrub_ip_text(res_str)
    return McpJsonRpcResponse(id=req.id, result=json.loads(res_str))


if __name__ == "__main__":
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            req_data = json.loads(line)
            req = McpJsonRpcRequest(**req_data)
            res = handle_mcp_request(req)
            sys.stdout.write(res.model_dump_json(exclude_none=True) + "\n")
            sys.stdout.flush()
        except Exception as exc:
            err = McpJsonRpcResponse(error=make_error(-32700, f"Parse error: {exc}"))
            sys.stdout.write(err.model_dump_json(exclude_none=True) + "\n")
            sys.stdout.flush()
