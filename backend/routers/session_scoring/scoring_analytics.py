"""Session scoring analytics, evaluation, labels, dashboard composite, and sessions endpoints."""

from __future__ import annotations

import contextvars
import hashlib
import json
import logging
import math
import os
import re
import threading
import time as _time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.fos_client import _safe_table_name, get_source_for_service
from backend.core.request_context import (
    RequestContext,
    ServiceId,
    SessionTokenError,
    build_request_context,
    open_session_token,
    require_admin,
    seal_session_token,
)
from backend.models.analytics import (
    ScoringAnalyticsResponse,
    ScoringComplianceBreakdownResponse,
    ScoringCurvesResponse,
    ScoringEvaluationResponse,
    ScoringHealthResponse,
    ScoringLabelCreate,
    ScoringLabelDeleteResponse,
    ScoringLabelRow,
    ScoringLabelsListResponse,
    ScoringLabelUpdate,
    ScoringLatencyTimeseriesResponse,
    ScoringPerReasonResponse,
    ScoringScoreDistributionResponse,
    ScoringSessionEventsResponse,
    ScoringThresholdPreviewResponse,
    ScoringTopFlaggedResponse,
    SessionDetailRequest,
    SessionDetailResponse,
    SessionsRequest,
    SessionsResponse,
)
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.repositories.utils.response_cache import coalesce
from backend.utils.auth import mask_ips_for, require_service_in_scope
from backend.utils.bounded_cache import BoundedTTLCache as _BoundedTTLCache
from backend.utils.date_utils import parse_iso_utc
from backend.utils.remote_access import clamp_or_400, get_analyst_time_bounds
from backend.utils.router_utils import make_error, not_found, query_errors, redact_error_text, require_high_scale
from backend.utils.telemetry import process_context_scope

logger = logging.getLogger(__name__)
router = APIRouter()
sessions_router = APIRouter(prefix="/api/sessions", tags=["sessions"], responses=DEFAULT_ERROR_RESPONSES)

_SCORING_COLUMNS: frozenset[str] = frozenset(
    {
        "edge_score",
        "edge_score_l1",
        "edge_score_l2",
        "edge_sid",
        "edge_score_reason",
        "edge_cookie_compliance",
        "edge_score_rtt_us",
        "edge_score_exec_us",
    }
)

_COOKIE_COMPLIANCE_ALIASES: dict[str, str] = {
    "missin": "missing",
    "unknow": "unknown",
    "tamper": "tampered",
    "expire": "expired",
}


def _normalize_cookie_compliance(value: str | None) -> str | None:
    """Normalize truncated 6-char VCL edge_cookie_compliance values."""
    if value is None:
        return None
    cleaned = value.strip().lower()
    if not cleaned:
        return None
    return _COOKIE_COMPLIANCE_ALIASES.get(cleaned, cleaned)


def query_logs(service_id: str, sql: str, params: dict | tuple = ()) -> list[dict]:
    """Execute ClickHouse SQL against request_facts for ``service_id`` and return ``list[dict]``."""
    from backend.core.clickhouse import ClickHouseClient, get_clickhouse_client
    from backend.high_scale.ingest_controller import get_high_scale_service_registry
    from backend.utils.telemetry import get_queries, get_query_execution_count

    if get_source_for_service(service_id) is None:
        raise HTTPException(status_code=404, detail={"error": f"No service {service_id}"})
    hs = get_high_scale_service_registry().resolve(service_id)
    client = hs.client if hs is not None and getattr(hs, "client", None) is not None else get_clickhouse_client()
    if client is None:
        raise HTTPException(status_code=503, detail={"error": "ClickHouse client unavailable"})
    t0 = _time.monotonic()
    q_exec_before = get_query_execution_count()
    try:
        bind_params = {"service_id": service_id, **(params if isinstance(params, dict) else {})}
        rows = client.execute(sql, bind_params)
        result = [dict(r) for r in (rows or [])]
        if not isinstance(client, ClickHouseClient) and get_query_execution_count() == q_exec_before:
            get_queries().append(
                {
                    "sql": " ".join(sql.strip().split()),
                    "time_ms": round((_time.monotonic() - t0) * 1000, 2),
                    "rows": len(result),
                    "engine": "ClickHouse",
                }
            )
        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=400, detail={"error": redact_error_text(e)})


_ORIG_QUERY_LOGS = query_logs


def _resolve_scoring_ch_client(service_id: str) -> Any:
    from backend.core.clickhouse import get_clickhouse_client
    from backend.high_scale.ingest_controller import get_high_scale_service_registry

    hs = get_high_scale_service_registry().resolve(service_id)
    return hs.client if hs is not None and getattr(hs, "client", None) is not None else get_clickhouse_client()


def _is_real_scoring_ch(service_id: str) -> bool:
    if query_logs is not _ORIG_QUERY_LOGS:
        return False
    from backend.high_scale._common import is_real_clickhouse_client

    client = _resolve_scoring_ch_client(service_id)
    return client is not None and is_real_clickhouse_client(client)


def _scoring_src_table_and_where(src: str) -> tuple[str, str] | None:
    if not src.startswith("(SELECT ") or not src.endswith(")"):
        return None
    for table_name in (REQUEST_FACTS_V2_TABLE, "request_facts"):
        marker = f" FROM {table_name} WHERE "
        idx = src.rfind(marker)
        if idx >= 0:
            return table_name, src[idx + len(marker) : -1]
    return None


def _with_src_prewhere(src: str, *clauses: str) -> str:
    """Push cheap raw prefilters into the request-fact table PREWHERE ahead of the batch fence."""
    if not clauses or not src.startswith("(SELECT ") or not src.endswith(")"):
        return src
    for table_name in (REQUEST_FACTS_V2_TABLE, "request_facts"):
        marker = f" FROM {table_name} WHERE "
        idx = src.rfind(marker)
        if idx >= 0:
            head = src[:idx]
            inner_where = src[idx + len(marker) : -1]
            extra = " AND ".join(clauses)
            svc_prefix = "service_id={service_id:String} AND "
            if inner_where.startswith(svc_prefix):
                return f"{head} FROM {table_name} PREWHERE {svc_prefix}{extra} AND {inner_where[len(svc_prefix) :]})"
            return f"{head} FROM {table_name} PREWHERE {inner_where} AND {extra})"
    return src


def _scoring_src_inner_where(src: str) -> str | None:
    parts = _scoring_src_table_and_where(src)
    return parts[1] if parts is not None else None


def _scoring_source(
    table: str, cols: set[str] | None = None, *, ts_predicate: str | None = None, extra_prewhere: tuple[str, ...] = ()
) -> str:
    from backend.high_scale._common import REQUEST_FACTS_V2_CLIENT_IP_SQL, visible_fact_clauses

    del table, cols
    table_name = request_facts_read_table()
    is_v2 = table_name == REQUEST_FACTS_V2_TABLE
    where_clauses = list(visible_fact_clauses("request", table=table_name))
    if ts_predicate:
        inner_ts = re.sub(r"\btimestamp\b", "event_timestamp", ts_predicate)
        where_clauses.append(f"({inner_ts})")
    kw = "PREWHERE" if extra_prewhere else "WHERE"
    if extra_prewhere:
        where_clauses.extend(extra_prewhere)
    if is_v2:
        ip_expr = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip, "
        status_expr = "ifNull(toInt32(`_cf_status`), 0) AS status, "
        edge_expr = "ifNull(`_cf_edge` = 1, 0) AS edge, "
        score_expr = "`_cf_edge_score` AS edge_score, "
        l1_expr = "`_cf_edge_score_l1` AS edge_score_l1, "
        l2_expr = "`_cf_edge_score_l2` AS edge_score_l2, "
        edge_sid_expr = "`_cf_edge_sid` AS edge_sid, "
        compliance_col = "`_cf_edge_cookie_compliance`"
        reason_expr = "nullIf(`_cf_edge_score_reason`, '') AS edge_score_reason, "
        rtt_expr = "`_cf_edge_score_rtt_us` AS edge_score_rtt_us, "
        exec_expr = "`_cf_edge_score_exec_us` AS edge_score_exec_us "
    else:
        ip_expr = "client_ip AS ip, "
        status_expr = "toInt32OrZero(custom_fields['status']) AS status, "
        edge_expr = "(lower(custom_fields['edge']) IN ('1', 'true')) AS edge, "
        score_expr = "toFloat64OrNull(custom_fields['edge_score']) AS edge_score, "
        l1_expr = "toFloat64OrNull(custom_fields['edge_score_l1']) AS edge_score_l1, "
        l2_expr = "toFloat64OrNull(custom_fields['edge_score_l2']) AS edge_score_l2, "
        edge_sid_expr = "custom_fields['edge_sid'] AS edge_sid, "
        compliance_col = "custom_fields['edge_cookie_compliance']"
        reason_expr = "nullIf(custom_fields['edge_score_reason'], '') AS edge_score_reason, "
        rtt_expr = "toInt64OrNull(custom_fields['edge_score_rtt_us']) AS edge_score_rtt_us, "
        exec_expr = "toInt64OrNull(custom_fields['edge_score_exec_us']) AS edge_score_exec_us "
    return (
        "("
        "SELECT "
        "event_timestamp AS timestamp, "
        f"{ip_expr}"
        "url, "
        "country, "
        "custom_fields['ua'] AS ua, "
        f"{status_expr}"
        f"{edge_expr}"
        f"{edge_sid_expr}"
        f"{score_expr}"
        f"{l1_expr}"
        f"{l2_expr}"
        "transform("
        f"lower(trimBoth({compliance_col})), "
        "['', 'missin', 'unknow', 'tamper', 'expire'], "
        "[CAST(NULL, 'Nullable(String)'), 'missing', 'unknown', 'tampered', 'expired'], "
        f"CAST(lower(trimBoth({compliance_col})), 'Nullable(String)')"
        ") AS edge_cookie_compliance, "
        f"{reason_expr}"
        f"{rtt_expr}"
        f"{exec_expr}"
        f"FROM {table_name} "
        f"{kw} {' AND '.join(where_clauses)}"
        ")"
    )


def _enforce_scoring_service_scope(request: Request | None, service_id: str) -> None:
    if request is not None and hasattr(request, "state"):
        analyst_session = getattr(request.state, "analyst_session", None)
        if analyst_session is None or hasattr(analyst_session, "service_ids"):
            require_service_in_scope(request, service_id)


_ANALYTICS_TTL_SEC = 20.0
_analytics_cache: _BoundedTTLCache = _BoundedTTLCache(maxsize=1000, ttl_seconds=_ANALYTICS_TTL_SEC)
_analytics_cache_lock = threading.Lock()
_inflight: dict[tuple, list[Any]] = {}
_composite_inflight: dict[tuple, threading.Event] = {}


def _finalize_cached(value, *, is_cached: bool) -> object:
    from backend.utils.telemetry import debug_envelope

    if not isinstance(value, dict):
        return value
    out = debug_envelope(value, gated=True, is_cached=is_cached)
    if is_cached:
        out.pop("_debug_queries", None)
        out.pop("_debug_calls", None)
    return out


def _cached(key: tuple, producer):
    from backend.utils.telemetry import _CALLS as _telemetry_calls
    from backend.utils.telemetry import get_queries

    with _analytics_cache_lock:
        entry = _analytics_cache.get(key)
        if entry and (_time.monotonic() - entry[0]) < _ANALYTICS_TTL_SEC:
            return _finalize_cached(entry[1], is_cached=True)
        slot = _inflight.get(key)
        if slot is None:
            slot = [threading.Lock(), 0]
            _inflight[key] = slot
        slot[1] += 1
        key_lock = slot[0]
    with key_lock:
        try:
            with _analytics_cache_lock:
                entry = _analytics_cache.get(key)
                if entry and (_time.monotonic() - entry[0]) < _ANALYTICS_TTL_SEC:
                    return _finalize_cached(entry[1], is_cached=True)
            q_start, c_start = len(get_queries()), len(_telemetry_calls.get() or [])
            _section_t0 = _time.perf_counter()
            value = producer()
            _section_ms = round((_time.perf_counter() - _section_t0) * 1000, 2)
            queries_after, calls_after = get_queries(), _telemetry_calls.get() or []
            added_queries = list(queries_after[q_start:] if len(queries_after) >= q_start else queries_after)
            added_calls = list(calls_after[c_start:] if len(calls_after) >= c_start else calls_after)
            if isinstance(value, dict):
                stored = dict(value)
                stored.setdefault("_debug_queries", added_queries)
                stored.setdefault("_debug_calls", added_calls)
                section_name = str(key[0]) if key else "scoring:unknown"
                stored["_section_timings"] = [
                    *list(stored.get("_section_timings") or []),
                    {"section": section_name, "time_ms": _section_ms},
                ]
            else:
                stored = value
            with _analytics_cache_lock:
                _analytics_cache[key] = (_time.monotonic(), stored)
            return _finalize_cached(stored, is_cached=False)
        finally:
            with _analytics_cache_lock:
                slot[1] -= 1
                if slot[1] <= 0:
                    _inflight.pop(key, None)


def _bust_analytics_cache(service_id: str | None = None) -> None:
    with _analytics_cache_lock:
        if service_id is None:
            _analytics_cache.clear()
            return
        for k in [k for k in list(_analytics_cache.keys()) if service_id in k]:
            del _analytics_cache[k]


def _tenant_matrix_path(service_id: str):
    from backend.provision.session_scoring_orchestrator import _MATRIX_PATH

    return _MATRIX_PATH.with_name(f"{_MATRIX_PATH.stem}_{service_id}{_MATRIX_PATH.suffix}")


def _read_matrix_file(path, label: str) -> dict | None:
    try:
        if path.exists():
            with path.open() as f:
                m = json.load(f)
            if isinstance(m, dict) and m:
                return m
    except Exception:
        logger.debug("[_load_matrix] %s read failed", label, exc_info=True)
    return None


def _load_matrix(service_id: str) -> dict | None:
    from backend.provision.session_scoring_orchestrator import _MATRIX_PATH

    tenant_path = _tenant_matrix_path(service_id)
    if m := _read_matrix_file(tenant_path, f"local {tenant_path.name}"):
        return m
    try:
        from backend.core.metadata.base import fetch_matrix_from_fos

        if m := fetch_matrix_from_fos(service_id):
            return m
    except Exception:
        logger.debug("[_load_matrix] FOS matrix fetch failed", exc_info=True)
    return _read_matrix_file(_MATRIX_PATH.parent / "matrix.default.json", "default matrix.json")


def _isoformat_ts(rows: list[dict], *fields: str) -> list[dict]:
    for r in rows:
        for f in fields:
            if (v := r.get(f)) is not None and hasattr(v, "isoformat"):
                r[f] = v.isoformat()
    return rows


_table_columns_cache: _BoundedTTLCache = _BoundedTTLCache(maxsize=128, ttl_seconds=30.0)


def _table_columns(service_id: str) -> set[str]:
    in_test = bool(os.getenv("PYTEST_CURRENT_TEST"))
    if not in_test and (cached := _table_columns_cache.get(service_id)) is not None:
        return cached
    from backend import config as svcconfig

    try:
        cfg = svcconfig.load_config(service_id) or {}
    except Exception:
        cfg = {}
    cols = set(svcconfig.active_log_field_ids(cfg))
    if not in_test:
        _table_columns_cache[service_id] = cols
    return cols


_RECONSTRUCT_CACHE_TTL = 5.0
_reconstruct_labeled_sessions_cache: _BoundedTTLCache = _BoundedTTLCache(maxsize=64, ttl_seconds=_RECONSTRUCT_CACHE_TTL)


def _labels_fingerprint(labels: list[dict]) -> str:
    pairs = sorted((str(lbl.get("id", "")), str(lbl.get("label", ""))) for lbl in labels)
    return hashlib.sha256(json.dumps(pairs, separators=(",", ":")).encode()).hexdigest()


def _fetch_session_events(
    service_id: str,
    sids: list[str],
    since_days: int = 30,
    limit_per_sid: int = 500,
    *,
    ts_predicate: str | None = None,
) -> dict[str, list[dict]]:
    if not sids:
        return {}
    where_ts = ts_predicate or f"timestamp >= now() - INTERVAL {int(since_days)} DAY"
    params: dict[str, str] = {}
    sid_placeholders: list[str] = []
    for idx, raw_sid in enumerate(sids):
        key = f"sid_{idx}"
        params[key] = str(raw_sid)
        sid_placeholders.append(f"{{{key}:String}}")
    sids_in = ", ".join(sid_placeholders)
    src = _scoring_source(
        _safe_table_name(service_id),
        _table_columns(service_id),
        ts_predicate=where_ts,
        extra_prewhere=(f"custom_fields['edge_sid'] IN ({sids_in})",),
    )
    per_sid_cap = int(limit_per_sid)
    sql = f"""
        SELECT edge_sid, ts, url, status, ip, ua,
               edge_score, edge_cookie_compliance, edge_score_reason
        FROM (
            SELECT edge_sid, timestamp AS ts, url, status, ip, ua,
                   edge_score, edge_cookie_compliance, edge_score_reason,
                   row_number() OVER (PARTITION BY edge_sid ORDER BY timestamp) AS _rn
            FROM {src}
            WHERE edge_sid IN ({sids_in})
              AND {where_ts}
        )
        WHERE _rn <= {per_sid_cap}
        ORDER BY edge_sid, ts
    """
    rows = query_logs(service_id, sql, params)
    grouped: dict[str, list[dict]] = {}
    for r in rows:
        sid = r.get("edge_sid")
        if not sid:
            continue
        bucket = grouped.setdefault(sid, [])
        if len(bucket) >= limit_per_sid:
            continue
        ts = r.get("ts")
        ts_str = None if ts is None else (ts.isoformat() if hasattr(ts, "isoformat") else str(ts))
        bucket.append(
            {
                "ts": ts_str,
                "url": r.get("url") or "/",
                "status": r.get("status"),
                "ip": r.get("ip"),
                "ua": r.get("ua"),
                "edge_score": r.get("edge_score"),
                "edge_cookie_compliance": _normalize_cookie_compliance(r.get("edge_cookie_compliance")),
                "edge_score_reason": r.get("edge_score_reason"),
            }
        )
    return grouped


def _reconstruct_labeled_sessions(service_id: str, labels: list[dict]) -> list[tuple[dict, str]]:
    if not labels:
        return []
    sid_to_label = {row["sid"]: row["label"] for row in labels if row.get("sid")}
    if not sid_to_label:
        return []
    cache_key = (service_id, _labels_fingerprint(labels))
    if (cached := _reconstruct_labeled_sessions_cache.get(cache_key)) is not None:
        return cached

    def _compute() -> list[tuple[dict, str]]:
        if (cached_inner := _reconstruct_labeled_sessions_cache.get(cache_key)) is not None:
            return cached_inner
        grouped = _fetch_session_events(service_id, list(sid_to_label.keys()), since_days=30)
        result: list[tuple[dict, str]] = []
        for sid, label in sid_to_label.items():
            events = grouped.get(sid, [])
            if not events:
                continue
            scored_values: list[float] = [v for e in events if (v := e.get("edge_score")) is not None]
            max_score = max(scored_values) if scored_values else None
            result.append(
                (
                    {
                        "session_id": sid,
                        "events": events,
                        "max_edge_score": max_score,
                    },
                    label,
                )
            )
        _reconstruct_labeled_sessions_cache[cache_key] = result
        return result

    result, _ = coalesce(f"scoring_reconstruct:{cache_key[0]}:{cache_key[1]}", _compute)
    return result


_MIN_LABELS_PER_CLASS = 3


def _check_min_samples(n_good: int, n_bad: int, **extra: object) -> dict | None:
    if n_good < _MIN_LABELS_PER_CLASS or n_bad < _MIN_LABELS_PER_CLASS:
        return {
            "has_min_samples": False,
            "min_per_class": _MIN_LABELS_PER_CLASS,
            "n_good": n_good,
            "n_bad": n_bad,
            **extra,
        }
    return None


def _label_counts(service_id: str) -> tuple[int, int, int]:
    import backend.scoring as _labels

    counts = _labels.counts_by_label(service_id)
    return counts.get("good", 0), counts.get("bad", 0), counts.get("neutral", 0)


_LABEL_PII_FIELDS = frozenset({"notes", "flagged_by", "sample_ip", "sample_ua", "sample_url"})


def _project_label_for_analyst(label: dict) -> dict:
    return {k: v for k, v in label.items() if k not in _LABEL_PII_FIELDS}


def _is_analyst_request(request: Request) -> bool:
    return getattr(request.state, "analyst_session", None) is not None


def _strip_pii_fields_for_analyst(request: Request, body) -> None:
    if not _is_analyst_request(request):
        return
    fields = type(body).model_fields
    for name in _LABEL_PII_FIELDS & fields.keys():
        setattr(body, name, fields[name].default)


def _finalize_label_write(request: Request, service_id: str, row: dict) -> dict:
    _bust_analytics_cache(service_id)
    return _project_label_for_analyst(row) if _is_analyst_request(request) else row


def _resolve_scoring_end_anchor(
    request: Request,
    end_time: str | None = None,
    clamp_end: str | None = None,
) -> datetime | None:
    qp = getattr(request, "query_params", None)
    end_val = end_time if isinstance(end_time, str) else None
    clamp_val = clamp_end if isinstance(clamp_end, str) else None
    raw = end_val if end_val is not None else clamp_val
    if raw is None and qp is not None:
        raw = qp.get("end_time") or qp.get("clamp_end")
    if raw is None or not str(raw).strip():
        return None
    parsed = parse_iso_utc(str(raw).strip())
    if parsed is None:
        raise HTTPException(
            status_code=400,
            detail=make_error("invalid_time_range", "Invalid end_time / clamp_end timestamp"),
        )
    return parsed


def _anchor_kwargs(end_time: str | None, clamp_end: str | None) -> dict[str, str]:
    kw: dict[str, str] = {}
    if isinstance(end_time, str):
        kw["end_time"] = end_time
    if isinstance(clamp_end, str):
        kw["clamp_end"] = clamp_end
    return kw


def _scoring_time_window(
    request: Request,
    since_hours: int,
    *,
    end_time: str | None = None,
    clamp_end: str | None = None,
) -> tuple[str, str | None]:
    since_hours = int(since_hours)
    session = getattr(request.state, "analyst_session", None)
    anchor_end = _resolve_scoring_end_anchor(request, end_time=end_time, clamp_end=clamp_end)
    if anchor_end is not None:
        start_dt = anchor_end - timedelta(hours=since_hours)
        start_iso: str | None
        end_iso: str | None
        if session is None:
            start_iso, end_iso = start_dt.isoformat(), anchor_end.isoformat()
        else:
            start_iso, end_iso = clamp_or_400(
                get_analyst_time_bounds(request),
                start_dt.isoformat(),
                anchor_end.isoformat(),
                analyst_session=session,
            )
        return (
            f"timestamp >= parseDateTime64BestEffort('{start_iso}', 3, 'UTC') "
            f"AND timestamp < parseDateTime64BestEffort('{end_iso}', 3, 'UTC')",
            f"{start_iso}|{end_iso}",
        )
    if session is None:
        return f"timestamp >= now() - INTERVAL {since_hours} HOUR", None
    now = datetime.now(UTC)
    clamped_start, clamped_end = clamp_or_400(
        get_analyst_time_bounds(request),
        (now - timedelta(hours=since_hours)).isoformat(),
        now.isoformat(),
        analyst_session=session,
    )
    return (
        f"timestamp >= parseDateTime64BestEffort('{clamped_start}', 3, 'UTC') "
        f"AND timestamp < parseDateTime64BestEffort('{clamped_end}', 3, 'UTC')",
        f"{clamped_start}|{clamped_end}",
    )


def _prepare_scoring_query(
    request: Request,
    service_id: str,
    since_hours: int,
    *,
    end_time: str | None = None,
    clamp_end: str | None = None,
) -> tuple[str, set[str], str, str | None]:
    _enforce_scoring_service_scope(request, service_id)
    cols = _table_columns(service_id)
    ts_pred, window_key = _scoring_time_window(request, since_hours, end_time=end_time, clamp_end=clamp_end)
    return (
        _scoring_source(_safe_table_name(service_id), cols, ts_predicate=ts_pred),
        cols,
        ts_pred,
        window_key,
    )


def _cached_scoring_rows(cache_key: tuple, since_hours: int, fetch_fn, ts_field: str = "hour", **extra: object) -> dict:
    return _cached(
        cache_key, lambda: {"rows": _isoformat_ts(fetch_fn(), ts_field), "since_hours": since_hours, **extra}
    )


def _top_flagged_rows(service_id: str, src: str, ts_pred: str, limit: int) -> list[dict]:
    table_and_where = _scoring_src_table_and_where(src)
    if table_and_where is not None:
        from backend.high_scale._common import REQUEST_FACTS_V2_CLIENT_IP_SQL

        src_table, inner_where = table_and_where
        is_v2 = src_table == REQUEST_FACTS_V2_TABLE
        inner_ts = re.sub(r"\btimestamp\b", "event_timestamp", ts_pred) if ts_pred else ""
        ts_extra = f" AND ({inner_ts})" if inner_ts and inner_ts not in inner_where else ""
        lim = int(limit)
        if is_v2:
            sql = f"""
                WITH lower(trimBoth(_comp_raw)) AS _comp_norm
                SELECT
                    timestamp,
                    edge_sid,
                    edge_score,
                    edge_score_l1,
                    edge_score_l2,
                    transform(
                        _comp_norm,
                        ['', 'missin', 'unknow', 'tamper', 'expire'],
                        [CAST(NULL, 'Nullable(String)'), 'missing', 'unknown', 'tampered', 'expired'],
                        CAST(_comp_norm, 'Nullable(String)')
                    ) AS edge_cookie_compliance,
                    edge_score_reason,
                    ip,
                    ua,
                    url,
                    status,
                    country
                FROM (
                    SELECT
                        event_timestamp AS timestamp,
                        custom_fields['edge_sid'] AS edge_sid,
                        `_cf_edge_score` AS edge_score,
                        `_cf_edge_score_l1` AS edge_score_l1,
                        `_cf_edge_score_l2` AS edge_score_l2,
                        custom_fields['edge_cookie_compliance'] AS _comp_raw,
                        nullIf(custom_fields['edge_score_reason'], '') AS edge_score_reason,
                        {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip,
                        custom_fields['ua'] AS ua,
                        url,
                        ifNull(toInt32(`_cf_status`), 0) AS status,
                        country
                    FROM {src_table}
                    PREWHERE {inner_where}{ts_extra} AND isNotNull(`_cf_edge_score`)
                    ORDER BY edge_score DESC, timestamp DESC
                    LIMIT {lim}
                )
            """
        else:
            sql = f"""
                WITH lower(trimBoth(_comp_raw)) AS _comp_norm
                SELECT
                    timestamp,
                    edge_sid,
                    edge_score,
                    toFloat64OrNull(_l1_raw) AS edge_score_l1,
                    toFloat64OrNull(_l2_raw) AS edge_score_l2,
                    transform(
                        _comp_norm,
                        ['', 'missin', 'unknow', 'tamper', 'expire'],
                        [CAST(NULL, 'Nullable(String)'), 'missing', 'unknown', 'tampered', 'expired'],
                        CAST(_comp_norm, 'Nullable(String)')
                    ) AS edge_cookie_compliance,
                    nullIf(_reason_raw, '') AS edge_score_reason,
                    ip,
                    ua,
                    url,
                    toInt32OrZero(_status_raw) AS status,
                    country
                FROM (
                    WITH toFloat64OrNull(custom_fields['edge_score']) AS _score
                    SELECT
                        event_timestamp AS timestamp,
                        custom_fields['edge_sid'] AS edge_sid,
                        _score AS edge_score,
                        custom_fields['edge_score_l1'] AS _l1_raw,
                        custom_fields['edge_score_l2'] AS _l2_raw,
                        custom_fields['edge_cookie_compliance'] AS _comp_raw,
                        custom_fields['edge_score_reason'] AS _reason_raw,
                        client_ip AS ip,
                        custom_fields['ua'] AS ua,
                        url,
                        custom_fields['status'] AS _status_raw,
                        country
                    FROM {src_table}
                    PREWHERE {inner_where}{ts_extra} AND custom_fields['edge_score'] != ''
                    WHERE _score IS NOT NULL
                    ORDER BY edge_score DESC, timestamp DESC
                    LIMIT {lim}
                )
            """
        return query_logs(service_id, sql)

    score_present = (
        "isNotNull(`_cf_edge_score`)"
        if f" FROM {REQUEST_FACTS_V2_TABLE} " in src
        else "custom_fields['edge_score'] != ''"
    )
    filtered_src = _with_src_prewhere(src, score_present)
    sql = f"""
        SELECT
            timestamp,
            edge_sid,
            edge_score,
            edge_score_l1,
            edge_score_l2,
            edge_cookie_compliance,
            edge_score_reason,
            ip,
            ua,
            url,
            status,
            country
        FROM {filtered_src}
        WHERE edge_score IS NOT NULL
          AND {ts_pred}
        ORDER BY edge_score DESC, timestamp DESC
        LIMIT {int(limit)}
    """
    return query_logs(service_id, sql)


def _score_distribution_rows(service_id: str, src: str, ts_pred: str) -> list[dict]:
    sql = f"""
        SELECT
            toStartOfHour(timestamp) AS hour,
            multiIf(
                edge_score < 25, '0-25',
                edge_score < 50, '25-50',
                edge_score < 75, '50-75',
                '75-100'
            ) AS bucket,
            count() AS count
        FROM {src}
        WHERE edge_score IS NOT NULL
          AND {ts_pred}
        GROUP BY hour, bucket
        ORDER BY hour, bucket
    """
    return query_logs(service_id, sql)


def _compliance_breakdown_rows(service_id: str, src: str, ts_pred: str) -> list[dict]:
    sql = f"""
        SELECT
            toStartOfHour(timestamp) AS hour,
            edge_cookie_compliance AS compliance,
            count() AS count
        FROM {src}
        WHERE edge_cookie_compliance IS NOT NULL
          AND edge_cookie_compliance != ''
          AND {ts_pred}
        GROUP BY hour, compliance
        ORDER BY hour, compliance
    """
    return query_logs(service_id, sql)


def _latency_timeseries_rows(
    service_id: str, src: str, ts_pred: str, bucket: str, has_rtt: bool, has_exec: bool
) -> list[dict]:
    bucket_fn = "toStartOfMinute" if bucket == "minute" else "toStartOfHour"
    select_parts = [
        f"{bucket_fn}(timestamp) AS hour",
        "countIf(edge_score IS NOT NULL) AS scored_count",
        "countIf(positionCaseInsensitive(ifNull(edge_score_reason, ''), 'compute-unavailable') > 0) AS fail_open_count",
        "count() AS total_count",
    ]
    if has_rtt:
        select_parts += [
            "CAST(quantileIf(0.5)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL) AS Nullable(Int64)) AS rtt_p50_us",
            "CAST(quantileIf(0.95)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL) AS Nullable(Int64)) AS rtt_p95_us",
            "CAST(quantileIf(0.99)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL) AS Nullable(Int64)) AS rtt_p99_us",
        ]
    if has_exec:
        select_parts += [
            "CAST(quantileIf(0.5)(edge_score_exec_us, edge_score_exec_us IS NOT NULL) AS Nullable(Int64)) AS exec_p50_us",
            "CAST(quantileIf(0.95)(edge_score_exec_us, edge_score_exec_us IS NOT NULL) AS Nullable(Int64)) AS exec_p95_us",
        ]
    sql = f"""
        SELECT {", ".join(select_parts)}
        FROM {src}
        WHERE (edge = 1 OR edge_score IS NOT NULL)
          AND {ts_pred}
        GROUP BY hour
        ORDER BY hour
    """
    return query_logs(service_id, sql)


def _build_reason_sql(src: str, ts_pred: str) -> str:
    score_present = (
        "isNotNull(`_cf_edge_score`)"
        if f" FROM {REQUEST_FACTS_V2_TABLE} " in src
        else "custom_fields['edge_score'] != ''"
    )
    filtered_src = _with_src_prewhere(src, score_present, "custom_fields['edge_score_reason'] != ''")
    return f"""
        SELECT
            trimBoth(reason) AS reason,
            count() AS count
        FROM {filtered_src}
        ARRAY JOIN splitByChar(',', ifNull(edge_score_reason, '')) AS reason
        WHERE edge_score IS NOT NULL
          AND edge_score_reason IS NOT NULL
          AND edge_score_reason != ''
          AND {ts_pred}
          AND trimBoth(reason) != ''
        GROUP BY reason
        ORDER BY count DESC
    """


def _reason_rows_from_map(raw_map: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_map, (list, tuple)) or len(raw_map) != 2:
        return []
    keys, counts = raw_map
    if not isinstance(keys, (list, tuple)) or not isinstance(counts, (list, tuple)):
        return []
    rows: list[dict[str, Any]] = [
        {"reason": str(k), "count": int(c)} for k, c in zip(keys, counts, strict=False) if k and int(c or 0) > 0
    ]
    rows.sort(key=lambda r: (-r["count"], r["reason"]))
    return rows


def _promote_debug_queries(
    payload: dict[str, Any],
    extra_queries: list[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
) -> None:
    from backend.models.common import _debug_responses_enabled

    if not _debug_responses_enabled():
        return
    seen: set[tuple[Any, ...]] = set()
    merged: list[dict[str, Any]] = []

    def _add_many(items: Any) -> None:
        if not isinstance(items, (list, tuple)):
            return
        for q in items:
            if not isinstance(q, dict):
                continue
            key = (q.get("engine"), q.get("sql"), q.get("time_ms"), q.get("rows"))
            if key in seen:
                continue
            seen.add(key)
            merged.append(q)

    _add_many(extra_queries)
    for val in payload.values():
        if isinstance(val, dict):
            _add_many(val.get("_debug_queries"))
    payload["_debug_queries"] = merged


def _apply_reason_rows(row: dict, reason_rows: list[dict]) -> None:
    row["top_reasons"] = [{"reason": r["reason"], "count": int(r["count"])} for r in reason_rows[:10]]
    row["fail_open_breakdown"] = [
        {"reason": r["reason"], "count": int(r["count"])}
        for r in reason_rows
        if str(r.get("reason") or "").lower().startswith(("compute-unavailable", "internal-error"))
    ]


def _health_snapshot_select_parts(has_rtt: bool, has_exec: bool, *, guard_edge: bool = False) -> list[str]:
    edge_cond = "edge = 1 OR edge_score IS NOT NULL"
    rtt_cond = f"edge_score_rtt_us IS NOT NULL AND ({edge_cond})" if guard_edge else "edge_score_rtt_us IS NOT NULL"
    select_parts = [
        f"countIf({edge_cond}) AS total_edge_rows" if guard_edge else "count() AS total_edge_rows",
        "countIf(edge_score IS NOT NULL) AS scored_rows",
        "uniqExactIf(edge_sid, edge_score IS NOT NULL AND edge_sid != '') AS distinct_sids",
        "avgIf(edge_score, edge_score IS NOT NULL) AS avg_score",
        "quantileIf(0.5)(edge_score, edge_score IS NOT NULL) AS p50_score",
        "quantileIf(0.95)(edge_score, edge_score IS NOT NULL) AS p95_score",
        "maxIf(edge_score, edge_score IS NOT NULL) AS max_score",
        "countIf(edge_score IS NOT NULL AND positionCaseInsensitive(ifNull(edge_score_reason, ''), 'compute-unavailable') > 0) AS scorer_errors",
        "countIf(edge_score IS NOT NULL AND edge_score_l2 IS NOT NULL) AS l2_evaluated",
        "countIf(edge_score IS NOT NULL AND edge_score_l2 >= 50) AS l2_high_count",
    ]
    if has_rtt:
        select_parts += [
            f"CAST(quantileIf(0.5)(edge_score_rtt_us, {rtt_cond}) AS Nullable(Int64)) AS rtt_p50_us",
            f"CAST(quantileIf(0.95)(edge_score_rtt_us, {rtt_cond}) AS Nullable(Int64)) AS rtt_p95_us",
            f"CAST(quantileIf(0.99)(edge_score_rtt_us, {rtt_cond}) AS Nullable(Int64)) AS rtt_p99_us",
            f"maxIf(edge_score_rtt_us, {rtt_cond}) AS rtt_max_us",
        ]
    if has_exec:
        select_parts += [
            "CAST(quantileIf(0.5)(edge_score_exec_us, edge_score IS NOT NULL AND edge_score_exec_us IS NOT NULL) AS Nullable(Int64)) AS exec_p50_us",
            "CAST(quantileIf(0.95)(edge_score_exec_us, edge_score IS NOT NULL AND edge_score_exec_us IS NOT NULL) AS Nullable(Int64)) AS exec_p95_us",
        ]
    return select_parts


def _health_snapshot_row(service_id: str, src: str, ts_pred: str, has_rtt: bool, has_exec: bool) -> dict:
    select_parts = _health_snapshot_select_parts(has_rtt, has_exec)
    sql = f"""
        SELECT {", ".join(select_parts)}
        FROM {src}
        WHERE (edge = 1 OR edge_score IS NOT NULL)
          AND {ts_pred}
    """
    reason_sql = _build_reason_sql(src, ts_pred)
    with ThreadPoolExecutor(max_workers=2) as pool:
        main_fut = pool.submit(contextvars.copy_context().run, query_logs, service_id, sql)
        reason_fut = pool.submit(contextvars.copy_context().run, query_logs, service_id, reason_sql)
        rows = main_fut.result()
        reason_rows = reason_fut.result()
        if not rows:
            return {}
        row = dict(rows[0])
        if "top_reasons" not in row and int(row.get("scored_rows") or 0) > 0:
            _apply_reason_rows(row, reason_rows)
    return row


def _build_scoring_health_payload(
    since_hours: int,
    has_rtt: bool,
    has_exec: bool,
    row: dict,
    l2_enforce: dict | None,
) -> dict:
    total, scored = int(row.get("total_edge_rows") or 0), int(row.get("scored_rows") or 0)
    l2_evaluated, l2_high = int(row.get("l2_evaluated") or 0), int(row.get("l2_high_count") or 0)
    l2_high_pct = (l2_high / l2_evaluated * 100.0) if l2_evaluated else 0.0
    scorer_errors = int(row.get("scorer_errors") or 0)
    return {
        "since_hours": since_hours,
        "total_edge_rows": total,
        "scored_rows": scored,
        "fire_rate_pct": round((scored / total * 100.0) if total else 0.0, 2),
        "distinct_sids": int(row.get("distinct_sids") or 0),
        "avg_score": float(row.get("avg_score") or 0),
        "p50_score": float(row.get("p50_score") or 0),
        "p95_score": float(row.get("p95_score") or 0),
        "max_score": int(row.get("max_score") or 0),
        "scorer_errors": scorer_errors,
        "fail_open_rate_pct": round(scorer_errors / total * 100.0, 2) if total else 0.0,
        "top_reasons": row.get("top_reasons") or [],
        "fail_open_breakdown": row.get("fail_open_breakdown") or [],
        "latency": {
            "available": has_rtt or has_exec,
            **{
                k: (int(v) if (v := row.get(k)) is not None else None)
                for k in ("rtt_p50_us", "rtt_p95_us", "rtt_p99_us", "rtt_max_us", "exec_p50_us", "exec_p95_us")
            },
        },
        "matrix_staleness": {
            "l2_evaluated": l2_evaluated,
            "l2_high_count": l2_high,
            "l2_high_pct": round(l2_high_pct, 2),
            "is_stale": l2_evaluated >= 100 and l2_high_pct > 25.0,
            "threshold_pct": 25.0,
        },
        "l2_enforce": l2_enforce,
    }


def _finite_int_or_none(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return int(f) if math.isfinite(f) else None


def _unpack_composite_staged_row(
    row: dict[str, Any],
    *,
    need_dist: bool,
    need_comp: bool,
    need_lat_health: bool,
    need_reasons: bool,
    has_rtt: bool,
    has_exec: bool,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if need_dist:
        dist_counts: dict[tuple[Any, str], int] = {}
        for item in row.get("_dist_rows") or ():
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                continue
            hr, raw_map = item
            if isinstance(raw_map, (list, tuple)) and len(raw_map) == 2:
                keys, counts = raw_map
                for bkt, cnt in zip(keys, counts, strict=False):
                    c = int(cnt or 0)
                    if c > 0:
                        dist_counts[(hr, str(bkt))] = dist_counts.get((hr, str(bkt)), 0) + c
        for (hr, bkt), c in sorted(dist_counts.items(), key=lambda kv: (str(kv[0][0] or ""), kv[0][1])):
            out.append({"g_dist": 0, "g_comp": 1, "g_lat": 1, "hour": hr, "bucket": bkt, "dist_count": c})
    if need_comp:
        comp_counts: dict[tuple[Any, str], int] = {}
        for item in row.get("_comp_rows") or ():
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                continue
            hr, raw_map = item
            if isinstance(raw_map, (list, tuple)) and len(raw_map) == 2:
                keys, counts = raw_map
                for comp_val, cnt in zip(keys, counts, strict=False):
                    c = int(cnt or 0)
                    if c > 0 and comp_val:
                        comp_counts[(hr, str(comp_val))] = comp_counts.get((hr, str(comp_val)), 0) + c
        for (hr, comp_val), c in sorted(comp_counts.items(), key=lambda kv: (str(kv[0][0] or ""), kv[0][1])):
            out.append({"g_dist": 1, "g_comp": 0, "g_lat": 1, "hour": hr, "compliance": comp_val, "comp_count": c})
    if need_lat_health:
        for item in row.get("_lat_rows") or ():
            if not isinstance(item, (list, tuple)) or len(item) < 4:
                continue
            lat_bkt, s_cnt, fo_cnt, t_cnt = item[0], int(item[1] or 0), int(item[2] or 0), int(item[3] or 0)
            if t_cnt <= 0:
                continue
            entry: dict[str, Any] = {
                "g_dist": 1,
                "g_comp": 1,
                "g_lat": 0,
                "lat_bucket": lat_bkt,
                "scored_count": s_cnt,
                "fail_open_count": fo_cnt,
                "total_count": t_cnt,
            }
            pos = 4
            if has_rtt:
                rtt_q = item[pos] if pos < len(item) else None
                pos += 1
                if isinstance(rtt_q, (list, tuple)) and len(rtt_q) >= 3:
                    entry["rtt_p50_us"] = _finite_int_or_none(rtt_q[0])
                    entry["rtt_p95_us"] = _finite_int_or_none(rtt_q[1])
                    entry["rtt_p99_us"] = _finite_int_or_none(rtt_q[2])
            if has_exec:
                exec_q = item[pos] if pos < len(item) else None
                if isinstance(exec_q, (list, tuple)) and len(exec_q) >= 2:
                    entry["lat_exec_p50_us"] = _finite_int_or_none(exec_q[0])
                    entry["lat_exec_p95_us"] = _finite_int_or_none(exec_q[1])
            out.append(entry)
    if need_lat_health or need_reasons:
        tot: dict[str, Any] = {k: v for k, v in row.items() if k not in ("_lat_rows", "_dist_rows", "_comp_rows")}
        tot["g_dist"] = 1
        tot["g_comp"] = 1
        tot["g_lat"] = 1
        out.append(tot)
    return out


def _composite_aggregates_rows(
    service_id: str,
    src: str,
    ts_pred: str,
    lat_bucket: str,
    has_rtt: bool,
    has_exec: bool,
    *,
    need_dist: bool = True,
    need_comp: bool = True,
    need_lat_health: bool = True,
    need_reasons: bool = False,
) -> list[dict]:
    lat_fn = "toStartOfMinute" if lat_bucket == "minute" else "toStartOfHour"
    table_and_where = _scoring_src_table_and_where(src)
    if table_and_where is not None:
        src_table, inner_where = table_and_where
        is_v2 = src_table == REQUEST_FACTS_V2_TABLE
        if not (need_dist or need_comp or need_lat_health or need_reasons):
            return []
        score_present = "isNotNull(`_cf_edge_score`)" if is_v2 else "custom_fields['edge_score'] != ''"
        comp_col = "`_cf_edge_cookie_compliance`" if is_v2 else "custom_fields['edge_cookie_compliance']"
        reason_col = "`_cf_edge_score_reason`" if is_v2 else "custom_fields['edge_score_reason']"
        rtt_col = "`_cf_edge_score_rtt_us`" if is_v2 else "custom_fields['edge_score_rtt_us']"
        exec_col = "`_cf_edge_score_exec_us`" if is_v2 else "custom_fields['edge_score_exec_us']"
        # Skip per-row scoring expressions and aggregation states when no rows carry scoring columns.
        if _is_real_scoring_ch(service_id):
            from backend.core.clickhouse.constants import request_aggregates_read_table
            from backend.high_scale._common import visible_publication_fence_sql
            from backend.high_scale.aggregate_query import (
                _hourly_rollup_plan_cte,
                _hourly_rollup_v2_sql,
                _resolve_hourly_rollup_plan,
                can_use_hourly_rollup,
            )
            from backend.high_scale.value_rollup import split_minute_window
            from backend.utils.date_utils import parse_iso_utc

            time_preds = ["service_id={service_id:String}"]
            inner_ts = re.sub(r"\btimestamp\b", "event_timestamp", ts_pred) if ts_pred else ""
            if inner_ts and inner_ts not in time_preds:
                time_preds.append(f"({inner_ts})")
            probe_fence = visible_publication_fence_sql("request", table=src_table)
            probe_preds: list[str] = []
            if need_dist or need_lat_health or need_reasons:
                probe_preds.append(score_present)
            if need_comp:
                probe_preds.append(f"{comp_col} != ''")
            if need_lat_health or need_reasons:
                probe_preds.append(f"{reason_col} != ''")
            if need_lat_health and has_rtt:
                probe_preds.append(f"isNotNull({rtt_col})" if is_v2 else f"{rtt_col} != ''")
            if need_lat_health and has_exec:
                probe_preds.append(f"isNotNull({exec_col})" if is_v2 else f"{exec_col} != ''")
            # Filter on cheap/empty scoring columns in PREWHERE so unscored services skip batch_id reads.
            probe_or = f"({' OR '.join(probe_preds)})"
            probe_rows = query_logs(
                service_id,
                "/* scoring:composite_probe */ SELECT 1 AS has_scoring "
                f"FROM {src_table} PREWHERE {' AND '.join([*time_preds, probe_or])} "
                f"WHERE {probe_fence} LIMIT 1",
            )
            probe_empty = not probe_rows or all(int(probe_rows[0].get(k) or 0) == 0 for k in probe_rows[0])
            if probe_empty:
                if not need_lat_health:
                    return []
                edge_pred = "ifNull(`_cf_edge` = 1, 0)" if is_v2 else "(lower(custom_fields['edge']) IN ('1', 'true'))"
                bounds_match = re.fullmatch(
                    r"\s*timestamp\s*>=\s*(?:parseDateTime64BestEffort|toDateTime64)\('([^']+)'[^)]*\)"
                    r"\s+AND\s+timestamp\s*<\s*(?:parseDateTime64BestEffort|toDateTime64)\('([^']+)'[^)]*\)\s*",
                    ts_pred or "",
                )
                rel_match = (
                    None
                    if bounds_match
                    else re.fullmatch(
                        r"\s*timestamp\s*>=\s*now\(\)\s*-\s*INTERVAL\s+(\d+)\s+HOUR\s*",
                        ts_pred or "",
                        re.IGNORECASE,
                    )
                )
                open_ended = False
                if bounds_match:
                    start_dt = parse_iso_utc(bounds_match.group(1))
                    end_dt = parse_iso_utc(bounds_match.group(2))
                elif rel_match:
                    now_utc = datetime.now(UTC)
                    end_dt = now_utc.replace(microsecond=(now_utc.microsecond // 1000) * 1000)
                    start_dt = end_dt - timedelta(hours=int(rel_match.group(1)))
                    open_ended = True
                else:
                    start_dt = None
                    end_dt = None
                bkt_rows: list[dict[str, Any]] | None = None
                if start_dt is not None and end_dt is not None and start_dt < end_dt:
                    int_start, int_end, edges = split_minute_window(start_dt, end_dt)
                    if int_start < int_end:
                        agg_table = request_aggregates_read_table()
                        agg_fence = visible_publication_fence_sql("request_aggregate", service_id=service_id)
                        agg_params: dict[str, Any] = {}
                        union_parts: list[str] = []
                        cte_prefix = ""
                        ch_client = _resolve_scoring_ch_client(service_id)
                        hourly_bounds = (
                            can_use_hourly_rollup(ch_client, "request", int_start, int_end)
                            if lat_bucket == "hour"
                            else None
                        )
                        plan = (
                            _resolve_hourly_rollup_plan(ch_client, service_id, *hourly_bounds)
                            if hourly_bounds is not None
                            else None
                        )
                        if hourly_bounds is not None and (plan is None or plan.clean_pairs):
                            h_start, h_end = hourly_bounds
                            agg_params["h_start"] = h_start
                            agg_params["h_end"] = h_end
                            cte_prefix = _hourly_rollup_plan_cte(plan)
                            union_parts.append(
                                _hourly_rollup_v2_sql(
                                    select=f"{lat_fn}(bucket_start) AS lat_bucket, sum(request_count) AS cnt",
                                    where="dimension = 'edge' AND lower(value) IN ('1', 'true')",
                                    group_by="lat_bucket",
                                    clean_pairs_sql="SELECT bucket_start, max_generation FROM _clean_pairs",
                                    clean_hours_sql="SELECT bucket_start FROM _clean_pairs",
                                    plan=plan,
                                )
                            )
                            agg_edges: list[str] = []
                            if int_start < h_start:
                                agg_params["agg_l_s"] = int_start
                                agg_params["agg_l_e"] = h_start
                                agg_edges.append(
                                    "(bucket_start >= {agg_l_s:DateTime64(3)} AND bucket_start < {agg_l_e:DateTime64(3)})"
                                )
                            if h_end < int_end:
                                agg_params["agg_r_s"] = h_end
                                agg_params["agg_r_e"] = int_end
                                agg_edges.append(
                                    "(bucket_start >= {agg_r_s:DateTime64(3)} AND bucket_start < {agg_r_e:DateTime64(3)})"
                                )
                            if agg_edges:
                                union_parts.append(
                                    f"SELECT {lat_fn}(bucket_start) AS lat_bucket, sum(request_count) AS cnt "
                                    f"FROM {agg_table} WHERE service_id={{service_id:String}} "
                                    "AND dimension = 'edge' AND lower(value) IN ('1', 'true') "
                                    f"AND ({' OR '.join(agg_edges)}) AND {agg_fence} GROUP BY lat_bucket"
                                )
                        else:
                            agg_params["int_start"] = int_start
                            agg_params["int_end"] = int_end
                            union_parts.append(
                                f"SELECT {lat_fn}(bucket_start) AS lat_bucket, sum(request_count) AS cnt "
                                f"FROM {agg_table} WHERE service_id={{service_id:String}} "
                                "AND dimension = 'edge' AND lower(value) IN ('1', 'true') "
                                "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
                                f"AND {agg_fence} GROUP BY lat_bucket"
                            )
                        edge_slices: list[tuple[datetime, datetime | None]] = [
                            (lo, None if open_ended and lo == int_end else hi) for lo, hi in edges
                        ]
                        if open_ended and not any(lo == int_end for lo, _ in edge_slices):
                            edge_slices.append((int_end, None))
                        if edge_slices:
                            edge_preds: list[str] = []
                            for idx, (lo, hi) in enumerate(edge_slices):
                                agg_params[f"edge_{idx}_s"] = lo
                                if hi is None:
                                    edge_preds.append(f"(event_timestamp >= {{edge_{idx}_s:DateTime64(3)}})")
                                else:
                                    agg_params[f"edge_{idx}_e"] = hi
                                    edge_preds.append(
                                        f"(event_timestamp >= {{edge_{idx}_s:DateTime64(3)}} "
                                        f"AND event_timestamp < {{edge_{idx}_e:DateTime64(3)}})"
                                    )
                            union_parts.append(
                                f"SELECT {lat_fn}(event_timestamp) AS lat_bucket, toUInt64(count()) AS cnt "
                                f"FROM {src_table} PREWHERE service_id={{service_id:String}} "
                                f"AND ({' OR '.join(edge_preds)}) AND {edge_pred} WHERE {probe_fence} "
                                "GROUP BY lat_bucket"
                            )
                        bkt_rows = query_logs(
                            service_id,
                            f"/* scoring:composite */ {cte_prefix}SELECT lat_bucket, sum(cnt) AS total_count "
                            f"FROM ({' UNION ALL '.join(union_parts)}) GROUP BY lat_bucket ORDER BY lat_bucket",
                            agg_params,
                        )
                if bkt_rows is None:
                    bkt_rows = query_logs(
                        service_id,
                        f"/* scoring:composite */ SELECT {lat_fn}(event_timestamp) AS lat_bucket, count() AS total_count "
                        f"FROM {src_table} PREWHERE {' AND '.join([*time_preds, edge_pred])} WHERE {probe_fence} "
                        f"GROUP BY lat_bucket ORDER BY lat_bucket",
                    )
                out_fast: list[dict[str, Any]] = []
                total_edge = 0
                for r in bkt_rows:
                    cnt = int(r.get("total_count") or 0)
                    if cnt <= 0:
                        continue
                    total_edge += cnt
                    entry: dict[str, Any] = {
                        "g_dist": 1,
                        "g_comp": 1,
                        "g_lat": 0,
                        "lat_bucket": r.get("lat_bucket"),
                        "scored_count": 0,
                        "fail_open_count": 0,
                        "total_count": cnt,
                    }
                    if has_rtt:
                        entry.update({"rtt_p50_us": None, "rtt_p95_us": None, "rtt_p99_us": None})
                    if has_exec:
                        entry.update({"lat_exec_p50_us": None, "lat_exec_p95_us": None})
                    out_fast.append(entry)
                summary: dict[str, Any] = {
                    "g_dist": 1,
                    "g_comp": 1,
                    "g_lat": 1,
                    "total_edge_rows": total_edge,
                    "scored_rows": 0,
                    "distinct_sids": 0,
                    "avg_score": None,
                    "p50_score": None,
                    "p95_score": None,
                    "max_score": None,
                    "scorer_errors": 0,
                    "l2_evaluated": 0,
                    "l2_high_count": 0,
                }
                if has_rtt:
                    summary.update({"rtt_p50_us": None, "rtt_p95_us": None, "rtt_p99_us": None, "rtt_max_us": None})
                if has_exec:
                    summary.update({"exec_p50_us": None, "exec_p95_us": None})
                if need_reasons:
                    summary["reason_map"] = ([], [])
                out_fast.append(summary)
                return out_fast
        prewhere_flags: list[str] = []
        inner_with: list[str] = []
        inner_select: list[str] = ["event_timestamp"]
        outer_where: list[str] = []

        if need_dist or need_lat_health or need_reasons:
            score_expr = (
                "`_cf_edge_score` AS edge_score"
                if is_v2
                else "toFloat64OrNull(custom_fields['edge_score']) AS edge_score"
            )
            inner_with += [
                score_expr,
                "(edge_score IS NOT NULL) AS _has_score",
            ]
            inner_select += ["edge_score", "_has_score"]
        if need_lat_health or need_reasons:
            reason_col = "`_cf_edge_score_reason`" if is_v2 else "custom_fields['edge_score_reason']"
            inner_with.append(f"{reason_col} AS _reason_raw")
        if need_lat_health:
            if is_v2:
                prewhere_flags += ["ifNull(`_cf_edge` = 1, 0)", score_present]
                edge_expr = "ifNull(`_cf_edge` = 1, 0) AS _edge"
                l2_expr = "if(_has_score, `_cf_edge_score_l2`, CAST(NULL, 'Nullable(Float64)')) AS _l2"
                rtt_expr = "if(_is_edge, `_cf_edge_score_rtt_us`, CAST(NULL, 'Nullable(Int64)')) AS _rtt"
                exec_expr = "if(_is_edge, `_cf_edge_score_exec_us`, CAST(NULL, 'Nullable(Int64)')) AS _exec"
            else:
                prewhere_flags += ["lower(custom_fields['edge']) IN ('1', 'true')", score_present]
                edge_expr = "(lower(custom_fields['edge']) IN ('1', 'true')) AS _edge"
                l2_expr = "if(_has_score, toFloat64OrNull(custom_fields['edge_score_l2']), CAST(NULL, 'Nullable(Float64)')) AS _l2"
                rtt_expr = "if(_is_edge, toInt64OrNull(custom_fields['edge_score_rtt_us']), CAST(NULL, 'Nullable(Int64)')) AS _rtt"
                exec_expr = "if(_is_edge, toInt64OrNull(custom_fields['edge_score_exec_us']), CAST(NULL, 'Nullable(Int64)')) AS _exec"
            inner_with += [
                edge_expr,
                "(_edge OR _has_score) AS _is_edge",
            ]
            sid_col = "`_cf_edge_sid`" if is_v2 else "custom_fields['edge_sid']"
            inner_select += [
                "_is_edge",
                f"if(_has_score, {sid_col}, '') AS edge_sid",
                "(_is_edge AND _reason_raw != '' AND positionCaseInsensitive(_reason_raw, 'compute-unavailable') > 0) AS _is_unavail",
                l2_expr,
            ]
            if has_rtt:
                inner_select.append(rtt_expr)
            if has_exec:
                inner_select.append(exec_expr)
            outer_where.append("_is_edge")
        elif need_dist or need_reasons:
            prewhere_flags.append(score_present)
            outer_where.append("_has_score")

        if need_reasons:
            inner_with.append(
                "if(_has_score AND _reason_raw != '', "
                "arrayFilter(x -> x != '', arrayMap(x -> trimBoth(x), splitByChar(',', _reason_raw))), "
                "CAST([], 'Array(String)')) AS _reasons"
            )
            inner_select.append("_reasons")

        if need_comp:
            comp_col = "`_cf_edge_cookie_compliance`" if is_v2 else "custom_fields['edge_cookie_compliance']"
            prewhere_flags.append(f"{comp_col} != ''")
            inner_with += [
                f"if({comp_col} != '', lower(trimBoth({comp_col})), '') AS _comp_raw",
                "if(_comp_raw != '', "
                "transform(_comp_raw, ['missin', 'unknow', 'tamper', 'expire'], "
                "['missing', 'unknown', 'tampered', 'expired'], _comp_raw), '') AS compliance",
                "(compliance != '') AS _has_comp",
            ]
            inner_select += ["compliance", "_has_comp"]
            outer_where.append("_has_comp")

        dedup_prewhere = list(dict.fromkeys(prewhere_flags))
        dedup_outer = list(dict.fromkeys(outer_where))
        inner_sql = (
            f"WITH {', '.join(inner_with)} "
            f"SELECT {', '.join(inner_select)} "
            f"FROM {src_table} "
            f"PREWHERE {inner_where} AND ({' OR '.join(dedup_prewhere)})"
        )

        # Stage 1 aggregates once per time bucket so ()-only states (uniqExactIf, quantilesIf,
        # sumMap, exec quantiles, rtt max) are never maintained across 4 grouping sets.
        if need_lat_health or need_reasons:
            stage_group_expr = f"{lat_fn}(event_timestamp)" if need_lat_health else "toStartOfHour(event_timestamp)"
            stage1_parts: list[str] = [f"{stage_group_expr} AS lat_bucket"]
            if need_dist or need_comp:
                stage1_parts.append("toStartOfHour(lat_bucket) AS hour")
            outer_select: list[str] = ["1 AS g_dist", "1 AS g_comp", "1 AS g_lat"]
            if need_dist:
                stage1_parts.append(
                    "sumMapIf([multiIf(edge_score < 25, '0-25', edge_score < 50, '25-50', "
                    "edge_score < 75, '50-75', '75-100')], [toUInt64(1)], _has_score) AS _dist_map"
                )
                outer_select.append("groupArrayIf((hour, _dist_map), length(_dist_map.1) > 0) AS _dist_rows")
            if need_comp:
                stage1_parts.append("sumMapIf([compliance], [toUInt64(1)], _has_comp) AS _comp_map")
                outer_select.append("groupArrayIf((hour, _comp_map), length(_comp_map.1) > 0) AS _comp_rows")
            if need_lat_health:
                stage1_parts += [
                    "countIf(_has_score) AS _scored_count",
                    "countIf(_is_edge AND _is_unavail) AS _fail_open_count",
                    "countIf(_is_edge) AS _total_count",
                    "sumIf(edge_score, _has_score) AS _score_sum",
                    "maxIf(edge_score, _has_score) AS _max_score",
                    "countIf(_has_score AND _is_unavail) AS _scorer_errors",
                    "countIf(_has_score AND _l2 IS NOT NULL) AS _l2_evaluated",
                    "countIf(_has_score AND _l2 >= 50) AS _l2_high_count",
                    "uniqExactIfState(edge_sid, _has_score AND edge_sid != '') AS _sid_st",
                    "quantilesIfState(0.5, 0.95)(edge_score, _has_score) AS _score_qs",
                ]
                lat_tuple_fields = ["lat_bucket", "_scored_count", "_fail_open_count", "_total_count"]
                if has_rtt:
                    stage1_parts += [
                        "quantilesIfState(0.5, 0.95, 0.99)(_rtt, _rtt IS NOT NULL AND _is_edge) AS _rtt_qs",
                        "countIf(_rtt IS NOT NULL AND _is_edge) AS _rtt_cnt",
                        "maxIf(_rtt, _rtt IS NOT NULL AND _is_edge) AS _rtt_max_us",
                    ]
                    lat_tuple_fields.append("finalizeAggregation(_rtt_qs)")
                if has_exec:
                    stage1_parts += [
                        "quantilesIfState(0.5, 0.95)(_exec, _has_score AND _exec IS NOT NULL) AS _exec_qs",
                        "quantilesIf(0.5, 0.95)(_exec, _exec IS NOT NULL AND _is_edge) AS _lat_exec_q",
                    ]
                    lat_tuple_fields.append("_lat_exec_q")
                outer_select += [
                    f"groupArrayIf(({', '.join(lat_tuple_fields)}), _total_count > 0) AS _lat_rows",
                    "sum(_total_count) AS total_edge_rows",
                    "sum(_scored_count) AS scored_rows",
                    "uniqExactIfMerge(_sid_st) AS distinct_sids",
                    "if(sum(_scored_count) > 0, sum(_score_sum) / sum(_scored_count), CAST(NULL, 'Nullable(Float64)')) AS avg_score",
                    "quantilesIfMerge(0.5, 0.95)(_score_qs) AS _score_q",
                    "maxIf(_max_score, _scored_count > 0) AS max_score",
                    "sum(_scorer_errors) AS scorer_errors",
                    "sum(_l2_evaluated) AS l2_evaluated",
                    "sum(_l2_high_count) AS l2_high_count",
                ]
                if has_rtt:
                    outer_select += [
                        "quantilesIfMerge(0.5, 0.95, 0.99)(_rtt_qs) AS _rtt_q",
                        "maxIf(_rtt_max_us, _rtt_cnt > 0) AS rtt_max_us",
                    ]
                if has_exec:
                    outer_select.append("quantilesIfMerge(0.5, 0.95)(_exec_qs) AS _exec_q")
            if need_reasons:
                stage1_parts.append("sumMapState(_reasons, arrayMap(_ -> toUInt64(1), _reasons)) AS _reason_st")
                outer_select.append("sumMapMerge(_reason_st) AS reason_map")

            staged_sql = (
                f"SELECT {', '.join(outer_select)} "
                f"FROM (SELECT {', '.join(stage1_parts)} FROM ({inner_sql}) "
                f"WHERE {' OR '.join(dedup_outer)} GROUP BY lat_bucket)"
            )
            if need_lat_health:
                wrap_select: list[str] = [
                    "g_dist",
                    "g_comp",
                    "g_lat",
                    *(["_dist_rows"] if need_dist else []),
                    *(["_comp_rows"] if need_comp else []),
                    "_lat_rows",
                    "total_edge_rows",
                    "scored_rows",
                    "distinct_sids",
                    "avg_score",
                    "if(isNaN(_score_q[1]), CAST(NULL, 'Nullable(Float64)'), _score_q[1]) AS p50_score",
                    "if(isNaN(_score_q[2]), CAST(NULL, 'Nullable(Float64)'), _score_q[2]) AS p95_score",
                    "max_score",
                    "scorer_errors",
                    "l2_evaluated",
                    "l2_high_count",
                ]
                if has_rtt:
                    wrap_select += [
                        "if(isFinite(_rtt_q[1]), toInt64(_rtt_q[1]), CAST(NULL, 'Nullable(Int64)')) AS rtt_p50_us",
                        "if(isFinite(_rtt_q[2]), toInt64(_rtt_q[2]), CAST(NULL, 'Nullable(Int64)')) AS rtt_p95_us",
                        "if(isFinite(_rtt_q[3]), toInt64(_rtt_q[3]), CAST(NULL, 'Nullable(Int64)')) AS rtt_p99_us",
                        "rtt_max_us",
                    ]
                if has_exec:
                    wrap_select += [
                        "if(isFinite(_exec_q[1]), toInt64(_exec_q[1]), CAST(NULL, 'Nullable(Int64)')) AS exec_p50_us",
                        "if(isFinite(_exec_q[2]), toInt64(_exec_q[2]), CAST(NULL, 'Nullable(Int64)')) AS exec_p95_us",
                    ]
                if need_reasons:
                    wrap_select.append("reason_map")
                sql = f"/* scoring:composite */\nSELECT {', '.join(wrap_select)}\nFROM ({staged_sql})"
            else:
                sql = f"/* scoring:composite */\n{staged_sql}"
            rows = query_logs(service_id, sql)
            if not rows:
                return []
            if any(k in rows[0] for k in ("_lat_rows", "_dist_rows", "_comp_rows")):
                unpacked: list[dict[str, Any]] = []
                for r in rows:
                    unpacked.extend(
                        _unpack_composite_staged_row(
                            r,
                            need_dist=need_dist,
                            need_comp=need_comp,
                            need_lat_health=need_lat_health,
                            need_reasons=need_reasons,
                            has_rtt=has_rtt,
                            has_exec=has_exec,
                        )
                    )
                return unpacked
            return rows

        select_parts: list[str] = [
            "grouping(bucket) AS g_dist" if need_dist else "1 AS g_dist",
            "grouping(compliance) AS g_comp" if need_comp else "1 AS g_comp",
            "1 AS g_lat",
            "toStartOfHour(event_timestamp) AS hour",
        ]
        grouping_sets: list[str] = []
        if need_dist:
            select_parts += [
                "multiIf(edge_score < 25, '0-25', edge_score < 50, '25-50', edge_score < 75, '50-75', '75-100') AS bucket",
                "countIf(_has_score) AS dist_count",
            ]
            grouping_sets.append("(hour, bucket)")
        if need_comp:
            select_parts += ["compliance", "countIf(_has_comp) AS comp_count"]
            grouping_sets.append("(hour, compliance)")
        grouped_sql = (
            f"SELECT {', '.join(select_parts)} "
            f"FROM ({inner_sql}) "
            f"WHERE {' OR '.join(dedup_outer)} "
            f"GROUP BY GROUPING SETS ({', '.join(grouping_sets)})"
        )
        return query_logs(service_id, f"/* scoring:composite */{grouped_sql}")

    edge_cond = "(edge = 1 OR edge_score IS NOT NULL)"
    select_parts = [
        "grouping(bucket) AS g_dist",
        "grouping(compliance) AS g_comp",
        "grouping(lat_bucket) AS g_lat",
        "toStartOfHour(timestamp) AS hour",
        f"{lat_fn}(timestamp) AS lat_bucket",
        "multiIf(edge_score < 25, '0-25', edge_score < 50, '25-50', edge_score < 75, '50-75', '75-100') AS bucket",
        "edge_cookie_compliance AS compliance",
        "countIf(edge_score IS NOT NULL) AS dist_count",
        "countIf(edge_cookie_compliance IS NOT NULL AND edge_cookie_compliance != '') AS comp_count",
        "countIf(edge_score IS NOT NULL) AS scored_count",
        f"countIf({edge_cond} AND positionCaseInsensitive(ifNull(edge_score_reason, ''), 'compute-unavailable') > 0) AS fail_open_count",
        f"countIf({edge_cond}) AS total_count",
        *_health_snapshot_select_parts(has_rtt, has_exec, guard_edge=True),
    ]
    if has_rtt:
        select_parts += [
            f"CAST(quantileIf(0.5)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL AND {edge_cond}) AS Nullable(Int64)) AS lat_rtt_p50_us",
            f"CAST(quantileIf(0.95)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL AND {edge_cond}) AS Nullable(Int64)) AS lat_rtt_p95_us",
            f"CAST(quantileIf(0.99)(edge_score_rtt_us, edge_score_rtt_us IS NOT NULL AND {edge_cond}) AS Nullable(Int64)) AS lat_rtt_p99_us",
        ]
    if has_exec:
        select_parts += [
            f"CAST(quantileIf(0.5)(edge_score_exec_us, edge_score_exec_us IS NOT NULL AND {edge_cond}) AS Nullable(Int64)) AS lat_exec_p50_us",
            f"CAST(quantileIf(0.95)(edge_score_exec_us, edge_score_exec_us IS NOT NULL AND {edge_cond}) AS Nullable(Int64)) AS lat_exec_p95_us",
        ]
    if need_reasons:
        select_parts.append(
            "sumMap("
            "if(edge_score IS NOT NULL AND ifNull(edge_score_reason, '') != '', "
            "arrayFilter(x -> x != '', arrayMap(x -> trimBoth(x), splitByChar(',', ifNull(edge_score_reason, '')))), "
            "CAST([], 'Array(String)')), "
            "if(edge_score IS NOT NULL AND ifNull(edge_score_reason, '') != '', "
            "arrayMap(_ -> toUInt64(1), arrayFilter(x -> x != '', arrayMap(x -> trimBoth(x), splitByChar(',', ifNull(edge_score_reason, ''))))), "
            "CAST([], 'Array(UInt64)'))"
            ") AS reason_map"
        )
    sql = f"""
        SELECT {", ".join(select_parts)}
        FROM {src}
        WHERE ({edge_cond} OR (edge_cookie_compliance IS NOT NULL AND edge_cookie_compliance != ''))
          AND {ts_pred}
        GROUP BY GROUPING SETS ((hour, bucket), (hour, compliance), (lat_bucket), ())
    """
    return query_logs(service_id, sql)


_MISSING_MATRIX_ERROR = (
    "Trained matrix is missing (no local compute/scorer/matrix_<service_id>.json "
    "and no FOS copy). Run Retrain Matrix from the Session Scoring page "
    "(POST /api/services/{service_id}/scoring/retrain) to produce one."
)


def _timed_call[T](section: str, fn: Callable[[], T]) -> tuple[T, dict[str, Any]]:
    t0 = _time.perf_counter()
    value = fn()
    return value, {"section": section, "time_ms": round((_time.perf_counter() - t0) * 1000, 2)}


def _build_evaluation_result(
    n_good: int,
    n_bad: int,
    n_neutral: int,
    matrix: dict | None,
    matrix_version: str,
    label_rows: list[dict],
    labeled_sessions: list[tuple[dict, str]],
) -> dict:
    from backend.scoring import DEFAULT_MIN_AUC, evaluate_from_persisted_scores

    if matrix is None:
        return {
            "has_min_samples": True,
            "min_per_class": _MIN_LABELS_PER_CLASS,
            "n_good": n_good,
            "n_bad": n_bad,
            "n_neutral": n_neutral,
            "matrix_version": matrix_version,
            "error": _MISSING_MATRIX_ERROR,
        }
    result = evaluate_from_persisted_scores(labeled_sessions)
    return {
        "has_min_samples": True,
        "min_per_class": _MIN_LABELS_PER_CLASS,
        "n_good": result.n_good,
        "n_bad": result.n_bad,
        "n_neutral": n_neutral,
        "n_reconstructed": len(labeled_sessions),
        "n_labels_total": len(label_rows),
        "auc": round(float(result.auc), 4),
        "passed": bool(result.passed),
        "threshold": float(result.pass_threshold),
        "default_min_auc": float(DEFAULT_MIN_AUC),
        "matrix_version": matrix.get("version") or matrix_version,
    }


def _build_per_reason_result(n_good: int, n_bad: int, labeled_sessions: list[tuple[dict, str]]) -> dict:
    from backend.scoring import evaluate_per_reason

    result = evaluate_per_reason(labeled_sessions, min_per_class=_MIN_LABELS_PER_CLASS)
    result["has_min_samples_overall"] = True
    result["n_good"] = n_good
    result["n_bad"] = n_bad
    return result


def _store_cached_entry(
    key: tuple,
    value: dict,
    *,
    elapsed_ms: float = 0.0,
    section_timings: list[dict[str, Any]] | None = None,
    debug_queries: list[dict[str, Any]] | None = None,
    debug_calls: list[dict[str, Any]] | None = None,
) -> dict:
    stored = dict(value)
    stored.setdefault("_debug_queries", list(debug_queries) if debug_queries is not None else [])
    stored.setdefault("_debug_calls", list(debug_calls) if debug_calls is not None else [])
    section_name = str(key[0]) if key else "scoring:unknown"
    stored["_section_timings"] = [
        *list(stored.get("_section_timings") or []),
        *(list(section_timings) if section_timings is not None else []),
        {"section": section_name, "time_ms": elapsed_ms},
    ]
    with _analytics_cache_lock:
        _analytics_cache[key] = (_time.monotonic(), stored)
    return stored


def _store_and_finalize_cached(
    key: tuple,
    value: dict,
    *,
    elapsed_ms: float = 0.0,
    section_timings: list[dict[str, Any]] | None = None,
    debug_queries: list[dict[str, Any]] | None = None,
    debug_calls: list[dict[str, Any]] | None = None,
) -> dict:
    stored = _store_cached_entry(
        key,
        value,
        elapsed_ms=elapsed_ms,
        section_timings=section_timings,
        debug_queries=debug_queries,
        debug_calls=debug_calls,
    )
    finalized = _finalize_cached(stored, is_cached=False)
    return finalized if isinstance(finalized, dict) else stored


def _get_fresh_cached_entry(key: tuple) -> dict | None:
    with _analytics_cache_lock:
        entry = _analytics_cache.get(key)
        if entry and (_time.monotonic() - entry[0]) < _ANALYTICS_TTL_SEC:
            return entry[1] if isinstance(entry[1], dict) else None
    return None


def _get_fresh_cached(key: tuple) -> dict | None:
    entry = _get_fresh_cached_entry(key)
    if entry is None:
        return None
    val = _finalize_cached(entry, is_cached=True)
    return val if isinstance(val, dict) else None


def _load_evaluation_pair(service_id: str) -> tuple[dict, dict, list[dict[str, Any]]]:
    """Load overall and per-reason evaluations while sharing label reads and CH reconstruction."""
    import backend.scoring as _labels
    from backend.config import load_config
    from backend.core.metadata import pg_pool
    from backend.utils.telemetry import _CALLS as _telemetry_calls
    from backend.utils.telemetry import get_queries

    (n_good, n_bad, n_neutral), counts_timing = _timed_call(
        "scoring-eval:label-counts", lambda: _label_counts(service_id)
    )
    k_eval = ("scoring-evaluation", service_id, n_good, n_bad, n_neutral)
    k_reason = ("scoring-evaluation-per-reason", service_id, n_good, n_bad, n_neutral)

    cached_eval = _get_fresh_cached_entry(k_eval)
    cached_reason = _get_fresh_cached_entry(k_reason)
    if cached_eval is not None and cached_reason is not None:
        eval_val = _finalize_cached(cached_eval, is_cached=True)
        reason_val = _finalize_cached(cached_reason, is_cached=True)
        return (
            eval_val if isinstance(eval_val, dict) else cached_eval,
            reason_val if isinstance(reason_val, dict) else cached_reason,
            [counts_timing],
        )

    def _build_pair() -> tuple[dict, dict, bool, bool, list[dict[str, Any]]]:
        raw_eval = _get_fresh_cached_entry(k_eval)
        raw_reason = _get_fresh_cached_entry(k_reason)
        need_eval = raw_eval is None
        need_reason = raw_reason is None
        pair_timings: list[dict[str, Any]] = [counts_timing]
        if not need_eval and not need_reason:
            return raw_eval, raw_reason, False, False, pair_timings  # type: ignore[return-value]

        q_start, c_start = len(get_queries()), len(_telemetry_calls.get() or [])
        pair_t0 = _time.perf_counter()

        if n_good < _MIN_LABELS_PER_CLASS or n_bad < _MIN_LABELS_PER_CLASS:
            if need_eval:
                matrix_version = ((load_config(service_id) or {}).get("scoring") or {}).get("matrix_version") or (
                    "unknown"
                )
                min_check = _check_min_samples(n_good, n_bad, n_neutral=n_neutral, matrix_version=matrix_version) or {}
                raw_eval = _store_cached_entry(k_eval, min_check, elapsed_ms=0.0, section_timings=[counts_timing])
            if need_reason:
                min_reason = {
                    "has_min_samples_overall": False,
                    "min_per_class": _MIN_LABELS_PER_CLASS,
                    "n_good": n_good,
                    "n_bad": n_bad,
                    "buckets": [],
                }
                raw_reason = _store_cached_entry(k_reason, min_reason, elapsed_ms=0.0, section_timings=[counts_timing])
            return raw_eval, raw_reason, need_eval, need_reason, pair_timings  # type: ignore[return-value]

        matrix_version = (
            ((load_config(service_id) or {}).get("scoring") or {}).get("matrix_version") or "unknown"
            if need_eval
            else "unknown"
        )
        matrix: dict | None = None
        matrix_timing: dict[str, Any] | None = None
        label_rows: list[dict] = []
        list_timing: dict[str, Any] | None = None
        labeled_sessions: list[tuple[dict, str]] = []
        reconstruct_timing: dict[str, Any] | None = None

        if need_eval and need_reason:

            def _run_matrix() -> tuple[dict | None, dict[str, Any]]:
                try:
                    return _timed_call("scoring-eval:load-matrix", lambda: _load_matrix(service_id))
                finally:
                    pg_pool.release_thread_connection()

            with ThreadPoolExecutor(max_workers=1) as pool:
                matrix_fut = pool.submit(contextvars.copy_context().run, _run_matrix)
                label_rows, list_timing = _timed_call(
                    "scoring-eval:list-labels", lambda: _labels.list_labels(service_id)
                )
                labeled_sessions, reconstruct_timing = _timed_call(
                    "scoring-eval:reconstruct", lambda: _reconstruct_labeled_sessions(service_id, label_rows)
                )
                matrix, matrix_timing = matrix_fut.result()
        elif need_eval:
            matrix, matrix_timing = _timed_call("scoring-eval:load-matrix", lambda: _load_matrix(service_id))
            if matrix is not None:
                label_rows, list_timing = _timed_call(
                    "scoring-eval:list-labels", lambda: _labels.list_labels(service_id)
                )
                labeled_sessions, reconstruct_timing = _timed_call(
                    "scoring-eval:reconstruct", lambda: _reconstruct_labeled_sessions(service_id, label_rows)
                )
        else:
            label_rows, list_timing = _timed_call("scoring-eval:list-labels", lambda: _labels.list_labels(service_id))
            labeled_sessions, reconstruct_timing = _timed_call(
                "scoring-eval:reconstruct", lambda: _reconstruct_labeled_sessions(service_id, label_rows)
            )

        if matrix_timing is not None:
            pair_timings.append(matrix_timing)
        if list_timing is not None:
            pair_timings.append(list_timing)
        if reconstruct_timing is not None:
            pair_timings.append(reconstruct_timing)

        queries_after, calls_after = get_queries(), _telemetry_calls.get() or []
        added_queries = list(queries_after[q_start:] if len(queries_after) >= q_start else queries_after)
        added_calls = list(calls_after[c_start:] if len(calls_after) >= c_start else calls_after)

        if need_eval:
            eval_payload, compute_eval_timing = _timed_call(
                "scoring-eval:compute-overall",
                lambda: _build_evaluation_result(
                    n_good, n_bad, n_neutral, matrix, matrix_version, label_rows, labeled_sessions
                ),
            )
            pair_timings.append(compute_eval_timing)
            eval_timings = [
                counts_timing,
                *(t for t in (matrix_timing, list_timing, reconstruct_timing) if t is not None),
                compute_eval_timing,
            ]
            raw_eval = _store_cached_entry(
                k_eval,
                eval_payload,
                elapsed_ms=round((_time.perf_counter() - pair_t0) * 1000, 2),
                section_timings=eval_timings,
                debug_queries=added_queries,
                debug_calls=added_calls,
            )

        if need_reason:
            reason_payload, compute_reason_timing = _timed_call(
                "scoring-eval:compute-per-reason",
                lambda: _build_per_reason_result(n_good, n_bad, labeled_sessions),
            )
            pair_timings.append(compute_reason_timing)
            reason_timings = [
                counts_timing,
                *(t for t in (list_timing, reconstruct_timing) if t is not None),
                compute_reason_timing,
            ]
            raw_reason = _store_cached_entry(
                k_reason,
                reason_payload,
                elapsed_ms=round((_time.perf_counter() - pair_t0) * 1000, 2),
                section_timings=reason_timings,
                debug_queries=added_queries,
                debug_calls=added_calls,
            )

        return raw_eval, raw_reason, need_eval, need_reason, pair_timings  # type: ignore[return-value]

    (raw_eval, raw_reason, eval_built, reason_built, pair_timings), is_leader = coalesce(
        f"scoring_eval_pair:{service_id}:{n_good}:{n_bad}:{n_neutral}", _build_pair
    )
    eval_val = _finalize_cached(raw_eval, is_cached=not (is_leader and eval_built))
    reason_val = _finalize_cached(raw_reason, is_cached=not (is_leader and reason_built))
    return (
        eval_val if isinstance(eval_val, dict) else raw_eval,
        reason_val if isinstance(reason_val, dict) else raw_reason,
        pair_timings,
    )


_THRESHOLD_BINS = 102
_THRESHOLD_SCORE_BIN_SQL = (
    "multiIf(isNaN(max_score), -2, max_score >= 100, 100, max_score < 0, -1, toInt32(floor(max_score))) AS score_bin"
)


def _threshold_total_cache_key(service_id: str, sh: int, win_disc: str | None, rt: str) -> tuple:
    return ("threshold-preview-hist", service_id, sh, win_disc, rt)


def _health_row_proves_no_scored_sids(row: dict[str, Any]) -> bool:
    if "scored_rows" not in row:
        return False
    if int(row.get("scored_rows") or 0) == 0:
        return True
    return "distinct_sids" in row and int(row.get("distinct_sids") or 0) == 0


def _has_empty_scoring_health(service_id: str, sh: int, win_disc: str | None, rt: str) -> bool:
    for is_analyst in (False, True):
        entry = _get_fresh_cached_entry(("scoring-health", service_id, sh, win_disc, is_analyst, rt))
        if entry is not None and _health_row_proves_no_scored_sids(entry):
            return True
    return False


def _empty_threshold_total_hist() -> dict[str, Any]:
    return {"total_bins": [0] * _THRESHOLD_BINS, "nan_total": 0}


def _empty_threshold_label_hist() -> dict[str, Any]:
    return {"good_bins": [0] * _THRESHOLD_BINS, "bad_bins": [0] * _THRESHOLD_BINS}


def _is_empty_threshold_total(entry: dict[str, Any]) -> bool:
    return sum(entry["total_bins"]) == 0 and int(entry.get("nan_total") or 0) == 0


def _label_sid_conditions(labeled_pairs: list[tuple[str, str]]) -> tuple[str, str, dict[str, str]]:
    params: dict[str, str] = {}
    good_placeholders: list[str] = []
    bad_placeholders: list[str] = []
    for idx, (raw_sid, lbl) in enumerate(labeled_pairs):
        if lbl == "good":
            key = f"good_sid_{idx}"
            params[key] = str(raw_sid)
            good_placeholders.append(f"{{{key}:String}}")
        elif lbl == "bad":
            key = f"bad_sid_{idx}"
            params[key] = str(raw_sid)
            bad_placeholders.append(f"{{{key}:String}}")
    good_cond = f"edge_sid IN ({', '.join(good_placeholders)})" if good_placeholders else "0 = 1"
    bad_cond = f"edge_sid IN ({', '.join(bad_placeholders)})" if bad_placeholders else "0 = 1"
    return good_cond, bad_cond, params


def _fetch_threshold_hist(
    service_id: str,
    src: str,
    ts_pred: str,
    labeled_pairs: list[tuple[str, str]],
    *,
    labels_only: bool = False,
) -> dict[str, Any]:
    is_v2 = f" FROM {REQUEST_FACTS_V2_TABLE} " in src
    score_present = "isNotNull(`_cf_edge_score`)" if is_v2 else "custom_fields['edge_score'] != ''"
    sid_col = "`_cf_edge_sid`" if is_v2 else "custom_fields['edge_sid']"
    if labels_only:
        if not labeled_pairs:
            return {"good_bins": [0] * _THRESHOLD_BINS, "bad_bins": [0] * _THRESHOLD_BINS}
        good_cond, bad_cond, params = _label_sid_conditions(labeled_pairs)
        if not params:
            return {"good_bins": [0] * _THRESHOLD_BINS, "bad_bins": [0] * _THRESHOLD_BINS}
        sids_in = ", ".join(f"{{{k}:String}}" for k in params)
        filtered_src = _with_src_prewhere(src, score_present, f"{sid_col} IN ({sids_in})")
        sql = f"""
            SELECT
                {_THRESHOLD_SCORE_BIN_SQL},
                countIf({good_cond}) AS good_cnt,
                countIf({bad_cond}) AS bad_cnt
            FROM (
                SELECT edge_sid, max(edge_score) AS max_score
                FROM {filtered_src}
                WHERE edge_score IS NOT NULL
                  AND edge_sid IN ({sids_in})
                  AND {ts_pred}
                GROUP BY edge_sid
            )
            GROUP BY score_bin
        """
        rows = query_logs(service_id, sql, params)
        good_bins = [0] * _THRESHOLD_BINS
        bad_bins = [0] * _THRESHOLD_BINS
        for r in rows:
            raw_bin = _finite_int_or_none(r.get("score_bin"))
            if raw_bin is None or raw_bin == -2:
                continue
            idx = max(0, min(_THRESHOLD_BINS - 1, raw_bin + 1))
            good_bins[idx] += int(r.get("good_cnt") or 0)
            bad_bins[idx] += int(r.get("bad_cnt") or 0)
        return {"good_bins": good_bins, "bad_bins": bad_bins}

    filtered_src = _with_src_prewhere(src, score_present, f"{sid_col} != ''")
    if labeled_pairs:
        good_cond, bad_cond, params = _label_sid_conditions(labeled_pairs)
        sql = f"""
            SELECT
                {_THRESHOLD_SCORE_BIN_SQL},
                count() AS cnt,
                countIf({good_cond}) AS good_cnt,
                countIf({bad_cond}) AS bad_cnt
            FROM (
                SELECT edge_sid, max(edge_score) AS max_score
                FROM {filtered_src}
                WHERE edge_score IS NOT NULL
                  AND edge_sid != ''
                  AND {ts_pred}
                GROUP BY edge_sid
            )
            GROUP BY score_bin
        """
    else:
        params = {}
        sql = f"""
            SELECT
                {_THRESHOLD_SCORE_BIN_SQL},
                count() AS cnt
            FROM (
                SELECT edge_sid, max(edge_score) AS max_score
                FROM {filtered_src}
                WHERE edge_score IS NOT NULL
                  AND edge_sid != ''
                  AND {ts_pred}
                GROUP BY edge_sid
            )
            GROUP BY score_bin
        """
    rows = query_logs(service_id, sql, params)
    total_bins = [0] * _THRESHOLD_BINS
    nan_total = 0
    good_bins = [0] * _THRESHOLD_BINS
    bad_bins = [0] * _THRESHOLD_BINS
    for r in rows:
        raw_bin = _finite_int_or_none(r.get("score_bin"))
        cnt = int(r.get("cnt") or 0)
        if raw_bin is None or raw_bin == -2:
            nan_total += cnt
            continue
        idx = max(0, min(_THRESHOLD_BINS - 1, raw_bin + 1))
        total_bins[idx] += cnt
        if labeled_pairs:
            good_bins[idx] += int(r.get("good_cnt") or 0)
            bad_bins[idx] += int(r.get("bad_cnt") or 0)
    out: dict[str, Any] = {"total_bins": total_bins, "nan_total": nan_total}
    if labeled_pairs:
        out["good_bins"] = good_bins
        out["bad_bins"] = bad_bins
    return out


def _slice_threshold_hist(
    total_bins: list[int],
    nan_total: int,
    good_bins: list[int] | None,
    bad_bins: list[int] | None,
    threshold: int,
) -> dict[str, int]:
    t = max(0, min(100, int(threshold)))
    cutoff = t + 1
    total = sum(total_bins) + int(nan_total or 0)
    flagged_total = sum(total_bins[cutoff:])
    if good_bins is None or bad_bins is None:
        return {"total": total, "flagged_total": flagged_total}
    return {
        "total": total,
        "flagged_total": flagged_total,
        "flagged_good": sum(good_bins[cutoff:]),
        "flagged_bad": sum(bad_bins[cutoff:]),
        "passed_good": sum(good_bins[:cutoff]),
        "passed_bad": sum(bad_bins[:cutoff]),
    }


def _threshold_preview_counts(
    service_id: str, src: str, ts_pred: str, threshold: int, labeled_pairs: list[tuple[str, str]]
) -> dict:
    hist = _fetch_threshold_hist(service_id, src, ts_pred, labeled_pairs)
    return _slice_threshold_hist(
        hist["total_bins"],
        hist["nan_total"],
        hist.get("good_bins"),
        hist.get("bad_bins"),
        threshold,
    )


@router.get(
    "/{service_id}/scoring/analytics", response_model=ScoringAnalyticsResponse, response_model_exclude_unset=True
)
def scoring_analytics_composite(
    request: Request,
    service_id: str = Path(..., description="Logging service ID"),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Composite of the analytics endpoints into a single round-trip."""
    _enforce_scoring_service_scope(request, service_id)
    _table_columns(service_id)
    sh = int(since_hours)
    anchor_kw: dict[str, str] = {}
    if isinstance(end_time, str):
        anchor_kw["end_time"] = end_time
    if isinstance(clamp_end, str):
        anchor_kw["clamp_end"] = clamp_end
    tasks: dict[str, Callable[[], Any]] = {
        "top_flagged": lambda: scoring_top_flagged(
            request=request, service_id=service_id, since_hours=sh, limit=200, **anchor_kw
        ),
        "score_distribution": lambda: scoring_score_distribution(
            request=request, service_id=service_id, since_hours=sh, **anchor_kw
        ),
        "compliance_breakdown": lambda: scoring_compliance_breakdown(
            request=request, service_id=service_id, since_hours=sh, **anchor_kw
        ),
        "latency_timeseries": lambda: scoring_latency_timeseries(
            request=request, service_id=service_id, since_hours=sh, **anchor_kw
        ),
        "health": lambda: scoring_health(request=request, service_id=service_id, since_hours=sh, **anchor_kw),
    }
    is_analyst = _is_analyst_request(request)
    unpatched_eval = (
        scoring_evaluation is _ORIG_EVALUATION and scoring_evaluation_per_reason is _ORIG_EVALUATION_PER_REASON
    )
    if not is_analyst:
        if unpatched_eval:
            tasks["evaluation_pair"] = lambda: _load_evaluation_pair(service_id)
        else:
            tasks["evaluation"] = lambda: scoring_evaluation(request=request, service_id=service_id)
            tasks["evaluation_per_reason"] = lambda: scoring_evaluation_per_reason(service_id=service_id)

    def _run_isolated(fn):
        from backend.utils.telemetry import get_queries
        from backend.utils.telemetry.metrics import _QUERIES

        ctx = contextvars.copy_context()

        def _inner():
            _QUERIES.set([])
            t_start = _time.perf_counter()
            val = fn()
            return val, round((_time.perf_counter() - t_start) * 1000, 2), list(get_queries())

        return ctx.run(_inner)

    def _run_task(fn):
        from backend.core.metadata import pg_pool

        try:
            return _run_isolated(fn)
        finally:
            pg_pool.release_thread_connection()

    def _record_parent_queries(items: list[dict[str, Any]]) -> None:
        if not items:
            return
        from backend.utils.telemetry import get_queries

        get_queries().extend(items)

    unpatched_agg = (
        scoring_score_distribution is _ORIG_SCORE_DISTRIBUTION
        and scoring_compliance_breakdown is _ORIG_COMPLIANCE_BREAKDOWN
        and scoring_latency_timeseries is _ORIG_LATENCY_TIMESERIES
        and scoring_health is _ORIG_HEALTH
    )
    if unpatched_agg:
        src, cols, ts_pred, win_disc = _prepare_scoring_query(request, service_id, sh, **anchor_kw)
        rt = request_facts_read_table()
        k_top = ("top-flagged", service_id, sh, 200, win_disc, rt)
        k_dist = ("score-distribution", service_id, sh, win_disc, rt)
        k_comp = ("compliance-breakdown", service_id, sh, win_disc, rt)
        k_lat = ("latency-timeseries", service_id, sh, win_disc, rt)
        k_health = ("scoring-health", service_id, sh, win_disc, is_analyst, rt)
        cached_top = _get_fresh_cached(k_top)
        cached_dist = _get_fresh_cached(k_dist)
        cached_comp = _get_fresh_cached(k_comp)
        cached_lat = _get_fresh_cached(k_lat)
        cached_health = _get_fresh_cached(k_health)
        uncached_agg = sum(1 for c in (cached_dist, cached_comp, cached_lat, cached_health) if c is None)
        if uncached_agg >= 2 or (uncached_agg == 1 and cached_top is None):
            has_rtt, has_exec = "edge_score_rtt_us" in cols, "edge_score_exec_us" in cols
            bucket = "minute" if sh <= 1 else "hour"
            need_lat_health = cached_lat is None or cached_health is None
            need_health_reasons = cached_health is None
            agg_tasks: dict[str, Any] = {
                "agg": lambda: _composite_aggregates_rows(
                    service_id,
                    src,
                    ts_pred,
                    bucket,
                    has_rtt,
                    has_exec,
                    need_dist=cached_dist is None,
                    need_comp=cached_comp is None,
                    need_lat_health=need_lat_health,
                    need_reasons=need_health_reasons,
                ),
            }
            if not is_analyst:
                agg_tasks["l2_enforce"] = lambda: l2_enforce_readiness_block(service_id)
                if unpatched_eval:
                    agg_tasks["evaluation_pair"] = lambda: _load_evaluation_pair(service_id)
                else:
                    agg_tasks["evaluation"] = lambda: scoring_evaluation(request=request, service_id=service_id)
                    agg_tasks["evaluation_per_reason"] = lambda: scoring_evaluation_per_reason(service_id=service_id)

            t0 = _time.perf_counter()
            composite_timings: list[dict[str, Any]] = []
            collected_queries: list[dict[str, Any]] = []
            comp_inflight_key = (service_id, sh, win_disc, rt) if need_lat_health else None
            comp_ev: threading.Event | None = None
            comp_owns_ev = False
            if comp_inflight_key is not None:
                with _analytics_cache_lock:
                    existing_ev = _composite_inflight.get(comp_inflight_key)
                    if existing_ev is None:
                        comp_ev = threading.Event()
                        _composite_inflight[comp_inflight_key] = comp_ev
                        comp_owns_ev = True
            try:
                with ThreadPoolExecutor(max_workers=len(agg_tasks)) as pool:
                    futs = {k: pool.submit(_run_task, fn) for k, fn in agg_tasks.items()}
                    agg_rows, agg_ms, agg_queries = futs["agg"].result()
                    _record_parent_queries(agg_queries)
                    collected_queries.extend(agg_queries)
                    composite_timings.append({"section": "agg", "time_ms": agg_ms})
                    eval_res: dict | None = None
                    eval_reason_res: dict | None = None
                    if "evaluation_pair" in futs:
                        (eval_res, eval_reason_res, eval_timings), eval_pair_ms, eval_queries = futs[
                            "evaluation_pair"
                        ].result()
                        _record_parent_queries(eval_queries)
                        collected_queries.extend(eval_queries)
                        composite_timings.extend(eval_timings)
                        composite_timings.append({"section": "evaluation_pair", "time_ms": eval_pair_ms})
                    else:
                        if "evaluation" in futs:
                            eval_res, eval_ms, eval_queries = futs["evaluation"].result()
                            _record_parent_queries(eval_queries)
                            collected_queries.extend(eval_queries)
                            composite_timings.append({"section": "evaluation", "time_ms": eval_ms})
                        if "evaluation_per_reason" in futs:
                            eval_reason_res, eval_reason_ms, eval_reason_queries = futs[
                                "evaluation_per_reason"
                            ].result()
                            _record_parent_queries(eval_reason_queries)
                            collected_queries.extend(eval_reason_queries)
                            composite_timings.append({"section": "evaluation_per_reason", "time_ms": eval_reason_ms})
                    l2_res: dict | None = None
                    if "l2_enforce" in futs:
                        l2_res, l2_ms, l2_queries = futs["l2_enforce"].result()
                        _record_parent_queries(l2_queries)
                        collected_queries.extend(l2_queries)
                        composite_timings.append({"section": "l2_enforce", "time_ms": l2_ms})

                dist_rows: list[dict] = []
                comp_rows: list[dict] = []
                lat_rows: list[dict] = []
                health_row: dict = {}
                for r in agg_rows:
                    g_dist = int(r.get("g_dist") if r.get("g_dist") is not None else 1)
                    g_comp = int(r.get("g_comp") if r.get("g_comp") is not None else 1)
                    g_lat = int(r.get("g_lat") if r.get("g_lat") is not None else 1)
                    if g_dist == 0:
                        cnt = int(r.get("dist_count") or 0)
                        if cnt > 0:
                            dist_rows.append({"hour": r.get("hour"), "bucket": r.get("bucket"), "count": cnt})
                    elif g_comp == 0:
                        cnt = int(r.get("comp_count") or 0)
                        comp_val = r.get("compliance")
                        if cnt > 0 and comp_val:
                            comp_rows.append({"hour": r.get("hour"), "compliance": comp_val, "count": cnt})
                    elif g_lat == 0:
                        t_cnt = int(r.get("total_count") or 0)
                        if t_cnt > 0:
                            lat_entry: dict[str, Any] = {
                                "hour": r.get("lat_bucket") if "lat_bucket" in r else r.get("hour"),
                                "scored_count": int(r.get("scored_count") or 0),
                                "fail_open_count": int(r.get("fail_open_count") or 0),
                                "total_count": t_cnt,
                            }
                            if has_rtt:
                                lat_entry["rtt_p50_us"] = (
                                    r.get("lat_rtt_p50_us") if "lat_rtt_p50_us" in r else r.get("rtt_p50_us")
                                )
                                lat_entry["rtt_p95_us"] = (
                                    r.get("lat_rtt_p95_us") if "lat_rtt_p95_us" in r else r.get("rtt_p95_us")
                                )
                                lat_entry["rtt_p99_us"] = (
                                    r.get("lat_rtt_p99_us") if "lat_rtt_p99_us" in r else r.get("rtt_p99_us")
                                )
                            if has_exec:
                                lat_entry["exec_p50_us"] = (
                                    r.get("lat_exec_p50_us") if "lat_exec_p50_us" in r else r.get("exec_p50_us")
                                )
                                lat_entry["exec_p95_us"] = (
                                    r.get("lat_exec_p95_us") if "lat_exec_p95_us" in r else r.get("exec_p95_us")
                                )
                            lat_rows.append(lat_entry)
                    else:
                        health_row = dict(r)

                raw_reason_map = health_row.pop("reason_map", None)
                if (
                    need_health_reasons
                    and "top_reasons" not in health_row
                    and int(health_row.get("scored_rows") or 0) > 0
                ):
                    _apply_reason_rows(health_row, _reason_rows_from_map(raw_reason_map))

                elapsed_ms = round((_time.perf_counter() - t0) * 1000, 2)
                # Zero scored rows or zero non-empty scored edge_sids guarantees an empty 102-bin histogram.
                if need_lat_health and (not agg_rows or _health_row_proves_no_scored_sids(health_row)):
                    k_total = _threshold_total_cache_key(service_id, sh, win_disc, rt)
                    if _get_fresh_cached_entry(k_total) is None:
                        _store_cached_entry(
                            k_total,
                            _empty_threshold_total_hist(),
                            elapsed_ms=elapsed_ms,
                            debug_queries=[],
                            debug_calls=[],
                        )
            finally:
                if comp_owns_ev and comp_inflight_key is not None and comp_ev is not None:
                    with _analytics_cache_lock:
                        if _composite_inflight.get(comp_inflight_key) is comp_ev:
                            _composite_inflight.pop(comp_inflight_key, None)
                    comp_ev.set()
            # Run top-flagged after agg finishes so Q1 never competes for CH threads,
            # and skip Q1 entirely when agg proves there are zero scored rows.
            if cached_top is not None:
                top_flagged_res = _apply_top_flagged_pii_mask(request, cached_top)
            elif (
                scoring_top_flagged is _ORIG_TOP_FLAGGED
                and need_lat_health
                and int(health_row.get("scored_rows") or 0) == 0
            ):
                top_flagged_res = _store_and_finalize_cached(
                    k_top,
                    {"rows": [], "since_hours": sh},
                    elapsed_ms=elapsed_ms,
                    debug_queries=[],
                )
                composite_timings.append({"section": "top_flagged", "time_ms": 0.0})
            else:
                top_flagged_res, top_flagged_ms, top_queries = _run_isolated(
                    lambda: scoring_top_flagged(
                        request=request, service_id=service_id, since_hours=sh, limit=200, **anchor_kw
                    )
                )
                _record_parent_queries(top_queries)
                collected_queries.extend(top_queries)
                composite_timings.append({"section": "top_flagged", "time_ms": top_flagged_ms})

            dist_rows.sort(key=lambda x: (str(x.get("hour") or ""), str(x.get("bucket") or "")))
            comp_rows.sort(key=lambda x: (str(x.get("hour") or ""), str(x.get("compliance") or "")))
            lat_rows.sort(key=lambda x: str(x.get("hour") or ""))

            out: dict[str, Any] = {
                "top_flagged": top_flagged_res,
                "score_distribution": cached_dist
                if cached_dist is not None
                else _store_and_finalize_cached(
                    k_dist,
                    {"rows": _isoformat_ts(dist_rows, "hour"), "since_hours": sh},
                    elapsed_ms=elapsed_ms,
                    debug_queries=agg_queries,
                ),
                "compliance_breakdown": cached_comp
                if cached_comp is not None
                else _store_and_finalize_cached(
                    k_comp,
                    {"rows": _isoformat_ts(comp_rows, "hour"), "since_hours": sh},
                    elapsed_ms=elapsed_ms,
                    debug_queries=agg_queries,
                ),
                "latency_timeseries": cached_lat
                if cached_lat is not None
                else _store_and_finalize_cached(
                    k_lat,
                    {
                        "rows": _isoformat_ts(lat_rows, "hour"),
                        "since_hours": sh,
                        "has_latency": has_rtt or has_exec,
                        "granularity": bucket,
                    },
                    elapsed_ms=elapsed_ms,
                    debug_queries=agg_queries,
                ),
                "health": cached_health
                if cached_health is not None
                else _store_and_finalize_cached(
                    k_health,
                    _build_scoring_health_payload(sh, has_rtt, has_exec, health_row, l2_res),
                    elapsed_ms=elapsed_ms,
                    debug_queries=agg_queries,
                ),
                "_section_timings": composite_timings,
            }
            if eval_res is not None:
                out["evaluation"] = eval_res
            if eval_reason_res is not None:
                out["evaluation_per_reason"] = eval_reason_res
            _promote_debug_queries(out, collected_queries)
            return out

    result: dict = {}
    fallback_timings: list[dict[str, Any]] = []
    fallback_queries: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, len(tasks))) as pool:
        futs = {k: pool.submit(_run_task, fn) for k, fn in tasks.items()}
        for k, fut in futs.items():
            val, task_ms, task_queries = fut.result()
            _record_parent_queries(task_queries)
            fallback_queries.extend(task_queries)
            if k == "evaluation_pair":
                eval_res, eval_reason_res, eval_timings = val
                result["evaluation"] = eval_res
                result["evaluation_per_reason"] = eval_reason_res
                fallback_timings.extend(eval_timings)
            else:
                result[k] = val
            fallback_timings.append({"section": k, "time_ms": task_ms})
    result["_section_timings"] = fallback_timings
    _promote_debug_queries(result, fallback_queries)
    return result


@router.get("/{service_id}/scoring/labels", response_model=ScoringLabelsListResponse, response_model_exclude_unset=True)
def scoring_labels_list(
    request: Request,
    service_id: str = Path(..., description="Logging service ID"),
    limit: int = Query(default=500, ge=1, le=10000),
) -> dict:
    """Return all session labels for a service, most recent first."""
    import backend.scoring as _labels

    _enforce_scoring_service_scope(request, service_id)
    rows = _labels.list_labels(service_id, limit=limit)
    if _is_analyst_request(request):
        rows = [_project_label_for_analyst(r) for r in rows]
    return {"labels": rows, "counts": _labels.counts_by_label(service_id)}


@router.post("/{service_id}/scoring/labels", response_model=ScoringLabelRow, response_model_exclude_unset=True)
def scoring_labels_create(
    body: ScoringLabelCreate,
    request: Request,
    service_id: str = Path(..., description="Logging service ID"),
) -> dict:
    """Create or update a label. Upserts on (service_id, sid)."""
    import backend.scoring as _labels

    require_service_in_scope(request, service_id)
    _strip_pii_fields_for_analyst(request, body)
    clean_sid = body.sid.strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", clean_sid):
        raise HTTPException(
            status_code=400,
            detail=make_error(
                "invalid_label", "Session id must be 1-64 alphanumeric, underscore, or hyphen characters"
            ),
        )
    try:
        row = _labels.save_label(
            service_id,
            sid=clean_sid,
            label=body.label.strip(),
            notes=body.notes,
            flagged_by=body.flagged_by,
            sample_ip=body.sample_ip,
            sample_ua=body.sample_ua,
            sample_url=body.sample_url,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=make_error("invalid_label", str(e)))
    return _finalize_label_write(request, service_id, row)


@router.patch(
    "/{service_id}/scoring/labels/{label_id}", response_model=ScoringLabelRow, response_model_exclude_unset=True
)
def scoring_labels_update(
    body: ScoringLabelUpdate,
    request: Request,
    service_id: str = Path(...),
    label_id: str = Path(...),
) -> dict:
    import backend.scoring as _labels

    _enforce_scoring_service_scope(request, service_id)
    _strip_pii_fields_for_analyst(request, body)
    try:
        row = _labels.update_label(service_id, label_id, label=body.label, notes=body.notes)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=make_error("invalid_label", str(e)))
    if not row:
        raise HTTPException(status_code=404, detail=not_found("label_not_found"))
    return _finalize_label_write(request, service_id, row)


@router.delete(
    "/{service_id}/scoring/labels/{label_id}",
    response_model=ScoringLabelDeleteResponse,
    response_model_exclude_unset=True,
)
def scoring_labels_delete(request: Request, service_id: str = Path(...), label_id: str = Path(...)) -> dict:
    """Delete a session label (gated on the caller's service scope)."""
    import backend.scoring as _labels

    require_service_in_scope(request, service_id)
    result = _labels.delete_label(service_id, label_id)
    _bust_analytics_cache(service_id)
    return result


def _apply_top_flagged_pii_mask(request: Request, out: dict) -> dict:
    analyst_session = getattr(getattr(request, "state", None), "analyst_session", None)
    if mask_ips_for(analyst_session):
        from backend.core.share_db import apply_pii_policy

        out = apply_pii_policy(out, {"mask_ips": True})
        scrubbed = _scrub_string_leaves(out)
        if isinstance(scrubbed, dict):
            out = scrubbed
    return out


@router.get(
    "/{service_id}/scoring/top-flagged", response_model=ScoringTopFlaggedResponse, response_model_exclude_unset=True
)
def scoring_top_flagged(
    request: Request,
    service_id: str = Path(...),
    since_hours: int = Query(default=24, ge=1, le=168),
    limit: int = Query(default=50, ge=1, le=500),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Recent rows with non-null edge_score, sorted by score DESC."""
    src, _cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    out = _cached_scoring_rows(
        ("top-flagged", service_id, since_hours, limit, win_disc, request_facts_read_table()),
        since_hours,
        lambda: _top_flagged_rows(service_id, src, ts_pred, limit),
        ts_field="timestamp",
    )
    return _apply_top_flagged_pii_mask(request, out)


_ORIG_TOP_FLAGGED = scoring_top_flagged


@router.get(
    "/{service_id}/scoring/score-distribution",
    response_model=ScoringScoreDistributionResponse,
    response_model_exclude_unset=True,
)
def scoring_score_distribution(
    request: Request,
    service_id: str = Path(...),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Hourly buckets × score buckets (0, 25, 50, 75, 100)."""
    src, _cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    return _cached_scoring_rows(
        ("score-distribution", service_id, since_hours, win_disc, request_facts_read_table()),
        since_hours,
        lambda: _score_distribution_rows(service_id, src, ts_pred),
    )


@router.get(
    "/{service_id}/scoring/compliance-breakdown",
    response_model=ScoringComplianceBreakdownResponse,
    response_model_exclude_unset=True,
)
def scoring_compliance_breakdown(
    request: Request,
    service_id: str = Path(...),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Hourly count grouped by edge_cookie_compliance."""
    src, _cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    return _cached_scoring_rows(
        ("compliance-breakdown", service_id, since_hours, win_disc, request_facts_read_table()),
        since_hours,
        lambda: _compliance_breakdown_rows(service_id, src, ts_pred),
    )


@router.get(
    "/{service_id}/scoring/latency-timeseries",
    response_model=ScoringLatencyTimeseriesResponse,
    response_model_exclude_unset=True,
)
def scoring_latency_timeseries(
    request: Request,
    service_id: str = Path(...),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Time-series of scorer latency + fail-open errors (minute buckets for <=1h, hourly otherwise)."""
    src, cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    has_rtt, has_exec = "edge_score_rtt_us" in cols, "edge_score_exec_us" in cols
    bucket = "minute" if int(since_hours) <= 1 else "hour"
    return _cached_scoring_rows(
        ("latency-timeseries", service_id, since_hours, win_disc, request_facts_read_table()),
        since_hours,
        lambda: _latency_timeseries_rows(service_id, src, ts_pred, bucket, has_rtt, has_exec),
        has_latency=has_rtt or has_exec,
        granularity=bucket,
    )


@router.get("/{service_id}/scoring/health", response_model=ScoringHealthResponse, response_model_exclude_unset=True)
def scoring_health(
    request: Request,
    service_id: str = Path(...),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """High-level scoring health snapshot for the admin dashboard."""
    src, cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    has_rtt, has_exec = "edge_score_rtt_us" in cols, "edge_score_exec_us" in cols

    is_analyst = _is_analyst_request(request)

    def _produce() -> dict:
        if is_analyst:
            row = _health_snapshot_row(service_id, src, ts_pred, has_rtt, has_exec)
            l2_enforce = None
        else:

            def _run_l2() -> dict:
                from backend.core.metadata import pg_pool

                try:
                    return l2_enforce_readiness_block(service_id)
                finally:
                    pg_pool.release_thread_connection()

            with ThreadPoolExecutor(max_workers=2) as pool:
                row_fut = pool.submit(
                    contextvars.copy_context().run, _health_snapshot_row, service_id, src, ts_pred, has_rtt, has_exec
                )
                l2_fut = pool.submit(contextvars.copy_context().run, _run_l2)
                row = row_fut.result()
                l2_enforce = l2_fut.result()
        return _build_scoring_health_payload(since_hours, has_rtt, has_exec, row, l2_enforce)

    return _cached(
        ("scoring-health", service_id, since_hours, win_disc, is_analyst, request_facts_read_table()), _produce
    )


_ORIG_SCORE_DISTRIBUTION = scoring_score_distribution
_ORIG_COMPLIANCE_BREAKDOWN = scoring_compliance_breakdown
_ORIG_LATENCY_TIMESERIES = scoring_latency_timeseries
_ORIG_HEALTH = scoring_health


@router.get(
    "/{service_id}/scoring/evaluation",
    response_model=ScoringEvaluationResponse,
    response_model_exclude_unset=True,
    dependencies=[Depends(require_admin)],
)
def scoring_evaluation(
    service_id: str = Path(...),
    request: Request = None,  # type: ignore[assignment]
) -> dict:
    """Compute the live matrix's ROC-AUC against accumulated good/bad labels."""
    import backend.scoring as _labels

    _enforce_scoring_service_scope(request, service_id)
    n_good, n_bad, n_neutral = _label_counts(service_id)

    def _produce() -> dict:
        from backend.config import load_config

        matrix_version = ((load_config(service_id) or {}).get("scoring") or {}).get("matrix_version") or "unknown"
        if (
            min_check := _check_min_samples(n_good, n_bad, n_neutral=n_neutral, matrix_version=matrix_version)
        ) is not None:
            return min_check

        def _load_matrix_timed() -> tuple[dict | None, dict[str, Any]]:
            from backend.core.metadata import pg_pool

            try:
                return _timed_call("scoring-eval:load-matrix", lambda: _load_matrix(service_id))
            finally:
                pg_pool.release_thread_connection()

        def _load_labels() -> tuple[list[dict], dict[str, Any]]:
            from backend.core.metadata import pg_pool

            try:
                return _timed_call("scoring-eval:list-labels", lambda: _labels.list_labels(service_id))
            finally:
                pg_pool.release_thread_connection()

        with ThreadPoolExecutor(max_workers=2) as pool:
            matrix_fut = pool.submit(contextvars.copy_context().run, _load_matrix_timed)
            labels_fut = pool.submit(contextvars.copy_context().run, _load_labels)
            matrix, matrix_timing = matrix_fut.result()
            if matrix is None:
                payload = _build_evaluation_result(n_good, n_bad, n_neutral, None, matrix_version, [], [])
                payload["_section_timings"] = [matrix_timing]
                return payload
            label_rows, list_timing = labels_fut.result()
        labeled_sessions, reconstruct_timing = _timed_call(
            "scoring-eval:reconstruct", lambda: _reconstruct_labeled_sessions(service_id, label_rows)
        )
        payload, compute_timing = _timed_call(
            "scoring-eval:compute-overall",
            lambda: _build_evaluation_result(
                n_good, n_bad, n_neutral, matrix, matrix_version, label_rows, labeled_sessions
            ),
        )
        payload["_section_timings"] = [matrix_timing, list_timing, reconstruct_timing, compute_timing]
        return payload

    return _cached(("scoring-evaluation", service_id, n_good, n_bad, n_neutral), _produce)


@router.get(
    "/{service_id}/scoring/curves",
    response_model=ScoringCurvesResponse,
    response_model_exclude_unset=True,
    dependencies=[Depends(require_admin)],
)
def scoring_curves(
    service_id: str = Path(...),
    request: Request = None,  # type: ignore[assignment]
) -> dict:
    """ROC + PR curve points for the operator's labeled sessions across thresholds 0..100."""
    import backend.scoring as _labels

    _enforce_scoring_service_scope(request, service_id)
    n_good, n_bad, _ = _label_counts(service_id)

    def _produce() -> dict:
        if (min_check := _check_min_samples(n_good, n_bad)) is not None:
            return min_check
        label_rows = _labels.list_labels(service_id)
        scored = [
            (int(score), label)
            for session, label in _reconstruct_labeled_sessions(service_id, label_rows)
            if label in ("good", "bad") and (score := session.get("max_edge_score")) is not None
        ]
        if not scored:
            return {
                "has_min_samples": False,
                "min_per_class": _MIN_LABELS_PER_CLASS,
                "n_good": n_good,
                "n_bad": n_bad,
                "note": "labels exist but none of their sids have landed in ClickHouse yet",
            }
        total_pos = sum(1 for _, lbl in scored if lbl == "bad")
        total_neg = sum(1 for _, lbl in scored if lbl == "good")
        roc, pr = [], []
        for t in range(100, -1, -1):
            tp = sum(1 for s, lbl in scored if lbl == "bad" and s >= t)
            fp = sum(1 for s, lbl in scored if lbl == "good" and s >= t)
            tpr = tp / total_pos if total_pos else 0.0
            fpr = fp / total_neg if total_neg else 0.0
            precision = (tp / (tp + fp)) if (tp + fp) else 1.0
            roc.append({"threshold": t, "fpr": round(fpr, 4), "tpr": round(tpr, 4)})
            pr.append({"threshold": t, "precision": round(precision, 4), "recall": round(tpr, 4)})

        def _trapz(points: list[tuple[float, float]]) -> float:
            pts = sorted(points, key=lambda p: p[0])
            return sum((pts[i][0] - pts[i - 1][0]) * (pts[i - 1][1] + pts[i][1]) / 2.0 for i in range(1, len(pts)))

        return {
            "has_min_samples": True,
            "min_per_class": _MIN_LABELS_PER_CLASS,
            "n_good": total_neg,
            "n_bad": total_pos,
            "n_labels_total": len(label_rows),
            "auc": round(float(_trapz([(p["fpr"], p["tpr"]) for p in roc])), 4),
            "average_precision": round(float(_trapz([(p["recall"], p["precision"]) for p in pr])), 4),
            "roc": roc,
            "pr": pr,
        }

    return _cached(("scoring-curves", service_id, n_good, n_bad), _produce)


@router.get(
    "/{service_id}/scoring/threshold-preview",
    response_model=ScoringThresholdPreviewResponse,
    response_model_exclude_unset=True,
)
def scoring_threshold_preview(
    request: Request,
    service_id: str = Path(...),
    threshold: int = Query(default=75, ge=0, le=100),
    since_hours: int = Query(default=24, ge=1, le=168),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Preview flagged vs passed confusion counts at a given enforcement threshold."""
    import backend.scoring as _labels
    from backend.utils.telemetry import _CALLS as _telemetry_calls
    from backend.utils.telemetry import get_queries

    src, _cols, ts_pred, win_disc = _prepare_scoring_query(
        request, service_id, since_hours, **_anchor_kwargs(end_time, clamp_end)
    )
    threshold_int = int(threshold)
    sh = int(since_hours)
    rt = request_facts_read_table()

    n_good, n_bad, _ = _label_counts(service_id)
    has_labels = n_good > 0 or n_bad > 0
    k_total = _threshold_total_cache_key(service_id, sh, win_disc, rt)
    k_label = ("threshold-preview-label-hist", service_id, sh, (n_good, n_bad), win_disc, rt)

    def _load_hist_pair() -> tuple[dict[str, Any], dict[str, Any] | None, bool, list[dict[str, Any]], list[Any]]:
        raw_total = _get_fresh_cached_entry(k_total)
        if raw_total is None and _has_empty_scoring_health(service_id, sh, win_disc, rt):
            raw_total = _store_cached_entry(
                k_total,
                _empty_threshold_total_hist(),
                elapsed_ms=0.0,
                debug_queries=[],
                debug_calls=[],
            )
        if raw_total is None:
            # Wait for an in-flight composite scan on the same window instead of running two 100M+ row scans in parallel.
            with _analytics_cache_lock:
                comp_ev = _composite_inflight.get((service_id, sh, win_disc, rt))
            if comp_ev is not None:
                comp_ev.wait(timeout=30.0)
                raw_total = _get_fresh_cached_entry(k_total)
                if raw_total is None and _has_empty_scoring_health(service_id, sh, win_disc, rt):
                    raw_total = _store_cached_entry(
                        k_total,
                        _empty_threshold_total_hist(),
                        elapsed_ms=0.0,
                        debug_queries=[],
                        debug_calls=[],
                    )
        if raw_total is not None and _is_empty_threshold_total(raw_total):
            return raw_total, (_empty_threshold_label_hist() if has_labels else None), True, [], []
        raw_label = _get_fresh_cached_entry(k_label) if has_labels else None
        if raw_total is not None and (not has_labels or raw_label is not None):
            return raw_total, raw_label, True, [], []

        q_start, c_start = len(get_queries()), len(_telemetry_calls.get() or [])
        t0 = _time.perf_counter()
        labeled_pairs: list[tuple[str, str]] = []
        if has_labels and raw_label is None:
            sid_to_label = {row["sid"]: row["label"] for row in _labels.list_labels(service_id) if row.get("sid")}
            labeled_pairs = [(s, lbl) for s, lbl in sid_to_label.items() if s]

        if raw_total is None:
            fetched = _fetch_threshold_hist(service_id, src, ts_pred, labeled_pairs)
            elapsed_ms = round((_time.perf_counter() - t0) * 1000, 2)
            queries_after, calls_after = get_queries(), _telemetry_calls.get() or []
            added_q = list(queries_after[q_start:] if len(queries_after) >= q_start else queries_after)
            added_c = list(calls_after[c_start:] if len(calls_after) >= c_start else calls_after)
            raw_total = _store_cached_entry(
                k_total,
                {"total_bins": fetched["total_bins"], "nan_total": fetched["nan_total"]},
                elapsed_ms=elapsed_ms,
                debug_queries=added_q,
                debug_calls=added_c,
            )
            if has_labels:
                if _is_empty_threshold_total(raw_total):
                    raw_label = _empty_threshold_label_hist()
                else:
                    raw_label = _store_cached_entry(
                        k_label,
                        {
                            "good_bins": fetched.get("good_bins") or [0] * _THRESHOLD_BINS,
                            "bad_bins": fetched.get("bad_bins") or [0] * _THRESHOLD_BINS,
                        },
                        elapsed_ms=elapsed_ms,
                        debug_queries=added_q,
                        debug_calls=added_c,
                    )
            return raw_total, raw_label, False, added_q, added_c

        label_fetched = _fetch_threshold_hist(service_id, src, ts_pred, labeled_pairs, labels_only=True)
        elapsed_ms = round((_time.perf_counter() - t0) * 1000, 2)
        queries_after, calls_after = get_queries(), _telemetry_calls.get() or []
        added_q = list(queries_after[q_start:] if len(queries_after) >= q_start else queries_after)
        added_c = list(calls_after[c_start:] if len(calls_after) >= c_start else calls_after)
        raw_label = _store_cached_entry(
            k_label,
            {"good_bins": label_fetched["good_bins"], "bad_bins": label_fetched["bad_bins"]},
            elapsed_ms=elapsed_ms,
            debug_queries=added_q,
            debug_calls=added_c,
        )
        return raw_total, raw_label, False, added_q, added_c

    (total_entry, label_entry, was_cached, added_q, added_c), is_leader = coalesce(
        f"threshold_preview_hist:{service_id}:{sh}:{win_disc}:{rt}:{(n_good, n_bad) if has_labels else None}",
        _load_hist_pair,
    )
    counts_row = _slice_threshold_hist(
        total_entry["total_bins"],
        int(total_entry.get("nan_total") or 0),
        label_entry["good_bins"] if label_entry is not None else None,
        label_entry["bad_bins"] if label_entry is not None else None,
        threshold_int,
    )
    total, flagged_total = int(counts_row.get("total") or 0), int(counts_row.get("flagged_total") or 0)
    passed_total = total - flagged_total
    flagged_good, flagged_bad, passed_good, passed_bad = (
        (int(counts_row.get(k) or 0) for k in ("flagged_good", "flagged_bad", "passed_good", "passed_bad"))
        if has_labels
        else (0, 0, 0, 0)
    )
    flagged_unlabeled = max(0, flagged_total - (flagged_good + flagged_bad))
    passed_unlabeled = max(0, passed_total - (passed_good + passed_bad))
    flagged_labeled, all_labeled_bad = flagged_good + flagged_bad, flagged_bad + passed_bad
    payload: dict[str, Any] = {
        "threshold": threshold_int,
        "since_hours": since_hours,
        "total_scored_sessions": total,
        "flagged": {
            "total": flagged_labeled + flagged_unlabeled,
            "good": flagged_good,
            "bad": flagged_bad,
            "unlabeled": flagged_unlabeled,
        },
        "passed": {"good": passed_good, "bad": passed_bad, "unlabeled": passed_unlabeled},
        "precision": round(flagged_bad / flagged_labeled, 4) if flagged_labeled else None,
        "recall": round(flagged_bad / all_labeled_bad, 4) if all_labeled_bad else None,
    }
    fresh_hit = not was_cached and is_leader
    if fresh_hit:
        payload["_debug_queries"] = added_q
        payload["_debug_calls"] = added_c
    finalized = _finalize_cached(payload, is_cached=not fresh_hit)
    return finalized if isinstance(finalized, dict) else payload


@router.get(
    "/{service_id}/scoring/sessions/{sid}/events",
    response_model=ScoringSessionEventsResponse,
    response_model_exclude_unset=True,
)
def scoring_session_events(
    request: Request,
    service_id: ServiceId,
    sid: str = Path(..., description="Edge session id (12-hex chars)"),
    since_days: int = Query(default=30, ge=1, le=90),
    end_time: str | None = Query(default=None),
    clamp_end: str | None = Query(default=None),
) -> dict:
    """Return the event timeline for a single session (up to 500 events)."""
    _enforce_scoring_service_scope(request, service_id)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", sid):
        raise HTTPException(
            status_code=400,
            detail=make_error("invalid_sid", "Session id must be 1-64 alphanumeric, underscore, or hyphen characters"),
        )
    analyst_session = getattr(getattr(request, "state", None), "analyst_session", None)
    if mask_ips_for(analyst_session):
        raise HTTPException(
            status_code=403,
            detail=make_error(
                "pii_policy_violation",
                "Raw session event drill-down is blocked when IP masking is enabled",
                field="sid",
            ),
        )
    ts_pred, disc = _scoring_time_window(request, int(since_days) * 24, end_time=end_time, clamp_end=clamp_end)
    grouped = _fetch_session_events(
        service_id, [sid], since_days=since_days, ts_predicate=(ts_pred if disc is not None else None)
    )
    events = grouped.get(sid, [])
    return {"sid": sid, "since_days": since_days, "event_count": len(events), "events": events}


@router.get(
    "/{service_id}/scoring/evaluation/per-reason",
    response_model=ScoringPerReasonResponse,
    response_model_exclude_unset=True,
    dependencies=[Depends(require_admin)],
)
def scoring_evaluation_per_reason(service_id: ServiceId) -> dict:
    """AUC broken down by L1/L2 rule."""
    import backend.scoring as _labels

    n_good, n_bad, n_neutral = _label_counts(service_id)
    cache_key = ("scoring-evaluation-per-reason", service_id, n_good, n_bad, n_neutral)

    def _produce() -> dict:
        if n_good < _MIN_LABELS_PER_CLASS or n_bad < _MIN_LABELS_PER_CLASS:
            return {
                "has_min_samples_overall": False,
                "min_per_class": _MIN_LABELS_PER_CLASS,
                "n_good": n_good,
                "n_bad": n_bad,
                "buckets": [],
            }
        label_rows, list_timing = _timed_call("scoring-eval:list-labels", lambda: _labels.list_labels(service_id))
        labeled_sessions, reconstruct_timing = _timed_call(
            "scoring-eval:reconstruct", lambda: _reconstruct_labeled_sessions(service_id, label_rows)
        )
        result, compute_timing = _timed_call(
            "scoring-eval:compute-per-reason", lambda: _build_per_reason_result(n_good, n_bad, labeled_sessions)
        )
        result["_section_timings"] = [list_timing, reconstruct_timing, compute_timing]
        return result

    return _cached(cache_key, _produce)


_ORIG_EVALUATION = scoring_evaluation
_ORIG_EVALUATION_PER_REASON = scoring_evaluation_per_reason


def _seal_session_rows(rows: list[dict], service_id: str) -> None:
    for row in rows:
        row["session_token"] = seal_session_token(
            row.get("ip", ""),
            row.get("ja4"),
            row.get("session_start", ""),
            row.get("session_end", ""),
            service_id=service_id,
        )


@sessions_router.post("", response_model=SessionsResponse)
@query_errors()
def sessions_endpoint(req: SessionsRequest, ctx: RequestContext = Depends(build_request_context)):
    with process_context_scope("sessions:list"):
        start_time, end_time = ctx.resolve_window(req)
        if not start_time or not end_time:
            _now = datetime.now(UTC)
            end_time = end_time or _now.isoformat()
            start_time = start_time or (_now - timedelta(days=7)).isoformat()
        from backend.high_scale.sessions import sessions_endpoint as hs_sessions

        result = hs_sessions(require_high_scale(ctx), req, start_time, end_time)
        _seal_session_rows(result.get("sessions", []), ctx.service_id)
        if mask_ips_for(ctx.analyst_session):
            result["sessions"] = _scrub_string_leaves(result.get("sessions", []))
        return SessionsResponse.with_telemetry(**result)


def _scrub_string_leaves(obj: object) -> object:
    from backend.core.share_db import scrub_ip_text

    if isinstance(obj, str):
        return scrub_ip_text(obj) if obj and obj != "[redacted]" else obj
    if isinstance(obj, dict):
        return {k: _scrub_string_leaves(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_scrub_string_leaves(v) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_scrub_string_leaves(v) for v in obj)
    return obj


@sessions_router.post("/detail", response_model=SessionDetailResponse)
@query_errors()
def sessions_detail(req: SessionDetailRequest, ctx: RequestContext = Depends(build_request_context)):
    with process_context_scope("sessions:detail"):
        ip, ja4, start_raw, end_raw = req.ip, req.ja4, req.start_time, req.end_time
        if req.session_token:
            try:
                ip, ja4, start_raw, end_raw = open_session_token(req.session_token, service_id=ctx.service_id)
            except SessionTokenError as e:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "error": "session_token_invalid",
                        "message": "Session reference expired — reload the page.",
                    },
                ) from e
        elif mask_ips_for(ctx.analyst_session):
            raise HTTPException(status_code=403, detail={"error": "pii_policy_violation", "field": "ip"})
        if not ip or not start_raw or not end_raw:
            raise HTTPException(status_code=400, detail={"error": "ip, session_start, and session_end are required"})
        s_dt, e_dt = parse_iso_utc(start_raw), parse_iso_utc(end_raw)
        single_instant = s_dt if s_dt is not None and e_dt == s_dt else None
        if single_instant is not None:
            start_raw = (single_instant - timedelta(milliseconds=1)).isoformat()
            end_raw = (single_instant + timedelta(milliseconds=1)).isoformat()
        start_time, end_time = ctx.clamp(start_raw, end_raw)
        if start_time is None or end_time is None:
            raise RuntimeError("clamp returned no bounds although both were supplied")
        if single_instant is not None:
            clamped_start, clamped_end = parse_iso_utc(start_time), parse_iso_utc(end_time)
            if clamped_start is None or clamped_end is None or not clamped_start <= single_instant <= clamped_end:
                raise HTTPException(
                    status_code=400, detail={"error": "clamped time range is empty", "time_range_empty": True}
                )
            start_time = end_time = single_instant.isoformat()
        from backend.high_scale.sessions import sessions_detail as hs_detail

        res = hs_detail(require_high_scale(ctx), req, start_time, end_time, ip, ja4)
        if mask_ips_for(ctx.analyst_session):
            from backend.core.share_db import apply_pii_policy

            res = apply_pii_policy(dict(res), {"mask_ips": True})
            if isinstance(res.get("data"), list):
                res["data"] = _scrub_string_leaves(res["data"])
        return SessionDetailResponse.with_telemetry(**res)


def l2_enforce_readiness_block(service_id: str) -> dict:
    from . import scoring_admin

    return scoring_admin.l2_enforce_readiness_block(service_id)
