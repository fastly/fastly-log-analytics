"""Bounded ClickHouse fact queries and service facade for high-scale."""

from __future__ import annotations

import re
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.high_scale._common import (
    MAX_PAGE_SIZE,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    KeysetCursor,
    request_timestamp_sql,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale.archive import ServingWatermark
from backend.utils.date_utils import ensure_utc
from backend.utils.telemetry import _RECORDING_TELEMETRY, get_page_load_id, get_query_execution_count, track_query

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService
QueryStatus = Literal["complete", "partial", "queued", "running", "failed"]


@dataclass(frozen=True)
class QueryResponseMetadata:
    status: QueryStatus
    exact: bool
    coverage: float
    freshness_lag_seconds: float
    watermark: ServingWatermark
    approximation_error: float | None
    error: str | None

    def validate(self) -> None:
        if not 0 <= self.coverage <= 1:
            raise ValueError("query coverage must be between 0 and 1")
        if self.freshness_lag_seconds < 0:
            raise ValueError("query freshness lag must be non-negative")
        if self.exact and self.approximation_error is not None:
            raise ValueError("exact results cannot report approximation error")
        if not self.exact and self.approximation_error is None:
            raise ValueError("approximate results require approximation error")
        if self.status == "failed" and not self.error:
            raise ValueError("failed queries require an error")
        if self.status != "failed" and self.error is not None:
            raise ValueError("only failed queries may report an error")
        self.watermark.validate()


class QueryClient(Protocol):
    def execute(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Mapping[str, str] | None = None
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class RequestFactPage:
    rows: tuple[dict[str, Any], ...]
    next_cursor: str | None
    metadata: QueryResponseMetadata


def query_request_facts(
    client: QueryClient,
    *,
    service_id: str,
    start: datetime,
    end: datetime,
    cursor_secret: bytes,
    watermark: ServingWatermark,
    limit: int = MAX_PAGE_SIZE,
    cursor: str | None = None,
    now: datetime | None = None,
    status: str | int | None = None,
    domain_filter: str | None = None,
    pop: str | None = None,
    country: str | None = None,
    batch_id: str | None = None,
) -> RequestFactPage:
    if not service_id:
        raise ValueError("service_id is required")
    if not cursor_secret:
        raise ValueError("cursor signing secret is required")
    if limit <= 0 or limit > MAX_PAGE_SIZE:
        raise ValueError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    if end_utc <= start_utc:
        raise ValueError("query end must follow query start")
    decoded = KeysetCursor.decode(cursor, cursor_secret) if cursor else None
    if decoded and (decoded.service_id != service_id or decoded.domain != "request"):
        raise ValueError("cursor does not belong to this service and domain")
    table = request_facts_read_table()
    ip_col = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS client_ip" if table == REQUEST_FACTS_V2_TABLE else "client_ip"
    return _query_facts(
        client,
        service_id=service_id,
        domain="request",
        table=table,
        columns=f"source_object_key, source_object_version, line_ordinal, country, {ip_col}, url, custom_fields, cmcd",
        start=start,
        end=end,
        cursor_secret=cursor_secret,
        watermark=watermark,
        limit=limit,
        cursor=cursor,
        now=now,
        status=status,
        domain_filter=domain_filter,
        pop=pop,
        country=country,
        batch_id=batch_id,
    )


def _record_clickhouse_telemetry(service_id: str, sql: str, elapsed_ms: float) -> None:
    track_query({"sql": sql.strip(), "time_ms": elapsed_ms, "engine": "ClickHouse"})
    plid = get_page_load_id()
    if plid and not _RECORDING_TELEMETRY.get():
        token = _RECORDING_TELEMETRY.set(True)
        try:
            from backend.core.metadata import usage_log

            usage_log.log_telemetry_query(
                service_id=service_id,
                page_load_id=plid,
                request_id="unknown",
                engine="clickhouse",
                sql=sql.strip(),
                duration_ms=elapsed_ms,
            )
        except Exception:
            pass
        finally:
            _RECORDING_TELEMETRY.reset(token)


def _query_facts(
    client: QueryClient,
    *,
    service_id: str,
    domain: str,
    table: str,
    columns: str,
    start: datetime,
    end: datetime,
    cursor_secret: bytes,
    watermark: ServingWatermark,
    limit: int,
    cursor: str | None,
    now: datetime | None,
    event_column: str = "event_id",
    status: str | int | None = None,
    domain_filter: str | None = None,
    pop: str | None = None,
    country: str | None = None,
    batch_id: str | None = None,
) -> RequestFactPage:
    if not service_id:
        raise ValueError("service_id is required")
    if watermark.service_id != service_id or watermark.domain != domain:
        raise ValueError("watermark does not belong to this service and domain")
    if not cursor_secret:
        raise ValueError("cursor signing secret is required")
    if limit <= 0 or limit > MAX_PAGE_SIZE:
        raise ValueError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    if end_utc <= start_utc:
        raise ValueError("query end must follow query start")
    decoded = KeysetCursor.decode(cursor, cursor_secret) if cursor else None
    if decoded and (decoded.service_id != service_id or decoded.domain != domain):
        raise ValueError("cursor does not belong to this service and domain")
    params: dict[str, Any] = {
        "service_id": service_id,
        "domain": domain,
        "start": start_utc,
        "end": end_utc,
        "limit": limit + 1,
    }
    timestamp_sql = request_timestamp_sql(table) if domain == "request" else "event_timestamp"
    if domain == "request":
        params["scan_start"] = start_utc.replace(microsecond=0)
    filter_clauses: list[str] = []
    if country is not None and str(country).strip():
        params["filter_country"] = str(country).strip()
        filter_clauses.append(" AND country = {filter_country:String}")
    if status is not None and str(status).strip():
        status_str = str(status).strip()
        if table == REQUEST_FACTS_V2_TABLE:
            if _CANONICAL_U16_RE.fullmatch(status_str) and (status_int := int(status_str)) <= 65535:
                params["filter_status"] = status_int
                filter_clauses.append(" AND `_cf_status` = {filter_status:UInt16}")
            else:
                filter_clauses.append(" AND 0 = 1")
        else:
            params["filter_status"] = status_str
            filter_clauses.append(" AND custom_fields['status'] = {filter_status:String}")
    if pop is not None and str(pop).strip():
        params["filter_pop"] = str(pop).strip()
        filter_clauses.append(" AND custom_fields['pop'] = {filter_pop:String}")
    if domain_filter is not None and str(domain_filter).strip():
        params["filter_domain"] = str(domain_filter).strip()
        filter_clauses.append(" AND custom_fields['host'] = {filter_domain:String}")
    if batch_id is not None and str(batch_id).strip():
        params["filter_batch_id"] = str(batch_id).strip()
        filter_clauses.append(" AND toString(batch_id) = {filter_batch_id:String}")
    cursor_clause = ""
    if decoded:
        params.update({"cursor_timestamp": decoded.timestamp, "cursor_event_id": decoded.event_id})
        if domain == "request":
            cursor_scan_ts = decoded.timestamp.replace(microsecond=0)
            params["cursor_scan_timestamp"] = cursor_scan_ts
            if cursor_scan_ts > params["scan_start"]:
                params["scan_start"] = cursor_scan_ts
            cursor_clause = " AND event_timestamp >= {cursor_scan_timestamp:DateTime64(3)}"
        cursor_clause = (
            cursor_clause + f" AND ({timestamp_sql} > {{cursor_timestamp:DateTime64(3)}} "
            f"OR ({timestamp_sql} = {{cursor_timestamp:DateTime64(3)}} "
            f"AND {event_column} > {{cursor_event_id:UUID}}))"
        )
    extra_filter_sql = "".join(filter_clauses)
    fence_sql = visible_rollup_publication_fence_sql(domain)
    rewrite_fence = getattr(client, "rewrite_publication_fence", None)
    if callable(rewrite_fence):
        fence_sql = rewrite_fence(fence_sql, params)
    common_where = f"{fence_sql}{extra_filter_sql}{cursor_clause}"
    if domain == "request":
        micro_clause = ""
        if start_utc.microsecond:
            micro_clause += f" AND {timestamp_sql} >= {{start:DateTime64(3)}}"
        if end_utc.microsecond:
            micro_clause += f" AND {timestamp_sql} < {{end:DateTime64(3)}}"
        pub_state_clause = "" if table == REQUEST_FACTS_V2_TABLE else "AND publication_state = 'visible' "
        # REQUEST_TIMESTAMP_SQL stays within [event_timestamp, event_timestamp + 1s),
        # so the top-K rows by (REQUEST_TIMESTAMP_SQL, event_id) lie strictly before scan_upper.
        sql_query = (
            "WITH ("
            "SELECT addSeconds(toStartOfSecond(maxOrNull(event_timestamp)), 1) "
            "FROM ("
            "SELECT event_timestamp "
            f"FROM {table} "
            "PREWHERE service_id={service_id:String} "
            "AND event_timestamp >= {scan_start:DateTime64(3)} "
            "AND event_timestamp < {end:DateTime64(3)} "
            f"{pub_state_clause}"
            f"WHERE {common_where}{micro_clause} "
            "ORDER BY toStartOfHour(event_timestamp) ASC, event_timestamp ASC "
            "LIMIT {limit:UInt32}"
            ")"
            ") AS scan_upper "
            f"SELECT {event_column} AS event_id, {timestamp_sql} AS timestamp, service_id, {columns} "
            f"FROM {table} "
            "PREWHERE service_id={service_id:String} "
            "AND event_timestamp >= {scan_start:DateTime64(3)} "
            "AND event_timestamp < {end:DateTime64(3)} "
            "AND event_timestamp < coalesce(scan_upper, {scan_start:DateTime64(3)}) "
            f"{pub_state_clause}"
            f"WHERE {common_where}{micro_clause} "
            f"ORDER BY {timestamp_sql} ASC, {event_column} ASC "
            "LIMIT {limit:UInt32}"
        )
    else:
        time_clause = "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)} "
        sql_query = (
            f"SELECT {event_column} AS event_id, {timestamp_sql} AS timestamp, service_id, {columns} "
            f"FROM {table} "
            "WHERE service_id={service_id:String} "
            f"{time_clause}"
            "AND publication_state = 'visible' "
            f"AND {common_where} "
            f"ORDER BY {timestamp_sql} ASC, {event_column} ASC "
            "LIMIT {limit:UInt32}"
        )
    before_queries = get_query_execution_count()
    t0 = time.perf_counter()
    rows = client.execute(sql_query, params)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    if get_query_execution_count() == before_queries:
        _record_clickhouse_telemetry(service_id, sql_query, elapsed_ms)
    page_rows = tuple(rows[:limit])
    next_cursor = None
    if len(rows) > limit:
        last = page_rows[-1]
        timestamp = _timestamp(last)
        next_cursor = KeysetCursor(timestamp, str(last["event_id"]), service_id, domain).encode(cursor_secret)
    observed = (now or datetime.now(UTC)).astimezone(UTC)
    lag = max(0.0, (observed - watermark.coverage_end).total_seconds()) if watermark.coverage_end else 0.0
    metadata = QueryResponseMetadata(
        status="complete",
        exact=True,
        coverage=1.0,
        freshness_lag_seconds=lag,
        watermark=watermark,
        approximation_error=None,
        error=None,
    )
    metadata.validate()
    return RequestFactPage(page_rows, next_cursor, metadata)


def _timestamp(row: dict[str, Any]) -> datetime:
    value = row.get("timestamp")
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str):
        return ensure_utc(datetime.fromisoformat(value))
    raise ValueError("ClickHouse query row is missing timestamp")


_self_mod = sys.modules[__name__]


from backend.high_scale.aggregate_query import (  # noqa: E402, F401
    _DOMAIN_TABLES,
    _FACT_DIMENSION_EXPRESSIONS,
    _FACT_TABLES,
    _INTERNAL_IDENTIFIER,
    _REQUEST_CUSTOM_FIELD_DIMENSIONS,
    DEFAULT_AGGREGATE_DIMENSIONS,
    AggregateQueryClient,
    AggregateRequest,
    AggregateResponse,
    _is_partial_minute_window,
    _query_fact_aggregates,
    _require_window_bounds,
    query_clickhouse_aggregate,
    query_clickhouse_aggregates_batch,
)
from backend.high_scale.cmcd import (  # noqa: E402, F401
    _BUCKET,
    _BUCKET_FORMAT,
    _DEFAULT_WINDOW,
    _DURATION_BUCKETS,
    _EVENTS,
    _FILTER_COLUMNS,
    _VIDEO,
    _asn,
    _asn_names,
    _cmcd_aggregates_compute,
    _cmcd_scope,
    _country,
    _filter_clauses,
    _memo,
    _pad,
    _round,
    _sessions_ts,
    _spec,
    cmcd_aggregates,
    project_cmcd,
)
from backend.high_scale.dashboard import (  # noqa: E402, F401
    _FIELD_DIMENSIONS,
    _HS_DASHBOARD_CACHE_TTL,
    _aggregate,
    _aggregates_batch,
    _cache_agg_resp,
    _dashboard_memo,
    _facts_time_series,
    _field_sql_column,
    _fields_to_fetch,
    _filtered_aggregates,
    _header_tables,
    _normalize_chart_interval,
    _panels,
    _query_source_extents,
    _time_series,
    _watermark_extent,
    bundle,
    dashboard_aggregates,
    field_values,
    header_metrics,
)
from backend.high_scale.insights import (  # noqa: E402, F401
    _ASN_INSIGHT_MARKERS,
    _BASE_FIELDS,
    _CACHEABLE,
    _CITY_LABEL,
    _FIELD_SAMPLE_ROWS,
    _HIT,
    _INSIGHTS_CACHE,
    _MAX_WORKERS,
    _P95,
    AUTH_REGEX,
    BOT_UA_REGEX,
    COLUMNS,
    COMPRESSIBLE_REGEX,
    DETECTIONS,
    POP_CODE,
    PROBE_REGEX,
    Detection,
    _asn_context,
    _base_group_sql,
    _base_sql,
    _BaseGroupQuerySpec,
    _beaconing,
    _bucket_interval,
    _detection_for,
    _error_spike,
    _failure_message,
    _fingerprint_column,
    _fingerprint_spread,
    _make_investigate_url,
    _new_traffic,
    _p95_regression,
    _per_ip_outlier,
    _rate_regression,
    _severity,
    _share_spike,
    _window,
    botnet_grouping,
    cache_collapse_detail_endpoint,
    impossible_distance,
    insights_endpoint,
    repeated_patterns_fp,
)
from backend.high_scale.network import (  # noqa: E402, F401
    _ASN,
    _BASE_WHERE,
    _CORE_SECTIONS,
    _ELAPSED,
    _NET_HIT,
    _PLOSS,
    _QUALITY_BAR_SPECS,
    _RESP_BYTES,
    _RTT,
    _RTT_FILTER,
    _RTT_MIN,
    _RTT_VAR,
    _SCATTER_SAMPLE,
    _SHIELDING_ROUTE_LIMIT,
    _STATUS,
    _TRANSPORT_FIELDS,
    _TRANSPORT_ROUND_SPECS,
    _TTFB,
    NetworkProjection,
    _ch_bucket_expr,
    _ch_fact_query,
    _filter_clause,
    _flt,
    _fmt_ts,
    _network_dimension_row,
    _network_update,
    _NetworkAccumulator,
    _parse_metro_code,
    _shielding_analysis,
    _want_core,
    _want_shielding,
    build_network_projection_rows,
    get_pop_health,
    get_transport_metrics,
    network_bundle,
    network_health,
    network_quality,
)
from backend.high_scale.origin import (  # noqa: E402, F401
    _APPROX,
    _APPROX_NOTE,
    _BASE_COLUMNS,
    _EMPTY,
    _LATENCY_DIMENSIONS,
    _NOT_APPROX,
    _ORDER_BY_P95,
    FactsScope,
    OriginProjection,
    _add_dimension_metrics,
    _add_latency_metrics,
    _dimension_rows,
    _facts_latency_dimension,
    _facts_scope,
    _facts_slow_urls,
    _facts_status_codes,
    _facts_summary,
    _facts_timeseries,
    _float_or_none,
    _latency_dimension,
    _latency_dimensions,
    _milliseconds,
    _non_negative_integer,
    _origin_dimension_row,
    _origin_latency_us,
    _origin_summary,
    _origin_summary_row,
    _OriginAccumulator,
    _quantile,
    _resolve_timeseries_metric,
    _sketch_select,
    _slow_urls,
    _status_codes,
    _timeseries,
    build_origin_projection_rows,
    origin_aggregates,
)
from backend.high_scale.performance import (  # noqa: E402, F401
    _ALL_SECTIONS,
    _ELAPSED_MS,
    _HS_PERF_CACHE_TTL,
    _MIN_ASN_REQUESTS,
    _MIN_URL_REQUESTS,
    _OTTFB_MS,
    _OTTLB_MS,
    _SORT_COLUMNS,
    _TOP_N,
    _TTFB_MS,
    _TTL_EDGES,
    SCATTER_SAMPLE_SIZE,
    PerformanceProjection,
    _Accumulator,
    _active_filters,
    _add_waterfall_and_scatter,
    _asn_rows,
    _asn_text,
    _dimension_row,
    _facts_percentile_rows,
    _perf_memo,
    _projection_percentile_rows,
    _sample_key,
    _summary_row,
    _ttl_bucket_expr,
    _ttl_dist,
    _waterfall,
    _WaterfallSums,
    _weighted,
    build_performance_projection_rows,
    performance_aggregates,
)
from backend.high_scale.query import (  # noqa: E402, F401
    _ALLOWED_FUNCTIONS,
    _COMMENT_OR_ESCAPE,
    _FACT_DOMAINS,
    _FIELD_ALIASES,
    _LITERAL_OR_COMMENT,
    _QUOTE_SCAN,
    _RESULT_CLAUSES,
    _SQL_KEYWORDS,
    _SQL_TOKEN,
    _STRING_LITERAL,
    MAX_QUERY_ROWS,
    DeadLetterRecord,
    DecodeResult,
    _assert_table_filters_enforced,
    _code_only,
    _decode_payload,
    _event_id,
    _expand_faro_rum_events,
    _first_qparam,
    _instant,
    _is_faro_exception_metric,
    _literal,
    _normalize_serving_fields,
    _reject_ambiguous_syntax,
    _reject_unsafe_functions,
    _rum_querystring_params,
    _table_filters,
    decode_source_object,
    query_endpoint,
)
from backend.high_scale.security import (  # noqa: E402, F401
    _CONN_REUSE_BUCKETS,
    _CONN_REUSE_LAST,
    _DISTANCE_KM,
    _IMPOSSIBLE_DISTANCE,
    _IS_BOT,
    _IS_IPV6,
    _NGWAF_PROJECTION_WHERE,
    _POP_COORDS,
    _POP_DEFAULT,
    _POP_LAT,
    _POP_LON,
    _PROXY_SOURCE,
    _REQ_HEADER_BUCKETS,
    _REQ_HEADER_LAST,
    _TUNNEL,
    _WHERE,
    SecurityProjection,
    _bot_efficiency,
    _bucket_rows,
    _bucket_seconds,
    _conn_reuse_dist,
    _fingerprint_coverage,
    _ipv6_adoption,
    _ngwaf_configured,
    _ngwaf_summary,
    _ngwaf_verified_bots,
    _ngwaf_verified_bots_ts,
    _pop_coord,
    _proxies,
    _proxy_dist,
    _req_size_dist,
    _run,
    _Scope,
    _scope,
    _sec_iso,
    _security_dimension_row,
    _security_memo,
    _SecurityAccumulator,
    _tls_ciphers,
    _tls_fingerprints,
    _top_bots,
    _top_ips_header,
    _verified_bots_ts,
    _wellknown_bots,
    build_security_projection_rows,
    get_proxies_data,
    get_security_threat_intel,
    security_aggregates,
    top_bots,
)
from backend.high_scale.sessions import (  # noqa: E402, F401
    _DEFAULT_MIN_4XX_PCT_FLAG,
    _DEFAULT_MIN_REQS_FLAG,
    _DETAIL_LIMIT,
    _FILTERED,
    _FULL_CTE_SORTS,
    _HELPER_COLUMNS,
    _SESSIONS_CTE,
    _SESSIONS_FAST_CTE,
    _SORTABLE,
    _as_dt,
    _asn_label_map,
    _enrich_paginated_sessions,
    _sessions_memo,
    sessions_detail,
    sessions_endpoint,
)

_AGG_UNSET = object()
_CANONICAL_U16_RE = re.compile(r"0|[1-9][0-9]{0,4}")


def aggregates(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    sections: set[str] | None | object = _AGG_UNSET,
) -> Any:
    if sections is not _AGG_UNSET or hasattr(req, "pop_latency_limit") or not hasattr(req, "chart_interval"):
        return origin_aggregates(
            service,
            req,
            start_time,
            end_time,
            sections=None if sections is _AGG_UNSET else sections,  # type: ignore[arg-type]
        )
    return dashboard_aggregates(service, req, start_time, end_time)
