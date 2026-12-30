"""ClickHouse schema constants, table/column allowlists, error types, and dataclasses."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pyarrow as pa

from backend.core.catalog import get_materialized_catalog_cf_keys
from backend.core.sql_validator import SAFE_IDENT_RE as _PARAM_NAME
from backend.utils.runtime_modes import _env_flag_enabled, request_facts_v1_write_enabled

_logger = logging.getLogger(__name__)
_rf_v1_off_warned_state: tuple[bool, bool] | None = None

_SYSTEM_MATERIALIZED_CF_SPECS: dict[str, str] = {
    "_fla_encoding_captured_v1": "LowCardinality(String)",
    "_fla_insight_capture_v1": "LowCardinality(String)",
    "bytes": "String",
    "cid": "LowCardinality(String)",
    "data_segs_out": "String",
    "edge_cookie_compliance": "LowCardinality(String)",
    "edge_score": "String",
    "edge_score_exec_us": "String",
    "edge_score_l1": "String",
    "edge_score_l2": "String",
    "edge_score_reason": "LowCardinality(String)",
    "edge_score_rtt_us": "String",
    "edge_sid": "LowCardinality(String)",
    "ipv6": "LowCardinality(String)",
    "is_bot": "LowCardinality(String)",
    "is_shield": "LowCardinality(String)",
    "is_ssl": "LowCardinality(String)",
    "ngwaf_bot": "LowCardinality(String)",
    "ngwaf_bot_category": "LowCardinality(String)",
    "ngwaf_wellknown_bot": "LowCardinality(String)",
    "protocol": "LowCardinality(String)",
    "req_bytes": "String",
    "tls_version": "LowCardinality(String)",
    "ts_ms": "String",
    "waf_blocked_rules": "LowCardinality(String)",
    "waf_logged_rules": "LowCardinality(String)",
    "waf_req_id": "String",
}
_SYSTEM_MATERIALIZED_CF_KEYS: frozenset[str] = frozenset(_SYSTEM_MATERIALIZED_CF_SPECS)
_MATERIALIZED_CF_KEYS: frozenset[str] = get_materialized_catalog_cf_keys() | _SYSTEM_MATERIALIZED_CF_KEYS
PROMOTED_CF_KEYS: tuple[str, ...] = tuple(sorted(_MATERIALIZED_CF_KEYS))
PROMOTED_CF_COLUMNS: tuple[str, ...] = tuple(f"_cf_{key}" for key in PROMOTED_CF_KEYS)

CLICKHOUSE_FACT_TABLE = "log_facts"
CLICKHOUSE_FACT_COLUMNS = (
    "service_id",
    "batch_id",
    "source_identity",
    "row_ordinal",
    "generation",
    "timestamp",
    "country",
    "ip",
    "url",
    "conn_requests",
)
# Readers of the hourly aggregates find the hours an unpublished batch touches by these rows. Both fields are always
# logged and every request has a cache state, so an hour with any row of a batch has one of these: written first,
# deleted last.
ROLLUP_HOUR_DIMENSIONS = ("cache", "status")
REQUEST_FACTS_TABLE = "request_facts"
REQUEST_FACTS_V2_TABLE = "request_facts_v2"
# Only String / LowCardinality(String) _cf_* columns preserve Map(String, String) semantics on request_facts_v2.
REQUEST_FACTS_V2_STRING_CF_KEYS: frozenset[str] = (
    frozenset(
        {
            "_bot_name",
            "backend",
            "c_speed",
            "c_type",
            "cache",
            "cc_flags",
            "cid",
            "city",
            "content_type",
            "digest",
            "edge_cookie_compliance",
            "edge_score_reason",
            "edge_sid",
            "fastly_error",
            "host",
            "io_input_format",
            "io_output_format",
            "ja3",
            "ja4",
            "method",
            "ngwaf_bot",
            "ngwaf_bot_category",
            "ngwaf_wellknown_bot",
            "oip",
            "p_desc",
            "p_type",
            "pop",
            "prid",
            "proto",
            "protocol",
            "referer",
            "region",
            "resp_header_content_encoding",
            "resp_vary",
            "rid",
            "server_region",
            "span_id",
            "tls",
            "tls_cipher",
            "tls_ciphers_sha",
            "tls_version",
            "trace_id",
            "transport",
            "ua",
            "waf_blocked_rules",
            "waf_logged_rules",
            "waf_req_id",
            "waf_sig",
        }
    )
    & _MATERIALIZED_CF_KEYS
)


def request_facts_v2_dual_write_enabled() -> bool:
    """True when ``request`` writes, deletes, and reap checks also cover ``request_facts_v2``."""
    return _env_flag_enabled("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE")


def request_facts_v2_read_enabled() -> bool:
    """True when ``request`` SQL reads target ``request_facts_v2``."""
    return _env_flag_enabled("HIGH_SCALE_REQUEST_FACTS_V2_READ")


def effective_request_facts_v1_write_enabled() -> bool:
    """Return False only when v1 writes are disabled and both v2 dual-write and v2 read are enabled."""
    global _rf_v1_off_warned_state
    if request_facts_v1_write_enabled():
        _rf_v1_off_warned_state = None
        return True
    v2_write = request_facts_v2_dual_write_enabled()
    v2_read = request_facts_v2_read_enabled()
    if v2_write and v2_read:
        _rf_v1_off_warned_state = None
        return False
    state = (v2_write, v2_read)
    if _rf_v1_off_warned_state != state:
        _rf_v1_off_warned_state = state
        _logger.warning(
            "HIGH_SCALE_REQUEST_FACTS_V1_WRITE=false ignored unless "
            "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE and HIGH_SCALE_REQUEST_FACTS_V2_READ are both enabled"
        )
    return True


def request_facts_read_table() -> str:
    """Return the active source table for ``request`` reads."""
    return REQUEST_FACTS_V2_TABLE if request_facts_v2_read_enabled() else REQUEST_FACTS_TABLE


_DOMAIN_IDENT_RE = re.compile(r"^[a-z0-9_]+$")
_VISIBLE_BATCH_PUBLICATION_FENCE_SQL = (
    "batch_id IN ("
    "SELECT batch_id FROM high_scale_batch_publications "
    "WHERE service_id={service_id:String} "
    "GROUP BY domain, generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
)
VISIBLE_PUBLICATION_FENCE_SQL = f"publication_state='visible' AND {_VISIBLE_BATCH_PUBLICATION_FENCE_SQL}"
# request_facts_v2 stores client_ip as Nullable(IPv6), where comparing against '' or match() raises ClickHouse type errors.
REQUEST_FACTS_V2_CLIENT_IP_SQL = (
    r"replaceRegexpOne(ifNull(IPv6NumToString(client_ip), ''), "
    r"'^::ffff:([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$', '\1')"
)


def _uses_batch_only_publication_fence(domain: str | None, table: str | None) -> bool:
    if table is not None:
        return table == REQUEST_FACTS_V2_TABLE
    return domain == "request" and request_facts_read_table() == REQUEST_FACTS_V2_TABLE


def visible_rollup_publication_fence_sql(domain: str) -> str:
    """Fence rollup rows by publication receipt."""
    if not _DOMAIN_IDENT_RE.fullmatch(domain):
        raise ValueError(f"Invalid publication domain identifier: {domain!r}")
    return (
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        f"WHERE service_id={{service_id:String}} AND domain='{domain}' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )


def visible_publication_fence_sql(
    domain: str | None = None, *, client: Any = None, service_id: str | None = None, table: str | None = None
) -> str:
    """Return the publication-fence SQL predicate, optionally scoped to ``domain``."""
    batch_only = _uses_batch_only_publication_fence(domain, table)
    if domain is None:
        return _VISIBLE_BATCH_PUBLICATION_FENCE_SQL if batch_only else VISIBLE_PUBLICATION_FENCE_SQL
    batch_fence = visible_rollup_publication_fence_sql(domain)
    return batch_fence if batch_only else f"publication_state='visible' AND {batch_fence}"


REQUEST_AGGREGATES_TABLE = "request_aggregates"
REQUEST_AGGREGATES_V2_TABLE = "request_aggregates_v2"


def agg_v2_dual_write_enabled() -> bool:
    """True when ``request_aggregate`` writes, deletes, and reap checks also cover ``request_aggregates_v2``."""
    return _env_flag_enabled("HIGH_SCALE_AGG_V2_DUAL_WRITE")


def agg_v2_read_enabled() -> bool:
    """True when ``request_aggregate`` SQL reads target ``request_aggregates_v2``."""
    return _env_flag_enabled("HIGH_SCALE_AGG_V2_READ")


def request_aggregates_read_table() -> str:
    """Return the active source table for ``request_aggregate`` reads."""
    return REQUEST_AGGREGATES_V2_TABLE if agg_v2_read_enabled() else REQUEST_AGGREGATES_TABLE


PERFORMANCE_DIMENSIONS_TABLE = "performance_minute_dimensions"
PERFORMANCE_DIMENSIONS_V2_TABLE = "performance_minute_dimensions_v2"


def perf_dims_v2_dual_write_enabled() -> bool:
    """True when ``performance_dimensions`` writes, deletes, and reap checks also cover ``performance_minute_dimensions_v2``."""
    return _env_flag_enabled("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE")


def perf_dims_v2_read_enabled() -> bool:
    """True when ``performance_dimensions`` SQL reads target ``performance_minute_dimensions_v2``."""
    return _env_flag_enabled("HIGH_SCALE_PERF_DIMS_V2_READ")


def performance_dimensions_read_table() -> str:
    """Return the active source table for ``performance_dimensions`` reads."""
    return PERFORMANCE_DIMENSIONS_V2_TABLE if perf_dims_v2_read_enabled() else PERFORMANCE_DIMENSIONS_TABLE


ASSETS_DIMS_TABLE = "assets_minute_dims"
ASSETS_HOTSPOTS_TABLE = "assets_minute_hotspots"
VALUE_SUMMARY_TABLE = "value_minute_summary"
CMCD_SUMMARY_TABLE = "cmcd_minute_summary"
CMCD_DIMS_TABLE = "cmcd_minute_dims"
CMCD_SESSION_MINUTE_TABLE = "cmcd_session_minute"
SESSION_GAP_BUCKETS_TABLE = "session_gap_buckets"
SESSION_GAP_BUCKETS_SETTLED_TABLE = "session_gap_buckets_settled_v1"
SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE = "session_gap_buckets_settled_v1_marker"
SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE = "session_gap_buckets_settled_v1_dirty"
SESSION_GAP_BUCKET_JOINS_TABLE = "session_gap_bucket_joins_v1"


def assets_rollup_write_enabled() -> bool:
    """True when request projection writes publish ``assets_minute_dims`` and ``assets_minute_hotspots``."""
    return _env_flag_enabled("HIGH_SCALE_ASSETS_ROLLUP_WRITE")


def assets_rollup_read_enabled() -> bool:
    """True when unfiltered ``assets_aggregates`` reads may serve from assets minute rollups."""
    return _env_flag_enabled("HIGH_SCALE_ASSETS_ROLLUP_READ")


def value_rollup_write_enabled() -> bool:
    """True when request projection writes publish ``value_minute_summary``."""
    return _env_flag_enabled("HIGH_SCALE_VALUE_ROLLUP_WRITE")


def value_rollup_read_enabled() -> bool:
    """True when unfiltered ``value_summary`` reads may serve from ``value_minute_summary``."""
    return _env_flag_enabled("HIGH_SCALE_VALUE_ROLLUP_READ")


def cmcd_rollup_write_enabled() -> bool:
    """True when request projection writes publish ``cmcd_minute_summary``, ``cmcd_minute_dims``, and ``cmcd_session_minute``."""
    return _env_flag_enabled("HIGH_SCALE_CMCD_ROLLUP_WRITE")


def cmcd_rollup_read_enabled() -> bool:
    """True when unfiltered CMCD reads may serve from CMCD minute rollups."""
    return _env_flag_enabled("HIGH_SCALE_CMCD_ROLLUP_READ")


def session_rollup_write_enabled() -> bool:
    """True when request projection writes publish ``session_gap_buckets``."""
    return _env_flag_enabled("HIGH_SCALE_SESSION_ROLLUP_WRITE")


def session_rollup_read_enabled() -> bool:
    """True when unfiltered session reads may serve from ``session_gap_buckets``."""
    return _env_flag_enabled("HIGH_SCALE_SESSION_ROLLUP_READ")


def weighted_rollups_write_enabled() -> bool:
    """True when High-Scale writers populate additive Float64 IPW rollup columns."""
    return _env_flag_enabled("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE")


CLICKHOUSE_HIGH_SCALE_TABLES = frozenset(
    {
        "high_scale_batch_publications",
        "request_facts",
        "request_facts_v2",
        "request_aggregates",
        "request_aggregates_v2",
        "request_aggregates_1h_v2",
        "request_aggregates_1h_v2_marker",
        "request_aggregates_1h_v2_dirty",
        "request_insight_hourly_v2",
        "request_insight_hourly_v2_repair",
        "request_insight_hourly_v2_repair_marker",
        "request_insight_hourly_settled_v1",
        "request_insight_hourly_settled_v1_marker",
        "request_insight_hourly_settled_v1_dirty",
        "rum_vitals_facts",
        "rum_error_facts",
        "cmcd_projection_facts",
        "rum_vitals_aggregates",
        "rum_error_aggregates",
        "cmcd_aggregates",
        "cmcd_minute_summary",
        "cmcd_minute_dims",
        "cmcd_session_minute",
        "cmcd_session_core_minute_v1",
        "cmcd_session_hourly_country_v1",
        "cmcd_session_hourly_asn_v1",
        "cmcd_session_hourly_v1_marker",
        "cmcd_session_hourly_v1_dirty",
        "session_gap_buckets",
        "session_gap_buckets_settled_v1",
        "session_gap_buckets_settled_v1_marker",
        "session_gap_buckets_settled_v1_dirty",
        "session_gap_bucket_joins_v1",
        "origin_minute_summary",
        "origin_minute_dimensions",
        "origin_hourly_dimensions_v1",
        "origin_hourly_dimensions_v1_marker",
        "origin_hourly_dimensions_v1_dirty",
        "performance_minute_dimensions",
        "performance_minute_dimensions_v2",
        "performance_hourly_dimensions_v1",
        "performance_hourly_dimensions_v1_marker",
        "performance_hourly_dimensions_v1_dirty",
        "performance_minute_summary",
        "performance_scatter_samples",
        "value_minute_summary",
        "assets_minute_dims",
        "assets_minute_hotspots",
        "security_minute_dimensions",
        "network_minute_dimensions",
        "network_hourly_dimensions_v1",
        "network_hourly_dimensions_v1_marker",
        "network_hourly_dimensions_v1_dirty",
        "slo_burn_5m",
        "slo_burn_hourly",
    }
)
MATERIALIZED_CMCD_COLS: frozenset[str] = frozenset(
    {
        "_cmcd_sid",
        "_cmcd_sid_h",
        "_cmcd_cid",
        "_cmcd_ot",
        "_cmcd_sf",
        "_cmcd_st",
        "_cmcd_bl",
        "_cmcd_br",
        "_cmcd_mtp",
        "_cmcd_tb",
        "_cmcd_bs",
        "_cmcd_su",
        "_cmcd_has_event",
    }
)
CLICKHOUSE_HIGH_SCALE_COLUMNS = frozenset(
    {
        "batch_id",
        "service_id",
        "domain",
        "generation",
        "batch_digest",
        "expected_rows",
        "visible_rows",
        "quorum_acked",
        "publication_state",
        "manifest_version",
        "updated_at",
        "event_id",
        "event_timestamp",
        "ingest_timestamp",
        "source_object_key",
        "source_object_version",
        "line_ordinal",
        "transform_version",
        "capture_v1",
        "country",
        "client_ip",
        "url",
        "custom_fields",
        "cmcd",
        "client_id",
        "request_event_id",
        "req_id",
        "edge_sid",
        "trace_id",
        "metric_name",
        "metric_value",
        "metric_rating",
        "pathname",
        "error_message",
        "error_file",
        "projection_key",
        "request_count",
        "event_count",
        "error_count",
        "session_count",
        "value_sum",
        "bucket_start",
        "dimension",
        "value",
        "requests",
        "misses",
        "passes",
        "origin_5xx",
        "status_count",
        "origin_bytes",
        "latency_count",
        "ttlb_count",
        "overhead_count",
        "origin_bytes_count",
        "latency_p50_us",
        "latency_p75_us",
        "latency_p95_us",
        "latency_p99_us",
        "ttlb_p50_us",
        "ttlb_p95_us",
        "cdn_overhead_p50_us",
        "origin_bytes_p50",
        "latency_sk_v",
        "latency_sk_w",
        "ttlb_sk_v",
        "ttlb_sk_w",
        "overhead_sk_v",
        "overhead_sk_w",
        "origin_bytes_sk_v",
        "origin_bytes_sk_w",
        "asn",
        "browser",
        "os",
        "device",
        "city",
        "region",
        "pop",
        "tls",
        "ttfb",
        "resource_url",
        "sample_rate",
        "error_line",
        "error_col",
        "latency_sum_ms",
        "latency_min_us",
        "latency_max_us",
        "latency_p50_ms",
        "latency_p95_ms",
        "latency_p99_ms",
        "raw_latency_count",
        "raw_sk_w_sum",
        "p50_lb_us",
        "p50_ub_us",
        "p95_lb_us",
        "p95_ub_us",
        "p99_lb_us",
        "p99_ub_us",
        "wellknown_bot_name",
        "bot_category",
        "verified_count",
        "impersonator_count",
        "unverified_count",
        "c_speed",
        "errors",
        "tcp_rtt_count",
        "tcp_rtt_sum",
        "tcp_rtt_p50_us",
        "tcp_rtt_p95_us",
        "tcp_rtt_p99_us",
        "ttfb_p50_us",
        "ttfb_p95_us",
        "ttfb_count",
        "ploss_sum",
        "ploss_count",
        "cache_hits",
        "cache_cacheable",
        "delivery_rate_sum",
        "delivery_rate_count",
        "non_tq_count",
        "retrans_pos_count",
        "retrans_unverified_count",
        "tcp_count",
        "lat",
        "lon",
        "tcp_rtt_sk_v",
        "tcp_rtt_sk_w",
        "ttfb_sk_v",
        "ttfb_sk_w",
        "rtt_min_sk_v",
        "rtt_min_sk_w",
        "rtt_cong_sk_v",
        "rtt_cong_sk_w",
        "rtt_var_sk_v",
        "rtt_var_sk_w",
        "throughput_sk_v",
        "throughput_sk_w",
        "hit_cnt",
        "miss_cnt",
        "pass_cnt",
        "synth_cnt",
        "origin_cnt",
        "shield_hit",
        "shield_cacheable",
        "bandwidth_saved",
        "total_bytes",
        "sum_hit_elapsed",
        "cnt_hit_elapsed",
        "sum_miss_elapsed",
        "cnt_miss_elapsed",
        "elapsed_hist",
        "waf_sample_cnt",
        "waf_inspected",
        "waf_blocked",
        "waf_logged",
        "waf_passed",
        "waf_sig_cnt",
        "proto_sample_cnt",
        "http3_cnt",
        "h2_cnt",
        "h11_cnt",
        "tls_sample_cnt",
        "tls_cnt",
        "ipv6_sample_cnt",
        "ipv6_cnt",
        "bot_requests",
        "verified_bots",
        "ua_cnt",
        "ot",
        "events",
        "presence_bits",
        "bs_true_cnt",
        "su_true_cnt",
        "br_sum",
        "br_cnt",
        "bl_sum",
        "bl_cnt",
        "util_sum",
        "util_cnt",
        "bl_hist",
        "mtp_hist",
        "sid_h",
        "cid",
        "sf",
        "st",
        "first_ts_ms",
        "last_ts_ms",
        "ladder_mask",
        "br_sum_v",
        "br_cnt_v",
        "br_sum_all",
        "br_cnt_all",
        "bl_sum_v",
        "bl_cnt_v",
        "bl_sum_all",
        "bl_cnt_all",
        "mtp_hist_v",
        "mtp_hist_all",
        "gap_bucket",
        "has_ip",
        "ja4",
        "b_min_ms",
        "b_max_ms",
        "b_reqs",
        "component_count",
        "first_byte_count",
        "last_byte_count",
        "edge_processing_sum_ms",
        "origin_wait_sum_ms",
        "origin_download_sum_ms",
        "client_download_sum_ms",
        "ttl_lt_60s",
        "ttl_1m_1h",
        "ttl_1h_1d",
        "ttl_gt_1d",
        "ttl_semantic_version",
        "sample_key",
        "origin_ms",
        "edge_ms",
        "cache",
        "asset_type",
        "cache_status",
        "content_encoding_norm",
        "is_compressed",
        "is_compressible",
        "bytes",
        "missing_ttl",
        "missing_encoding",
        "kind",
        "status",
        "ttl_sum",
        "ttl_count",
        "semantic_version",
        "source_digest",
        "source_rows",
        "source_requests",
        "source_w_requests",
        "batch_checksum",
        "built_at",
        "dirty_at",
        "cur_gen",
        "prev_gen",
        "bucket_rows",
        "prev_continued_sessions",
        "sample_prob",
        "w_request_count",
        "w_requests",
        "w_latency_count",
        "w_latency_sum_ms",
        "latency_sk_wf",
        "w_component_count",
        "w_first_byte_count",
        "w_last_byte_count",
        "w_edge_processing_sum_ms",
        "w_origin_wait_sum_ms",
        "w_origin_download_sum_ms",
        "w_client_download_sum_ms",
        "w_ttl_lt_60s",
        "w_ttl_1m_1h",
        "w_ttl_1h_1d",
        "w_ttl_gt_1d",
        "w_misses",
        "w_passes",
        "w_origin_5xx",
        "w_status_count",
        "w_origin_bytes",
        "w_ttlb_count",
        "w_overhead_count",
        "w_origin_bytes_count",
        "ttlb_sk_wf",
        "overhead_sk_wf",
        "origin_bytes_sk_wf",
        "w_errors",
        "w_tcp_rtt_count",
        "w_ploss_count",
        "w_bytes",
        "w_cache_hits",
        "w_cache_cacheable",
        "w_delivery_rate_sum",
        "w_delivery_rate_count",
        "w_non_tq_count",
        "w_retrans_pos_count",
        "w_retrans_unverified_count",
        "w_tcp_count",
        "w_ttfb_count",
        "w_tcp_rtt_sum",
        "w_ploss_sum",
        "tcp_rtt_sk_wf",
        "ttfb_sk_wf",
        "rtt_min_sk_wf",
        "rtt_cong_sk_wf",
        "rtt_var_sk_wf",
        "throughput_sk_wf",
        "w_hit_cnt",
        "w_miss_cnt",
        "w_pass_cnt",
        "w_synth_cnt",
        "w_origin_cnt",
        "w_shield_hit",
        "w_shield_cacheable",
        "w_bandwidth_saved",
        "w_total_bytes",
        "w_sum_hit_elapsed",
        "w_cnt_hit_elapsed",
        "w_sum_miss_elapsed",
        "w_cnt_miss_elapsed",
        "w_elapsed_hist",
        "w_waf_sample_cnt",
        "w_waf_inspected",
        "w_waf_blocked",
        "w_waf_logged",
        "w_waf_passed",
        "w_waf_sig_cnt",
        "w_proto_sample_cnt",
        "w_http3_cnt",
        "w_h2_cnt",
        "w_h11_cnt",
        "w_tls_sample_cnt",
        "w_tls_cnt",
        "w_ipv6_sample_cnt",
        "w_ipv6_cnt",
        "w_bot_requests",
        "w_verified_bots",
        "w_ua_cnt",
        "w_events",
        "w_bs_true_cnt",
        "w_su_true_cnt",
        "w_br_sum",
        "w_br_cnt",
        "w_bl_sum",
        "w_bl_cnt",
        "w_util_sum",
        "w_util_cnt",
        "w_bl_hist",
        "w_mtp_hist",
        "w_br_sum_v",
        "w_br_cnt_v",
        "w_br_sum_all",
        "w_br_cnt_all",
        "w_bl_sum_v",
        "w_bl_cnt_v",
        "w_bl_sum_all",
        "w_bl_cnt_all",
        "w_mtp_hist_v",
        "w_mtp_hist_all",
        "w_verified_count",
        "w_impersonator_count",
        "w_unverified_count",
        "w_missing_ttl",
        "w_missing_encoding",
        "w_ttl_sum",
        "w_ttl_count",
        "w_b_reqs",
        "w_event_count",
        "w_value_sum",
        "w_error_count",
        "url_is_probe",
        *MATERIALIZED_CMCD_COLS,
        *PROMOTED_CF_COLUMNS,
    }
)
CLICKHOUSE_ALLOWED_TABLES = frozenset({CLICKHOUSE_FACT_TABLE}) | CLICKHOUSE_HIGH_SCALE_TABLES
CLICKHOUSE_TABLE_COLUMNS = {
    CLICKHOUSE_FACT_TABLE: frozenset(CLICKHOUSE_FACT_COLUMNS),
    **{table: CLICKHOUSE_HIGH_SCALE_COLUMNS for table in CLICKHOUSE_HIGH_SCALE_TABLES},
}
_DDL_PASSWORD = re.compile(r"(\bIDENTIFIED\s+WITH\s+\w+\s+BY\s+)'(?:[^'\\]|\\.|'')*'", re.IGNORECASE)

# Per-query settings callers may add. They travel as HTTP settings, never as SQL text where a user
# comment could swallow them. Read settings may only narrow work; the insert token only deduplicates retries;
# max_execution_time is bounded to (0, 300] seconds in ClickHouseClient.execute().
_QUERY_SETTINGS = frozenset(
    {
        "additional_table_filters",
        "date_time_input_format",
        "join_algorithm",
        "max_block_size",
        "max_execution_time",
        "max_bytes_before_external_group_by",
        "max_bytes_before_external_join",
        "max_result_rows",
        "result_overflow_mode",
        "max_rows_to_read",
        "read_overflow_mode",
        "max_threads",
        "ignore_data_skipping_indices",
        "optimize_aggregation_in_order",
        "optimize_read_in_order",
        "enable_shared_storage_snapshot_in_query",
        "insert_deduplication_token",
        "schema_inference_mode",
        "log_comment",
    }
)
_ALLOWED_JOIN_ALGORITHMS = frozenset(
    {
        "auto",
        "default",
        "full_sorting_merge",
        "grace_hash",
        "hash",
        "partial_merge",
    }
)
_MAX_EXTERNAL_JOIN_BYTES = 64 * 1024 * 1024 * 1024
_INT_SETTING_RE = re.compile(r"^[0-9]+$")


def _validate_join_algorithm(value: str) -> str:
    if not isinstance(value, str) or value not in _ALLOWED_JOIN_ALGORITHMS:
        allowed = ", ".join(sorted(_ALLOWED_JOIN_ALGORITHMS))
        raise ValueError(f"ClickHouse query setting 'join_algorithm' must be one of: {allowed}")
    return value


def _validate_max_bytes_before_external_join(value: str) -> int:
    if not isinstance(value, str) or not _INT_SETTING_RE.fullmatch(value):
        raise ValueError(
            "ClickHouse query setting 'max_bytes_before_external_join' must be a non-negative integer byte count"
        )
    parsed = int(value)
    if parsed > _MAX_EXTERNAL_JOIN_BYTES:
        raise ValueError(
            f"ClickHouse query setting 'max_bytes_before_external_join' must be <= {_MAX_EXTERNAL_JOIN_BYTES}"
        )
    return parsed


_PARAM_ESCAPES = {
    ord("\\"): "\\\\",
    ord("\n"): "\\n",
    ord("\t"): "\\t",
    ord("\r"): "\\r",
    ord("\0"): "\\0",
    ord("\b"): "\\b",
    ord("\f"): "\\f",
}


class ClickHouseError(RuntimeError):
    """Sanitized failure; insert timeouts can mean an ambiguously committed write."""

    def __init__(self, reason: str, *, query_id: str, status_code: int | None = None, ch_code: int | None = None):
        self.query_id = query_id
        self.status_code = status_code
        self.ch_code = ch_code
        self.reason = reason
        suffix = f" (HTTP {status_code})" if status_code is not None else ""
        super().__init__(f"ClickHouse {reason}{suffix}; query_id={query_id}")


CLICKHOUSE_SCHEMA_VERSION = 2
FACT_TYPES = (
    ("service_id", "String"),
    ("batch_id", "String"),
    ("source_identity", "String"),
    ("row_ordinal", "UInt64"),
    ("generation", "String"),
    ("timestamp", "DateTime64(6, 'UTC')"),
    ("country", "Nullable(String)"),
    ("ip", "Nullable(String)"),
    ("url", "Nullable(String)"),
    ("conn_requests", "Nullable(Int64)"),
)
CLICKHOUSE_FACT_DDL = """
CREATE TABLE IF NOT EXISTS log_facts (
    service_id String,
    batch_id String,
    source_identity String,
    row_ordinal UInt64,
    generation String,
    timestamp DateTime64(6, 'UTC'),
    country Nullable(String),
    ip Nullable(String),
    url Nullable(String),
    conn_requests Nullable(Int64)
) ENGINE = ReplacingMergeTree
PARTITION BY (service_id, generation)
ORDER BY (service_id, generation, batch_id, row_ordinal)
"""

MAX_DATASET_ROWS = 1_000_000
MAX_BATCH_ROWS = 10_000
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024
MAX_ROW_BYTES = 64 * 1024
PUBLICATION_HEARTBEAT_S = 60
PAYLOAD_COLUMNS = ("source_identity", "row_ordinal", "timestamp", "country", "ip", "url", "conn_requests")
ARTIFACT_SCHEMA = pa.schema(
    [
        ("source_identity", pa.string()),
        ("row_ordinal", pa.uint64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
        ("country", pa.string()),
        ("ip", pa.string()),
        ("url", pa.string()),
        ("conn_requests", pa.int64()),
    ]
)


@dataclass(frozen=True)
class Dataset:
    service_id: str
    dataset_id: str
    catalog_identity: str
    source_table: str
    source_snapshot: int
    coverage_start: datetime
    coverage_end: datetime
    expires_at: datetime
    expected_rows: int
    canonical_digest: str
    schema_version: int = CLICKHOUSE_SCHEMA_VERSION


@dataclass(frozen=True)
class Artifact:
    service_id: str
    dataset_id: str
    batch_id: str
    artifact_uri: str
    content_hash: str
    canonical_digest: str
    byte_size: int
    ordinal_start: int
    row_count: int


def _construct(cls: Any, row: Any) -> Any:
    return cls(**{name: row[name] for name in cls.__dataclass_fields__})


@dataclass(frozen=True)
class DurableBatch:
    artifact: Artifact
    rows: tuple[tuple, ...]


@dataclass(frozen=True)
class PublicationResult:
    batch_id: str
    status: str
    row_count: int = 0
    fence: int | None = None


@dataclass(frozen=True)
class ReplayResult:
    generation: str
    attempted: int
    published: int
    activated: bool


__all__ = [
    "ARTIFACT_SCHEMA",
    "Artifact",
    "CLICKHOUSE_ALLOWED_TABLES",
    "CLICKHOUSE_FACT_COLUMNS",
    "CLICKHOUSE_FACT_DDL",
    "CLICKHOUSE_FACT_TABLE",
    "CLICKHOUSE_HIGH_SCALE_COLUMNS",
    "CLICKHOUSE_HIGH_SCALE_TABLES",
    "CLICKHOUSE_SCHEMA_VERSION",
    "CLICKHOUSE_TABLE_COLUMNS",
    "ClickHouseError",
    "Dataset",
    "DurableBatch",
    "FACT_TYPES",
    "MATERIALIZED_CMCD_COLS",
    "MAX_ARTIFACT_BYTES",
    "MAX_BATCH_ROWS",
    "MAX_DATASET_ROWS",
    "MAX_ROW_BYTES",
    "PAYLOAD_COLUMNS",
    "PublicationResult",
    "ReplayResult",
    "_ALLOWED_JOIN_ALGORITHMS",
    "_DDL_PASSWORD",
    "_MAX_EXTERNAL_JOIN_BYTES",
    "_PARAM_ESCAPES",
    "_PARAM_NAME",
    "_QUERY_SETTINGS",
    "_construct",
    "_validate_join_algorithm",
    "_validate_max_bytes_before_external_join",
]
