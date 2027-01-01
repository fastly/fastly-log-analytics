"""Typed archive, deployment profile, serving-volume contracts, and verified archive publication for the high-scale plane."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, TypeGuard
from uuid import UUID, uuid5

if TYPE_CHECKING:
    from backend.high_scale._native import PreEncodedDerivedTable

import structlog
import zstandard as zstd
from cachetools import LRUCache
from pydantic_core import to_json

from backend.core import json_compat
from backend.core.clickhouse import CLICKHOUSE_HIGH_SCALE_TABLES, get_clickhouse_client
from backend.core.clickhouse import ClickHouseClient as HttpClickHouseClient
from backend.core.clickhouse.client import validate_insert_target
from backend.core.clickhouse.constants import (
    _SYSTEM_MATERIALIZED_CF_SPECS,
    PROMOTED_CF_COLUMNS,
    PROMOTED_CF_KEYS,
    PUBLICATION_HEARTBEAT_S,
    REQUEST_FACTS_V2_TABLE,
    effective_request_facts_v1_write_enabled,
    request_facts_v2_dual_write_enabled,
    weighted_rollups_write_enabled,
)
from backend.core.clickhouse.rowbinary import (
    CMCD_DERIVED_COLUMNS,
    _parse_ch_bool,
    _parse_ch_f64_or_null,
    _parse_ch_i64_or_null,
    _parse_ch_ipv6_or_null,
    _parse_ch_uint_or_null,
    cmcd_derived_values,
)

logger = structlog.get_logger("backend.high_scale.archive")

from backend.core.catalog import get_materialized_cf_specs
from backend.high_scale._common import _parse_iso_utc_cached, recover_request_timestamp
from backend.high_scale._common import finite_float as _finite
from backend.high_scale.archive.manifests import PublicationResult, build_cmcd_projection_key
from backend.high_scale.capture import WAF_RULE_FIELDS, capture_masks, covers, insight_capture_mask
from backend.high_scale.request_facts_v2_migration import (
    _CF_BOOL_DEFAULT_ZERO,
    _CF_NULLABLE_BOOL,
    _CF_NULLABLE_FLOAT64,
    _CF_NULLABLE_INT64,
    _CF_NULLABLE_UINT8,
    _CF_NULLABLE_UINT16,
    _CF_NULLABLE_UINT32,
    _CF_NULLABLE_UINT64,
    _CF_UINT32_DEFAULT_ZERO,
    REQUEST_FACTS_V2_COLUMN_TYPES,
    REQUEST_FACTS_V2_COLUMNS,
    URL_IS_PROBE_COLUMN,
    ensure_url_is_probe_column,
    is_url_probe,
)
from backend.high_scale.sampling import canonical_sample_prob

_MV_QUERY_FILES: dict[str, str] = {
    "request_insight_hourly_v2_mv": "request_schema.sql",
    "slo_burn_5m_mv": "slo_burn_mv.sql",
    "slo_burn_hourly_mv": "slo_burn_mv.sql",
}

_SCHEMA_FILES = [
    "publication_schema.sql",
    "request_schema.sql",
    "request_facts_v2_schema.sql",
    "rum_schema.sql",
    "cmcd_schema.sql",
    "rum_aggregate_schema.sql",
    "cmcd_aggregate_schema.sql",
    "cmcd_rollup_schema.sql",
    "session_rollup_schema.sql",
    "origin_schema.sql",
    "network_schema.sql",
    "security_schema.sql",
    "performance_schema.sql",
    "value_schema.sql",
    "assets_schema.sql",
    "slo_burn_mv.sql",
]


def prepare_schema_sql(content: str, *, replicated: bool | None = None) -> str:
    """Adapt replicated ClickHouse DDL to standalone engines when not running in HA mode."""
    if replicated is None:
        from backend.high_scale.archive.topology import topology_from_environment

        replicated = topology_from_environment().production_ha
    if replicated:
        return content
    content = re.sub(
        r"ReplicatedReplacingMergeTree\((.*?)\)\s*\('/clickhouse/[^']+',\s*'[^']+'\)",
        r"ReplacingMergeTree(\1)",
        content,
    )
    content = re.sub(r"ReplicatedMergeTree\('/clickhouse/[^']+',\s*'[^']+'\)", "MergeTree()", content)
    content = re.sub(r"ReplicatedSummingMergeTree\('/clickhouse/[^']+',\s*'[^']+'\)", "SummingMergeTree()", content)
    content = re.sub(
        r"ReplicatedAggregatingMergeTree\('/clickhouse/[^']+',\s*'[^']+'\)", "AggregatingMergeTree()", content
    )
    return re.sub(
        r"ReplicatedReplacingMergeTree\(([^)]+)\)\n\s*\('[^']+',\s*'[^']+'\)", r"ReplacingMergeTree(\1)", content
    )


def apply_schema_files(execute: Callable[[str], object], log: logging.Logger, message: str) -> None:
    sql_root = Path(__file__).resolve().parent.parent / "sql"
    for filename in _SCHEMA_FILES:
        path = sql_root / filename
        if not path.exists():
            continue
        content = prepare_schema_sql(path.read_text("utf-8"))
        cleaned = "\n".join(line for line in content.splitlines() if not line.lstrip().startswith("--"))
        for raw_stmt in cleaned.split(";"):
            stmt = raw_stmt.strip()
            if stmt:
                try:
                    execute(stmt)
                except Exception as e:
                    fallback_stmt = re.sub(
                        r",\s*(?:map_serialization_version|map_serialization_version_for_zero_level_parts|map_buckets_strategy|max_buckets_in_map|map_buckets_min_avg_size)\s*=\s*[^,;\n]+",
                        "",
                        stmt,
                    )
                    if fallback_stmt != stmt:
                        try:
                            execute(fallback_stmt)
                            continue
                        except Exception:
                            pass
                    log.warning(message, filename, e)


def _extract_mv_select_sql(mv_name: str) -> str | None:
    filename = _MV_QUERY_FILES.get(mv_name)
    if not filename:
        return None
    path = Path(__file__).resolve().parent.parent / "sql" / filename
    if not path.exists():
        return None
    content = path.read_text("utf-8")
    pattern = re.compile(
        rf"CREATE\s+MATERIALIZED\s+VIEW\s+IF\s+NOT\s+EXISTS\s+{re.escape(mv_name)}\b.*?\bAS\s+(SELECT\b.*?);",
        re.DOTALL | re.IGNORECASE,
    )
    match = pattern.search(content)
    return match.group(1).strip() if match else None


_PUBLICATION_TTL_DAYS = 60
_PUBLICATION_TTL_SQL = f"toDateTime(updated_at) + INTERVAL {_PUBLICATION_TTL_DAYS} DAY"
_PUBLICATION_TTL_PRESENT_RE = re.compile(
    rf"TTL\s+toDateTime\(updated_at\)\s*\+\s*(?:toIntervalDay\({_PUBLICATION_TTL_DAYS}\)|INTERVAL\s+{_PUBLICATION_TTL_DAYS}\s+DAY)",
    re.IGNORECASE,
)
_PUBLICATION_STATE_ENUM_SQL = "Enum8('pending' = 1, 'visible' = 2, 'retired' = 3)"
_PUBLICATION_STATE_RETIRED_RE = re.compile(r"'retired'\s*=\s*3\b")


def _ensure_publication_state_enum(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        rows = (
            client.execute(
                "SELECT type FROM system.columns "
                "WHERE database = currentDatabase() "
                "AND table = 'high_scale_batch_publications' "
                "AND name = 'publication_state'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect high_scale_batch_publications.publication_state type: %s", exc)
        return
    if not rows or not isinstance(rows[0], Mapping):
        return
    col_type = str(rows[0].get("type") or "")
    if _PUBLICATION_STATE_RETIRED_RE.search(col_type):
        return
    try:
        client.execute(
            f"ALTER TABLE high_scale_batch_publications MODIFY COLUMN publication_state {_PUBLICATION_STATE_ENUM_SQL}"
        )
        log.info("Added 'retired' state to high_scale_batch_publications.publication_state")
    except Exception as exc:
        log.warning("Failed to extend high_scale_batch_publications.publication_state enum: %s", exc)


def _ensure_publication_table_ttl(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        rows = (
            client.execute(
                "SELECT engine_full FROM system.tables "
                "WHERE database = currentDatabase() AND name = 'high_scale_batch_publications'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect high_scale_batch_publications TTL: %s", exc)
        return
    if not rows or not isinstance(rows[0], Mapping):
        return
    engine_full = str(rows[0].get("engine_full") or "")
    if _PUBLICATION_TTL_PRESENT_RE.search(engine_full):
        return
    try:
        client.execute(f"ALTER TABLE high_scale_batch_publications MODIFY TTL {_PUBLICATION_TTL_SQL}")
        log.info("Applied %d-day TTL to high_scale_batch_publications", _PUBLICATION_TTL_DAYS)
    except Exception as exc:
        log.warning("Failed to apply TTL to high_scale_batch_publications: %s", exc)


_BATCH_ID_INDEX_TABLES: tuple[str, ...] = (
    "high_scale_batch_publications",
    "cmcd_projection_facts",
    "origin_minute_dimensions",
    "request_aggregates",
    "performance_minute_dimensions",
    "performance_minute_summary",
    "performance_scatter_samples",
    "assets_minute_dims",
    "assets_minute_hotspots",
    "origin_minute_summary",
)


def _ensure_publication_batch_id_index(client: HttpClickHouseClient, log: logging.Logger) -> None:
    for table in _BATCH_ID_INDEX_TABLES:
        try:
            table_rows = (
                client.execute(
                    f"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = '{table}'"
                )
                or []
            )
        except Exception as exc:
            log.warning("Failed to inspect %s existence: %s", table, exc)
            continue
        if not table_rows:
            continue
        try:
            idx_rows = (
                client.execute(
                    "SELECT name FROM system.data_skipping_indices "
                    f"WHERE database = currentDatabase() AND table = '{table}' AND name = 'idx_batch_id'"
                )
                or []
            )
        except Exception as exc:
            log.warning("Failed to inspect %s idx_batch_id: %s", table, exc)
            continue
        if any(isinstance(row, Mapping) and row.get("name") == "idx_batch_id" for row in idx_rows):
            continue
        idx_spec = (
            "bloom_filter(0.01) GRANULARITY 1"
            if table in {"high_scale_batch_publications", "request_aggregates"}
            else "bloom_filter(0.01) GRANULARITY 4"
        )
        try:
            client.execute(f"ALTER TABLE {table} ADD INDEX IF NOT EXISTS idx_batch_id batch_id TYPE {idx_spec}")
            client.execute(f"ALTER TABLE {table} MATERIALIZE INDEX idx_batch_id SETTINGS mutations_sync = 0")
            log.info("Added and scheduled materialization of idx_batch_id on %s", table)
        except Exception as exc:
            log.warning("Failed to add idx_batch_id to %s: %s", table, exc)


_PERFORMANCE_SUMMARY_TTL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("ttl_lt_60s", "UInt64 DEFAULT 0"),
    ("ttl_1m_1h", "UInt64 DEFAULT 0"),
    ("ttl_1h_1d", "UInt64 DEFAULT 0"),
    ("ttl_gt_1d", "UInt64 DEFAULT 0"),
    ("ttl_semantic_version", "UInt8 DEFAULT 0"),
)


def _ensure_performance_summary_ttl_columns(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        rows = (
            client.execute(
                "SELECT name FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'performance_minute_summary'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect performance_minute_summary columns: %s", exc)
        return
    if not rows:
        return
    existing = {str(row.get("name") or "") for row in rows if isinstance(row, Mapping)}
    alters = [
        f"ADD COLUMN IF NOT EXISTS `{name}` {col_type}"
        for name, col_type in _PERFORMANCE_SUMMARY_TTL_COLUMNS
        if name not in existing
    ]
    if not alters:
        return
    try:
        client.execute(f"ALTER TABLE performance_minute_summary {', '.join(alters)}")
        log.info("Added %d TTL columns to performance_minute_summary", len(alters))
    except Exception as exc:
        log.warning("Failed to add TTL columns to performance_minute_summary: %s", exc)


_NETWORK_DIMENSION_R45_COLUMNS: tuple[tuple[str, str], ...] = (
    ("bytes", "UInt64 DEFAULT 0"),
    ("cache_hits", "UInt64 DEFAULT 0"),
    ("cache_cacheable", "UInt64 DEFAULT 0"),
    ("delivery_rate_sum", "Float64 DEFAULT 0"),
    ("delivery_rate_count", "UInt64 DEFAULT 0"),
    ("non_tq_count", "UInt64 DEFAULT 0"),
    ("retrans_pos_count", "UInt64 DEFAULT 0"),
    ("retrans_unverified_count", "UInt64 DEFAULT 0"),
    ("tcp_count", "UInt64 DEFAULT 0"),
    ("lat", "Nullable(Float64) DEFAULT NULL"),
    ("lon", "Nullable(Float64) DEFAULT NULL"),
    ("ttfb_count", "UInt64 DEFAULT 0"),
    ("tcp_rtt_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("tcp_rtt_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("ttfb_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("ttfb_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_min_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_min_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_cong_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_cong_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_var_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("rtt_var_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("throughput_sk_v", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
    ("throughput_sk_w", "Array(UInt32) DEFAULT [] CODEC(ZSTD(1))"),
    ("semantic_version", "UInt8 DEFAULT 1"),
)


def _ensure_network_dimension_columns(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        rows = (
            client.execute(
                "SELECT name FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'network_minute_dimensions'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect network_minute_dimensions columns: %s", exc)
        return
    if not rows:
        return
    existing = {str(row.get("name") or "") for row in rows if isinstance(row, Mapping)}
    alters = [
        f"ADD COLUMN IF NOT EXISTS `{name}` {col_type}"
        for name, col_type in _NETWORK_DIMENSION_R45_COLUMNS
        if name not in existing
    ]
    if not alters:
        return
    try:
        client.execute(f"ALTER TABLE network_minute_dimensions {', '.join(alters)}")
        log.info("Added %d R45 columns to network_minute_dimensions", len(alters))
    except Exception as exc:
        log.warning("Failed to add R45 columns to network_minute_dimensions: %s", exc)


def _ensure_network_by_dim_projection_dropped(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Drop redundant ``by_dim`` projection that duplicates all sketch columns on ``network_minute_dimensions``."""
    try:
        rows = (
            client.execute(
                "SELECT name FROM system.projections "
                "WHERE database = currentDatabase() AND table = 'network_minute_dimensions' AND name = 'by_dim'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect network_minute_dimensions projections: %s", exc)
        return
    if not rows:
        return
    try:
        client.execute("ALTER TABLE network_minute_dimensions DROP PROJECTION IF EXISTS by_dim")
        log.info("Dropped redundant by_dim projection from network_minute_dimensions")
    except Exception as exc:
        log.warning("Failed to drop by_dim projection from network_minute_dimensions: %s", exc)


_ROUND9_WEIGHTED_COLUMNS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    ("request_aggregates", (("w_request_count", "Float64 DEFAULT 0"),)),
    ("request_aggregates_v2", (("w_request_count", "Float64 DEFAULT 0"),)),
    ("request_aggregates_1h_v2", (("w_request_count", "Float64 DEFAULT 0"),)),
    ("request_aggregates_1h_v2_marker", (("source_w_requests", "Float64 DEFAULT 0"),)),
    (
        "performance_minute_dimensions",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_latency_count", "Float64 DEFAULT 0"),
            ("w_latency_sum_ms", "Nullable(Float64) DEFAULT NULL"),
            ("latency_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
        ),
    ),
    (
        "performance_minute_dimensions_v2",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_latency_count", "Float64 DEFAULT 0"),
            ("w_latency_sum_ms", "Nullable(Float64) DEFAULT NULL"),
            ("latency_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
        ),
    ),
    (
        "performance_minute_summary",
        (
            ("w_component_count", "Float64 DEFAULT 0"),
            ("w_first_byte_count", "Float64 DEFAULT 0"),
            ("w_last_byte_count", "Float64 DEFAULT 0"),
            ("w_edge_processing_sum_ms", "Float64 DEFAULT 0"),
            ("w_origin_wait_sum_ms", "Float64 DEFAULT 0"),
            ("w_origin_download_sum_ms", "Float64 DEFAULT 0"),
            ("w_client_download_sum_ms", "Float64 DEFAULT 0"),
            ("w_ttl_lt_60s", "Float64 DEFAULT 0"),
            ("w_ttl_1m_1h", "Float64 DEFAULT 0"),
            ("w_ttl_1h_1d", "Float64 DEFAULT 0"),
            ("w_ttl_gt_1d", "Float64 DEFAULT 0"),
        ),
    ),
    (
        "origin_minute_summary",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_misses", "Float64 DEFAULT 0"),
            ("w_passes", "Float64 DEFAULT 0"),
            ("w_origin_5xx", "Float64 DEFAULT 0"),
            ("w_status_count", "Float64 DEFAULT 0"),
            ("w_origin_bytes", "Float64 DEFAULT 0"),
            ("w_latency_count", "Float64 DEFAULT 0"),
            ("w_ttlb_count", "Float64 DEFAULT 0"),
            ("w_overhead_count", "Float64 DEFAULT 0"),
            ("w_origin_bytes_count", "Float64 DEFAULT 0"),
            ("latency_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("ttlb_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("overhead_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("origin_bytes_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
        ),
    ),
    (
        "origin_minute_dimensions",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_origin_5xx", "Float64 DEFAULT 0"),
            ("w_origin_bytes", "Float64 DEFAULT 0"),
            ("w_latency_count", "Float64 DEFAULT 0"),
            ("latency_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
        ),
    ),
    (
        "network_minute_dimensions",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_errors", "Float64 DEFAULT 0"),
            ("w_tcp_rtt_count", "Float64 DEFAULT 0"),
            ("w_ploss_count", "Float64 DEFAULT 0"),
            ("w_bytes", "Float64 DEFAULT 0"),
            ("w_cache_hits", "Float64 DEFAULT 0"),
            ("w_cache_cacheable", "Float64 DEFAULT 0"),
            ("w_delivery_rate_sum", "Float64 DEFAULT 0"),
            ("w_delivery_rate_count", "Float64 DEFAULT 0"),
            ("w_non_tq_count", "Float64 DEFAULT 0"),
            ("w_retrans_pos_count", "Float64 DEFAULT 0"),
            ("w_retrans_unverified_count", "Float64 DEFAULT 0"),
            ("w_tcp_count", "Float64 DEFAULT 0"),
            ("w_ttfb_count", "Float64 DEFAULT 0"),
            ("w_tcp_rtt_sum", "Nullable(Float64) DEFAULT NULL"),
            ("w_ploss_sum", "Nullable(Float64) DEFAULT NULL"),
            ("tcp_rtt_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("ttfb_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("rtt_min_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("rtt_cong_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("rtt_var_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
            ("throughput_sk_wf", "Array(Float64) DEFAULT [] CODEC(ZSTD(1))"),
        ),
    ),
    (
        "value_minute_summary",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_hit_cnt", "Float64 DEFAULT 0"),
            ("w_miss_cnt", "Float64 DEFAULT 0"),
            ("w_pass_cnt", "Float64 DEFAULT 0"),
            ("w_synth_cnt", "Float64 DEFAULT 0"),
            ("w_origin_cnt", "Float64 DEFAULT 0"),
            ("w_shield_hit", "Float64 DEFAULT 0"),
            ("w_shield_cacheable", "Float64 DEFAULT 0"),
            ("w_bandwidth_saved", "Float64 DEFAULT 0"),
            ("w_total_bytes", "Float64 DEFAULT 0"),
            ("w_sum_hit_elapsed", "Float64 DEFAULT 0"),
            ("w_cnt_hit_elapsed", "Float64 DEFAULT 0"),
            ("w_sum_miss_elapsed", "Float64 DEFAULT 0"),
            ("w_cnt_miss_elapsed", "Float64 DEFAULT 0"),
            ("w_waf_sample_cnt", "Float64 DEFAULT 0"),
            ("w_waf_inspected", "Float64 DEFAULT 0"),
            ("w_waf_blocked", "Float64 DEFAULT 0"),
            ("w_waf_logged", "Float64 DEFAULT 0"),
            ("w_waf_passed", "Float64 DEFAULT 0"),
            ("w_waf_sig_cnt", "Float64 DEFAULT 0"),
            ("w_proto_sample_cnt", "Float64 DEFAULT 0"),
            ("w_http3_cnt", "Float64 DEFAULT 0"),
            ("w_h2_cnt", "Float64 DEFAULT 0"),
            ("w_h11_cnt", "Float64 DEFAULT 0"),
            ("w_tls_sample_cnt", "Float64 DEFAULT 0"),
            ("w_tls_cnt", "Float64 DEFAULT 0"),
            ("w_ipv6_sample_cnt", "Float64 DEFAULT 0"),
            ("w_ipv6_cnt", "Float64 DEFAULT 0"),
            ("w_bot_requests", "Float64 DEFAULT 0"),
            ("w_verified_bots", "Float64 DEFAULT 0"),
            ("w_ua_cnt", "Float64 DEFAULT 0"),
            ("w_elapsed_hist", "SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1))"),
        ),
    ),
    (
        "cmcd_minute_summary",
        (
            ("w_events", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bs_true_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_su_true_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_sum", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_sum", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_util_sum", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_util_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_hist", "SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1))"),
            ("w_mtp_hist", "SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1))"),
        ),
    ),
    (
        "cmcd_minute_dims",
        (
            ("w_request_count", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bs_true_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_sum", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
        ),
    ),
    (
        "cmcd_session_minute",
        (
            ("w_events", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bs_true_cnt", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_sum_v", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_cnt_v", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_sum_all", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_br_cnt_all", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_sum_v", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_cnt_v", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_sum_all", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_bl_cnt_all", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),
            ("w_mtp_hist_v", "SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1))"),
            ("w_mtp_hist_all", "SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1))"),
        ),
    ),
    ("cmcd_projection_facts", (("sample_prob", "Float64 DEFAULT 1"),)),
    (
        "security_minute_dimensions",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_verified_count", "Float64 DEFAULT 0"),
            ("w_impersonator_count", "Float64 DEFAULT 0"),
            ("w_unverified_count", "Float64 DEFAULT 0"),
        ),
    ),
    (
        "assets_minute_dims",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_bytes", "Float64 DEFAULT 0"),
            ("w_missing_ttl", "Float64 DEFAULT 0"),
            ("w_missing_encoding", "Float64 DEFAULT 0"),
        ),
    ),
    (
        "assets_minute_hotspots",
        (
            ("w_requests", "Float64 DEFAULT 0"),
            ("w_bytes", "Float64 DEFAULT 0"),
            ("w_ttl_sum", "Float64 DEFAULT 0"),
            ("w_ttl_count", "Float64 DEFAULT 0"),
        ),
    ),
    ("session_gap_buckets", (("w_b_reqs", "SimpleAggregateFunction(sum, Float64) DEFAULT 0"),)),
    ("session_gap_buckets_settled_v1", (("w_b_reqs", "Float64 DEFAULT 0"),)),
    ("session_gap_buckets_settled_v1_marker", (("source_w_requests", "Float64 DEFAULT 0"),)),
    (
        "rum_vitals_aggregates",
        (
            ("w_event_count", "Float64 DEFAULT 0"),
            ("w_value_sum", "Float64 DEFAULT 0"),
        ),
    ),
    ("rum_error_aggregates", (("w_error_count", "Float64 DEFAULT 0"),)),
)


def _ensure_round9_weighted_columns(client: HttpClickHouseClient, log: logging.Logger) -> None:
    tables_sql = ", ".join(f"'{table}'" for table, _ in _ROUND9_WEIGHTED_COLUMNS)
    try:
        rows = (
            client.execute(
                f"SELECT table, name FROM system.columns WHERE database = currentDatabase() AND table IN ({tables_sql})"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect Round 9 weighted rollup columns: %s", exc)
        return
    existing_by_table: dict[str, set[str]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        table_name = str(row.get("table") or "")
        col_name = str(row.get("name") or "")
        if table_name and col_name:
            existing_by_table.setdefault(table_name, set()).add(col_name)
    for table, columns in _ROUND9_WEIGHTED_COLUMNS:
        existing = existing_by_table.get(table)
        if not existing:
            continue
        alters = [f"ADD COLUMN IF NOT EXISTS `{name}` {col_type}" for name, col_type in columns if name not in existing]
        if not alters:
            continue
        try:
            client.execute(f"ALTER TABLE {table} {', '.join(alters)}")
            log.info("Added %d Round 9 weighted columns to %s", len(alters), table)
        except Exception as exc:
            log.warning("Failed to add Round 9 weighted columns to %s: %s", table, exc)


_REQUEST_AGGREGATES_1H_V2_PROJECTIONS: tuple[tuple[str, str], ...] = (
    (
        "proj_client_ip_ge_100",
        "SELECT service_id, dimension, bucket_start, generation, value, request_count, w_request_count "
        "WHERE dimension = 'client_ip' "
        "AND if(w_request_count > 0, w_request_count, toFloat64(request_count)) >= 100.0 "
        "ORDER BY (service_id, bucket_start, generation, value)",
    ),
    (
        "proj_hour_totals",
        "SELECT service_id, dimension, bucket_start, generation, "
        "sum(if(w_request_count > 0, w_request_count, toFloat64(request_count))) "
        "GROUP BY service_id, dimension, bucket_start, generation",
    ),
)


def _ensure_request_aggregates_1h_v2_projections(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        table_rows = (
            client.execute(
                "SELECT name FROM system.tables "
                "WHERE database = currentDatabase() AND name = 'request_aggregates_1h_v2'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect request_aggregates_1h_v2 existence: %s", exc)
        return
    if not table_rows:
        return
    try:
        proj_rows = (
            client.execute(
                "SELECT name FROM system.projections "
                "WHERE database = currentDatabase() AND table = 'request_aggregates_1h_v2'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect request_aggregates_1h_v2 projections: %s", exc)
        return
    existing = {str(row.get("name") or "") for row in proj_rows if isinstance(row, Mapping)}
    for name, body in _REQUEST_AGGREGATES_1H_V2_PROJECTIONS:
        if name in existing:
            continue
        try:
            client.execute(f"ALTER TABLE request_aggregates_1h_v2 ADD PROJECTION IF NOT EXISTS {name} ({body})")
            client.execute(
                f"ALTER TABLE request_aggregates_1h_v2 MATERIALIZE PROJECTION {name} SETTINGS mutations_sync = 0"
            )
            log.info("Added and scheduled materialization of %s on request_aggregates_1h_v2", name)
        except Exception as exc:
            log.warning("Failed to add projection %s to request_aggregates_1h_v2: %s", name, exc)


# CREATE TABLE IF NOT EXISTS never reaches an installed table, so these are added to it when it has no value of its own.
_UPGRADED_TABLE_SETTINGS = ("ttl_only_drop_parts", "min_bytes_for_wide_part", "merge_selector_base")


def _declared_table_settings() -> dict[str, dict[str, str]]:
    sql_root = Path(__file__).resolve().parent.parent / "sql"
    declared: dict[str, dict[str, str]] = {}
    for filename in _SCHEMA_FILES:
        for stmt in (sql_root / filename).read_text("utf-8").split(";"):
            table = re.search(r"^CREATE TABLE IF NOT EXISTS (\w+)", stmt, re.MULTILINE)
            clause = re.search(r"^SETTINGS\b(.*)", stmt, re.MULTILINE | re.DOTALL)
            if not table or not clause:
                continue
            settings = dict(re.findall(r"(\w+)\s*=\s*([\w.]+)", clause.group(1)))
            wanted = {name: settings[name] for name in _UPGRADED_TABLE_SETTINGS if name in settings}
            if wanted:
                declared[table.group(1)] = wanted
    return declared


def _ensure_table_settings(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        rows = client.execute("SELECT name, engine_full FROM system.tables WHERE database = currentDatabase()") or []
    except Exception as exc:
        log.warning("Failed to inspect table settings: %s", exc)
        return
    declared = _declared_table_settings()
    for row in rows:
        if not isinstance(row, Mapping) or not row.get("engine_full"):
            continue
        table = str(row.get("name") or "")
        engine_full = str(row["engine_full"])
        missing = [
            f"{name} = {value}"
            for name, value in declared.get(table, {}).items()
            if not re.search(rf"\b{name}\s*=", engine_full)
        ]
        if not missing:
            continue
        try:
            client.execute(f"ALTER TABLE {table} MODIFY SETTING {', '.join(missing)}")
            log.info("Applied %s to %s", ", ".join(missing), table)
        except Exception as exc:
            log.warning("Failed to update settings on %s: %s", table, exc)


_MAP_BASIC_TABLES: tuple[str, ...] = ("request_facts", "request_facts_v2", "cmcd_projection_facts")
_LEGACY_MAP_BUCKET_SETTINGS: tuple[str, ...] = (
    "map_buckets_strategy",
    "max_buckets_in_map",
    "map_buckets_min_avg_size",
)
_MAP_BASIC_SETTING_VALUES: tuple[tuple[str, str], ...] = (
    ("map_serialization_version", "'basic'"),
    ("map_serialization_version_for_zero_level_parts", "'basic'"),
)


def _ensure_map_basic_settings(client: HttpClickHouseClient, log: logging.Logger) -> None:
    tables_sql = ", ".join(f"'{table}'" for table in _MAP_BASIC_TABLES)
    try:
        rows = (
            client.execute(
                "SELECT name, engine_full FROM system.tables "
                f"WHERE database = currentDatabase() AND name IN ({tables_sql})"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect map serialization settings: %s", exc)
        return
    for row in rows:
        if not isinstance(row, Mapping) or not row.get("engine_full"):
            continue
        table = str(row.get("name") or "")
        if table not in _MAP_BASIC_TABLES:
            continue
        engine_full = str(row["engine_full"])
        stale_basic = [
            f"{name} = {value}"
            for name, value in _MAP_BASIC_SETTING_VALUES
            if not re.search(rf"\b{name}\s*=\s*{re.escape(value)}(?=\s|,|$)", engine_full)
        ]
        if stale_basic:
            try:
                client.execute(f"ALTER TABLE {table} MODIFY SETTING {', '.join(stale_basic)}")
                log.info("Applied %s to %s", ", ".join(stale_basic), table)
            except Exception as exc:
                log.warning("Failed to update map serialization settings on %s: %s", table, exc)
        legacy_bucket = [name for name in _LEGACY_MAP_BUCKET_SETTINGS if re.search(rf"\b{name}\s*=", engine_full)]
        if legacy_bucket:
            try:
                client.execute(f"ALTER TABLE {table} RESET SETTING {', '.join(legacy_bucket)}")
                log.info("Reset legacy map bucket settings %s on %s", ", ".join(legacy_bucket), table)
            except Exception as exc:
                log.warning("Failed to reset legacy map bucket settings on %s: %s", table, exc)


_R44_BLOOM_INDEX_SPECS: tuple[tuple[str, str], ...] = (
    ("idx_mat_cf_rid", "_cf_rid"),
    ("idx_mat_cf_edge_sid", "_cf_edge_sid"),
    ("idx_client_ip", "client_ip"),
    ("idx_mat_cf_trace_id", "_cf_trace_id"),
)
_R44_BLOOM_INDEX_TABLES: tuple[str, ...] = ("request_facts", "request_facts_v2")


def _ensure_r44_bloom_index_granularity(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Move R44 bloom-filter indexes to granularity 4 without rewriting existing parts.

    MATERIALIZE INDEX is intentionally omitted: ClickHouse applies granularity 4 to newly
    inserted and merged parts automatically, avoiding heavy live rewrites. idx_batch_id
    remains at granularity 1.
    """
    tables_sql = ", ".join(f"'{table}'" for table in _R44_BLOOM_INDEX_TABLES)
    names_sql = ", ".join(f"'{name}'" for name, _ in _R44_BLOOM_INDEX_SPECS)
    try:
        rows = (
            client.execute(
                "SELECT table, name, granularity FROM system.data_skipping_indices "
                f"WHERE database = currentDatabase() AND table IN ({tables_sql}) AND name IN ({names_sql})"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect R44 bloom filter index granularity: %s", exc)
        return
    expr_by_name = dict(_R44_BLOOM_INDEX_SPECS)
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        table = str(row.get("table") or "")
        name = str(row.get("name") or "")
        expr = expr_by_name.get(name)
        if table not in _R44_BLOOM_INDEX_TABLES or expr is None:
            continue
        try:
            granularity = int(row.get("granularity"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if granularity == 4:
            continue
        try:
            client.execute(f"ALTER TABLE {table} DROP INDEX {name}")
            client.execute(f"ALTER TABLE {table} ADD INDEX {name} {expr} TYPE bloom_filter(0.01) GRANULARITY 4")
            log.info("Updated %s.%s bloom filter granularity from %d to 4", table, name, granularity)
        except Exception as exc:
            log.warning("Failed to update %s.%s bloom filter granularity to 4: %s", table, name, exc)


_STALE_PUBLICATION_STATE_INDEX_TABLES: tuple[str, ...] = (
    "request_facts",
    "rum_vitals_facts",
    "rum_error_facts",
)


def _ensure_stale_publication_state_index_dropped(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Drop stale idx_publication_state skipping indexes from pre-R44 tables."""
    tables_sql = ", ".join(f"'{table}'" for table in _STALE_PUBLICATION_STATE_INDEX_TABLES)
    try:
        rows = (
            client.execute(
                "SELECT table FROM system.data_skipping_indices "
                f"WHERE database = currentDatabase() AND table IN ({tables_sql}) AND name = 'idx_publication_state'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect stale idx_publication_state indexes: %s", exc)
        return
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        table = str(row.get("table") or "")
        if table not in _STALE_PUBLICATION_STATE_INDEX_TABLES:
            continue
        try:
            client.execute(f"ALTER TABLE {table} DROP INDEX IF EXISTS idx_publication_state")
            log.info("Dropped stale idx_publication_state index from %s", table)
        except Exception as exc:
            log.warning("Failed to drop stale idx_publication_state index from %s: %s", table, exc)


def _ensure_request_facts_v2_url_is_probe_column(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Upgrade legacy MATERIALIZED ``request_facts_v2.url_is_probe`` to direct ``DEFAULT 0``."""
    try:
        if ensure_url_is_probe_column(client):
            log.info("Ensured request_facts_v2.%s is UInt8 DEFAULT 0", URL_IS_PROBE_COLUMN)
    except Exception as exc:
        log.warning("Failed to ensure request_facts_v2.%s column: %s", URL_IS_PROBE_COLUMN, exc)


def _ensure_proj_probes_projection_dropped(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Drop ``proj_probes`` on ``request_facts_v2``; filtered projections hit ClickHouse 26.9.1 Code 49/388."""
    try:
        rows = (
            client.execute(
                "SELECT name FROM system.projections "
                "WHERE database = currentDatabase() AND table = 'request_facts_v2' AND name = 'proj_probes'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect request_facts_v2 projections: %s", exc)
        return
    if not any(isinstance(row, Mapping) and str(row.get("name") or "") == "proj_probes" for row in rows):
        return
    try:
        client.execute("ALTER TABLE request_facts_v2 DROP PROJECTION IF EXISTS proj_probes")
        log.info("Dropped proj_probes projection from request_facts_v2")
    except Exception as exc:
        log.warning("Failed to drop proj_probes projection from request_facts_v2: %s", exc)


_CMCD_DERIVED_COLUMN_SPECS: tuple[tuple[str, str], ...] = (
    ("_cmcd_sid", "String DEFAULT ''"),
    ("_cmcd_sid_h", "UInt64 DEFAULT 0"),
    ("_cmcd_cid", "String DEFAULT ''"),
    ("_cmcd_ot", "LowCardinality(String) DEFAULT ''"),
    ("_cmcd_sf", "LowCardinality(String) DEFAULT ''"),
    ("_cmcd_st", "LowCardinality(String) DEFAULT ''"),
    ("_cmcd_bl", "Nullable(Float64) DEFAULT NULL"),
    ("_cmcd_br", "Nullable(Float64) DEFAULT NULL"),
    ("_cmcd_mtp", "Nullable(Float64) DEFAULT NULL"),
    ("_cmcd_tb", "Nullable(Float64) DEFAULT NULL"),
    ("_cmcd_bs", "Nullable(UInt8) DEFAULT NULL"),
    ("_cmcd_su", "Nullable(UInt8) DEFAULT NULL"),
    ("_cmcd_has_event", "UInt8 DEFAULT 0"),
)


def _ensure_cmcd_default_columns(client: HttpClickHouseClient, log: logging.Logger) -> None:
    """Upgrade legacy MATERIALIZED ``cmcd_projection_facts._cmcd_*`` columns to ``DEFAULT`` without rewriting parts."""
    try:
        rows = (
            client.execute(
                "SELECT name, default_kind FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'cmcd_projection_facts' AND name LIKE '_cmcd_%'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect cmcd_projection_facts _cmcd_* columns: %s", exc)
        return
    if not rows:
        return
    by_name = {
        str(row.get("name") or ""): str(row.get("default_kind") or "")
        for row in rows
        if isinstance(row, Mapping) and str(row.get("name") or "").startswith("_cmcd_")
    }
    alters: list[str] = []
    for col_name, spec in _CMCD_DERIVED_COLUMN_SPECS:
        if col_name not in by_name:
            alters.append(f"ADD COLUMN IF NOT EXISTS `{col_name}` {spec}")
        elif by_name[col_name] == "MATERIALIZED":
            alters.append(f"MODIFY COLUMN `{col_name}` {spec}")
    if not alters:
        return
    try:
        client.execute(f"ALTER TABLE cmcd_projection_facts {', '.join(alters)}")
        log.info("Promoted %d cmcd_projection_facts _cmcd_* columns to direct DEFAULT", len(alters))
    except Exception as exc:
        log.warning("Failed to promote cmcd_projection_facts _cmcd_* columns: %s", exc)


def _ensure_publication_updated_at_index(client: HttpClickHouseClient, log: logging.Logger) -> None:
    try:
        table_rows = (
            client.execute(
                "SELECT name FROM system.tables "
                "WHERE database = currentDatabase() AND name = 'high_scale_batch_publications'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect high_scale_batch_publications existence for idx_updated_at: %s", exc)
        return
    if not table_rows:
        return
    try:
        idx_rows = (
            client.execute(
                "SELECT name FROM system.data_skipping_indices "
                "WHERE database = currentDatabase() "
                "AND table = 'high_scale_batch_publications' "
                "AND name = 'idx_updated_at'"
            )
            or []
        )
    except Exception as exc:
        log.warning("Failed to inspect high_scale_batch_publications idx_updated_at: %s", exc)
        return
    if any(isinstance(row, Mapping) and row.get("name") == "idx_updated_at" for row in idx_rows):
        return
    try:
        client.execute(
            "ALTER TABLE high_scale_batch_publications "
            "ADD INDEX IF NOT EXISTS idx_updated_at updated_at TYPE minmax GRANULARITY 4"
        )
        log.info("Added idx_updated_at minmax index to high_scale_batch_publications")
    except Exception as exc:
        log.warning("Failed to add idx_updated_at to high_scale_batch_publications: %s", exc)


def promote_cf_columns_and_mvs(client: HttpClickHouseClient, log: logging.Logger | None = None) -> None:
    """Upgrade legacy MATERIALIZED ``_cf_*`` columns to direct ``DEFAULT ''`` columns and update MVs."""
    active_log = log or logging.getLogger(__name__)
    _ensure_publication_table_ttl(client, active_log)
    _ensure_publication_state_enum(client, active_log)
    _ensure_publication_batch_id_index(client, active_log)
    _ensure_publication_updated_at_index(client, active_log)
    _ensure_performance_summary_ttl_columns(client, active_log)
    _ensure_network_dimension_columns(client, active_log)
    _ensure_network_by_dim_projection_dropped(client, active_log)
    _ensure_round9_weighted_columns(client, active_log)
    _ensure_request_aggregates_1h_v2_projections(client, active_log)
    _ensure_table_settings(client, active_log)
    _ensure_map_basic_settings(client, active_log)
    _ensure_r44_bloom_index_granularity(client, active_log)
    _ensure_stale_publication_state_index_dropped(client, active_log)
    _ensure_request_facts_v2_url_is_probe_column(client, active_log)
    _ensure_proj_probes_projection_dropped(client, active_log)
    _ensure_cmcd_default_columns(client, active_log)
    if not effective_request_facts_v1_write_enabled():
        return
    cf_specs = {**_SYSTEM_MATERIALIZED_CF_SPECS, **get_materialized_cf_specs()}
    try:
        rows = (
            client.execute(
                "SELECT name, default_kind FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'request_facts' AND name LIKE '_cf_%'"
            )
            or []
        )
    except Exception as exc:
        active_log.warning("Failed to inspect request_facts _cf_* columns: %s", exc)
        return
    alters: list[str] = []
    if rows:
        existing_cf_names = {
            str(row.get("name") or "")
            for row in rows
            if isinstance(row, Mapping) and str(row.get("name") or "").startswith("_cf_")
        }
        for key, col_type in sorted(cf_specs.items()):
            col_name = f"_cf_{key}"
            if col_name not in existing_cf_names:
                alters.append(f"ADD COLUMN IF NOT EXISTS `{col_name}` {col_type} DEFAULT ''")
        for row in rows:
            if not isinstance(row, Mapping) or row.get("default_kind") != "MATERIALIZED":
                continue
            col_name = str(row.get("name") or "")
            key = col_name.removeprefix("_cf_")
            spec_type = cf_specs.get(key)
            if col_name.startswith("_cf_") and spec_type:
                alters.append(f"MODIFY COLUMN `{col_name}` {spec_type} DEFAULT ''")
    if alters:
        try:
            client.execute(f"ALTER TABLE request_facts {', '.join(alters)}")
            active_log.info("Promoted %d request_facts _cf_* columns to direct DEFAULT ''", len(alters))
        except Exception as exc:
            active_log.warning("Failed to promote request_facts _cf_* columns: %s", exc)
            return
    try:
        mv_rows = (
            client.execute(
                "SELECT name, as_select FROM system.tables "
                "WHERE database = currentDatabase() AND engine = 'MaterializedView' "
                "AND name IN ('request_insight_hourly_v2_mv', 'slo_burn_5m_mv', 'slo_burn_hourly_mv')"
            )
            or []
        )
    except Exception as exc:
        active_log.warning("Failed to inspect materialized views for _cf_* upgrade: %s", exc)
        return
    if not mv_rows:
        return
    for row in mv_rows:
        if not isinstance(row, Mapping):
            continue
        mv_name = str(row.get("name") or "")
        as_select = str(row.get("as_select") or "")
        if "custom_fields[" not in as_select:
            continue
        new_select = _extract_mv_select_sql(mv_name)
        if not new_select:
            continue
        try:
            client.execute(f"ALTER TABLE {mv_name} MODIFY QUERY {new_select}")
            active_log.info("Updated materialized view %s to read direct _cf_* columns", mv_name)
        except Exception as exc:
            active_log.warning("Failed to update materialized view %s: %s", mv_name, exc)


def install_clickhouse_schema(client: HttpClickHouseClient | None = None) -> None:
    """Install the idempotent ClickHouse schema required by high-scale workers."""
    client = client or get_clickhouse_client()
    if not client:
        return
    log = logging.getLogger(__name__)
    apply_schema_files(client.execute, log, "Failed to install schema %s: %s")
    promote_cf_columns_and_mvs(client, log)


_MAX_CACHED_BATCH_LOCKS = 1024
_monotonic = time.monotonic
_PUBLICATION_TABLE = "high_scale_batch_publications"
_PUBLICATION_COLUMNS = (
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
)


_DEFAULT_TABLE_TTL_DAYS = 30
_TABLE_TTL_DAYS: dict[str, int] = {"request_aggregates_1h_v2": 90}
_TTL_BOUNDARY_GRACE = timedelta(minutes=10)
# ClickHouse writes a part Wide once the block passes min_bytes_for_wide_part (10 MiB unless the table sets it).
# On 113-column request_facts a Wide insert needs 560-600 MiB of per-file buffers, over the 512 MiB insert limit,
# so while a table is on that default its chunks stop at 8.5 MiB. A chunk that still goes over is split in half on
# Code: 241.
_DEFAULT_REQUEST_FACTS_MAX_CHUNK_BYTES = 17 * 512 * 1024
# A Compact insert's memory grows only with its data (under 100 MiB for 32 MiB of rows), so once the table keeps
# parts Compact well past this size a whole batch goes in as one part. In memory each row takes about 0.8 KiB more
# than in RowBinary; the factor of two covers that except in a full chunk of very short rows, which is then split.
_WHOLE_BATCH_REQUEST_FACTS_MAX_CHUNK_BYTES = 32 * 1024 * 1024
_WHOLE_BATCH_MIN_BYTES_FOR_WIDE_PART = 2 * _WHOLE_BATCH_REQUEST_FACTS_MAX_CHUNK_BYTES

try:
    HIGH_SCALE_INSERT_CHUNK_CONCURRENCY = max(1, min(8, int(os.getenv("HIGH_SCALE_INSERT_CHUNK_CONCURRENCY", "1"))))
except ValueError:
    HIGH_SCALE_INSERT_CHUNK_CONCURRENCY = 1

_ESTIMATED_REQUEST_FACTS_ROW_BYTES = 1024
_MIN_REQUEST_FACTS_ROW_BYTES = 256
_MAX_REQUEST_FACTS_ROW_BYTES = 65536
_REQUEST_FACTS_ROW_FIXED_OVERHEAD_BYTES = 512
_REQUEST_FACTS_RAW_JSON_FACTOR = 1.25
_REQUEST_FACTS_ESTIMATE_SAMPLE_SIZE = 32
_REQUEST_FACTS_ROW_BYTES_SAFETY_FACTOR = 0.90
_REQUEST_FACTS_ROW_BYTES_EMA_ALPHA_UP = 0.50
_REQUEST_FACTS_ROW_BYTES_EMA_ALPHA_DOWN = 0.10
_CH_MEMORY_LIMIT_EXCEEDED = 241
_I64_MIN = -(1 << 63)
_U64_MAX = (1 << 64) - 1
_DIGEST_SCALARS = frozenset({str, float, bool, type(None)})


def _estimate_request_facts_row_bytes(rows: Sequence[dict[str, Any]]) -> float | None:
    n = len(rows)
    if n == 0:
        return None
    step = max(1, n // _REQUEST_FACTS_ESTIMATE_SAMPLE_SIZE)
    raw_sizes: list[int] = []
    for i in range(0, n, step):
        row = rows[i]
        raw_json = row.get("raw_json") if isinstance(row, Mapping) else None
        if isinstance(raw_json, str) and raw_json:
            raw_sizes.append(len(raw_json.encode("utf-8")))
        if len(raw_sizes) >= _REQUEST_FACTS_ESTIMATE_SAMPLE_SIZE:
            break
    if not raw_sizes:
        return None
    mean_raw = sum(raw_sizes) / len(raw_sizes)
    est = mean_raw * _REQUEST_FACTS_RAW_JSON_FACTOR + _REQUEST_FACTS_ROW_FIXED_OVERHEAD_BYTES
    return float(min(_MAX_REQUEST_FACTS_ROW_BYTES, max(_MIN_REQUEST_FACTS_ROW_BYTES, est)))


def _fast_digest_row(row: Any) -> bytes | None:
    if type(row) is not dict:
        return None
    try:
        sorted_row: dict[str, Any] = {}
        for k in sorted(row):
            if type(k) is not str:
                return None
            v = row[k]
            tv = type(v)
            if tv is int:
                if v < _I64_MIN or v > _U64_MAX:
                    return None
                sorted_row[k] = v
            elif tv in _DIGEST_SCALARS:
                sorted_row[k] = v
            elif tv is dict:
                inner: dict[str, Any] = {}
                for ik in sorted(v):
                    if type(ik) is not str:
                        return None
                    iv = v[ik]
                    tiv = type(iv)
                    if tiv is int:
                        if iv < _I64_MIN or iv > _U64_MAX:
                            return None
                    elif tiv not in _DIGEST_SCALARS:
                        return None
                    inner[ik] = iv
                sorted_row[k] = inner
            else:
                return None
        return to_json(sorted_row, inf_nan_mode="null")
    except (TypeError, ValueError):
        return None


def _is_memory_limit_error(exc: BaseException) -> bool:
    return (
        getattr(exc, "ch_code", None) == _CH_MEMORY_LIMIT_EXCEEDED
        or getattr(exc, "code", None) == _CH_MEMORY_LIMIT_EXCEEDED
    )


def _zstd_content_size(payload: bytes) -> int | None:
    try:
        size = int(zstd.get_frame_parameters(payload).content_size)
    except (zstd.ZstdError, ValueError, TypeError):
        return None
    if size <= 0 or size >= zstd.CONTENTSIZE_ERROR:
        return None
    return size


def _insert_chunk_limits(
    table: str,
    *,
    row_bytes_ema: float | None = None,
    batch_row_bytes_estimate: float | None = None,
) -> tuple[int, int | None]:
    chunk_rows = max(1, int(os.getenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "15000")))
    if table not in {"request_facts", "request_facts_v2"}:
        return chunk_rows, None
    max_chunk_bytes = max(
        1,
        int(os.getenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(_DEFAULT_REQUEST_FACTS_MAX_CHUNK_BYTES))),
    )
    if row_bytes_ema is not None and batch_row_bytes_estimate is not None:
        effective_row_bytes = max(row_bytes_ema, batch_row_bytes_estimate)
        est_rows = max(1, int(max_chunk_bytes * _REQUEST_FACTS_ROW_BYTES_SAFETY_FACTOR / effective_row_bytes))
    elif row_bytes_ema is not None:
        est_rows = max(1, int(max_chunk_bytes * _REQUEST_FACTS_ROW_BYTES_SAFETY_FACTOR / row_bytes_ema))
    elif batch_row_bytes_estimate is not None:
        est_rows = max(1, int(max_chunk_bytes * _REQUEST_FACTS_ROW_BYTES_SAFETY_FACTOR / batch_row_bytes_estimate))
    else:
        est_rows = max(1, max_chunk_bytes // _ESTIMATED_REQUEST_FACTS_ROW_BYTES)
    return min(chunk_rows, est_rows), max_chunk_bytes


def _count_ttl_expired_rows(
    table: str,
    columns: Sequence[str],
    mapped_rows: Sequence[tuple[Any, ...]],
    *,
    now: datetime | None = None,
) -> int:
    if not mapped_rows:
        return 0
    ts_idx: int | None = None
    for ts_col in ("event_timestamp", "bucket_start"):
        if ts_col in columns:
            ts_idx = columns.index(ts_col)
            break
    if ts_idx is None:
        return 0
    ttl_days = _TABLE_TTL_DAYS.get(table, _DEFAULT_TABLE_TTL_DAYS)
    cutoff = (now or datetime.now(UTC)) - timedelta(days=ttl_days) + _TTL_BOUNDARY_GRACE
    expired = 0
    for row in mapped_rows:
        ts = row[ts_idx]
        if isinstance(ts, datetime):
            ts_utc = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
            if ts_utc <= cutoff:
                expired += 1
    return expired


def _written_rows_match(written: Any, expected: int) -> TypeGuard[int]:
    return type(written) is int and written == expected


@dataclass(frozen=True)
class _PreparedTableInsert:
    table: str
    columns: list[str]
    mapped_rows: Sequence[tuple[Any, ...]] | None
    batch: HighScaleBatch
    batch_uuid: str
    secondary_tables: tuple[str, ...] = ()
    native_rb_encoder: Callable[[Sequence[dict[str, Any]]], tuple[bytes, datetime, datetime] | None] | None = None
    pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None
    v2_columns: tuple[str, ...] | None = None
    v2_mapped_rows: Sequence[tuple[Any, ...]] | None = None


def _pre_encoded_chunks(
    pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable,
) -> tuple[tuple[bytes, int], ...]:
    if isinstance(pre_encoded, PreEncodedRequestFacts):
        return pre_encoded.rb_zstd_chunks
    return ((pre_encoded.rb_zstd, pre_encoded.row_count),)


def _validate_pre_encoded_derived(
    pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable,
    domain: str,
) -> None:
    chunks = _pre_encoded_chunks(pre_encoded)
    if not isinstance(pre_encoded, PreEncodedRequestFacts) and pre_encoded.domain != domain:
        raise ValueError(f"pre-encoded domain {pre_encoded.domain!r} does not match batch domain {domain!r}")
    if (
        pre_encoded.row_count <= 0
        or not pre_encoded.digest.startswith("sha256:")
        or not chunks
        or any(n <= 0 or not blob for blob, n in chunks)
        or sum(n for _, n in chunks) != pre_encoded.row_count
    ):
        raise ValueError(f"pre-encoded {domain} payload is invalid")


def _skip_rb_varuint(buf: bytes, pos: int) -> tuple[int, int]:
    v = s = 0
    while True:
        x = buf[pos]
        pos += 1
        v |= (x & 0x7F) << s
        if x < 0x80:
            return v, pos
        s += 7


def _skip_rb_str(buf: bytes, pos: int) -> int:
    n, pos = _skip_rb_varuint(buf, pos)
    return pos + n


def _skip_rb_map(buf: bytes, pos: int) -> int:
    n, pos = _skip_rb_varuint(buf, pos)
    for _ in range(n):
        pos = _skip_rb_str(buf, pos)
        pos = _skip_rb_str(buf, pos)
    return pos


def _split_request_facts_rowbinary(
    raw_rb: bytes, row_count: int, n_promoted: int
) -> tuple[tuple[bytes, int], tuple[bytes, int]]:
    """Split an uncompressed ``request_facts`` RowBinary buffer cleanly at ``row_count // 2``."""
    mid = row_count // 2
    pos = 0
    for _ in range(mid):
        pos = _skip_rb_str(raw_rb, pos)  # service_id
        pos += 16 + 8 + 8  # event_id, event_timestamp, ingest_timestamp
        pos = _skip_rb_str(raw_rb, pos)  # source_object_key
        pos = _skip_rb_str(raw_rb, pos)  # source_object_version
        pos += 8  # line_ordinal
        pos = _skip_rb_str(raw_rb, pos)  # transform_version
        pos += 16 + 1 + 4  # batch_id, publication_state, capture_v1
        pos = _skip_rb_str(raw_rb, pos)  # country
        pos = _skip_rb_str(raw_rb, pos)  # client_ip
        pos = _skip_rb_str(raw_rb, pos)  # url
        pos = _skip_rb_map(raw_rb, pos)  # custom_fields
        pos = _skip_rb_map(raw_rb, pos)  # cmcd
        for _ in range(n_promoted):
            pos = _skip_rb_str(raw_rb, pos)
    return (raw_rb[:pos], mid), (raw_rb[pos:], row_count - mid)


def _split_request_facts_v2_rowbinary(
    raw_rb: bytes, row_count: int, promoted_v2_types: Sequence[int]
) -> tuple[tuple[bytes, int], tuple[bytes, int]]:
    """Split an uncompressed ``request_facts_v2`` RowBinary buffer cleanly at ``row_count // 2``."""
    mid = row_count // 2
    pos = 0
    for _ in range(mid):
        pos = _skip_rb_str(raw_rb, pos)  # service_id
        pos += 16 + 8 + 8  # event_id, event_timestamp, ingest_timestamp
        pos = _skip_rb_str(raw_rb, pos)  # source_object_key
        pos = _skip_rb_str(raw_rb, pos)  # source_object_version
        pos += 8  # line_ordinal
        pos = _skip_rb_str(raw_rb, pos)  # transform_version
        pos += 16  # batch_id
        pos = _skip_rb_str(raw_rb, pos)  # country
        pos += 1 if raw_rb[pos] else 17  # client_ip Nullable(IPv6)
        pos = _skip_rb_str(raw_rb, pos)  # url
        pos += 1  # url_is_probe UInt8
        pos = _skip_rb_map(raw_rb, pos)  # custom_fields
        pos = _skip_rb_map(raw_rb, pos)  # cmcd
        pos += 4  # capture_v1
        for v2_type in promoted_v2_types:
            if v2_type == 0:
                continue
            if v2_type == 1:
                pos = _skip_rb_str(raw_rb, pos)
            elif v2_type == 2:
                pos += 4
            elif v2_type == 3:
                pos += 1
            elif v2_type in (4, 9):
                pos += 1 if raw_rb[pos] else 2
            elif v2_type == 5:
                pos += 1 if raw_rb[pos] else 3
            elif v2_type == 6:
                pos += 1 if raw_rb[pos] else 5
            elif v2_type in (7, 8, 10):
                pos += 1 if raw_rb[pos] else 9
            else:
                raise ValueError(f"unknown request_facts_v2 column type code: {v2_type}")
    return (raw_rb[:pos], mid), (raw_rb[pos:], row_count - mid)


_V2_U32_DEFAULT_ZERO = frozenset(_CF_UINT32_DEFAULT_ZERO)
_V2_BOOL_DEFAULT_ZERO = frozenset(_CF_BOOL_DEFAULT_ZERO)
_V2_NULLABLE_U8 = frozenset(_CF_NULLABLE_UINT8)
_V2_NULLABLE_U16 = frozenset(_CF_NULLABLE_UINT16)
_V2_NULLABLE_U32 = frozenset(_CF_NULLABLE_UINT32)
_V2_NULLABLE_U64 = frozenset(_CF_NULLABLE_UINT64)
_V2_NULLABLE_I64 = frozenset(_CF_NULLABLE_INT64)
_V2_NULLABLE_BOOL = frozenset(_CF_NULLABLE_BOOL)
_V2_NULLABLE_F64 = frozenset(_CF_NULLABLE_FLOAT64)
_V2_CF_COLUMNS = REQUEST_FACTS_V2_COLUMNS[16:]


def _convert_v2_cf_value(col: str, raw: str) -> Any:
    if col in _V2_U32_DEFAULT_ZERO:
        val = _parse_ch_uint_or_null(raw, 0xFFFFFFFF)
        return 0 if val is None else val
    if col in _V2_BOOL_DEFAULT_ZERO:
        val = _parse_ch_bool(raw)
        return 0 if val is None else val
    if col in _V2_NULLABLE_U8:
        return _parse_ch_uint_or_null(raw, 0xFF)
    if col in _V2_NULLABLE_U16:
        return _parse_ch_uint_or_null(raw, 0xFFFF)
    if col in _V2_NULLABLE_U32:
        return _parse_ch_uint_or_null(raw, 0xFFFFFFFF)
    if col in _V2_NULLABLE_U64:
        return _parse_ch_uint_or_null(raw, 0xFFFFFFFFFFFFFFFF)
    if col in _V2_NULLABLE_I64:
        return _parse_ch_i64_or_null(raw)
    if col in _V2_NULLABLE_BOOL:
        return _parse_ch_bool(raw)
    if col in _V2_NULLABLE_F64:
        return _parse_ch_f64_or_null(raw)
    return raw


def _v1_request_rows_to_v2(v1_columns: Sequence[str], v1_rows: Sequence[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """Convert mapped ``request_facts`` tuples to typed ``request_facts_v2`` tuples."""
    col_idx = {name: i for i, name in enumerate(v1_columns)}
    i_svc = col_idx["service_id"]
    i_eid = col_idx["event_id"]
    i_ets = col_idx["event_timestamp"]
    i_its = col_idx["ingest_timestamp"]
    i_key = col_idx["source_object_key"]
    i_ver = col_idx["source_object_version"]
    i_ord = col_idx["line_ordinal"]
    i_xf = col_idx["transform_version"]
    i_bid = col_idx["batch_id"]
    i_cap = col_idx["capture_v1"]
    i_ctry = col_idx["country"]
    i_ip = col_idx["client_ip"]
    i_url = col_idx["url"]
    i_cf = col_idx["custom_fields"]
    i_cmcd = col_idx["cmcd"]
    i_ts_ms = col_idx.get("_cf_ts_ms")
    cf_plan = tuple((col, col_idx.get(col), col.removeprefix("_cf_")) for col in _V2_CF_COLUMNS)

    out: list[tuple[Any, ...]] = []
    for row in v1_rows:
        cf_map = row[i_cf]
        cf_v2 = dict(sorted(cf_map.items())) if len(cf_map) > 1 else cf_map
        cmcd_map = row[i_cmcd]
        cmcd_v2 = dict(sorted(cmcd_map.items())) if len(cmcd_map) > 1 else cmcd_map
        event_ts = row[i_ets]
        if isinstance(event_ts, datetime) and event_ts.microsecond == 0:
            ts_ms_raw = row[i_ts_ms] if i_ts_ms is not None else ""
            if not ts_ms_raw:
                ts_ms_raw = cf_map.get("ts_ms", "")
            parsed_ms = _parse_ch_i64_or_null(str(ts_ms_raw)) if ts_ms_raw else None
            if parsed_ms is not None:
                event_ts = recover_request_timestamp(event_ts, parsed_ms)
        client_ip_raw = row[i_ip]
        client_ip_v2 = _parse_ch_ipv6_or_null(client_ip_raw) if isinstance(client_ip_raw, str) else None
        out.append(
            (
                row[i_svc],
                row[i_eid],
                event_ts,
                row[i_its],
                row[i_key],
                row[i_ver],
                row[i_ord],
                row[i_xf],
                row[i_bid],
                row[i_ctry],
                client_ip_v2,
                row[i_url],
                is_url_probe(row[i_url] if isinstance(row[i_url], str) else ""),
                cf_v2,
                cmcd_v2,
                row[i_cap],
                *(
                    _convert_v2_cf_value(col, str(row[idx] if idx is not None else cf_map.get(raw_key, "")))
                    for col, idx, raw_key in cf_plan
                ),
            )
        )
    return out


def _request_rows_for_v2(batch: HighScaleBatch, batch_uuid: str) -> list[tuple[Any, ...]]:
    """Map raw ``request`` batch rows directly to typed ``request_facts_v2`` tuples."""
    rows: list[tuple[Any, ...]] = []
    for row in batch.rows:
        if not isinstance(row, Mapping):
            raise ValueError("high-scale batch rows must be mappings")
        common = _common_values(batch, row, batch_uuid)
        masks = capture_masks(row, verify_retrans=True)
        cf = _extract_custom_fields(row, masks=masks)
        promoted_by_col = {f"_cf_{k}": cf.pop(k, "") for k in PROMOTED_CF_KEYS}
        if cf:
            for ck in [k for k in cf if k.lower().startswith(("cmcd_", "cmcd.", "cmcd-"))]:
                del cf[ck]
        cf_v2 = dict(sorted(cf.items())) if len(cf) > 1 else cf
        cmcd_map = _string_map(row, "cmcd")
        cmcd_v2 = dict(sorted(cmcd_map.items())) if len(cmcd_map) > 1 else cmcd_map
        event_ts = common[2]
        if isinstance(event_ts, datetime) and event_ts.microsecond == 0:
            ts_ms_raw = promoted_by_col.get("_cf_ts_ms", "") or cf.get("ts_ms", "")
            parsed_ms = _parse_ch_i64_or_null(str(ts_ms_raw)) if ts_ms_raw else None
            if parsed_ms is not None:
                event_ts = recover_request_timestamp(event_ts, parsed_ms)
        client_ip_raw = _required_string({"client_ip": row.get("client_ip") or row.get("ip")}, "client_ip", default="")
        url = _required_string(row, "url", default="")
        rows.append(
            (
                common[0],
                common[1],
                event_ts,
                common[3],
                common[4],
                common[5],
                common[6],
                common[7],
                common[8],
                _required_string(row, "country", default=""),
                _parse_ch_ipv6_or_null(client_ip_raw),
                url,
                is_url_probe(url),
                cf_v2,
                cmcd_v2,
                masks[0],
                *(
                    _convert_v2_cf_value(col, str(promoted_by_col.get(col, cf.get(col.removeprefix("_cf_"), ""))))
                    for col in _V2_CF_COLUMNS
                ),
            )
        )
    return rows


def _decompress_zstd_chunk(payload: bytes) -> bytes:
    content_size = _zstd_content_size(payload)
    dctx = zstd.ZstdDecompressor()
    if content_size is not None:
        return dctx.decompress(payload, max_output_size=content_size)
    with dctx.stream_reader(payload) as reader:
        return reader.read()


class BaseClickHouseBatchAdapter:
    """Shared idempotent insert-behind-a-publication-row mechanics."""

    def __init__(self, client: HttpClickHouseClient) -> None:
        self._client = client
        self._batch_locks: LRUCache[str, threading.Lock] = LRUCache(maxsize=_MAX_CACHED_BATCH_LOCKS)
        self._batch_locks_guard = threading.Lock()
        self._row_bytes_ema_lock = threading.Lock()
        self._request_facts_row_bytes_ema: float | None = None

    def _get_request_facts_row_bytes_ema(self) -> float | None:
        with self._row_bytes_ema_lock:
            return self._request_facts_row_bytes_ema

    def _record_request_facts_row_bytes(self, uncomp_bytes: int, row_count: int) -> None:
        if row_count <= 0 or uncomp_bytes <= 0:
            return
        observed = min(
            _MAX_REQUEST_FACTS_ROW_BYTES,
            max(_MIN_REQUEST_FACTS_ROW_BYTES, uncomp_bytes / row_count),
        )
        with self._row_bytes_ema_lock:
            prev = (
                float(_ESTIMATED_REQUEST_FACTS_ROW_BYTES)
                if self._request_facts_row_bytes_ema is None
                else self._request_facts_row_bytes_ema
            )
            alpha = (
                _REQUEST_FACTS_ROW_BYTES_EMA_ALPHA_UP if observed > prev else _REQUEST_FACTS_ROW_BYTES_EMA_ALPHA_DOWN
            )
            self._request_facts_row_bytes_ema = prev + alpha * (observed - prev)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self._client.delete_batch_rows(table, batch_id)

    def _batch_lock(self, batch_uuid: str) -> threading.Lock:
        with self._batch_locks_guard:
            lock = self._batch_locks.get(batch_uuid)
            if lock is None:
                lock = threading.Lock()
                self._batch_locks[batch_uuid] = lock
            return lock

    def _publish_table_rows(
        self,
        *,
        table: str,
        columns: list[str],
        mapped_rows: Sequence[tuple[Any, ...]] | None,
        batch: HighScaleBatch,
        batch_uuid: str,
        native_rb_encoder: Callable[[Sequence[dict[str, Any]]], tuple[bytes, datetime, datetime] | None] | None = None,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
        secondary_tables: Sequence[str] = (),
        v2_columns: Sequence[str] | None = None,
        v2_mapped_rows: Sequence[tuple[Any, ...]] | None = None,
    ) -> InsertReceipt:
        expected = pre_encoded.row_count if pre_encoded is not None else len(batch.rows)
        batch_digest = pre_encoded.digest if pre_encoded is not None else batch.digest
        existing = self._existing_publication(batch, batch_uuid)
        last_publication_at: float | None = None
        if existing is not None:
            self._validate_publication(existing, batch, batch_digest=batch_digest, expected_rows=expected)
            if existing["publication_state"] == "visible":
                vis = int(existing.get("visible_rows", expected))
                return InsertReceipt(batch.batch_id, vis, batch_digest, ttl_expired_rows=max(0, expected - vis))
            version = int(existing["manifest_version"])
        else:
            last_publication_at = _monotonic()
            self._insert_publication(
                batch,
                batch_uuid,
                version=1,
                state="pending",
                visible_rows=0,
                batch_digest=batch_digest,
                expected_rows=expected,
            )
            version = 1

        version, visible_rows, ttl_expired_rows = self._execute_table_insert(
            table=table,
            columns=columns,
            mapped_rows=mapped_rows,
            batch=batch,
            batch_uuid=batch_uuid,
            existing=existing,
            version=version,
            last_publication_at=last_publication_at,
            native_rb_encoder=native_rb_encoder,
            pre_encoded=pre_encoded,
            secondary_tables=secondary_tables,
            v2_columns=v2_columns,
            v2_mapped_rows=v2_mapped_rows,
        )
        self._run_before_visible(batch, table, batch_uuid)
        self._insert_publication(
            batch,
            batch_uuid,
            version=version + 1,
            state="visible",
            visible_rows=visible_rows,
            batch_digest=batch_digest,
            expected_rows=expected,
        )
        return InsertReceipt(batch.batch_id, visible_rows, batch_digest, ttl_expired_rows=ttl_expired_rows)

    def _execute_table_insert(
        self,
        *,
        table: str,
        columns: list[str],
        mapped_rows: Sequence[tuple[Any, ...]] | None,
        batch: HighScaleBatch,
        batch_uuid: str,
        existing: dict[str, Any] | None,
        version: int,
        last_publication_at: float | None,
        native_rb_encoder: Callable[[Sequence[dict[str, Any]]], tuple[bytes, datetime, datetime] | None] | None = None,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
        secondary_tables: Sequence[str] = (),
        v2_columns: Sequence[str] | None = None,
        v2_mapped_rows: Sequence[tuple[Any, ...]] | None = None,
    ) -> tuple[int, int, int]:
        def _ensure_mapped() -> Sequence[tuple[Any, ...]]:
            nonlocal mapped_rows
            if mapped_rows is None:
                mapped_rows = _rows_for_domain(batch, batch_uuid, direct_cf=True)
            return mapped_rows

        is_v2_primary = table == REQUEST_FACTS_V2_TABLE
        is_request_table = table in ("request_facts", REQUEST_FACTS_V2_TABLE)
        expected = pre_encoded.row_count if pre_encoded is not None else len(batch.rows)
        batch_digest = pre_encoded.digest if pre_encoded is not None else None
        existing_rows = (
            0
            if existing is None
            else (
                self._count_rows(
                    table,
                    batch,
                    batch_uuid,
                    columns=columns,
                    ts_bounds=(
                        pre_encoded.min_ts,
                        pre_encoded.max_ts + timedelta(milliseconds=999) if is_v2_primary else pre_encoded.max_ts,
                    ),
                )
                if pre_encoded is not None
                else self._count_rows(table, batch, batch_uuid, columns=columns, mapped_rows=_ensure_mapped())
            )
        )
        if existing_rows not in (0, expected):
            if existing is not None and pre_encoded is None:
                expired_candidates = _count_ttl_expired_rows(table, columns, _ensure_mapped())
                if expired_candidates > 0 and (expected - expired_candidates) <= existing_rows < expected:
                    ttl_expired = expected - existing_rows
                    logger.warning(
                        "clickhouse.ttl_evicted_rows",
                        table=table,
                        batch_id=batch.batch_id,
                        expected_rows=expected,
                        visible_rows=existing_rows,
                        ttl_expired_rows=ttl_expired,
                    )
                    if secondary_tables:
                        version, last_publication_at = self._sync_secondary_tables(
                            table=table,
                            secondary_tables=secondary_tables,
                            columns=columns,
                            mapped_rows=_ensure_mapped(),
                            batch=batch,
                            batch_uuid=batch_uuid,
                            existing=existing,
                            version=version,
                            last_publication_at=last_publication_at,
                        )
                    return version, existing_rows, ttl_expired
            self._client.delete_batch_rows(table, batch_uuid)
            raise PartialInsert(existing_rows)
        inserted_v1 = False
        if existing_rows == 0:
            if existing is not None:
                version += 1
                last_publication_at = _monotonic()
                self._insert_publication(
                    batch,
                    batch_uuid,
                    version=version,
                    state="pending",
                    visible_rows=0,
                    batch_digest=batch_digest,
                    expected_rows=expected,
                )
                self._client.delete_derived_batch_rows(table, batch_uuid, service_id=batch.service_id)
            row_bytes_ema = self._get_request_facts_row_bytes_ema() if is_request_table else None
            batch_row_bytes_estimate = (
                _estimate_request_facts_row_bytes(batch.rows) if is_request_table and pre_encoded is None else None
            )
            effective_rows, max_chunk_bytes = _insert_chunk_limits(
                table,
                row_bytes_ema=row_bytes_ema,
                batch_row_bytes_estimate=batch_row_bytes_estimate,
            )
            inserted_any = False
            can_verify_by_summary = existing is None
            verified_written_rows = 0
            ts_min: datetime | None = pre_encoded.min_ts if pre_encoded is not None else None
            ts_max: datetime | None = pre_encoded.max_ts if pre_encoded is not None else None

            def _maybe_heartbeat() -> None:
                nonlocal version, last_publication_at
                # Readers' fence relies on: while a batch's fact rows are inserted, its newest publication
                # row is non-visible and at most PUBLICATION_HEARTBEAT_S old (plus one chunk insert).
                if last_publication_at is None or _monotonic() - last_publication_at > PUBLICATION_HEARTBEAT_S:
                    version += 1
                    last_publication_at = _monotonic()
                    self._insert_publication(
                        batch,
                        batch_uuid,
                        version=version,
                        state="pending",
                        visible_rows=0,
                        batch_digest=batch_digest,
                        expected_rows=expected,
                    )

            try:
                if pre_encoded is not None:
                    insert_rb = getattr(self._client, "insert_rowbinary", None)
                    if not callable(insert_rb):
                        raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
                    pre_chunks = (
                        pre_encoded.rb_zstd_chunks_v2
                        if is_v2_primary and isinstance(pre_encoded, PreEncodedRequestFacts)
                        else _pre_encoded_chunks(pre_encoded)
                    )
                    pending_pre: list[tuple[bytes, int]] = list(reversed(pre_chunks))
                    n_promoted = len(PROMOTED_CF_COLUMNS)

                    if HIGH_SCALE_INSERT_CHUNK_CONCURRENCY > 1 and len(pending_pre) > 1:
                        state_lock = threading.Lock()
                        worker_exception: Exception | None = None
                        insert_fn: Callable[..., Any] = insert_rb

                        def process_chunk(rb_zstd: bytes, chunk_rows: int) -> None:
                            nonlocal can_verify_by_summary, verified_written_rows, inserted_any
                            if is_request_table:
                                uncomp_bytes = _zstd_content_size(rb_zstd)
                                if uncomp_bytes is not None:
                                    with state_lock:
                                        self._record_request_facts_row_bytes(uncomp_bytes, chunk_rows)
                            while True:
                                with state_lock:
                                    if worker_exception is not None:
                                        return
                                    _maybe_heartbeat()
                                try:
                                    written = insert_fn(
                                        table,
                                        columns,
                                        rb_zstd,
                                        chunk_rows,
                                        batch_ids={batch_uuid},
                                        compressed=True,
                                    )
                                    with state_lock:
                                        if _written_rows_match(written, chunk_rows):
                                            verified_written_rows += written
                                        else:
                                            can_verify_by_summary = False
                                        inserted_any = True
                                    break
                                except Exception as exc:
                                    with state_lock:
                                        can_verify_by_summary = False
                                    if is_request_table and _is_memory_limit_error(exc) and chunk_rows > 1:
                                        raw_rb = _decompress_zstd_chunk(rb_zstd)
                                        if is_v2_primary:
                                            from backend.high_scale._native import PROMOTED_V2_TYPES

                                            (left_rb, left_n), (right_rb, right_n) = _split_request_facts_v2_rowbinary(
                                                raw_rb, chunk_rows, PROMOTED_V2_TYPES
                                            )
                                        else:
                                            (left_rb, left_n), (right_rb, right_n) = _split_request_facts_rowbinary(
                                                raw_rb, chunk_rows, n_promoted
                                            )
                                        logger.warning(
                                            "clickhouse.insert_chunk_split_oom",
                                            table=table,
                                            batch_id=batch.batch_id,
                                            rows=chunk_rows,
                                            split_to=left_n,
                                        )
                                        compressor = zstd.ZstdCompressor(level=1)
                                        with state_lock:
                                            pending_pre.append((compressor.compress(right_rb), right_n))
                                        rb_zstd, chunk_rows = compressor.compress(left_rb), left_n
                                        continue
                                    raise

                        with ThreadPoolExecutor(max_workers=HIGH_SCALE_INSERT_CHUNK_CONCURRENCY) as executor:
                            while True:
                                with state_lock:
                                    if worker_exception is not None or not pending_pre:
                                        break
                                    items = pending_pre[:]
                                    pending_pre.clear()

                                futures = [executor.submit(process_chunk, rb, n) for rb, n in items]
                                for f in futures:
                                    try:
                                        f.result()
                                    except Exception as exc:
                                        with state_lock:
                                            if worker_exception is None:
                                                worker_exception = exc

                                with state_lock:
                                    if not pending_pre:
                                        break
                        if worker_exception is not None:
                            raise worker_exception

                    else:
                        compressor = zstd.ZstdCompressor(level=1)
                        while pending_pre:
                            rb_zstd, chunk_rows = pending_pre.pop()
                            if is_request_table:
                                uncomp_bytes = _zstd_content_size(rb_zstd)
                                if uncomp_bytes is not None:
                                    self._record_request_facts_row_bytes(uncomp_bytes, chunk_rows)
                            _maybe_heartbeat()
                            try:
                                written = insert_rb(
                                    table,
                                    columns,
                                    rb_zstd,
                                    chunk_rows,
                                    batch_ids={batch_uuid},
                                    compressed=True,
                                )
                            except Exception as exc:
                                can_verify_by_summary = False
                                if is_request_table and _is_memory_limit_error(exc) and chunk_rows > 1:
                                    raw_rb = _decompress_zstd_chunk(rb_zstd)
                                    if is_v2_primary:
                                        from backend.high_scale._native import PROMOTED_V2_TYPES

                                        (left_rb, left_n), (right_rb, right_n) = _split_request_facts_v2_rowbinary(
                                            raw_rb, chunk_rows, PROMOTED_V2_TYPES
                                        )
                                    else:
                                        (left_rb, left_n), (right_rb, right_n) = _split_request_facts_rowbinary(
                                            raw_rb, chunk_rows, n_promoted
                                        )
                                    logger.warning(
                                        "clickhouse.insert_chunk_split_oom",
                                        table=table,
                                        batch_id=batch.batch_id,
                                        rows=chunk_rows,
                                        split_to=left_n,
                                    )
                                    pending_pre.append((compressor.compress(right_rb), right_n))
                                    pending_pre.append((compressor.compress(left_rb), left_n))
                                    continue
                                raise
                            if _written_rows_match(written, chunk_rows):
                                verified_written_rows += written
                            else:
                                can_verify_by_summary = False
                            inserted_any = True
                elif native_rb_encoder is not None and mapped_rows is None:
                    insert_rb = getattr(self._client, "insert_rowbinary", None)
                    pending_rows: list[Sequence[dict[str, Any]]] = [()] if not batch.rows else []
                    offset = 0
                    total_rows = len(batch.rows)
                    while pending_rows or offset < total_rows:
                        if pending_rows:
                            row_chunk = pending_rows.pop()
                        else:
                            row_chunk = batch.rows[offset : offset + effective_rows]
                            offset += len(row_chunk)
                        encoded = native_rb_encoder(row_chunk) if row_chunk else None
                        if encoded is not None and insert_rb is not None:
                            rb_zstd, chunk_min, chunk_max = encoded
                            if max_chunk_bytes is not None and row_chunk:
                                uncomp_bytes = _zstd_content_size(rb_zstd)
                                if uncomp_bytes is not None:
                                    self._record_request_facts_row_bytes(uncomp_bytes, len(row_chunk))
                                    if len(row_chunk) > 1 and uncomp_bytes > max_chunk_bytes:
                                        est_rows = max(
                                            1,
                                            int(
                                                len(row_chunk)
                                                * max_chunk_bytes
                                                * _REQUEST_FACTS_ROW_BYTES_SAFETY_FACTOR
                                                / uncomp_bytes
                                            ),
                                        )
                                        effective_rows = min(effective_rows, est_rows)
                                        step = max(1, min(len(row_chunk) // 2, est_rows))
                                        for start in range(((len(row_chunk) - 1) // step) * step, -1, -step):
                                            pending_rows.append(row_chunk[start : start + step])
                                        continue
                            _maybe_heartbeat()
                            try:
                                written = insert_rb(
                                    table,
                                    columns,
                                    rb_zstd,
                                    len(row_chunk),
                                    batch_ids={batch_uuid},
                                    compressed=True,
                                )
                            except Exception as exc:
                                can_verify_by_summary = False
                                if _is_memory_limit_error(exc) and len(row_chunk) > 1:
                                    mid = len(row_chunk) // 2
                                    effective_rows = min(effective_rows, mid)
                                    logger.warning(
                                        "clickhouse.insert_chunk_split_oom",
                                        table=table,
                                        batch_id=batch.batch_id,
                                        rows=len(row_chunk),
                                        split_to=mid,
                                    )
                                    pending_rows.append(row_chunk[mid:])
                                    pending_rows.append(row_chunk[:mid])
                                    continue
                                raise
                            if _written_rows_match(written, len(row_chunk)):
                                verified_written_rows += written
                            else:
                                can_verify_by_summary = False
                            if ts_min is None or chunk_min < ts_min:
                                ts_min = chunk_min
                            if ts_max is None or chunk_max > ts_max:
                                ts_max = chunk_max
                            inserted_any = True
                        else:
                            fallback_rows = _rows_for_domain(
                                HighScaleBatch(
                                    batch.batch_id, batch.service_id, batch.domain, batch.generation, tuple(row_chunk)
                                ),
                                batch_uuid,
                                direct_cf=True,
                            )
                            _maybe_heartbeat()
                            try:
                                written = self._client.insert_rows(table, columns, fallback_rows)
                            except Exception as exc:
                                can_verify_by_summary = False
                                if _is_memory_limit_error(exc) and len(row_chunk) > 1:
                                    mid = len(row_chunk) // 2
                                    effective_rows = min(effective_rows, mid)
                                    logger.warning(
                                        "clickhouse.insert_chunk_split_oom",
                                        table=table,
                                        batch_id=batch.batch_id,
                                        rows=len(row_chunk),
                                        split_to=mid,
                                    )
                                    pending_rows.append(row_chunk[mid:])
                                    pending_rows.append(row_chunk[:mid])
                                    continue
                                raise
                            if _written_rows_match(written, len(fallback_rows)):
                                verified_written_rows += written
                            else:
                                can_verify_by_summary = False
                            if fallback_rows and "event_timestamp" in columns:
                                ti = columns.index("event_timestamp")
                                for r in fallback_rows:
                                    if isinstance(r[ti], datetime):
                                        if ts_min is None or r[ti] < ts_min:
                                            ts_min = r[ti]
                                        if ts_max is None or r[ti] > ts_max:
                                            ts_max = r[ti]
                            inserted_any = True
                else:
                    all_mapped = _ensure_mapped()
                    version, last_publication_at, summary_verified = self._insert_mapped_chunks(
                        target_table=table,
                        cleanup_table=table,
                        columns=columns,
                        mapped_rows=all_mapped,
                        batch=batch,
                        batch_uuid=batch_uuid,
                        effective_rows=effective_rows,
                        version=version,
                        last_publication_at=last_publication_at,
                    )
                    if summary_verified:
                        verified_written_rows = expected
                    else:
                        can_verify_by_summary = False
                    inserted_any = True
            except Exception:
                if inserted_any:
                    try:
                        self._client.delete_batch_rows(table, batch_uuid)
                    except Exception:
                        logger.debug("cleanup after chunked insert failure failed", exc_info=True)
                raise
            inserted_v1 = inserted_any
            if can_verify_by_summary and verified_written_rows == expected:
                existing_rows = expected
            else:
                ts_bounds = (
                    (
                        ts_min,
                        ts_max + timedelta(milliseconds=999) if is_v2_primary and pre_encoded is not None else ts_max,
                    )
                    if ts_min is not None and ts_max is not None
                    else None
                )
                existing_rows = self._count_rows(
                    table,
                    batch,
                    batch_uuid,
                    columns=columns,
                    mapped_rows=mapped_rows if mapped_rows is not None else (),
                    ts_bounds=ts_bounds,
                )
        if existing_rows != expected:
            if pre_encoded is None:
                expired_candidates = _count_ttl_expired_rows(table, columns, _ensure_mapped())
                if expired_candidates > 0 and (expected - expired_candidates) <= existing_rows < expected:
                    ttl_expired = expected - existing_rows
                    logger.warning(
                        "clickhouse.ttl_evicted_rows",
                        table=table,
                        batch_id=batch.batch_id,
                        expected_rows=expected,
                        visible_rows=existing_rows,
                        ttl_expired_rows=ttl_expired,
                    )
                    if secondary_tables:
                        version, last_publication_at = self._sync_secondary_tables(
                            table=table,
                            secondary_tables=secondary_tables,
                            columns=columns,
                            mapped_rows=_ensure_mapped(),
                            batch=batch,
                            batch_uuid=batch_uuid,
                            existing=existing,
                            version=version,
                            last_publication_at=last_publication_at,
                        )
                    return version, existing_rows, ttl_expired
            self._client.delete_batch_rows(table, batch_uuid)
            raise PartialInsert(existing_rows)

        if secondary_tables:
            version, last_publication_at = self._sync_secondary_tables(
                table=table,
                secondary_tables=secondary_tables,
                columns=columns,
                mapped_rows=None if pre_encoded is not None else _ensure_mapped(),
                batch=batch,
                batch_uuid=batch_uuid,
                existing=existing,
                version=version,
                last_publication_at=last_publication_at,
                pre_encoded=pre_encoded,
            )
        if v2_columns is not None and table == "request_facts":
            v2_bounds: tuple[datetime, datetime] | None = None
            if pre_encoded is not None:
                v2_bounds = (pre_encoded.min_ts, pre_encoded.max_ts + timedelta(milliseconds=999))
            elif v2_mapped_rows and "event_timestamp" in v2_columns:
                ti = v2_columns.index("event_timestamp")
                ts_vals = [r[ti] for r in v2_mapped_rows if isinstance(r[ti], datetime)]
                if ts_vals:
                    v2_bounds = (min(ts_vals), max(ts_vals))
            try:
                version, last_publication_at = self._sync_request_facts_v2(
                    columns=list(v2_columns),
                    batch=batch,
                    batch_uuid=batch_uuid,
                    expected=expected,
                    existing=existing,
                    version=version,
                    last_publication_at=last_publication_at,
                    batch_digest=batch_digest,
                    pre_encoded_chunks=(
                        pre_encoded.rb_zstd_chunks_v2 if isinstance(pre_encoded, PreEncodedRequestFacts) else None
                    ),
                    mapped_rows=v2_mapped_rows,
                    ts_bounds=v2_bounds,
                )
            except Exception:
                if inserted_v1:
                    try:
                        self._client.delete_batch_rows(table, batch_uuid)
                    except Exception:
                        logger.debug("cleanup after request_facts_v2 sync failure failed", exc_info=True)
                raise
        return version, expected, 0

    def _sync_request_facts_v2(
        self,
        *,
        columns: list[str],
        batch: HighScaleBatch,
        batch_uuid: str,
        expected: int,
        existing: dict[str, Any] | None,
        version: int,
        last_publication_at: float | None,
        batch_digest: str | None,
        pre_encoded_chunks: Sequence[tuple[bytes, int]] | None,
        mapped_rows: Sequence[tuple[Any, ...]] | None,
        ts_bounds: tuple[datetime, datetime] | None,
    ) -> tuple[int, float | None]:
        v2_existing = (
            0
            if existing is None
            else self._count_rows(
                REQUEST_FACTS_V2_TABLE,
                batch,
                batch_uuid,
                columns=columns,
                ts_bounds=ts_bounds,
            )
        )
        if v2_existing == expected:
            return version, last_publication_at
        if v2_existing != 0:
            self._client.delete_batch_rows(REQUEST_FACTS_V2_TABLE, batch_uuid)
            raise PartialInsert(v2_existing)

        def _maybe_heartbeat() -> None:
            nonlocal version, last_publication_at
            if last_publication_at is None or _monotonic() - last_publication_at > PUBLICATION_HEARTBEAT_S:
                version += 1
                last_publication_at = _monotonic()
                self._insert_publication(
                    batch,
                    batch_uuid,
                    version=version,
                    state="pending",
                    visible_rows=0,
                    batch_digest=batch_digest,
                    expected_rows=expected,
                )

        if pre_encoded_chunks is not None:
            insert_rb = getattr(self._client, "insert_rowbinary", None)
            if not callable(insert_rb):
                raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded v2 batches")
            from backend.high_scale._native import PROMOTED_V2_TYPES

            pending_pre: list[tuple[bytes, int]] = list(reversed(pre_encoded_chunks))
            compressor = zstd.ZstdCompressor(level=1)
            can_verify_by_summary = existing is None
            verified_written_rows = 0
            inserted_any = False
            try:
                while pending_pre:
                    rb_zstd, chunk_rows = pending_pre.pop()
                    _maybe_heartbeat()
                    try:
                        written = insert_rb(
                            REQUEST_FACTS_V2_TABLE,
                            columns,
                            rb_zstd,
                            chunk_rows,
                            batch_ids={batch_uuid},
                            compressed=True,
                        )
                    except Exception as exc:
                        can_verify_by_summary = False
                        if _is_memory_limit_error(exc) and chunk_rows > 1:
                            raw_rb = _decompress_zstd_chunk(rb_zstd)
                            (left_rb, left_n), (right_rb, right_n) = _split_request_facts_v2_rowbinary(
                                raw_rb, chunk_rows, PROMOTED_V2_TYPES
                            )
                            logger.warning(
                                "clickhouse.insert_chunk_split_oom",
                                table=REQUEST_FACTS_V2_TABLE,
                                batch_id=batch.batch_id,
                                rows=chunk_rows,
                                split_to=left_n,
                            )
                            pending_pre.append((compressor.compress(right_rb), right_n))
                            pending_pre.append((compressor.compress(left_rb), left_n))
                            continue
                        raise
                    if _written_rows_match(written, chunk_rows):
                        verified_written_rows += written
                    else:
                        can_verify_by_summary = False
                    inserted_any = True
            except Exception:
                if inserted_any:
                    try:
                        self._client.delete_batch_rows(REQUEST_FACTS_V2_TABLE, batch_uuid)
                    except Exception:
                        logger.debug("cleanup after request_facts_v2 insert failure failed", exc_info=True)
                raise
            v2_summary_verified = can_verify_by_summary and verified_written_rows == expected
        else:
            if mapped_rows is None:
                raise ValueError("request_facts_v2 rows are required when dual-write is enabled")
            effective_rows, _ = _insert_chunk_limits(REQUEST_FACTS_V2_TABLE)
            version, last_publication_at, v2_summary_verified = self._insert_mapped_chunks(
                target_table=REQUEST_FACTS_V2_TABLE,
                cleanup_table=REQUEST_FACTS_V2_TABLE,
                columns=columns,
                mapped_rows=mapped_rows,
                batch=batch,
                batch_uuid=batch_uuid,
                effective_rows=effective_rows,
                version=version,
                last_publication_at=last_publication_at,
            )

        v2_verified = (
            expected
            if existing is None and v2_summary_verified
            else self._count_rows(
                REQUEST_FACTS_V2_TABLE,
                batch,
                batch_uuid,
                columns=columns,
                ts_bounds=ts_bounds,
            )
        )
        if v2_verified != expected:
            self._client.delete_batch_rows(REQUEST_FACTS_V2_TABLE, batch_uuid)
            raise PartialInsert(v2_verified)
        return version, last_publication_at

    def insert(self, batch: HighScaleBatch) -> InsertReceipt:
        raise NotImplementedError

    def _insert_locked(self, batch: HighScaleBatch, batch_uuid: str) -> InsertReceipt:
        raise NotImplementedError

    def _prepare_batch_insert(self, batch: HighScaleBatch, batch_uuid: str) -> _PreparedTableInsert:
        raise NotImplementedError

    def insert_pre_encoded(
        self,
        batch: HighScaleBatch,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable,
    ) -> InsertReceipt:
        raise ValueError("pre-encoded RowBinary inserts are not supported by this adapter")

    def _prepare_batch_insert_with_pre_encoded(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None,
    ) -> _PreparedTableInsert:
        if pre_encoded is not None:
            raise ValueError("pre-encoded RowBinary inserts are not supported by this adapter")
        return self._prepare_batch_insert(batch, batch_uuid)

    def preflight_insert(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> None:
        """Validate target tables, column allowlists, and dual-write readiness before writing pending manifests."""

    @staticmethod
    def _validate_prepared_insert(prepared: _PreparedTableInsert) -> None:
        validate_insert_target(prepared.table, prepared.columns)
        for sec_table in prepared.secondary_tables:
            validate_insert_target(sec_table, prepared.columns)
        if prepared.v2_columns is not None and prepared.table == "request_facts":
            validate_insert_target(REQUEST_FACTS_V2_TABLE, prepared.v2_columns)

    def _cleanup_uncommitted_tables(self, prepared: _PreparedTableInsert) -> None:
        tables = (
            prepared.table,
            *prepared.secondary_tables,
            *(
                (REQUEST_FACTS_V2_TABLE,)
                if prepared.v2_columns is not None and prepared.table == "request_facts"
                else ()
            ),
        )
        for tbl in tables:
            try:
                self._client.delete_batch_rows(tbl, prepared.batch_uuid)
            except Exception:
                logger.debug("cleanup after before_visible fence failure failed", exc_info=True)

    def insert_many(
        self,
        batches: Sequence[HighScaleBatch],
        *,
        max_workers: int = 1,
        on_visible: Callable[[InsertReceipt], None] | None = None,
        pre_encoded_by_batch_id: Mapping[str, PreEncodedRequestFacts | PreEncodedDerivedTable] | None = None,
        adapters_by_batch_id: Mapping[str, BaseClickHouseBatchAdapter] | None = None,
        before_visible: Callable[[], None] | None = None,
        required_batch_ids: frozenset[str] = frozenset(),
        errors_by_batch_id: dict[str, BaseException] | None = None,
        new_pending_ids: frozenset[str] = frozenset(),
    ) -> list[InsertReceipt]:
        if not batches:
            return []
        if (
            len(batches) == 1
            and pre_encoded_by_batch_id is None
            and adapters_by_batch_id is None
            and before_visible is None
            and not required_batch_ids
            and errors_by_batch_id is None
            and not new_pending_ids
        ):
            single_receipts = [self.insert(batches[0])]
            if on_visible is not None:
                for receipt in single_receipts:
                    on_visible(receipt)
            return single_receipts
        batch_uuids = [_batch_uuid(b) for b in batches]
        owners = [(adapters_by_batch_id or {}).get(b.batch_id, self) for b in batches]
        with ExitStack() as stack:
            lock_items: dict[tuple[str, int], threading.Lock] = {}
            for owner, uid in zip(owners, batch_uuids, strict=True):
                lock = owner._batch_lock(uid)
                lock_items[(uid, id(lock))] = lock
            for _, lock in sorted(lock_items.items()):
                stack.enter_context(lock)
            prepared_entries: list[tuple[BaseClickHouseBatchAdapter, _PreparedTableInsert]] = []
            for owner, b, uid in zip(owners, batches, batch_uuids, strict=True):
                pre = (pre_encoded_by_batch_id or {}).get(b.batch_id)
                prep = owner._prepare_batch_insert_with_pre_encoded(b, uid, pre)
                owner._validate_prepared_insert(prep)
                prepared_entries.append((owner, prep))

            def _batch_meta(p: _PreparedTableInsert) -> tuple[str, int]:
                if p.pre_encoded is not None:
                    return p.pre_encoded.digest, p.pre_encoded.row_count
                return p.batch.digest, len(p.batch.rows)

            scope = {(p.batch.service_id, p.batch.generation) for _, p in prepared_entries}
            if len(scope) != 1:
                receipts: list[InsertReceipt] = []
                for owner, p in prepared_entries:
                    r = owner._publish_table_rows(
                        table=p.table,
                        columns=p.columns,
                        mapped_rows=p.mapped_rows,
                        batch=p.batch,
                        batch_uuid=p.batch_uuid,
                        native_rb_encoder=p.native_rb_encoder,
                        pre_encoded=p.pre_encoded,
                        secondary_tables=p.secondary_tables,
                        v2_columns=p.v2_columns,
                        v2_mapped_rows=p.v2_mapped_rows,
                    )
                    if on_visible is not None:
                        on_visible(r)
                    receipts.append(r)
                return receipts
            service_id, generation = next(iter(scope))
            lookup_keys = [
                (p.batch.domain, p.batch_uuid) for _, p in prepared_entries if p.batch.batch_id not in new_pending_ids
            ]
            existing_map = self._existing_publications(service_id, generation, lookup_keys) if lookup_keys else {}
            receipts_by_idx: dict[int, InsertReceipt] = {}
            pending_to_insert: list[tuple[HighScaleBatch, str, int, str, int, str, int]] = []
            work_items: list[
                tuple[int, BaseClickHouseBatchAdapter, _PreparedTableInsert, dict[str, Any] | None, int, str, int]
            ] = []
            for idx, (owner, p) in enumerate(prepared_entries):
                digest, expected = _batch_meta(p)
                existing = existing_map.get((p.batch.domain, p.batch_uuid))
                if existing is not None:
                    self._validate_publication(existing, p.batch, batch_digest=digest, expected_rows=expected)
                    if existing["publication_state"] == "visible":
                        vis = int(existing.get("visible_rows", expected))
                        receipt = InsertReceipt(p.batch.batch_id, vis, digest, ttl_expired_rows=max(0, expected - vis))
                        receipts_by_idx[idx] = receipt
                        if on_visible is not None:
                            on_visible(receipt)
                        continue
                    work_items.append((idx, owner, p, existing, int(existing["manifest_version"]), digest, expected))
                else:
                    pending_to_insert.append((p.batch, p.batch_uuid, 1, "pending", 0, digest, expected))
                    work_items.append((idx, owner, p, None, 1, digest, expected))
            batch_pending_at: float | None = None
            if pending_to_insert:
                batch_pending_at = _monotonic()
                self._insert_publications(pending_to_insert)

            def _run_one(
                entry: tuple[
                    int, BaseClickHouseBatchAdapter, _PreparedTableInsert, dict[str, Any] | None, int, str, int
                ],
            ) -> tuple[int, BaseClickHouseBatchAdapter, _PreparedTableInsert, int, int, int, str, int]:
                idx, owner, p, existing, version, digest, expected = entry
                final_version, vis_rows, ttl_expired = owner._execute_table_insert(
                    table=p.table,
                    columns=p.columns,
                    mapped_rows=p.mapped_rows,
                    batch=p.batch,
                    batch_uuid=p.batch_uuid,
                    existing=existing,
                    version=version,
                    last_publication_at=batch_pending_at if existing is None else None,
                    native_rb_encoder=p.native_rb_encoder,
                    pre_encoded=p.pre_encoded,
                    secondary_tables=p.secondary_tables,
                    v2_columns=p.v2_columns,
                    v2_mapped_rows=p.v2_mapped_rows,
                )
                return idx, owner, p, final_version, vis_rows, ttl_expired, digest, expected

            succeeded: list[tuple[int, BaseClickHouseBatchAdapter, _PreparedTableInsert, int, int, int, str, int]] = []
            errors_by_id: dict[str, BaseException] = {}
            first_error: BaseException | None = None
            if max_workers > 1 and len(work_items) > 1:
                with ThreadPoolExecutor(max_workers=min(max_workers, len(work_items))) as pool:
                    futs = [(entry[2].batch.batch_id, pool.submit(_run_one, entry)) for entry in work_items]
                    for bid, fut in futs:
                        try:
                            succeeded.append(fut.result())
                        except BaseException as exc:
                            errors_by_id[bid] = exc
                            if first_error is None:
                                first_error = exc
            else:
                for entry in work_items:
                    try:
                        succeeded.append(_run_one(entry))
                    except BaseException as exc:
                        errors_by_id[entry[2].batch.batch_id] = exc
                        first_error = exc
                        break

            required_error = next((errors_by_id[bid] for bid in required_batch_ids if bid in errors_by_id), None)
            if required_error is not None:
                for _, owner, p, _, _, _, _, _ in succeeded:
                    owner._cleanup_uncommitted_tables(p)
                if errors_by_batch_id is not None:
                    errors_by_batch_id.update(errors_by_id)
                raise required_error

            if before_visible is not None and succeeded:
                try:
                    before_visible()
                except BaseException:
                    for _, owner, p, _, _, _, _, _ in succeeded:
                        owner._cleanup_uncommitted_tables(p)
                    if errors_by_batch_id is not None:
                        errors_by_batch_id.update(errors_by_id)
                    raise

            visible_rows_to_insert: list[tuple[HighScaleBatch, str, int, str, int, str, int]] = []
            committed_receipts: list[tuple[int, InsertReceipt]] = []
            for idx, owner, p, final_version, vis_rows, ttl_expired, digest, expected in sorted(
                succeeded, key=lambda item: item[0]
            ):
                try:
                    owner._run_before_visible(p.batch, p.table, p.batch_uuid)
                except BaseException as exc:
                    errors_by_id[p.batch.batch_id] = exc
                    if first_error is None:
                        first_error = exc
                    continue
                visible_rows_to_insert.append(
                    (p.batch, p.batch_uuid, final_version + 1, "visible", vis_rows, digest, expected)
                )
                committed_receipts.append(
                    (idx, InsertReceipt(p.batch.batch_id, vis_rows, digest, ttl_expired_rows=ttl_expired))
                )
            if errors_by_batch_id is not None:
                errors_by_batch_id.update(errors_by_id)
            if visible_rows_to_insert:
                self._insert_publications(visible_rows_to_insert)
                for idx, receipt in committed_receipts:
                    receipts_by_idx[idx] = receipt
                    if on_visible is not None:
                        on_visible(receipt)
            if first_error is not None:
                raise first_error
            return [receipts_by_idx[i] for i in range(len(batches))]

    def _accept_secondary_ttl_eviction(
        self,
        sec_table: str,
        columns: Sequence[str],
        mapped_rows: Sequence[tuple[Any, ...]],
        batch: HighScaleBatch,
        sec_existing: int,
    ) -> bool:
        expected = len(batch.rows)
        expired_candidates = _count_ttl_expired_rows(sec_table, columns, mapped_rows)
        if expired_candidates > 0 and (expected - expired_candidates) <= sec_existing < expected:
            logger.warning(
                "clickhouse.ttl_evicted_rows",
                table=sec_table,
                batch_id=batch.batch_id,
                expected_rows=expected,
                visible_rows=sec_existing,
                ttl_expired_rows=expected - sec_existing,
            )
            return True
        return False

    def _insert_mapped_chunks(
        self,
        *,
        target_table: str,
        cleanup_table: str,
        columns: list[str],
        mapped_rows: Sequence[tuple[Any, ...]],
        batch: HighScaleBatch,
        batch_uuid: str,
        effective_rows: int,
        version: int,
        last_publication_at: float | None,
    ) -> tuple[int, float | None, bool]:
        inserted_any = False
        can_verify_by_summary = True
        verified_written_rows = 0
        pending: list[Sequence[tuple[Any, ...]]] = [()] if not mapped_rows else []
        offset = 0
        total_rows = len(mapped_rows)
        try:
            while pending or offset < total_rows:
                if pending:
                    chunk = pending.pop()
                else:
                    chunk = mapped_rows[offset : offset + effective_rows]
                    offset += len(chunk)
                # Readers' fence relies on: while a batch's fact rows are inserted, its newest publication
                # row is non-visible and at most PUBLICATION_HEARTBEAT_S old (plus one chunk insert).
                if last_publication_at is None or _monotonic() - last_publication_at > PUBLICATION_HEARTBEAT_S:
                    version += 1
                    last_publication_at = _monotonic()
                    self._insert_publication(batch, batch_uuid, version=version, state="pending", visible_rows=0)
                try:
                    written = self._client.insert_rows(target_table, columns, list(chunk))
                except Exception as exc:
                    can_verify_by_summary = False
                    if _is_memory_limit_error(exc) and len(chunk) > 1:
                        mid = len(chunk) // 2
                        effective_rows = min(effective_rows, mid)
                        logger.warning(
                            "clickhouse.insert_chunk_split_oom",
                            table=target_table,
                            batch_id=batch.batch_id,
                            rows=len(chunk),
                            split_to=mid,
                        )
                        pending.append(chunk[mid:])
                        pending.append(chunk[:mid])
                        continue
                    raise
                if _written_rows_match(written, len(chunk)):
                    verified_written_rows += written
                else:
                    can_verify_by_summary = False
                inserted_any = True
        except Exception:
            if inserted_any:
                try:
                    self._client.delete_batch_rows(cleanup_table, batch_uuid)
                except Exception:
                    logger.debug("cleanup after chunked insert failure failed", exc_info=True)
            raise
        return version, last_publication_at, can_verify_by_summary and verified_written_rows == total_rows

    def _sync_secondary_tables(
        self,
        *,
        table: str,
        secondary_tables: Sequence[str],
        columns: list[str],
        mapped_rows: Sequence[tuple[Any, ...]] | None,
        batch: HighScaleBatch,
        batch_uuid: str,
        existing: dict[str, Any] | None,
        version: int,
        last_publication_at: float | None,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> tuple[int, float | None]:
        if pre_encoded is not None:
            expected = pre_encoded.row_count
            ts_bounds = (pre_encoded.min_ts, pre_encoded.max_ts)
            chunks = _pre_encoded_chunks(pre_encoded)
            insert_rb = getattr(self._client, "insert_rowbinary", None)
            if not callable(insert_rb):
                raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
            for sec_table in secondary_tables:
                sec_existing = (
                    0
                    if existing is None
                    else self._count_rows(sec_table, batch, batch_uuid, columns=columns, ts_bounds=ts_bounds)
                )
                if sec_existing == expected:
                    continue
                if sec_existing != 0:
                    self._client.delete_batch_rows(table, batch_uuid)
                    raise PartialInsert(sec_existing)
                inserted_any = False
                can_verify_by_summary = existing is None
                verified_written_rows = 0
                try:
                    for rb_zstd, chunk_rows in chunks:
                        if last_publication_at is None or _monotonic() - last_publication_at > PUBLICATION_HEARTBEAT_S:
                            version += 1
                            last_publication_at = _monotonic()
                            self._insert_publication(
                                batch,
                                batch_uuid,
                                version=version,
                                state="pending",
                                visible_rows=0,
                                batch_digest=pre_encoded.digest,
                                expected_rows=expected,
                            )
                        written = insert_rb(
                            sec_table,
                            columns,
                            rb_zstd,
                            chunk_rows,
                            batch_ids={batch_uuid},
                            compressed=True,
                        )
                        if _written_rows_match(written, chunk_rows):
                            verified_written_rows += written
                        else:
                            can_verify_by_summary = False
                        inserted_any = True
                except Exception:
                    if inserted_any:
                        try:
                            self._client.delete_batch_rows(sec_table, batch_uuid)
                        except Exception:
                            logger.debug("cleanup after secondary pre-encoded insert failure failed", exc_info=True)
                    raise
                sec_existing = (
                    expected
                    if existing is None and can_verify_by_summary and verified_written_rows == expected
                    else self._count_rows(sec_table, batch, batch_uuid, columns=columns, ts_bounds=ts_bounds)
                )
                if sec_existing != expected:
                    self._client.delete_batch_rows(table, batch_uuid)
                    raise PartialInsert(sec_existing)
            return version, last_publication_at
        if mapped_rows is None:
            raise ValueError("mapped_rows are required when syncing secondary tables without pre_encoded data")
        expected = len(batch.rows)
        for sec_table in secondary_tables:
            sec_existing = (
                0
                if existing is None
                else self._count_rows(sec_table, batch, batch_uuid, columns=columns, mapped_rows=mapped_rows)
            )
            if sec_existing == expected:
                continue
            if sec_existing != 0:
                if self._accept_secondary_ttl_eviction(sec_table, columns, mapped_rows, batch, sec_existing):
                    continue
                self._client.delete_batch_rows(table, batch_uuid)
                raise PartialInsert(sec_existing)
            effective_rows, _ = _insert_chunk_limits(sec_table)
            version, last_publication_at, sec_summary_verified = self._insert_mapped_chunks(
                target_table=sec_table,
                cleanup_table=table,
                columns=columns,
                mapped_rows=mapped_rows,
                batch=batch,
                batch_uuid=batch_uuid,
                effective_rows=effective_rows,
                version=version,
                last_publication_at=last_publication_at,
            )
            sec_existing = (
                expected
                if existing is None and sec_summary_verified
                else self._count_rows(sec_table, batch, batch_uuid, columns=columns, mapped_rows=mapped_rows)
            )
            if sec_existing != expected and not self._accept_secondary_ttl_eviction(
                sec_table, columns, mapped_rows, batch, sec_existing
            ):
                self._client.delete_batch_rows(table, batch_uuid)
                raise PartialInsert(sec_existing)
        return version, last_publication_at

    def _run_before_visible(self, batch: HighScaleBatch, table: str, batch_uuid: str) -> None:
        if batch.before_visible is None:
            return
        try:
            batch.before_visible()
        except Exception:
            try:
                self._client.delete_batch_rows(table, batch_uuid)
            except Exception:
                logger.debug("cleanup after before_visible fence failure failed", exc_info=True)
            raise

    def _existing_publication(self, batch: HighScaleBatch, batch_uuid: str) -> dict[str, Any] | None:
        # Every batch asks this once per domain. FINAL would read whole rows of a granule per part to merge them;
        # the newest version of one key is the same row.
        rows = self._client.execute(
            "SELECT batch_id, service_id, domain, generation, batch_digest, expected_rows, "
            "visible_rows, publication_state, manifest_version FROM high_scale_batch_publications "
            "PREWHERE service_id={service_id:String} AND domain={domain:String} "
            "AND generation={generation:String} AND batch_id={batch_id:String} "
            "ORDER BY manifest_version DESC LIMIT 1",
            {
                "service_id": batch.service_id,
                "domain": batch.domain,
                "generation": batch.generation,
                "batch_id": batch_uuid,
            },
        )
        return rows[0] if rows else None

    def _count_rows(
        self,
        table: str,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        columns: Sequence[str] = (),
        mapped_rows: Sequence[tuple[Any, ...]] = (),
        ts_bounds: tuple[datetime, datetime] | None = None,
    ) -> int:
        where_sql = "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID}"
        params: dict[str, Any] = {"service_id": batch.service_id, "batch_id": batch_uuid}
        if ts_bounds is not None and "event_timestamp" in columns:
            min_ts, max_ts = ts_bounds
            if table in ("request_facts", "request_facts_v2"):
                min_ts = min_ts.replace(microsecond=0)
            where_sql += (
                " AND event_timestamp >= {min_ts:DateTime64(3, 'UTC')}"
                " AND event_timestamp <= {max_ts:DateTime64(3, 'UTC')}"
            )
            params["min_ts"] = min_ts
            params["max_ts"] = max_ts
        elif ts_bounds is not None and "bucket_start" in columns:
            min_ts, max_ts = ts_bounds
            where_sql += (
                " AND bucket_start >= toDateTime({min_ts:DateTime64(3, 'UTC')})"
                " AND bucket_start <= toDateTime({max_ts:DateTime64(3, 'UTC')})"
            )
            params["min_ts"] = min_ts
            params["max_ts"] = max_ts
        elif mapped_rows:
            for ts_col in ("event_timestamp", "bucket_start"):
                if ts_col in columns:
                    idx = columns.index(ts_col)
                    ts_vals = [r[idx] for r in mapped_rows if isinstance(r[idx], datetime)]
                    if ts_vals:
                        if ts_col == "bucket_start":
                            where_sql += (
                                " AND bucket_start >= toDateTime({min_ts:DateTime64(3, 'UTC')})"
                                " AND bucket_start <= toDateTime({max_ts:DateTime64(3, 'UTC')})"
                            )
                        else:
                            where_sql += (
                                f" AND {ts_col} >= {{min_ts:DateTime64(3, 'UTC')}}"
                                f" AND {ts_col} <= {{max_ts:DateTime64(3, 'UTC')}}"
                            )
                        min_ts = min(ts_vals)
                        if table in ("request_facts", "request_facts_v2") and ts_col == "event_timestamp":
                            min_ts = min_ts.replace(microsecond=0)
                        params["min_ts"] = min_ts
                        params["max_ts"] = max(ts_vals)
                    break
        rows = self._client.execute(
            f"SELECT count() AS row_count FROM `{table}` {where_sql}",
            params,
        )
        if len(rows) != 1 or not isinstance(rows[0].get("row_count"), int):
            raise ValueError("ClickHouse insert receipt is invalid")
        return rows[0]["row_count"]

    def _existing_publications(
        self, service_id: str, generation: str, keys: Sequence[tuple[str, str]]
    ) -> dict[tuple[str, str], dict[str, Any]]:
        if not keys:
            return {}
        unique_keys = sorted(set(keys))
        domain_params = {domain: f"dom_{idx}" for idx, domain in enumerate(sorted({dom for dom, _ in unique_keys}))}
        id_params = {uid: f"bid_{idx}" for idx, uid in enumerate(sorted({uid for _, uid in unique_keys}))}
        params: dict[str, Any] = {"service_id": service_id, "generation": generation}
        params.update({pname: value for value, pname in (*domain_params.items(), *id_params.items())})
        placeholders = [f"{{{pname}:String}}" for pname in id_params.values()]
        # Domain precedes batch_id in the sorting key, so matching pairs prunes granules that batch ids alone cannot.
        pairs = [f"({{{domain_params[dom]}:String}}, {{{id_params[uid]}:String}})" for dom, uid in unique_keys]
        rows = (
            self._client.execute(
                "SELECT batch_id, service_id, domain, generation, "
                "argMax(batch_digest, manifest_version) AS latest_batch_digest, "
                "argMax(expected_rows, manifest_version) AS latest_expected_rows, "
                "argMax(visible_rows, manifest_version) AS latest_visible_rows, "
                "argMax(publication_state, manifest_version) AS latest_publication_state, "
                "max(manifest_version) AS latest_manifest_version "
                "FROM high_scale_batch_publications "
                f"PREWHERE service_id={{service_id:String}} AND generation={{generation:String}} "
                f"AND batch_id IN ({', '.join(placeholders)}) "
                f"WHERE (domain, batch_id) IN ({', '.join(pairs)}) "
                "GROUP BY service_id, domain, generation, batch_id",
                params,
            )
            or []
        )
        return {
            (str(row.get("domain") or ""), str(row.get("batch_id") or "")): {
                "batch_id": row.get("batch_id"),
                "service_id": row.get("service_id"),
                "domain": row.get("domain"),
                "generation": row.get("generation"),
                "batch_digest": row.get("latest_batch_digest"),
                "expected_rows": row.get("latest_expected_rows"),
                "visible_rows": row.get("latest_visible_rows"),
                "publication_state": row.get("latest_publication_state"),
                "manifest_version": row.get("latest_manifest_version"),
            }
            for row in rows
        }

    def _insert_publications(self, entries: Sequence[tuple[Any, ...]]) -> None:
        if not entries:
            return
        now = datetime.now(UTC)
        rows = []
        for entry in entries:
            if len(entry) == 7:
                batch, batch_uuid, version, state, visible_rows, batch_digest, expected_rows = entry
            else:
                batch, batch_uuid, version, state, visible_rows = entry
                batch_digest = batch.digest
                expected_rows = len(batch.rows)
            rows.append(
                (
                    batch_uuid,
                    batch.service_id,
                    batch.domain,
                    batch.generation,
                    batch_digest,
                    expected_rows,
                    visible_rows,
                    1 if state == "visible" else 0,
                    state,
                    version,
                    now,
                )
            )
        self._client.insert_rows(_PUBLICATION_TABLE, list(_PUBLICATION_COLUMNS), rows)

    def _insert_publication(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        version: int,
        state: str,
        visible_rows: int,
        batch_digest: str | None = None,
        expected_rows: int | None = None,
    ) -> None:
        if batch_digest is not None and expected_rows is not None:
            self._insert_publications([(batch, batch_uuid, version, state, visible_rows, batch_digest, expected_rows)])
        else:
            self._insert_publications([(batch, batch_uuid, version, state, visible_rows)])

    @staticmethod
    def _validate_publication(
        existing: dict[str, Any],
        batch: HighScaleBatch,
        *,
        batch_digest: str | None = None,
        expected_rows: int | None = None,
    ) -> None:
        digest = batch.digest if batch_digest is None else batch_digest
        expected = len(batch.rows) if expected_rows is None else expected_rows
        if (
            existing.get("service_id") != batch.service_id
            or existing.get("domain") != batch.domain
            or existing.get("generation") != batch.generation
            or existing.get("batch_digest") != digest
            or existing.get("expected_rows") != expected
        ):
            raise ValueError("ClickHouse publication identity or digest mismatch")
        if existing.get("publication_state") not in {"pending", "visible"}:
            raise ValueError("ClickHouse publication state is invalid")


_TEXT_ALIASES: dict[str, tuple[str, ...]] = {
    "country": ("country", "geo_country_code"),
    "browser": ("browser",),
    "os": ("os",),
    "device": ("device",),
    "city": ("city", "geo_city"),
    "region": ("region", "geo_region"),
    "pop": ("pop", "server_pop"),
    "tls": ("tls", "tls_version"),
}
_TTFB_KEYS = ("ttfb", "time_to_first_byte")


def _text(value: Any) -> str:
    return "" if value is None or isinstance(value, bool) else str(value).strip()


def _first_text(row: Mapping[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        if text := _text(row.get(key)):
            return text
    return ""


def rum_environment(row: Mapping[str, Any]) -> dict[str, Any]:
    """Text environment fields plus ``ttfb`` (None when absent or not finite)."""
    env: dict[str, Any] = {name: _first_text(row, keys) for name, keys in _TEXT_ALIASES.items()}
    env["ttfb"] = next((val for key in _TTFB_KEYS if (val := _finite(row.get(key))) is not None), None)
    env["resource_url"] = _text(row.get("resource_url"))
    env["asn"] = _text(row.get("asn"))
    sample_rate = _finite(row.get("sample_rate"))
    env["sample_rate"] = sample_rate if sample_rate is not None and 0.0 < sample_rate <= 1.0 else 1.0
    return env


def _position(row: Mapping[str, Any], keys: tuple[str, ...]) -> int:
    for key in keys:
        number = _finite(row.get(key))
        if number is not None and number >= 0:
            return int(number)
    return 0


def rum_error_position(row: Mapping[str, Any]) -> tuple[int, int]:
    """``(line, column)`` of a JavaScript error; ``0`` when the beacon did not report one."""
    return _position(row, ("rum_error_line", "error_line")), _position(row, ("rum_error_col", "error_col"))


_BATCH_NAMESPACE = UUID("f3e6bd14-9df9-5f8a-9d92-7a4f1fd36d9a")
_EVENT_NAMESPACE = UUID("8e5d1e37-4e66-5b66-9f4c-73d7c4a3f0d8")
_DOMAIN_TABLES = {
    "request": "request_facts",
    "rum_vitals": "rum_vitals_facts",
    "rum_errors": "rum_error_facts",
    "cmcd": "cmcd_projection_facts",
}
_COMMON_FACT_COLUMNS = (
    "service_id",
    "event_id",
    "event_timestamp",
    "ingest_timestamp",
    "source_object_key",
    "source_object_version",
    "line_ordinal",
    "transform_version",
    "batch_id",
    "publication_state",
)
_RUM_ENV_TAIL_COLUMNS = (
    "browser",
    "os",
    "device",
    "city",
    "region",
    "pop",
    "tls",
    "ttfb",
    "resource_url",
    "asn",
    "sample_rate",
)
_DOMAIN_COLUMNS = {
    "request": (*_COMMON_FACT_COLUMNS, "capture_v1", "country", "client_ip", "url", "custom_fields", "cmcd"),
    "rum_vitals": (
        *_COMMON_FACT_COLUMNS,
        "client_id",
        "request_event_id",
        "req_id",
        "edge_sid",
        "trace_id",
        "metric_name",
        "metric_value",
        "metric_rating",
        "pathname",
        "country",
        *_RUM_ENV_TAIL_COLUMNS,
    ),
    "rum_errors": (
        *_COMMON_FACT_COLUMNS,
        "client_id",
        "request_event_id",
        "req_id",
        "edge_sid",
        "trace_id",
        "error_message",
        "error_file",
        "pathname",
        "country",
        "error_line",
        "error_col",
        *_RUM_ENV_TAIL_COLUMNS,
    ),
    "cmcd": (
        "service_id",
        "projection_key",
        "request_event_id",
        "event_timestamp",
        "batch_id",
        "publication_state",
        "cmcd",
        "country",
        "asn",
        "sample_prob",
    ),
}


class PublicationStatus(StrEnum):
    PENDING = "pending"
    VISIBLE = "visible"
    # Postgres bookkeeping only: a failed attempt whose sources were later published under another batch.
    SUPERSEDED = "superseded"
    # Postgres bookkeeping only: an operator retired a pending publication whose data can no longer be published.
    ABANDONED = "abandoned"


class SupersededPublication(RuntimeError):
    def __init__(self, batch_id: str) -> None:
        super().__init__(f"publication {batch_id} was superseded by a replacement batch; refusing to publish it")


class PartialInsert(RuntimeError):
    def __init__(self, rows_inserted: int) -> None:
        super().__init__(f"partial ClickHouse insert: {rows_inserted} rows")
        self.rows_inserted = rows_inserted


@dataclass(frozen=True)
class HighScaleBatch:
    batch_id: str
    service_id: str
    domain: str
    generation: str
    rows: tuple[dict[str, Any], ...]
    source_keys: tuple[str, ...] = ()
    before_visible: Callable[[], None] | None = field(default=None, compare=False, repr=False)

    @cached_property
    def digest(self) -> str:
        # Keep raw_json in the exact canonical SHA-256 so pending rows stay compatible across rolling deploys.
        h = hashlib.sha256()
        update = h.update
        for i, row in enumerate(self.rows):
            if i > 0:
                update(b"\n")
            encoded = _fast_digest_row(row)
            if encoded is not None:
                update(encoded)
                continue
            try:
                update(json_compat.dumps(row, sort_keys=True))
            except (TypeError, ValueError):
                update(json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        return f"sha256:{h.hexdigest()}"


@dataclass(frozen=True)
class PreEncodedRequestFacts:
    """Pre-encoded zstd RowBinary chunks and canonical digest for a ``request_facts`` batch."""

    rb_zstd_chunks: tuple[tuple[bytes, int], ...]
    digest: str
    row_count: int
    min_ts: datetime
    max_ts: datetime
    rb_zstd_chunks_v2: tuple[tuple[bytes, int], ...] = ()


@dataclass(frozen=True)
class BatchManifest:
    batch_id: str
    service_id: str
    domain: str
    generation: str
    digest: str
    expected_rows: int
    status: PublicationStatus
    visible_rows: int = 0
    source_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class InsertReceipt:
    batch_id: str
    rows_inserted: int
    digest: str
    ttl_expired_rows: int = 0


class BatchManifestStore(Protocol):
    def get(self, batch_id: str) -> BatchManifest | None: ...
    def put(self, manifest: BatchManifest) -> None: ...


class ClickHouseClient(Protocol):
    """Client contract: retries with one batch_id must not duplicate rows."""

    def insert(self, batch: HighScaleBatch) -> InsertReceipt: ...
    def delete_batch_rows(self, table: str, batch_id: str) -> None: ...


class ClickHouseBatchAdapter(BaseClickHouseBatchAdapter):
    """Adapt high-scale batches to the allowlisted ClickHouse HTTP client."""

    def __init__(self, client: HttpClickHouseClient) -> None:
        super().__init__(client)
        self._direct_cf_lock = threading.Lock()
        self._direct_cf_state: tuple[float, bool] | None = None
        self._whole_batch_lock = threading.Lock()
        self._whole_batch_state: tuple[float, bool, bool] | None = None
        self._request_facts_v2_lock = threading.Lock()
        self._request_facts_v2_state: tuple[float, bool] | None = None
        self._cmcd_direct_lock = threading.Lock()
        self._cmcd_direct_state: tuple[float, bool] | None = None

    def _cmcd_direct_columns_ready(self) -> bool:
        with self._cmcd_direct_lock:
            if self._cmcd_direct_state is not None:
                checked_at, ready = self._cmcd_direct_state
                if ready or (_monotonic() - checked_at) < 30.0:
                    return ready
        execute = getattr(self._client, "execute", None)
        if execute is None:
            return False
        ready = False
        try:
            rows = (
                execute(
                    "SELECT name, default_kind FROM system.columns "
                    "WHERE database = currentDatabase() AND table = 'cmcd_projection_facts' AND name LIKE '_cmcd_%'"
                )
                or []
            )
            by_name = {
                str(r["name"]): str(r.get("default_kind") or "")
                for r in rows
                if isinstance(r, Mapping) and str(r.get("name") or "").startswith("_cmcd_")
            }
            ready = all(col in by_name and by_name[col] in {"DEFAULT", ""} for col in CMCD_DERIVED_COLUMNS)
        except Exception:
            ready = False
        with self._cmcd_direct_lock:
            self._cmcd_direct_state = (_monotonic(), ready)
        return ready

    def _request_facts_v2_ready(self) -> bool:
        with self._request_facts_v2_lock:
            if self._request_facts_v2_state is not None:
                checked_at, ready = self._request_facts_v2_state
                if ready or (_monotonic() - checked_at) < 30.0:
                    return ready
        execute = getattr(self._client, "execute", None)
        if execute is None:
            return False
        ready = False
        try:
            rows = (
                execute(
                    "SELECT name, type, default_kind FROM system.columns "
                    "WHERE database = currentDatabase() AND table = 'request_facts_v2'"
                )
                or []
            )
            present = {
                str(r["name"]): str(r["type"])
                for r in rows
                if isinstance(r, Mapping) and r.get("name") and r.get("type")
            }
            probe_row = next(
                (r for r in rows if isinstance(r, Mapping) and r.get("name") == URL_IS_PROBE_COLUMN),
                None,
            )
            ready = all(
                present.get(col) == expected_type for col, expected_type in REQUEST_FACTS_V2_COLUMN_TYPES.items()
            ) and (probe_row is None or str(probe_row.get("default_kind") or "") != "MATERIALIZED")
        except Exception:
            ready = False
        with self._request_facts_v2_lock:
            self._request_facts_v2_state = (_monotonic(), ready)
        return ready

    def supports_request_facts_v2_dual_write(self) -> bool:
        if not request_facts_v2_dual_write_enabled():
            return False
        if not self._request_facts_v2_ready():
            raise RuntimeError(
                "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE is enabled but request_facts_v2 table is absent or incomplete"
            )
        return True

    def _direct_cf_columns_ready(self) -> bool:
        with self._direct_cf_lock:
            if self._direct_cf_state is not None:
                checked_at, ready = self._direct_cf_state
                if ready or (_monotonic() - checked_at) < 30.0:
                    return ready
        execute = getattr(self._client, "execute", None)
        if execute is None:
            return False
        ready = False
        try:
            rows = (
                execute(
                    "SELECT name, default_kind FROM system.columns "
                    "WHERE database = currentDatabase() AND table = 'request_facts' AND name LIKE '_cf_%'"
                )
                or []
            )
            by_name = {
                str(r["name"]): str(r.get("default_kind") or "")
                for r in rows
                if isinstance(r, Mapping) and str(r.get("name") or "").startswith("_cf_")
            }
            ready = all(col in by_name and by_name[col] != "MATERIALIZED" for col in PROMOTED_CF_COLUMNS)
        except Exception:
            ready = False
        with self._direct_cf_lock:
            self._direct_cf_state = (_monotonic(), ready)
        return ready

    def _request_facts_stay_compact(self) -> bool:
        v1_write = effective_request_facts_v1_write_enabled()
        with self._whole_batch_lock:
            if self._whole_batch_state is not None:
                checked_at, ready, cached_v1 = self._whole_batch_state
                if cached_v1 == v1_write and (ready or (_monotonic() - checked_at) < 30.0):
                    return ready
        execute = getattr(self._client, "execute", None)
        if execute is None:
            return False
        ready = False
        try:
            tables_sql = "'request_facts', 'request_facts_v2'" if v1_write else "'request_facts_v2'"
            rows = (
                execute(
                    "SELECT name, engine_full FROM system.tables "
                    f"WHERE database = currentDatabase() AND name IN ({tables_sql})"
                )
                or []
            )
            limits = {}
            for row in rows:
                match = re.search(r"\bmin_bytes_for_wide_part\s*=\s*(\d+)", str(row.get("engine_full") or ""))
                limits[str(row.get("name") or "")] = int(match.group(1)) if match else 0
            required_table = "request_facts" if v1_write else REQUEST_FACTS_V2_TABLE
            ready = required_table in limits and min(limits.values()) >= _WHOLE_BATCH_MIN_BYTES_FOR_WIDE_PART
        except Exception:
            logger.debug("request_facts part format check failed", exc_info=True)
        with self._whole_batch_lock:
            self._whole_batch_state = (_monotonic(), ready, v1_write)
        return ready

    def request_facts_max_chunk_bytes(self) -> int:
        """Largest pre-encoded request_facts chunk: a whole batch where the table keeps it Compact."""
        configured = os.getenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES")
        if configured:
            return max(1, int(configured))
        if self._request_facts_stay_compact():
            return _WHOLE_BATCH_REQUEST_FACTS_MAX_CHUNK_BYTES
        return _DEFAULT_REQUEST_FACTS_MAX_CHUNK_BYTES

    def supports_pre_encoded_request_facts(self) -> bool:
        if not callable(getattr(self._client, "insert_rowbinary", None)):
            return False
        if os.getenv("CLICKHOUSE_INSERT_FORMAT", "auto").strip().lower() == "json":
            return False
        if "MockTransport" in type(getattr(getattr(self._client, "_http", None), "_transport", None)).__name__:
            return False
        if not effective_request_facts_v1_write_enabled():
            return self._request_facts_v2_ready()
        return self._direct_cf_columns_ready()

    def insert(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> InsertReceipt:
        batch_uuid = _batch_uuid(batch)
        with self._batch_lock(batch_uuid):
            return self._insert_locked(batch, batch_uuid, pre_encoded=pre_encoded)

    def insert_pre_encoded(
        self,
        batch: HighScaleBatch,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable,
    ) -> InsertReceipt:
        """Insert a pre-encoded ``request_facts`` or ``cmcd`` batch without computing ``batch.digest`` or re-encoding."""
        return self.insert(batch, pre_encoded=pre_encoded)

    def _prepare_batch_insert_with_pre_encoded(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None,
    ) -> _PreparedTableInsert:
        return self._prepare_batch_insert(batch, batch_uuid, pre_encoded=pre_encoded)

    def _wrap_request_before_visible(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | None = None,
    ) -> HighScaleBatch:
        if batch.domain != "request":
            return batch
        from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc
        from backend.high_scale.insights.settled_rollup import mark_insight_hours_dirty

        touched_hours: set[datetime] = set()
        if pre_encoded is not None:
            cur = _hour_utc(pre_encoded.min_ts)
            end = _hour_utc(pre_encoded.max_ts)
            while cur <= end:
                touched_hours.add(cur)
                cur += timedelta(hours=1)
        else:
            for row in batch.rows:
                if row.get("timestamp") is None:
                    continue
                try:
                    touched_hours.add(_hour_utc(_timestamp(row, "timestamp")))
                except ValueError:
                    continue
        if not touched_hours:
            return batch
        orig_before_visible = batch.before_visible

        def _mark_insight_dirty_then_fence() -> None:
            now = datetime.now(UTC)
            closed_hours = [hour for hour in touched_hours if _hour_settled(hour, now, 0)]
            if closed_hours:
                mark_insight_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
            if orig_before_visible is not None:
                orig_before_visible()

        return replace(batch, before_visible=_mark_insight_dirty_then_fence)

    def _resolve_insert_target(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> tuple[str, list[str], tuple[str, ...] | None, bool, bool, bool]:
        table = _DOMAIN_TABLES.get(batch.domain)
        if table is None or table not in CLICKHOUSE_HIGH_SCALE_TABLES:
            raise ValueError(f"unsupported high-scale domain: {batch.domain}")
        if pre_encoded is not None:
            if batch.domain == "cmcd":
                _validate_pre_encoded_derived(pre_encoded, "cmcd")
                if not callable(getattr(self._client, "insert_rowbinary", None)):
                    raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
                direct_cmcd = self._cmcd_direct_columns_ready()
                includes_cmcd_cols = not isinstance(pre_encoded, PreEncodedRequestFacts) and pre_encoded.cmcd_cols
                if includes_cmcd_cols and not direct_cmcd:
                    raise ValueError(
                        "cmcd_projection_facts _cmcd_* columns must be DEFAULT (not MATERIALIZED) for explicit pre-encoded cmcd inserts"
                    )
                if not includes_cmcd_cols and direct_cmcd:
                    raise ValueError(
                        "pre-encoded cmcd payload is missing _cmcd_* columns required for DEFAULT cmcd_projection_facts"
                    )
                # Rust CmcdTableEncoder omits sample_prob even on ABI v10+; keep column header aligned.
                cmcd_columns = [col for col in _DOMAIN_COLUMNS["cmcd"] if col != "sample_prob"]
                if includes_cmcd_cols:
                    cmcd_columns.extend(CMCD_DERIVED_COLUMNS)
                validate_insert_target(table, cmcd_columns)
                return table, cmcd_columns, None, False, direct_cmcd, False
            if batch.domain != "request" or not isinstance(pre_encoded, PreEncodedRequestFacts):
                raise ValueError("pre-encoded RowBinary inserts only support request (PreEncodedRequestFacts) and cmcd")
            if not effective_request_facts_v1_write_enabled():
                if pre_encoded.row_count <= 0 or not pre_encoded.digest.startswith("sha256:"):
                    raise ValueError("pre-encoded request_facts payload is invalid")
                if not self._request_facts_v2_ready():
                    raise RuntimeError(
                        "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE is enabled but request_facts_v2 table is absent or incomplete"
                    )
                if (
                    not pre_encoded.rb_zstd_chunks_v2
                    or any(n <= 0 for _, n in pre_encoded.rb_zstd_chunks_v2)
                    or sum(n for _, n in pre_encoded.rb_zstd_chunks_v2) != pre_encoded.row_count
                ):
                    raise ValueError("pre-encoded request_facts_v2 payload is missing or invalid")
                if not callable(getattr(self._client, "insert_rowbinary", None)):
                    raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
                columns = list(REQUEST_FACTS_V2_COLUMNS)
                validate_insert_target(REQUEST_FACTS_V2_TABLE, columns)
                return REQUEST_FACTS_V2_TABLE, columns, None, False, False, False
            if (
                pre_encoded.row_count <= 0
                or not pre_encoded.digest.startswith("sha256:")
                or any(n <= 0 for _, n in pre_encoded.rb_zstd_chunks)
                or sum(n for _, n in pre_encoded.rb_zstd_chunks) != pre_encoded.row_count
            ):
                raise ValueError("pre-encoded request_facts payload is invalid")
            if not self._direct_cf_columns_ready():
                raise ValueError("direct _cf_* columns must be ready for pre-encoded request_facts inserts")
            if not callable(getattr(self._client, "insert_rowbinary", None)):
                raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
            columns = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
            v2_cols: tuple[str, ...] | None = None
            if request_facts_v2_dual_write_enabled():
                if not self._request_facts_v2_ready():
                    raise RuntimeError(
                        "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE is enabled but request_facts_v2 table is absent or incomplete"
                    )
                if (
                    not pre_encoded.rb_zstd_chunks_v2
                    or any(n <= 0 for _, n in pre_encoded.rb_zstd_chunks_v2)
                    or sum(n for _, n in pre_encoded.rb_zstd_chunks_v2) != pre_encoded.row_count
                ):
                    raise ValueError("pre-encoded request_facts_v2 payload is missing or invalid")
                v2_cols = tuple(REQUEST_FACTS_V2_COLUMNS)
            validate_insert_target(table, columns)
            if v2_cols is not None:
                validate_insert_target(REQUEST_FACTS_V2_TABLE, v2_cols)
            return table, columns, v2_cols, True, False, v2_cols is not None
        if not batch.rows:
            raise ValueError("high-scale batch must contain at least one row")
        if batch.domain == "request" and not effective_request_facts_v1_write_enabled():
            if not self._request_facts_v2_ready():
                raise RuntimeError(
                    "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE is enabled but request_facts_v2 table is absent or incomplete"
                )
            columns = list(REQUEST_FACTS_V2_COLUMNS)
            validate_insert_target(REQUEST_FACTS_V2_TABLE, columns)
            return REQUEST_FACTS_V2_TABLE, columns, None, False, False, False
        direct_cf = batch.domain == "request" and self._direct_cf_columns_ready()
        direct_cmcd = batch.domain == "cmcd" and self._cmcd_direct_columns_ready()
        if direct_cf:
            columns = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
        elif batch.domain == "cmcd":
            base_cmcd = (
                [col for col in _DOMAIN_COLUMNS["cmcd"] if col != "sample_prob"]
                if not weighted_rollups_write_enabled()
                else list(_DOMAIN_COLUMNS["cmcd"])
            )
            columns = [*base_cmcd, *CMCD_DERIVED_COLUMNS] if direct_cmcd else base_cmcd
        else:
            columns = list(_DOMAIN_COLUMNS[batch.domain])
        v2_dual_write = batch.domain == "request" and request_facts_v2_dual_write_enabled()
        if v2_dual_write and not self._request_facts_v2_ready():
            raise RuntimeError(
                "HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE is enabled but request_facts_v2 table is absent or incomplete"
            )
        v2_columns: tuple[str, ...] | None = tuple(REQUEST_FACTS_V2_COLUMNS) if v2_dual_write else None
        validate_insert_target(table, columns)
        if v2_columns is not None:
            validate_insert_target(REQUEST_FACTS_V2_TABLE, v2_columns)
        return table, columns, v2_columns, direct_cf, direct_cmcd, v2_dual_write

    def preflight_insert(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> None:
        self._resolve_insert_target(batch, pre_encoded=pre_encoded)

    def _prepare_batch_insert(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> _PreparedTableInsert:
        table, columns, v2_columns, direct_cf, direct_cmcd, v2_dual_write = self._resolve_insert_target(
            batch, pre_encoded=pre_encoded
        )
        if pre_encoded is not None:
            if batch.domain == "cmcd":
                return _PreparedTableInsert(
                    table=table,
                    columns=columns,
                    mapped_rows=None,
                    batch=batch,
                    batch_uuid=batch_uuid,
                    pre_encoded=pre_encoded,
                )
            if not isinstance(pre_encoded, PreEncodedRequestFacts):
                raise TypeError("Expected PreEncodedRequestFacts for request domain pre-encoded batch")
            batch = self._wrap_request_before_visible(batch, pre_encoded=pre_encoded)
            return _PreparedTableInsert(
                table=table,
                columns=columns,
                mapped_rows=None,
                batch=batch,
                batch_uuid=batch_uuid,
                pre_encoded=pre_encoded,
                v2_columns=v2_columns,
            )
        if not v2_dual_write and direct_cf and callable(getattr(self._client, "insert_rowbinary", None)):
            from backend.high_scale._native import encode_request_facts_rb_zstd, native_available

            if native_available() and os.getenv("CLICKHOUSE_INSERT_FORMAT", "auto").strip().lower() != "json":
                is_mock = (
                    "MockTransport" in type(getattr(getattr(self._client, "_http", None), "_transport", None)).__name__
                )
                if not is_mock:
                    batch = self._wrap_request_before_visible(batch)
                    return _PreparedTableInsert(
                        table=table,
                        columns=columns,
                        mapped_rows=None,
                        batch=batch,
                        batch_uuid=batch_uuid,
                        native_rb_encoder=lambda chunk: encode_request_facts_rb_zstd(
                            batch.service_id, batch_uuid, chunk
                        ),
                    )
        if table == REQUEST_FACTS_V2_TABLE:
            mapped_rows = _request_rows_for_v2(batch, batch_uuid)
            v2_mapped_rows = None
        else:
            mapped_rows = _rows_for_domain(batch, batch_uuid, direct_cf=direct_cf, direct_cmcd=direct_cmcd)
            v2_mapped_rows = _v1_request_rows_to_v2(columns, mapped_rows) if v2_dual_write else None
        batch = self._wrap_request_before_visible(batch)
        return _PreparedTableInsert(
            table=table,
            columns=columns,
            mapped_rows=mapped_rows,
            batch=batch,
            batch_uuid=batch_uuid,
            v2_columns=v2_columns,
            v2_mapped_rows=v2_mapped_rows,
        )

    def _insert_locked(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> InsertReceipt:
        prepared = self._prepare_batch_insert(batch, batch_uuid, pre_encoded=pre_encoded)
        return self._publish_table_rows(
            table=prepared.table,
            columns=prepared.columns,
            mapped_rows=prepared.mapped_rows,
            batch=prepared.batch,
            batch_uuid=prepared.batch_uuid,
            native_rb_encoder=prepared.native_rb_encoder,
            pre_encoded=prepared.pre_encoded,
            secondary_tables=prepared.secondary_tables,
            v2_columns=prepared.v2_columns,
            v2_mapped_rows=prepared.v2_mapped_rows,
        )


def _batch_uuid(batch: HighScaleBatch) -> str:
    return publication_batch_uuid(batch.service_id, batch.domain, batch.generation, batch.batch_id)


def publication_batch_uuid(service_id: str, domain: str, generation: str, batch_id: str) -> str:
    """The ``batch_id`` a publication's ClickHouse rows and receipt carry."""
    return str(uuid5(_BATCH_NAMESPACE, "\0".join((service_id, domain, generation, batch_id))))


def _event_uuid(value: Any, *, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty string")
    return str(uuid5(_EVENT_NAMESPACE, f"{field}:{value}"))


def _required_string(row: Mapping[str, Any], field: str, *, default: str | None = None) -> str:
    value = row.get(field)
    if value is None and default is not None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    return value


def _required_nonnegative_int(row: Mapping[str, Any], field: str) -> int:
    value = row.get(field)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def _timestamp(row: Mapping[str, Any], field: str) -> datetime:
    value = row.get(field)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            raise ValueError(f"{field} must be an ISO timestamp")
        try:
            return _parse_iso_utc_cached(s)
        except ValueError:
            raise ValueError(f"{field} must be an ISO timestamp") from None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, datetime.min.time())
    else:
        raise ValueError(f"{field} must be an ISO timestamp")
    return (parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed).astimezone(UTC)


def _rum_environment_values(row: Mapping[str, Any], *, with_error_position: bool = False) -> tuple[Any, ...]:
    env = rum_environment(row)
    position = rum_error_position(row) if with_error_position else ()
    return (env["country"], *position, *(env[col] for col in _RUM_ENV_TAIL_COLUMNS))


def _optional_asn(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def _string_map(row: Mapping[str, Any], field: str) -> dict[str, str]:
    value = row.get(field) or {}
    if not isinstance(value, Mapping):
        raise ValueError(f"{field} must be a mapping")
    result: dict[str, str] = {}
    for key, item in value.items():
        if item is None and isinstance(key, str):
            continue
        if not isinstance(key, str) or not isinstance(item, str):
            raise ValueError(f"{field} keys and values must be strings")
        result[key] = item
    return result


def _common_values(batch: HighScaleBatch, row: Mapping[str, Any], batch_uuid: str) -> tuple[Any, ...]:
    event_id = row.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        raise ValueError("event_id must be a non-empty string")
    timestamp = _timestamp(row, "timestamp")
    ts_ms = row.get("ts_ms")
    if batch.domain == "request" and isinstance(ts_ms, int) and not isinstance(ts_ms, bool):
        timestamp = recover_request_timestamp(timestamp, ts_ms)
    return (
        batch.service_id,
        _event_uuid(event_id, field="event_id"),
        timestamp,
        _timestamp(row, "ingest_timestamp") if "ingest_timestamp" in row else timestamp,
        _required_string(row, "source_object_key"),
        _required_string(row, "source_object_version"),
        _required_nonnegative_int(row, "line_ordinal"),
        _required_string(row, "transform_version"),
        batch_uuid,
        "visible",
    )


def row_matches_serving_domain(domain: str, row: Mapping[str, Any]) -> bool:
    """Return True if ``row`` carries the shape ``domain``'s fact table needs."""
    if domain in {"rum_vitals", "rum_errors"}:
        kind = row.get("_rum_kind")
        if kind is not None and kind != ("vitals" if domain == "rum_vitals" else "errors"):
            return False
    if domain == "rum_vitals":
        val = row.get("metric_value")
        return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val)
    if domain == "rum_errors":
        msg = row.get("error_message")
        return isinstance(msg, str) and bool(msg)
    return True


_CORE_FACT_KEYS = frozenset(
    {
        "event_id",
        "timestamp",
        "ingest_timestamp",
        "source_object_key",
        "source_object_version",
        "line_ordinal",
        "transform_version",
        "country",
        "client_ip",
        "ip",
        "url",
        "custom_fields",
        "cmcd",
        "service_id",
        "domain",
        "raw_json",
        "ngwaf_bot_verification_state",
    }
)


def _extract_custom_fields(row: Mapping[str, Any], *, masks: tuple[int, int] | None = None) -> dict[str, str]:
    nested = row.get("custom_fields") or {}
    if not isinstance(nested, Mapping):
        raise ValueError("custom_fields must be a mapping")
    base: dict[str, str] = {}
    for key, value in nested.items():
        if not isinstance(key, str):
            raise ValueError("custom_fields keys and values must be scalar strings or numbers")
        if key in {"_fla_capture_v1", "_fla_encoding_captured_v1", "_fla_insight_capture_v1"}:
            continue
        if value is None:
            if key in WAF_RULE_FIELDS:
                continue
            base[key] = ""
        elif isinstance(value, (str, int, float, bool)):
            base[key] = str(value)
        else:
            raise ValueError("custom_fields keys and values must be scalar strings or numbers")
    captured, insight_mask = masks if masks is not None else capture_masks(row)
    for k, v in row.items():
        if k not in _CORE_FACT_KEYS and not k.startswith("_"):
            if v is None:
                # Preserve explicit null insight fields proven present on the wire without padding replay nulls.
                if k not in WAF_RULE_FIELDS and (insight_mask & insight_capture_mask((k,))):
                    base[k] = ""
            elif isinstance(v, (str, int, float, bool)):
                base[k] = str(v)
    if not base.get("resp_header_content_encoding"):
        alias = base.get("content_encoding")
        if alias:
            base["resp_header_content_encoding"] = alias
    if covers(captured, "resp_header_content_encoding"):
        base["_fla_encoding_captured_v1"] = "1"
    # A key must exist in both the original wire record and the normalized serving map.
    if insight_mask and (stored_mask := insight_mask & insight_capture_mask(base)):
        base["_fla_insight_capture_v1"] = str(stored_mask)
    return base


def _rows_for_domain(
    batch: HighScaleBatch, batch_uuid: str, *, direct_cf: bool = False, direct_cmcd: bool = False
) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    emit_cmcd_sample_prob = batch.domain == "cmcd" and weighted_rollups_write_enabled()
    for row in batch.rows:
        if not isinstance(row, Mapping):
            raise ValueError("high-scale batch rows must be mappings")
        if batch.domain == "request":
            masks = capture_masks(row, verify_retrans=True)
            cf = _extract_custom_fields(row, masks=masks)
            if direct_cf:
                pop = cf.pop
                promoted = [pop(k, "") for k in PROMOTED_CF_KEYS]
                # CMCD fields live in the dedicated `cmcd` Map; drop redundant cmcd_* copies from custom_fields.
                if cf:
                    for ck in [k for k in cf if k.lower().startswith(("cmcd_", "cmcd.", "cmcd-"))]:
                        del cf[ck]
                rows.append(
                    (
                        *_common_values(batch, row, batch_uuid),
                        masks[0],
                        _required_string(row, "country", default=""),
                        _required_string({"client_ip": row.get("client_ip") or row.get("ip")}, "client_ip", default=""),
                        _required_string(row, "url", default=""),
                        cf,
                        _string_map(row, "cmcd"),
                        *promoted,
                    )
                )
            else:
                rows.append(
                    _common_values(batch, row, batch_uuid)
                    + (
                        masks[0],
                        _required_string(row, "country", default=""),
                        _required_string({"client_ip": row.get("client_ip") or row.get("ip")}, "client_ip", default=""),
                        _required_string(row, "url", default=""),
                        cf,
                        _string_map(row, "cmcd"),
                    )
                )
        elif batch.domain in {"rum_vitals", "rum_errors"}:
            common = _common_values(batch, row, batch_uuid)
            req_id = row.get("request_event_id")
            req_uuid = None if req_id is None else _event_uuid(req_id, field="event_id")
            receipt_id = "" if row.get("req_id") is None else _required_string(row, "req_id")
            edge_sid = _text(row.get("edge_sid")) or None
            trace_id = _text(row.get("trace_id")) or None
            client_id = _required_string(row, "client_id", default="")
            if batch.domain == "rum_vitals":
                val = row.get("metric_value")
                if not isinstance(val, (int, float)) or isinstance(val, bool) or not math.isfinite(val):
                    raise ValueError("metric_value must be finite")
                tail = (
                    _required_string(row, "metric_name"),
                    float(val),
                    _required_string(row, "metric_rating", default=""),
                    _required_string(row, "pathname", default=""),
                    *_rum_environment_values(row),
                )
            else:
                tail = (
                    _required_string(row, "error_message", default=""),
                    _required_string(row, "error_file", default=""),
                    _required_string(row, "pathname", default=""),
                    *_rum_environment_values(row, with_error_position=True),
                )
            rows.append((*common, client_id, req_uuid, receipt_id, edge_sid, trace_id, *tail))
        elif batch.domain == "cmcd":
            request_event_id = row.get("request_event_id")
            if not isinstance(request_event_id, str) or not request_event_id:
                raise ValueError("request_event_id must be a non-empty string")
            projection_key = row.get("projection_key") or build_cmcd_projection_key(
                {"request_event_id": request_event_id}
            )
            cmcd_map = _string_map({"cmcd": row.get("fields", row.get("cmcd"))}, "cmcd")
            cmcd_row: tuple[Any, ...] = (
                batch.service_id,
                _event_uuid(projection_key, field="projection_key"),
                _event_uuid(request_event_id, field="event_id"),
                _timestamp(row, "timestamp"),
                batch_uuid,
                "visible",
                cmcd_map,
                _required_string(row, "country", default=""),
                _optional_asn(row.get("asn")),
            )
            if emit_cmcd_sample_prob:
                cmcd_row = (*cmcd_row, canonical_sample_prob(row.get("sample_prob")))
            if direct_cmcd:
                cmcd_row = (*cmcd_row, *cmcd_derived_values(cmcd_map))
            rows.append(cmcd_row)
    return rows


class InMemoryBatchManifestStore:
    def __init__(self) -> None:
        self._manifests: dict[str, BatchManifest] = {}

    def get(self, batch_id: str) -> BatchManifest | None:
        return self._manifests.get(batch_id)

    def put(self, manifest: BatchManifest) -> None:
        self._manifests[manifest.batch_id] = manifest


class PostgresBatchManifestStore:
    """Durable manifest storage backed by the high-scale control plane."""

    def __init__(self, control_plane: Any) -> None:
        self._control_plane = control_plane

    def get(self, batch_id: str) -> BatchManifest | None:
        return self._control_plane.get_batch_manifest(batch_id)

    def put(self, manifest: BatchManifest) -> None:
        self._control_plane.put_batch_manifest(manifest)

    def get_many(self, batch_ids: Sequence[str]) -> dict[str, BatchManifest]:
        getter = getattr(self._control_plane, "get_batch_manifests", None)
        if callable(getter):
            return dict(getter(batch_ids))
        found: dict[str, BatchManifest] = {}
        for batch_id in batch_ids:
            manifest = self._control_plane.get_batch_manifest(batch_id)
            if manifest is not None:
                found[batch_id] = manifest
        return found

    def put_many(self, manifests: Sequence[BatchManifest]) -> None:
        if not manifests:
            return
        putter = getattr(self._control_plane, "put_batch_manifests", None)
        if callable(putter):
            putter(manifests)
            return
        for manifest in manifests:
            self._control_plane.put_batch_manifest(manifest)


class ClickHousePublication:
    def __init__(self, manifests: BatchManifestStore, client: ClickHouseClient) -> None:
        self._manifests, self._client = manifests, client

    def supports_pre_encoded_request_facts(self) -> bool:
        return isinstance(self._client, ClickHouseBatchAdapter) and self._client.supports_pre_encoded_request_facts()

    def supports_request_facts_v2_dual_write(self) -> bool:
        return isinstance(self._client, ClickHouseBatchAdapter) and self._client.supports_request_facts_v2_dual_write()

    def request_facts_max_chunk_bytes(self) -> int:
        if isinstance(self._client, ClickHouseBatchAdapter):
            return self._client.request_facts_max_chunk_bytes()
        return _DEFAULT_REQUEST_FACTS_MAX_CHUNK_BYTES

    def publish(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> PublicationResult:
        expected_rows = pre_encoded.row_count if pre_encoded is not None else len(batch.rows)
        batch_digest = pre_encoded.digest if pre_encoded is not None else batch.digest
        manifest = self._manifests.get(batch.batch_id)
        if manifest is None:
            if isinstance(self._client, BaseClickHouseBatchAdapter):
                self._client.preflight_insert(batch, pre_encoded=pre_encoded)
            manifest = BatchManifest(
                batch.batch_id,
                batch.service_id,
                batch.domain,
                batch.generation,
                batch_digest,
                expected_rows,
                PublicationStatus.PENDING,
                source_keys=batch.source_keys,
            )
            self._manifests.put(manifest)
        else:
            self._validate_existing(manifest, batch, batch_digest=batch_digest)
            if manifest.status in (PublicationStatus.SUPERSEDED, PublicationStatus.ABANDONED):
                raise SupersededPublication(batch.batch_id)
            if manifest.status is PublicationStatus.VISIBLE:
                return PublicationResult(batch.batch_id, manifest.status, manifest.visible_rows, True)

        if pre_encoded is not None:
            if not isinstance(self._client, BaseClickHouseBatchAdapter):
                raise ValueError("ClickHouse client does not support insert_pre_encoded")
            receipt = self._client.insert_pre_encoded(batch, pre_encoded)
        else:
            receipt = self._client.insert(batch)
        if receipt.batch_id != batch.batch_id:
            raise ValueError("ClickHouse receipt batch id mismatch")
        if receipt.digest != batch_digest:
            raise ValueError("ClickHouse receipt digest mismatch")
        if receipt.ttl_expired_rows < 0 or (receipt.rows_inserted + receipt.ttl_expired_rows) != expected_rows:
            raise PartialInsert(receipt.rows_inserted)
        if batch.before_visible is not None and not isinstance(self._client, BaseClickHouseBatchAdapter):
            batch.before_visible()

        self._manifests.put(
            BatchManifest(
                manifest.batch_id,
                manifest.service_id,
                manifest.domain,
                manifest.generation,
                manifest.digest,
                manifest.expected_rows,
                PublicationStatus.VISIBLE,
                receipt.rows_inserted,
                source_keys=manifest.source_keys or batch.source_keys,
            )
        )
        return PublicationResult(batch.batch_id, PublicationStatus.VISIBLE, receipt.rows_inserted, False)

    def _get_manifests(self, batch_ids: Sequence[str]) -> dict[str, BatchManifest]:
        get_many = getattr(self._manifests, "get_many", None)
        if callable(get_many):
            return dict(get_many(batch_ids))
        found: dict[str, BatchManifest] = {}
        for batch_id in batch_ids:
            manifest = self._manifests.get(batch_id)
            if manifest is not None:
                found[batch_id] = manifest
        return found

    def _put_manifests(self, manifests: Sequence[BatchManifest]) -> None:
        if not manifests:
            return
        put_many = getattr(self._manifests, "put_many", None)
        if callable(put_many):
            put_many(manifests)
            return
        for manifest in manifests:
            self._manifests.put(manifest)

    @staticmethod
    def _manifest_store_key(store: BatchManifestStore) -> tuple[str, int]:
        if isinstance(store, PostgresBatchManifestStore):
            return ("pg", id(store._control_plane))
        return ("store", id(store))

    def publish_many(
        self,
        batches: Sequence[HighScaleBatch],
        *,
        max_workers: int = 1,
        pre_encoded_by_batch_id: Mapping[str, PreEncodedRequestFacts | PreEncodedDerivedTable] | None = None,
        publications_by_batch_id: Mapping[str, ClickHousePublication] | None = None,
        before_visible: Callable[[], None] | None = None,
        required_batch_ids: frozenset[str] = frozenset(),
        results_by_batch_id: dict[str, PublicationResult] | None = None,
        errors_by_batch_id: dict[str, BaseException] | None = None,
    ) -> list[PublicationResult]:
        """Publish batches together, coalescing publication lookups and rows when supported."""
        if not batches:
            return []
        if (
            len(batches) == 1
            and pre_encoded_by_batch_id is None
            and publications_by_batch_id is None
            and before_visible is None
            and not required_batch_ids
            and results_by_batch_id is None
            and errors_by_batch_id is None
        ) or not isinstance(self._client, BaseClickHouseBatchAdapter):
            return [self.publish(batch) for batch in batches]

        adapters_by_batch_id: dict[str, BaseClickHouseBatchAdapter] | None = None
        store_pubs: dict[tuple[str, int], ClickHousePublication] = {}
        batch_store_keys: list[tuple[str, int]] = []
        ids_by_store: dict[tuple[str, int], list[str]] = {}
        if publications_by_batch_id is not None:
            adapters_by_batch_id = {}
        for batch in batches:
            pub_obj = (publications_by_batch_id or {}).get(batch.batch_id, self)
            if not isinstance(pub_obj._client, BaseClickHouseBatchAdapter) or (
                pub_obj._client._client is not self._client._client
            ):
                raise ValueError("coalesced publish_many requires publications sharing one ClickHouse client")
            if adapters_by_batch_id is not None:
                adapters_by_batch_id[batch.batch_id] = pub_obj._client
            store_key = self._manifest_store_key(pub_obj._manifests)
            store_pubs.setdefault(store_key, pub_obj)
            batch_store_keys.append(store_key)
            ids_by_store.setdefault(store_key, []).append(batch.batch_id)

        existing_by_store = {
            store_key: store_pubs[store_key]._get_manifests(batch_ids) for store_key, batch_ids in ids_by_store.items()
        }
        results_by_idx: dict[int, PublicationResult] = {}
        pending_entries: list[tuple[int, HighScaleBatch, BatchManifest, tuple[str, int], str, int]] = []
        new_pending_by_store: dict[tuple[str, int], list[BatchManifest]] = {}
        for idx, (batch, store_key) in enumerate(zip(batches, batch_store_keys, strict=True)):
            pre = (pre_encoded_by_batch_id or {}).get(batch.batch_id)
            batch_digest = pre.digest if pre is not None else batch.digest
            expected_rows = pre.row_count if pre is not None else len(batch.rows)
            existing_manifests = existing_by_store[store_key]
            manifest = existing_manifests.get(batch.batch_id)
            if manifest is None:
                manifest = BatchManifest(
                    batch.batch_id,
                    batch.service_id,
                    batch.domain,
                    batch.generation,
                    batch_digest,
                    expected_rows,
                    PublicationStatus.PENDING,
                    source_keys=batch.source_keys,
                )
                existing_manifests[batch.batch_id] = manifest
                new_pending_by_store.setdefault(store_key, []).append(manifest)
            else:
                self._validate_existing(manifest, batch, batch_digest=batch_digest)
                if manifest.status in (PublicationStatus.SUPERSEDED, PublicationStatus.ABANDONED):
                    raise SupersededPublication(batch.batch_id)
                if manifest.status is PublicationStatus.VISIBLE:
                    pub_result = PublicationResult(batch.batch_id, manifest.status, manifest.visible_rows, True)
                    results_by_idx[idx] = pub_result
                    if results_by_batch_id is not None:
                        results_by_batch_id[batch.batch_id] = pub_result
                    continue
            pending_entries.append((idx, batch, manifest, store_key, batch_digest, expected_rows))
        for _, batch, _, _, _, _ in pending_entries:
            client_obj = adapters_by_batch_id[batch.batch_id] if adapters_by_batch_id is not None else self._client
            client_obj.preflight_insert(batch, pre_encoded=(pre_encoded_by_batch_id or {}).get(batch.batch_id))
        for store_key, manifests in new_pending_by_store.items():
            store_pubs[store_key]._put_manifests(manifests)
        if not pending_entries:
            return [results_by_idx[i] for i in range(len(batches))]
        by_batch_id = {entry[1].batch_id: entry for entry in pending_entries}
        visible_by_store: dict[tuple[str, int], list[tuple[int, str, BatchManifest, PublicationResult]]] = {}

        def _mark_visible(receipt: InsertReceipt) -> None:
            idx, batch, manifest, store_key, batch_digest, expected_rows = by_batch_id[receipt.batch_id]
            if receipt.digest != batch_digest:
                raise ValueError("ClickHouse receipt digest mismatch")
            if receipt.ttl_expired_rows < 0 or (receipt.rows_inserted + receipt.ttl_expired_rows) != expected_rows:
                raise PartialInsert(receipt.rows_inserted)
            vis_manifest = BatchManifest(
                manifest.batch_id,
                manifest.service_id,
                manifest.domain,
                manifest.generation,
                manifest.digest,
                manifest.expected_rows,
                PublicationStatus.VISIBLE,
                receipt.rows_inserted,
                source_keys=manifest.source_keys or batch.source_keys,
            )
            pub_result = PublicationResult(batch.batch_id, PublicationStatus.VISIBLE, receipt.rows_inserted, False)
            visible_by_store.setdefault(store_key, []).append((idx, batch.batch_id, vis_manifest, pub_result))
            results_by_idx[idx] = pub_result

        insert_kwargs: dict[str, Any] = {
            "max_workers": max_workers,
            "on_visible": _mark_visible,
        }
        if pre_encoded_by_batch_id is not None:
            insert_kwargs["pre_encoded_by_batch_id"] = pre_encoded_by_batch_id
        if adapters_by_batch_id is not None:
            insert_kwargs["adapters_by_batch_id"] = adapters_by_batch_id
        if before_visible is not None:
            insert_kwargs["before_visible"] = before_visible
        if required_batch_ids:
            insert_kwargs["required_batch_ids"] = required_batch_ids
        if errors_by_batch_id is not None:
            insert_kwargs["errors_by_batch_id"] = errors_by_batch_id
        new_pending_ids = frozenset(
            manifest.batch_id
            for store_key, manifests in new_pending_by_store.items()
            if store_key[0] == "pg"
            for manifest in manifests
        )
        if new_pending_ids:
            insert_kwargs["new_pending_ids"] = new_pending_ids

        insert_error: BaseException | None = None
        try:
            self._client.insert_many(
                [batch for _, batch, _, _, _, _ in pending_entries],
                **insert_kwargs,
            )
        except BaseException as exc:
            insert_error = exc
            raise
        finally:
            for store_key, entries in visible_by_store.items():
                manifests = [entry[2] for entry in entries]
                try:
                    store_pubs[store_key]._put_manifests(manifests)
                except BaseException:
                    if insert_error is None:
                        raise
                    logger.warning(
                        "high_scale.batch_manifest_visibility_flush_failed",
                        count=len(manifests),
                        exc_info=True,
                    )
                else:
                    if results_by_batch_id is not None:
                        for _, bid, _, pub_result in entries:
                            results_by_batch_id[bid] = pub_result
        return [results_by_idx[i] for i in range(len(batches))]

    @staticmethod
    def _validate_existing(
        manifest: BatchManifest,
        batch: HighScaleBatch,
        *,
        batch_digest: str | None = None,
    ) -> None:
        digest = batch.digest if batch_digest is None else batch_digest
        if (
            manifest.service_id != batch.service_id
            or manifest.domain != batch.domain
            or manifest.generation != batch.generation
        ):
            raise ValueError("batch identity does not match existing manifest")
        if manifest.digest != digest:
            raise ValueError("batch digest does not match existing manifest")
