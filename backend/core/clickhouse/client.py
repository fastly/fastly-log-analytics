"""ClickHouse HTTP client, connection pool, OTel metrics, and FOS artifact storage."""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import random
import re
import sys
import threading
import time
import weakref
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import cache
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
import zstandard as zstd
from botocore.exceptions import ClientError
from cachetools import LRUCache
from pydantic_core import to_json as _fast_to_json

from backend import config
from backend.core import json_compat
from backend.core.clickhouse.constants import (
    _MATERIALIZED_CF_KEYS,
    _PARAM_NAME,
    _QUERY_SETTINGS,
    ARTIFACT_SCHEMA,
    ASSETS_DIMS_TABLE,
    ASSETS_HOTSPOTS_TABLE,
    CLICKHOUSE_ALLOWED_TABLES,
    CLICKHOUSE_HIGH_SCALE_TABLES,
    CLICKHOUSE_TABLE_COLUMNS,
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
    MATERIALIZED_CMCD_COLS,
    MAX_ARTIFACT_BYTES,
    MAX_BATCH_ROWS,
    PAYLOAD_COLUMNS,
    PERFORMANCE_DIMENSIONS_V2_TABLE,
    PUBLICATION_HEARTBEAT_S,
    REQUEST_AGGREGATES_V2_TABLE,
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_STRING_CF_KEYS,
    REQUEST_FACTS_V2_TABLE,
    ROLLUP_HOUR_DIMENSIONS,
    SESSION_GAP_BUCKETS_TABLE,
    VALUE_SUMMARY_TABLE,
    Artifact,
    ClickHouseError,
    Dataset,
    DurableBatch,
    _validate_join_algorithm,
    _validate_max_bytes_before_external_join,
    agg_v2_dual_write_enabled,
    agg_v2_read_enabled,
    effective_request_facts_v1_write_enabled,
    perf_dims_v2_dual_write_enabled,
    perf_dims_v2_read_enabled,
    request_facts_read_table,
    request_facts_v2_dual_write_enabled,
    request_facts_v2_read_enabled,
)
from backend.core.clickhouse.constants import (
    _SYSTEM_MATERIALIZED_CF_SPECS as _SYSTEM_MATERIALIZED_CF_SPECS,
)
from backend.core.clickhouse.params import (
    _json_value,
    _parameter,
    _redact_ddl_secrets,
    build_batch_id,
    canonical_row,
    digest_rows,
    utc,
)
from backend.core.clickhouse.rowbinary import can_encode_rowbinary, encode_rowbinary
from backend.core.clickhouse.workload import (
    BACKGROUND_WORKLOAD,
    INGEST_WORKLOAD,
    PAGE_WORKLOAD,
    current_workload,
    workload_scope,
)
from backend.core.fos_client import _get_fos_client
from backend.core.request_telemetry import current_clickhouse_scope, get_meter, query_registry
from backend.utils.runtime_modes import _env_flag_enabled
from backend.utils.telemetry import parse_iso_utc, record_call, track_query

logger = structlog.get_logger("backend.core.clickhouse")
_ZSTD_TLS = threading.local()
_INSERT_COMPRESS_MIN_BYTES = 4096
_ASYNC_INSERT_DERIVED_TABLES: frozenset[str] = frozenset(
    {
        "request_aggregates_v2",
        "request_aggregates",
        "origin_minute_summary",
        "origin_minute_dimensions",
        "performance_minute_dimensions",
        "performance_minute_dimensions_v2",
        "performance_minute_summary",
        "performance_scatter_samples",
        "security_minute_dimensions",
        "network_minute_dimensions",
        "value_minute_summary",
        "assets_minute_dims",
        "assets_minute_hotspots",
        "cmcd_minute_summary",
        "cmcd_minute_dims",
        "cmcd_session_minute",
        "session_gap_buckets",
        "cmcd_projection_facts",
    }
)
_DERIVED_ASYNC_INSERT_SETTINGS: dict[str, str] = {
    "async_insert": "1",
    "wait_for_async_insert": "1",
    "async_insert_busy_timeout_ms": "1000",
    "async_insert_max_data_size": "33554432",
}


def _use_derived_async_insert(table: str) -> bool:
    return table in _ASYNC_INSERT_DERIVED_TABLES and _env_flag_enabled("CLICKHOUSE_DERIVED_ASYNC_INSERT")


def _compress_insert_zstd(payload: bytes) -> bytes | None:
    if len(payload) < _INSERT_COMPRESS_MIN_BYTES:
        return None
    compressor = getattr(_ZSTD_TLS, "compressor", None)
    if compressor is None:
        compressor = zstd.ZstdCompressor(level=1)
        _ZSTD_TLS.compressor = compressor
    compressed = compressor.compress(payload)
    return compressed if len(compressed) < len(payload) else None


_READ_QUERY_RE = re.compile(r"\s*(SELECT|WITH|SHOW|DESCRIBE|EXPLAIN|EXISTS)\b", re.IGNORECASE)
_MULTIPART_QUERY_LIMIT_BYTES = 65_536
_URL_PARAMS_LIMIT_BYTES = 32_768


def _server_elapsed_ms(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        elapsed = float(value) * 1000
    except OverflowError:
        return None
    return elapsed if math.isfinite(elapsed) and elapsed >= 0 else None


def _record_operation(**stats: Any) -> None:
    logger.info("clickhouse.operation", **stats)
    record_call(
        "POST",
        f"clickhouse/{stats['operation']}",
        stats["duration_ms"],
        status=stats["status_code"] or stats["outcome"],
        service="ClickHouse",
        details=json.dumps(stats),
        bytes_count=stats["response_bytes"],
    )


def _safe_count(value: Any) -> int:
    try:
        return max(0, int(value))
    except (ValueError, TypeError, OverflowError):
        return 0


def _parse_written_rows(summary: Mapping[str, Any]) -> int | None:
    if "written_rows" not in summary:
        return None
    raw = summary["written_rows"]
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw >= 0 else None
    if isinstance(raw, str):
        stripped = raw.strip()
        if stripped.isascii() and stripped.isdigit():
            return int(stripped)
    return None


_DOMAIN_TABLES: dict[str, tuple[str, ...]] = {
    "request": ("request_facts",),
    "request_aggregate": ("request_aggregates",),
    "cmcd": ("cmcd_projection_facts",),
    "cmcd_summary": (CMCD_SUMMARY_TABLE,),
    "cmcd_dims": (CMCD_DIMS_TABLE,),
    "cmcd_session_minute": (CMCD_SESSION_MINUTE_TABLE,),
    "session_gap_buckets": (SESSION_GAP_BUCKETS_TABLE,),
    "network_dimensions": ("network_minute_dimensions",),
    "origin_summary": ("origin_minute_summary",),
    "origin_dimensions": ("origin_minute_dimensions",),
    "performance_dimensions": ("performance_minute_dimensions",),
    "performance_summary": ("performance_minute_summary",),
    "performance_scatter": ("performance_scatter_samples",),
    "value_summary": (VALUE_SUMMARY_TABLE,),
    "assets_dims": (ASSETS_DIMS_TABLE,),
    "assets_hotspots": (ASSETS_HOTSPOTS_TABLE,),
    "security_dimensions": ("security_minute_dimensions",),
    "rum": ("rum_vitals_facts",),
    "rum_vitals": ("rum_vitals_facts",),
    "rum_errors": ("rum_error_facts",),
}
_RAW_FACT_DOMAINS: frozenset[str] = frozenset({"request", "rum", "rum_vitals", "rum_errors"})


def _domain_tables(domain: str) -> tuple[str, ...]:
    tables = _DOMAIN_TABLES.get(domain, ())
    if (
        domain == "request"
        and REQUEST_FACTS_V2_TABLE not in tables
        and (request_facts_v2_dual_write_enabled() or request_facts_v2_read_enabled())
    ):
        return (REQUEST_FACTS_V2_TABLE, *tables)
    if (
        domain == "request_aggregate"
        and REQUEST_AGGREGATES_V2_TABLE not in tables
        and (agg_v2_dual_write_enabled() or agg_v2_read_enabled())
    ):
        return (*tables, REQUEST_AGGREGATES_V2_TABLE)
    if (
        domain == "performance_dimensions"
        and PERFORMANCE_DIMENSIONS_V2_TABLE not in tables
        and (perf_dims_v2_dual_write_enabled() or perf_dims_v2_read_enabled())
    ):
        return (*tables, PERFORMANCE_DIMENSIONS_V2_TABLE)
    return tables


_CF_LITERAL_RE = re.compile(r"custom_fields\['([a-zA-Z0-9_]+)'\]")
_REQUEST_FACTS_V1_WORD_RE = re.compile(r"(?<![A-Za-z0-9_])request_facts(?![A-Za-z0-9_])")
_REQUEST_FACTS_V2_WORD_RE = re.compile(r"(?<![A-Za-z0-9_])request_facts_v2(?![A-Za-z0-9_])")
_REQUEST_FACTS_WORD_RE = re.compile(r"(?<![A-Za-z0-9_])request_facts(?:_v2)?(?![A-Za-z0-9_])")
_STRING_CF_CH_TYPES = frozenset({"String", "LowCardinality(String)"})
_CF_PARAM_RE = re.compile(r"custom_fields\[\{([a-zA-Z0-9_]+):String\}\]")
_SQL_STRING_LIT_RE = re.compile(r"'(?:\\.|''|[^'\\])*'")
# Tables whose rows a batch's materialized views or repairs derive, so deleting the batch must clear them too.
# request_aggregates_v2 is appended dynamically while HIGH_SCALE_AGG_V2_DUAL_WRITE is enabled so pre-dual-write installs skip it.
_BATCH_DERIVED_TABLES: Mapping[str, tuple[str, ...]] = {
    "request_facts": (
        "request_insight_hourly_v2",
        "request_insight_hourly_v2_repair",
        "request_insight_hourly_v2_repair_marker",
        "slo_burn_5m",
        "slo_burn_hourly",
    ),
}


def _batch_derived_tables(table: str) -> tuple[str, ...]:
    targets = _BATCH_DERIVED_TABLES.get(table, ())
    if table == "request_facts" and request_facts_v2_dual_write_enabled():
        return (*targets, REQUEST_FACTS_V2_TABLE)
    if table == "request_aggregates" and agg_v2_dual_write_enabled():
        return (*targets, REQUEST_AGGREGATES_V2_TABLE)
    if table == "performance_minute_dimensions" and perf_dims_v2_dual_write_enabled():
        return (*targets, PERFORMANCE_DIMENSIONS_V2_TABLE)
    return targets


_PUB_FENCE_RE = re.compile(
    r"batch_id\s+IN\s*\(\s*SELECT\s+batch_id\s+FROM\s+high_scale_batch_publications\s+"
    r"(?:FINAL\s+WHERE\s+([^()]+?)"
    r"|WHERE\s+([^()]+?)\s+GROUP\s+BY\s+(?:domain\s*,\s*)?generation\s*,\s*batch_id\s+"
    r"HAVING\s+argMax\(\s*publication_state\s*,\s*manifest_version\s*\)\s*=\s*'visible')\)"
)
# Writers refresh a pending row every heartbeat; the rest absorbs pod clock skew and the snapshot query's runtime.
_PUB_FENCE_DELTA_MARGIN_S = PUBLICATION_HEARTBEAT_S + 60
_PUB_FENCE_MIN_STALE_S = 300
if _PUB_FENCE_MIN_STALE_S < 2 * _PUB_FENCE_DELTA_MARGIN_S:
    raise RuntimeError("publication stale threshold must stay well above the heartbeat plus clock-skew margin")
_PUB_FENCE_MAX_IDS = 250
_PUB_FENCE_REFRESH_AGE_S = 30.0
# Batches publish within seconds, so a list from before a quiet spell would hide ones that have long been published.
_PUB_FENCE_MAX_AGE_S = 120.0
# Match empty-snapshot SWR bounds so slow FINAL queries do not expire mid-refresh and storm ClickHouse;
# the anchored delta subquery still catches any batch written after snapshot.taken_at - _PUB_FENCE_DELTA_MARGIN_S.
_PUB_FENCE_PENDING_REFRESH_AGE_S = 30.0
_PUB_FENCE_PENDING_MAX_AGE_S = 120.0
_PUB_FENCE_PENDING_WAIT_TIMEOUT_S = 10.0
_PUB_FENCE_PROBE_OVERFLOW_TTL_S = 600.0
_PUB_FENCE_FULL_RECONCILE_INTERVAL_S = 600.0
_PUB_FENCE_JITTER_FRACTION = 0.2
_PUB_FENCE_FAILURE_BACKOFF_S = 30.0
_PUB_FENCE_FAILURE_BACKOFF_MAX_S = 300.0
_PUB_FENCE_STATES = frozenset({"pending", "visible", "retired"})


def _jitter_interval(seconds: float) -> float:
    return seconds * random.uniform(1.0 - _PUB_FENCE_JITTER_FRACTION, 1.0 + _PUB_FENCE_JITTER_FRACTION)


_PUB_FENCE_ID_RE = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.IGNORECASE)
_PUB_FENCE_SERVICE_RE = re.compile(r"(?<![A-Za-z0-9_])service_id\s*=\s*(\{service_id:String\}|'(?:\\.|[^'\\])*'(?!'))")
_PUB_FENCE_DELTA_RE = re.compile(
    r"batch_id NOT IN \(SELECT toUUID\(batch_id\) FROM high_scale_batch_publications PREWHERE updated_at >= "
    r"toDateTime64\('[0-9: .-]+', 3, 'UTC'\) WHERE [^()]+? GROUP BY batch_id "
    r"HAVING argMax\(publication_state, manifest_version\) != 'visible'\)"
)
_PUB_FENCE_DOMAIN_RE = re.compile(r"(?<![A-Za-z0-9_])domain\s*=\s*(?:'([a-z0-9_]+)'(?!')|\{([a-zA-Z0-9_]+):String\})")


@dataclass(frozen=True)
class PendingBatchSnapshot:
    taken_at: datetime
    by_domain: Mapping[str, tuple[str, ...]]


def has_non_publication_subquery(sql: str) -> bool:
    """True when ``sql`` holds a subquery other than a rewritten publication fence's delta check."""
    return "SELECT" in _PUB_FENCE_DELTA_RE.sub("", sql)


def _materialized_cf_allowlist(table: str) -> frozenset[str]:
    return REQUEST_FACTS_V2_STRING_CF_KEYS if table == REQUEST_FACTS_V2_TABLE else _MATERIALIZED_CF_KEYS


def rewrite_materialized_cf_sql(
    sql: str,
    params: Mapping[str, Any] | None = None,
    *,
    ready_keys: frozenset[str] | set[str] | None = None,
    table: str | None = None,
) -> str:
    """Rewrite known ``custom_fields[...]`` lookups to materialized ``_cf_*`` columns.

    When targeting ``request_facts_v2`` (explicitly, via SQL reference, or for a table-less fragment
    while ``HIGH_SCALE_REQUEST_FACTS_V2_READ`` is enabled), only String / LowCardinality(String)
    columns are rewritten so typed columns and dropped ``_cf_ts_ms`` keep ``Map(String, String)`` semantics.
    """
    if "custom_fields[" not in sql:
        return sql
    sql_nostr = _SQL_STRING_LIT_RE.sub("''", sql)
    effective_v2 = table == REQUEST_FACTS_V2_TABLE or bool(_REQUEST_FACTS_V2_WORD_RE.search(sql_nostr))
    if effective_v2:
        base_allowed = REQUEST_FACTS_V2_STRING_CF_KEYS
    elif table is None and request_facts_v2_read_enabled() and not _REQUEST_FACTS_V1_WORD_RE.search(sql_nostr):
        base_allowed = REQUEST_FACTS_V2_STRING_CF_KEYS
    else:
        base_allowed = _MATERIALIZED_CF_KEYS
    allowed = base_allowed if ready_keys is None else (base_allowed & ready_keys)
    if not allowed:
        return sql
    sql = _CF_LITERAL_RE.sub(
        lambda m: f"`_cf_{m.group(1)}`" if m.group(1) in allowed else m.group(0),
        sql,
    )
    if params:
        sql = _CF_PARAM_RE.sub(
            lambda m: (
                f"`_cf_{params[m.group(1)]}`"
                if m.group(1) in params and str(params[m.group(1)]) in allowed
                else m.group(0)
            ),
            sql,
        )
    return sql


_BATCH_DELETE_LOCK = threading.Lock()
_BATCH_DELETE_GENERATION = 0
_BATCH_DELETE_GLOBAL_GENERATION = 0
_BATCH_DELETE_LISTENERS: list[weakref.ReferenceType[Callable[[str, str], None]]] = []


def _normalize_batch_delete_id(batch_id: str) -> str:
    try:
        return str(UUID(str(batch_id)))
    except (ValueError, TypeError, AttributeError):
        return str(batch_id).strip().lower()


def batch_delete_generation() -> int:
    """Monotonic counter bumped whenever batch rows are deleted."""
    with _BATCH_DELETE_LOCK:
        return _BATCH_DELETE_GENERATION


def batch_delete_global_generation() -> int:
    """Monotonic counter bumped only by explicit global batch-delete invalidations."""
    with _BATCH_DELETE_LOCK:
        return _BATCH_DELETE_GLOBAL_GENERATION


def bump_batch_delete_generation() -> int:
    """Increment and return the batch-delete invalidation generation."""
    global _BATCH_DELETE_GENERATION, _BATCH_DELETE_GLOBAL_GENERATION
    with _BATCH_DELETE_LOCK:
        _BATCH_DELETE_GENERATION += 1
        _BATCH_DELETE_GLOBAL_GENERATION += 1
        return _BATCH_DELETE_GENERATION


def register_batch_delete_listener(listener: Callable[[str, str], None]) -> Callable[[], None]:
    """Register a weakly referenced ``(table, batch_uuid)`` listener for local batch deletes."""
    ref: weakref.ReferenceType[Callable[[str, str], None]] = (
        weakref.WeakMethod(listener) if inspect.ismethod(listener) else weakref.ref(listener)
    )
    with _BATCH_DELETE_LOCK:
        _BATCH_DELETE_LISTENERS[:] = [r for r in _BATCH_DELETE_LISTENERS if r() is not None]
        _BATCH_DELETE_LISTENERS.append(ref)

    def _unregister() -> None:
        with _BATCH_DELETE_LOCK:
            _BATCH_DELETE_LISTENERS[:] = [r for r in _BATCH_DELETE_LISTENERS if r is not ref and r() is not None]

    return _unregister


def notify_batch_deleted(tables: str | Sequence[str], batch_id: str) -> int:
    """Bump the global generation counter and notify listeners for specific ``(table, batch_id)`` targets."""
    global _BATCH_DELETE_GENERATION
    table_list = (tables,) if isinstance(tables, str) else tuple(tables)
    norm_id = _normalize_batch_delete_id(batch_id)
    with _BATCH_DELETE_LOCK:
        _BATCH_DELETE_GENERATION += 1
        gen = _BATCH_DELETE_GENERATION
        alive_refs: list[weakref.ReferenceType[Callable[[str, str], None]]] = []
        callbacks: list[Callable[[str, str], None]] = []
        for ref in _BATCH_DELETE_LISTENERS:
            cb = ref()
            if cb is not None:
                alive_refs.append(ref)
                callbacks.append(cb)
        _BATCH_DELETE_LISTENERS[:] = alive_refs
    for cb in callbacks:
        for target in table_list:
            cb(target, norm_id)
    return gen


_MAX_QUERY_EXECUTION_TIME_S = 300.0
# UNKNOWN_SETTING, READONLY, SETTING_CONSTRAINT_VIOLATION and RESOURCE_ACCESS_DENIED (the server has workloads, but not
# ours, and throw_on_unknown_workload is on): raised before anything is read or written, so sending it again is safe.
_SETTING_REFUSED_CODES = frozenset({"115", "164", "452", "673"})
_DECIMAL_SETTING_RE = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_INT_SETTING_RE = re.compile(r"[0-9]+")
_MAX_BLOCK_SIZE = 65536
_MAX_EXTERNAL_GROUP_BY_BYTES = 64 * 1024 * 1024 * 1024
_PENDING_BATCHES_TLS = threading.local()


def _parse_positive_int(raw: str | None, fallback: int) -> int:
    if raw is None:
        return fallback
    stripped = raw.strip()
    if not stripped or not _INT_SETTING_RE.fullmatch(stripped):
        return fallback
    parsed = int(stripped)
    return parsed if parsed >= 1 else fallback


def _background_max_threads(raw_query_max_threads: str) -> str:
    query_threads = _parse_positive_int(raw_query_max_threads, 2)
    bg_threads = _parse_positive_int(os.getenv("CLICKHOUSE_BACKGROUND_MAX_THREADS"), 2)
    return str(min(query_threads, bg_threads))


def _parse_max_block_size(value: str) -> int:
    if not _INT_SETTING_RE.fullmatch(value):
        raise ValueError(f"ClickHouse query setting 'max_block_size' must be an integer in [1, {_MAX_BLOCK_SIZE}]")
    parsed = int(value)
    if not 1 <= parsed <= _MAX_BLOCK_SIZE:
        raise ValueError(f"ClickHouse query setting 'max_block_size' must be an integer in [1, {_MAX_BLOCK_SIZE}]")
    return parsed


def _parse_max_bytes_setting(name: str, value: str) -> int:
    if not _INT_SETTING_RE.fullmatch(value):
        raise ValueError(f"ClickHouse query setting {name!r} must be a non-negative integer byte count")
    parsed = int(value)
    if parsed > _MAX_EXTERNAL_GROUP_BY_BYTES:
        raise ValueError(f"ClickHouse query setting {name!r} must be <= {_MAX_EXTERNAL_GROUP_BY_BYTES}")
    return parsed


def _parse_max_execution_time(value: str) -> float:
    if not _DECIMAL_SETTING_RE.fullmatch(value):
        raise ValueError("ClickHouse query setting 'max_execution_time' must be a number in (0, 300]")
    parsed = float(value)
    if not math.isfinite(parsed) or not 0 < parsed <= _MAX_QUERY_EXECUTION_TIME_S:
        raise ValueError("ClickHouse query setting 'max_execution_time' must be a number in (0, 300]")
    return parsed


def validate_insert_target(table: str, columns: Sequence[str]) -> None:
    """Validate an insert table and column list against the internal allowlists."""
    if table not in CLICKHOUSE_ALLOWED_TABLES:
        raise ValueError("ClickHouse table is not internally allowlisted")
    if (
        not columns
        or any(c not in CLICKHOUSE_TABLE_COLUMNS[table] for c in columns)
        or len(set(columns)) != len(columns)
    ):
        raise ValueError("ClickHouse columns must be unique internal identifiers")


class ClickHouseClient:
    """One reusable HTTP pool; bounded admission also applies to injected transports."""

    _pub_fence_table_replicated: bool | None = None

    def __init__(self, settings: config.ClickHouseConfig, *, transport: httpx.BaseTransport | None = None):
        self._settings = settings
        pool_max_size = int(getattr(settings, "pool_max_size", 24))
        pool_timeout_s = float(getattr(settings, "pool_timeout_s", 30.0))
        self._slots = threading.BoundedSemaphore(pool_max_size)
        self._state_lock = threading.Lock()
        self._closed = False
        self._active = 0
        self.default_workload = PAGE_WORKLOAD
        self._workload_refused = False
        self._pub_fence_cache: LRUCache[str, tuple[float, PendingBatchSnapshot | None]] = LRUCache(maxsize=256)
        self._pub_fence_raw_non_visible: LRUCache[
            str, tuple[datetime, dict[tuple[str, str, str], tuple[int, bool]]]
        ] = LRUCache(maxsize=256)
        self._pub_fence_raw_updated_at: LRUCache[str, dict[tuple[str, str, str], datetime | None]] = LRUCache(
            maxsize=256
        )
        self._pub_fence_full_reconcile_at: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_probe_overflow: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_refresh_due: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_retry_after: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_failures: LRUCache[str, int] = LRUCache(maxsize=256)
        self._pub_fence_applied_seq: LRUCache[str, int] = LRUCache(maxsize=256)
        self._pub_fence_seq = 0
        self._pub_fence_refreshing: set[str] = set()
        self._pub_fence_inflight: dict[str, threading.Event] = {}
        # A pending batch must not look stale while one chunk insert can still be queued and running.
        self._pub_fence_stale_s = max(
            _PUB_FENCE_MIN_STALE_S,
            math.ceil(_PUB_FENCE_DELTA_MARGIN_S + pool_timeout_s + float(getattr(settings, "insert_timeout_s", 30.0))),
        )
        self._stale_batch_lock = threading.Lock()
        self._empty_stale_batches: LRUCache[tuple[str, str, str, int], bool] = LRUCache(
            maxsize=self._STALE_BATCH_CACHE_MAXSIZE
        )
        self._non_empty_stale_batches: LRUCache[tuple[str, str, str], bool] = LRUCache(
            maxsize=self._STALE_BATCH_CACHE_MAXSIZE
        )
        self._frozen_v1_empty_batches: LRUCache[tuple[str, str, str], bool] = LRUCache(
            maxsize=self._STALE_BATCH_CACHE_MAXSIZE
        )
        self._stale_probe_retry_after: dict[tuple[str, str], float] = {}
        self._stale_probe_failures: dict[tuple[str, str], int] = {}
        self._batch_id_index_cache: tuple[float, frozenset[str]] | None = None
        self._stale_probe_exec_lock = threading.Lock()
        self._cf_materialized_cache: tuple[float, frozenset[str]] | None = None
        self._cf_materialized_refreshing: bool = False
        self._cf_materialized_flight: threading.Event | None = None
        self._cf_materialized_v2_cache: tuple[float, frozenset[str]] | None = None
        self._cf_materialized_v2_refreshing: bool = False
        self._cf_materialized_v2_flight: threading.Event | None = None
        self._cmcd_materialized_cache: tuple[float, frozenset[str]] | None = None
        self._cmcd_materialized_refreshing: bool = False
        self._cmcd_materialized_flight: threading.Event | None = None
        self._pub_fence_lock = threading.Lock()
        self._http = httpx.Client(
            base_url=httpx.URL(
                scheme="https" if settings.secure else "http",
                host=settings.host,
                port=settings.port,
            ),
            auth=httpx.BasicAuth(settings.user, settings.password),
            limits=httpx.Limits(max_connections=pool_max_size, max_keepalive_connections=pool_max_size),
            timeout=httpx.Timeout(settings.query_timeout_s, connect=settings.connect_timeout_s, pool=pool_timeout_s),
            transport=transport,
            follow_redirects=False,
            trust_env=False,
        )

    # Size above combined stale-batch cardinality across all domains so probes do not thrash via eviction.
    _STALE_BATCH_CACHE_MAXSIZE = 262_144
    _STALE_BATCH_DIRECT_PROBE_THRESHOLD = 25
    # Stay well below ClickHouse Poco's 128 KiB HTML form field limit (39 bytes per UUID literal).
    _STALE_BATCH_ARRAY_CHUNK_SIZE = 2000
    _STALE_BATCH_SUBQUERY_TIMEOUT_S = "10"
    _STALE_BATCH_TIMEOUT_BACKOFF_S = 120.0
    _STALE_BATCH_TIMEOUT_BACKOFF_MAX_S = 1800.0
    _STALE_BATCH_SLOW_SCAN_THRESHOLD_S = 2.0
    _STALE_BATCH_SLOW_BACKOFF_MIN_S = 30.0
    _STALE_BATCH_SLOW_BACKOFF_MAX_S = 300.0
    _STALE_BATCH_SLOW_BACKOFF_MULTIPLIER = 10.0
    _BATCH_ID_INDEX_CACHE_TTL_S = 600.0
    _BATCH_ID_INDEX_RETRY_TTL_S = 60.0
    _NON_VISIBLE_DELTA_REUSE_GRACE_S = 0.25

    def _stale_probe_disabled(self) -> bool:
        return self.default_workload == INGEST_WORKLOAD

    def _domain_tables_indexed(self, domain: str, *, allow_query: bool) -> bool:
        if domain in _RAW_FACT_DOMAINS:
            return True
        tables = _domain_tables(domain)
        if not tables:
            return False
        now = time.monotonic()
        with self._stale_batch_lock:
            cached = self._batch_id_index_cache
            if cached is not None and cached[0] > now:
                return all(tbl in cached[1] for tbl in tables)
        if not allow_query:
            return True
        try:
            rows = self._request(
                "execute",
                data={
                    "query": (
                        "SELECT table FROM system.data_skipping_indices "
                        "WHERE database = currentDatabase() AND name = 'idx_batch_id'"
                    )
                },
                settings=None,
            )
            indexed = frozenset(str(r["table"]) for r in rows or [] if isinstance(r, Mapping) and r.get("table"))
            ttl = self._BATCH_ID_INDEX_CACHE_TTL_S
        except Exception:
            # Fail closed so unindexed derived tables keep the direct-probe threshold guard.
            indexed = frozenset()
            ttl = self._BATCH_ID_INDEX_RETRY_TTL_S
        with self._stale_batch_lock:
            self._batch_id_index_cache = (time.monotonic() + ttl, indexed)
        return all(tbl in indexed for tbl in tables)

    def known_empty_stale_batches(self, service_id: str, domain: str, stale_versions: Mapping[str, int]) -> set[str]:
        with self._stale_batch_lock:
            return {
                bid
                for bid, version in stale_versions.items()
                if (service_id, domain, bid, version) in self._empty_stale_batches
            }

    def _has_uncached_stale_batches(
        self,
        service_id: str,
        domain: str,
        stale_versions: Mapping[str, int],
        *,
        non_stale_count: int = 0,
    ) -> bool:
        if self._stale_probe_disabled():
            return False
        probe_key = (service_id, domain)
        now = time.monotonic()
        with self._stale_batch_lock:
            if self._stale_probe_retry_after.get(probe_key, 0.0) > now:
                return False
            known_non_empty = 0
            uncached_valid = 0
            for bid, version in stale_versions.items():
                key = (service_id, domain, bid)
                if key in self._non_empty_stale_batches:
                    known_non_empty += 1
                    continue
                if (*key, version) in self._empty_stale_batches:
                    continue
                try:
                    UUID(bid)
                except ValueError:
                    known_non_empty += 1
                    continue
                uncached_valid += 1
            if uncached_valid == 0 or non_stale_count + known_non_empty > _PUB_FENCE_MAX_IDS:
                return False
        if uncached_valid > self._STALE_BATCH_DIRECT_PROBE_THRESHOLD and not self._domain_tables_indexed(
            domain, allow_query=False
        ):
            return False
        return True

    @workload_scope(BACKGROUND_WORKLOAD)
    def _filter_empty_stale_batches(
        self,
        service_id: str,
        domain: str,
        stale_versions: Mapping[str, int],
        *,
        non_stale_count: int = 0,
        max_kept: int | None = None,
    ) -> set[str]:
        def _cached_empty() -> set[str]:
            with self._stale_batch_lock:
                return {
                    bid
                    for bid, version in stale_versions.items()
                    if (service_id, domain, bid, version) in self._empty_stale_batches
                }

        if self._stale_probe_disabled():
            return _cached_empty()
        probe_key = (service_id, domain)

        def _collect_uncached() -> tuple[list[tuple[str, str]], int, bool]:
            now = time.monotonic()
            pairs: list[tuple[str, str]] = []
            known_non_empty = 0
            with self._stale_batch_lock:
                if self._stale_probe_retry_after.get(probe_key, 0.0) > now:
                    return [], 0, True
                for bid, version in stale_versions.items():
                    key = (service_id, domain, bid)
                    if key in self._non_empty_stale_batches:
                        known_non_empty += 1
                        continue
                    if (*key, version) in self._empty_stale_batches:
                        continue
                    try:
                        normalized = str(UUID(bid))
                    except ValueError:
                        self._non_empty_stale_batches[key] = True
                        known_non_empty += 1
                        continue
                    pairs.append((bid, normalized))
            return pairs, known_non_empty, False

        valid_pairs, known_non_empty, backed_off = _collect_uncached()
        if (
            backed_off
            or (max_kept is not None and non_stale_count + known_non_empty > max_kept)
            or (
                len(valid_pairs) > self._STALE_BATCH_DIRECT_PROBE_THRESHOLD
                and not self._domain_tables_indexed(domain, allow_query=False)
            )
        ):
            return _cached_empty()
        if valid_pairs and (tables := _domain_tables(domain)):
            if not self._stale_probe_exec_lock.acquire(blocking=False):
                return _cached_empty()
            try:
                valid_pairs, known_non_empty, backed_off = _collect_uncached()
                if (
                    backed_off
                    or not valid_pairs
                    or (max_kept is not None and non_stale_count + known_non_empty > max_kept)
                    or (
                        len(valid_pairs) > self._STALE_BATCH_DIRECT_PROBE_THRESHOLD
                        and not self._domain_tables_indexed(domain, allow_query=True)
                    )
                ):
                    return _cached_empty()
                is_large = len(valid_pairs) > self._STALE_BATCH_DIRECT_PROBE_THRESHOLD
                probe_settings = {"max_execution_time": self._STALE_BATCH_SUBQUERY_TIMEOUT_S} if is_large else None
                encoded_service_id = _parameter(service_id)
                queries = [
                    (
                        tbl,
                        f"SELECT DISTINCT batch_id FROM `{tbl}` "
                        + (
                            f"PREWHERE service_id = {{service_id:String}} AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
                            "AND batch_id IN {batch_ids:Array(UUID)}"
                            if tbl in {"request_aggregates", "request_aggregates_v2"}
                            else "PREWHERE service_id = {service_id:String} AND batch_id IN {batch_ids:Array(UUID)}"
                        ),
                    )
                    for tbl in tables
                ]
                ok = True
                short_circuited = False
                probe_started = time.monotonic()
                try:
                    for start in range(0, len(valid_pairs), self._STALE_BATCH_ARRAY_CHUNK_SIZE):
                        if start > 0 and time.monotonic() - probe_started >= self._STALE_BATCH_SLOW_SCAN_THRESHOLD_S:
                            short_circuited = True
                            break
                        remaining = (max_kept + 1 - non_stale_count - known_non_empty) if max_kept is not None else None
                        if remaining is not None and remaining <= 0:
                            short_circuited = True
                            break
                        chunk = valid_pairs[start : start + self._STALE_BATCH_ARRAY_CHUNK_SIZE]
                        param_batch_ids = "[" + ",".join(f"'{norm}'" for _, norm in chunk) + "]"
                        chunk_non_empty: set[str] = set()
                        # Check every domain table for this chunk before caching so a later chunk timeout keeps progress.
                        for tbl, base_query in queries:
                            frozen_v1 = tbl == REQUEST_FACTS_TABLE and not effective_request_facts_v1_write_enabled()
                            if frozen_v1:
                                with self._stale_batch_lock:
                                    to_query = [
                                        (raw_bid, norm_bid)
                                        for raw_bid, norm_bid in chunk
                                        if (service_id, tbl, norm_bid) not in self._frozen_v1_empty_batches
                                    ]
                                if not to_query:
                                    continue
                                tbl_param_batch_ids = (
                                    param_batch_ids
                                    if len(to_query) == len(chunk)
                                    else "[" + ",".join(f"'{norm}'" for _, norm in to_query) + "]"
                                )
                            else:
                                to_query = chunk
                                tbl_param_batch_ids = param_batch_ids
                            query = f"{base_query} LIMIT {remaining}" if remaining is not None else base_query
                            rows = self._request(
                                "execute",
                                data={
                                    "query": query,
                                    "param_batch_ids": tbl_param_batch_ids,
                                    "param_service_id": encoded_service_id,
                                },
                                settings=probe_settings,
                            )
                            hit_limit = remaining is not None and len(rows or []) >= remaining
                            for r in rows or []:
                                if b := str(r.get("batch_id") or ""):
                                    chunk_non_empty.add(b)
                            if frozen_v1 and not hit_limit:
                                with self._stale_batch_lock:
                                    for raw_bid, norm_bid in to_query:
                                        if raw_bid not in chunk_non_empty and norm_bid not in chunk_non_empty:
                                            self._frozen_v1_empty_batches[(service_id, tbl, norm_bid)] = True
                            if max_kept is not None:
                                matched_pairs = [
                                    (raw_bid, norm_bid)
                                    for raw_bid, norm_bid in chunk
                                    if raw_bid in chunk_non_empty or norm_bid in chunk_non_empty
                                ]
                                if non_stale_count + known_non_empty + len(matched_pairs) > max_kept or hit_limit:
                                    # Only matched rows are proven non-empty; leave unprobed rows uncached.
                                    with self._stale_batch_lock:
                                        for raw_bid, _ in matched_pairs:
                                            self._non_empty_stale_batches[(service_id, domain, raw_bid)] = True
                                    short_circuited = True
                                    break
                        if short_circuited:
                            break
                        with self._stale_batch_lock:
                            for raw_bid, norm_bid in chunk:
                                key = (service_id, domain, raw_bid)
                                if raw_bid not in chunk_non_empty and norm_bid not in chunk_non_empty:
                                    self._empty_stale_batches[(*key, stale_versions[raw_bid])] = True
                                else:
                                    self._non_empty_stale_batches[key] = True
                                    known_non_empty += 1
                except Exception as exc:
                    ok = False
                    if getattr(exc, "reason", None) == "timeout" or getattr(exc, "ch_code", None) == 159:
                        with self._stale_batch_lock:
                            failures = self._stale_probe_failures.get(probe_key, 0) + 1
                            self._stale_probe_failures[probe_key] = failures
                            backoff_s = min(
                                self._STALE_BATCH_TIMEOUT_BACKOFF_MAX_S,
                                self._STALE_BATCH_TIMEOUT_BACKOFF_S * (2 ** (failures - 1)),
                            )
                            self._stale_probe_retry_after[probe_key] = time.monotonic() + backoff_s
                    structlog.get_logger(__name__).warning(
                        "clickhouse_empty_stale_batch_probe_failed",
                        error=str(exc),
                        ch_code=getattr(exc, "ch_code", None),
                        chunk_size=len(valid_pairs),
                    )
                if ok:
                    finished = time.monotonic()
                    elapsed = finished - probe_started
                    with self._stale_batch_lock:
                        self._stale_probe_failures.pop(probe_key, None)
                        if elapsed >= self._STALE_BATCH_SLOW_SCAN_THRESHOLD_S:
                            backoff_s = min(
                                self._STALE_BATCH_SLOW_BACKOFF_MAX_S,
                                max(
                                    self._STALE_BATCH_SLOW_BACKOFF_MIN_S,
                                    elapsed * self._STALE_BATCH_SLOW_BACKOFF_MULTIPLIER,
                                ),
                            )
                            self._stale_probe_retry_after[probe_key] = finished + backoff_s
                        else:
                            self._stale_probe_retry_after.pop(probe_key, None)
            finally:
                self._stale_probe_exec_lock.release()
        return _cached_empty()

    def _domain_filter_sql(self, domains: Sequence[str] | None) -> tuple[str, dict[str, str]]:
        if domains is None:
            return "", {}
        sorted_doms = sorted(set(domains))
        dom_params = {f"nv_dom_{i}": dom for i, dom in enumerate(sorted_doms)}
        dom_cond = " AND domain IN (" + ", ".join(f"{{{k}:String}}" for k in dom_params) + ")"
        return dom_cond, {f"param_{k}": _parameter(v) for k, v in dom_params.items()}

    def query_non_visible_batches(
        self,
        service_id: str,
        *,
        domains: Sequence[str] | None = None,
        stale_s: int | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch non-visible publication receipts without saturating ``idx_batch_id``."""
        if domains is not None and not domains:
            return []
        effective_stale_s = max(300, int(self._pub_fence_stale_s if stale_s is None else stale_s))
        dom_cond, param_doms = self._domain_filter_sql(domains)
        encoded_service_id = _parameter(service_id)
        now_mono = time.monotonic()
        with self._pub_fence_lock:
            overflow_until = self._pub_fence_probe_overflow.get(service_id)
            skip_probe = overflow_until is not None and now_mono < overflow_until
            if overflow_until is not None and not skip_probe:
                self._pub_fence_probe_overflow.pop(service_id, None)
        if not skip_probe:
            probe_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT DISTINCT batch_id FROM high_scale_batch_publications "
                            f"PREWHERE service_id = {{service_id:String}} AND publication_state = 'pending'{dom_cond} "
                            f"LIMIT {_PUB_FENCE_MAX_IDS + 1}"
                        ),
                        "param_service_id": encoded_service_id,
                        **param_doms,
                    },
                    settings=None,
                )
                or []
            )
            if not probe_rows:
                return []
            if len(probe_rows) <= _PUB_FENCE_MAX_IDS:
                valid_bids = sorted(
                    {
                        bid
                        for r in probe_rows
                        if (bid := str(r.get("batch_id") or "")) and re.fullmatch(r"[0-9a-fA-F-]+", bid)
                    }
                )
                if not valid_bids:
                    return []
                param_batch_ids = "[" + ",".join(f"'{bid}'" for bid in valid_bids) + "]"
                return (
                    self._request(
                        "execute",
                        data={
                            "query": (
                                "SELECT domain, generation, batch_id, max(manifest_version) AS latest_version, "
                                "argMax(updated_at, manifest_version) AS latest_updated_at, "
                                "toUInt8(argMax(updated_at, manifest_version) < "
                                f"now() - INTERVAL {effective_stale_s} SECOND) AS is_stale "
                                "FROM high_scale_batch_publications "
                                f"PREWHERE service_id = {{service_id:String}}{dom_cond} "
                                "AND batch_id IN {batch_ids:Array(String)} "
                                "GROUP BY domain, generation, batch_id "
                                "HAVING argMax(publication_state, manifest_version) = 'pending'"
                            ),
                            "param_service_id": encoded_service_id,
                            "param_batch_ids": param_batch_ids,
                            **param_doms,
                        },
                        settings=None,
                    )
                    or []
                )
            with self._pub_fence_lock:
                self._pub_fence_probe_overflow[service_id] = time.monotonic() + _PUB_FENCE_PROBE_OVERFLOW_TTL_S
        # Deduplicate candidate pending batches without FINAL so >250 stale unmerged
        # v1='pending' rows for already-visible/retired batches never trigger a full merge.
        # Restrict aggregation to keys that have at least one pending row to avoid building
        # argMax states for millions of visible-only batches.
        return (
            self._request(
                "execute",
                data={
                    "query": (
                        "SELECT domain, generation, batch_id, max(manifest_version) AS latest_version, "
                        "argMax(updated_at, manifest_version) AS latest_updated_at, "
                        "toUInt8(argMax(updated_at, manifest_version) < "
                        f"now() - INTERVAL {effective_stale_s} SECOND) AS is_stale "
                        "FROM high_scale_batch_publications "
                        f"PREWHERE service_id = {{service_id:String}}{dom_cond} "
                        "WHERE (domain, generation, batch_id) IN ("
                        "SELECT domain, generation, batch_id FROM high_scale_batch_publications "
                        f"PREWHERE service_id = {{service_id:String}} AND publication_state = 'pending'{dom_cond}"
                        ") "
                        "GROUP BY domain, generation, batch_id "
                        "HAVING argMax(publication_state, manifest_version) = 'pending'"
                    ),
                    "param_service_id": encoded_service_id,
                    **param_doms,
                },
                settings={"optimize_aggregation_in_order": "1"},
            )
            or []
        )

    def _query_non_visible_delta(
        self,
        service_id: str,
        since_taken_at: datetime,
        *,
        domains: Sequence[str] | None = None,
        effective_stale_s: int,
    ) -> list[dict[str, Any]]:
        cutoff = since_taken_at.astimezone(UTC) - timedelta(seconds=_PUB_FENCE_DELTA_MARGIN_S)
        cutoff_sql = f"toDateTime64('{cutoff:%Y-%m-%d %H:%M:%S}.{cutoff.microsecond // 1000:03d}', 3, 'UTC')"
        dom_cond, param_doms = self._domain_filter_sql(domains)
        return (
            self._request(
                "execute",
                data={
                    "query": (
                        "SELECT domain, generation, batch_id, "
                        "argMax(publication_state, manifest_version) AS state, "
                        "max(manifest_version) AS latest_version, "
                        "argMax(updated_at, manifest_version) AS latest_updated_at, "
                        "toUInt8(argMax(updated_at, manifest_version) < "
                        f"now() - INTERVAL {effective_stale_s} SECOND) AS is_stale "
                        "FROM high_scale_batch_publications "
                        f"PREWHERE updated_at >= {cutoff_sql} "
                        f"WHERE service_id = {{service_id:String}}{dom_cond} "
                        "GROUP BY domain, generation, batch_id"
                    ),
                    "param_service_id": _parameter(service_id),
                    **param_doms,
                },
                settings=None,
            )
            or []
        )

    @staticmethod
    def _merge_non_visible_delta(
        delta_rows: Sequence[Any],
        merged_raw: dict[tuple[str, str, str], tuple[int, bool]],
        merged_updated_at: dict[tuple[str, str, str], datetime | None],
        *,
        target_domains: set[str] | None,
        strict: bool,
    ) -> set[tuple[str, str, str]] | None:
        touched: set[tuple[str, str, str]] = set()
        for r in delta_rows:
            if not isinstance(r, Mapping):
                if strict:
                    return None
                continue
            dom = str(r.get("domain") or "")
            if not dom:
                if strict:
                    return None
                continue
            if target_domains is not None and dom not in target_domains:
                continue
            gen = str(r.get("generation") or "")
            raw_bid = str(r.get("batch_id") or "")
            try:
                bid = str(UUID(raw_bid))
            except ValueError:
                if strict:
                    return None
                continue
            state = r.get("state")
            if state not in _PUB_FENCE_STATES:
                return None
            ver = _safe_count(r.get("latest_version"))
            key = (dom, gen, bid)
            touched.add(key)
            prev = merged_raw.get(key)
            if prev is not None and ver < prev[0]:
                continue
            if state != "pending":
                merged_raw.pop(key, None)
                merged_updated_at.pop(key, None)
                continue
            raw_dt_val = r.get("latest_updated_at")
            row_dt = parse_iso_utc(raw_dt_val) if isinstance(raw_dt_val, str) else None
            row_is_stale = int(r.get("is_stale") or 0) == 1
            prev_dt = merged_updated_at.get(key)
            if prev is not None and ver == prev[0] and prev_dt is not None and row_dt is not None and row_dt < prev_dt:
                merged_raw[key] = (ver, prev[1] and row_is_stale)
                continue
            merged_raw[key] = (ver, row_is_stale)
            merged_updated_at[key] = prev_dt if (prev is not None and ver == prev[0] and row_dt is None) else row_dt
        return touched

    def _collapse_non_visible_map(
        self, raw_map: Mapping[tuple[str, str, str], tuple[int, bool]], domains: Sequence[str]
    ) -> dict[str, dict[str, tuple[int, bool]]]:
        by_domain: dict[str, dict[str, tuple[int, bool]]] = {dom: {} for dom in domains}
        for (dom, _gen, bid), (version, is_stale) in raw_map.items():
            if dom not in by_domain:
                continue
            prev = by_domain[dom].get(bid)
            if prev is None:
                by_domain[dom][bid] = (version, is_stale)
            else:
                by_domain[dom][bid] = (max(prev[0], version), prev[1] and is_stale)
        return by_domain

    def get_non_visible_batches(
        self, service_id: str, domains: Sequence[str]
    ) -> dict[str, dict[str, tuple[int, bool]]] | None:
        """Share the pending-batch snapshot cache with callers that need per-batch version and staleness."""
        if not domains:
            return {}
        snapshot = self._get_pending_batches(service_id)
        if snapshot is None:
            return None
        with self._pub_fence_lock:
            raw_entry = self._pub_fence_raw_non_visible.get(service_id)
            raw_updated_entry = self._pub_fence_raw_updated_at.get(service_id)
        if raw_entry is None:
            try:
                rows = self.query_non_visible_batches(service_id, domains=domains)
            except Exception:
                return None
            raw_map: dict[tuple[str, str, str], tuple[int, bool]] = {}
            for r in rows:
                if not isinstance(r, Mapping):
                    continue
                dom = str(r.get("domain") or "")
                gen = str(r.get("generation") or "")
                raw_bid = str(r.get("batch_id") or "")
                try:
                    bid = str(UUID(raw_bid))
                except ValueError:
                    continue
                ver = _safe_count(r.get("latest_version"))
                is_stale = int(r.get("is_stale") or 0) == 1
                key = (dom, gen, bid)
                prev = raw_map.get(key)
                raw_map[key] = (ver, is_stale) if prev is None else (max(prev[0], ver), prev[1] and is_stale)
            return self._collapse_non_visible_map(raw_map, domains)

        snap_taken_at, cached_raw = raw_entry
        target_domains = set(domains)
        merged = {k: v for k, v in cached_raw.items() if k[0] in target_domains}
        merged_updated_at = {k: v for k, v in (raw_updated_entry or {}).items() if k[0] in target_domains}
        if (datetime.now(UTC) - snap_taken_at).total_seconds() > self._NON_VISIBLE_DELTA_REUSE_GRACE_S:
            effective_stale_s = max(300, int(self._pub_fence_stale_s))
            try:
                delta_rows = self._query_non_visible_delta(
                    service_id, snap_taken_at, domains=domains, effective_stale_s=effective_stale_s
                )
            except Exception:
                return None
            if (
                self._merge_non_visible_delta(
                    delta_rows, merged, merged_updated_at, target_domains=target_domains, strict=False
                )
                is None
            ):
                return None
        return self._collapse_non_visible_map(merged, domains)

    def _finalize_pending_snapshot(
        self,
        service_id: str,
        taken_at: datetime,
        candidates_by_dom: Mapping[str, list[tuple[str, bool]]],
        stale_by_dom: Mapping[str, dict[str, int]],
        *,
        defer_stale_probe: bool,
    ) -> tuple[PendingBatchSnapshot, dict[str, list[str]], bool]:
        if defer_stale_probe:
            empty_stale_by_dom = {
                dom: self.known_empty_stale_batches(service_id, dom, bids)
                for dom, bids in stale_by_dom.items()
                if len(candidates_by_dom.get(dom, ())) > 50
            }
            needs_bg_probe = not self._stale_probe_disabled() and any(
                len(candidates_by_dom.get(dom, ())) > 50
                and self._has_uncached_stale_batches(
                    service_id,
                    dom,
                    bids,
                    non_stale_count=len(candidates_by_dom[dom]) - len(bids),
                )
                for dom, bids in stale_by_dom.items()
            )
        else:
            empty_stale_by_dom = {
                dom: self._filter_empty_stale_batches(
                    service_id,
                    dom,
                    bids,
                    non_stale_count=len(candidates_by_dom[dom]) - len(bids),
                    max_kept=_PUB_FENCE_MAX_IDS,
                )
                for dom, bids in stale_by_dom.items()
                if len(candidates_by_dom.get(dom, ())) > 50
            }
            needs_bg_probe = False
        by_dom: dict[str, list[str]] = {}
        for dom, cands in candidates_by_dom.items():
            empty_set = empty_stale_by_dom.get(dom, set())
            kept = [bid for bid, is_stale in cands if not (is_stale and bid in empty_set)]
            if kept:
                by_dom[dom] = kept
        return PendingBatchSnapshot(taken_at, {k: tuple(v) for k, v in by_dom.items()}), by_dom, needs_bg_probe

    def _compute_pending_batches(self, service_id: str) -> PendingBatchSnapshot | None:
        taken_at = datetime.now(UTC)
        background = bool(getattr(_PENDING_BATCHES_TLS, "background", False))
        defer_stale_probe = bool(getattr(_PENDING_BATCHES_TLS, "defer_stale_probe", False))
        allow_delta = bool(getattr(_PENDING_BATCHES_TLS, "allow_delta", False))
        _PENDING_BATCHES_TLS.needs_bg_probe = False
        _PENDING_BATCHES_TLS.raw_non_visible = None
        _PENDING_BATCHES_TLS.raw_updated_at = None
        _PENDING_BATCHES_TLS.did_full_scan = False
        try:
            if allow_delta:
                mono_now = time.monotonic()
                delta_anchor: (
                    tuple[
                        datetime,
                        dict[tuple[str, str, str], tuple[int, bool]],
                        dict[tuple[str, str, str], datetime | None],
                    ]
                    | None
                ) = None
                with self._pub_fence_lock:
                    raw_entry = self._pub_fence_raw_non_visible.get(service_id)
                    cached_entry = self._pub_fence_cache.get(service_id)
                    full_reconcile_at = self._pub_fence_full_reconcile_at.get(service_id)
                    cached_updated_at = self._pub_fence_raw_updated_at.get(service_id)
                    if raw_entry is not None and full_reconcile_at is not None and mono_now < full_reconcile_at:
                        snap_taken_at, cached_raw = raw_entry
                        elapsed_wall = (taken_at - snap_taken_at).total_seconds()
                        max_wall_span = _PUB_FENCE_FULL_RECONCILE_INTERVAL_S * (1.0 + _PUB_FENCE_JITTER_FRACTION)
                        cached_snap = cached_entry[1] if cached_entry is not None else None
                        overflowed = cached_snap is not None and any(
                            len(v) > _PUB_FENCE_MAX_IDS for v in cached_snap.by_domain.values()
                        )
                        if 0.0 <= elapsed_wall < max_wall_span and not overflowed:
                            delta_anchor = (
                                snap_taken_at,
                                dict(cached_raw),
                                dict(cached_updated_at) if cached_updated_at is not None else {},
                            )
                if delta_anchor is not None:
                    snap_taken_at, merged_raw, merged_updated_at = delta_anchor
                    with workload_scope(BACKGROUND_WORKLOAD if background else None):
                        delta_rows = self._query_non_visible_delta(
                            service_id, snap_taken_at, effective_stale_s=self._pub_fence_stale_s
                        )
                    if len(delta_rows) <= _PUB_FENCE_MAX_IDS:
                        touched = self._merge_non_visible_delta(
                            delta_rows, merged_raw, merged_updated_at, target_domains=None, strict=True
                        )
                        if touched is not None:
                            for key, (ver, was_stale) in list(merged_raw.items()):
                                if key in touched or was_stale:
                                    continue
                                dt = merged_updated_at.get(key)
                                if dt is not None and (taken_at - dt).total_seconds() >= self._pub_fence_stale_s:
                                    merged_raw[key] = (ver, True)
                            dom_names = {dom for dom, _gen, _bid in merged_raw}
                            collapsed = self._collapse_non_visible_map(merged_raw, sorted(dom_names))
                            candidates_by_dom: dict[str, list[tuple[str, bool]]] = {}
                            stale_by_dom: dict[str, dict[str, int]] = {}
                            for dom, bid_map in collapsed.items():
                                for bid, (latest_version, is_stale) in bid_map.items():
                                    candidates_by_dom.setdefault(dom, []).append((bid, is_stale))
                                    if is_stale:
                                        stale_by_dom.setdefault(dom, {})[bid] = latest_version
                            snapshot, by_dom, needs_bg_probe = self._finalize_pending_snapshot(
                                service_id,
                                taken_at,
                                candidates_by_dom,
                                stale_by_dom,
                                defer_stale_probe=defer_stale_probe,
                            )
                            if not any(len(v) > _PUB_FENCE_MAX_IDS for v in by_dom.values()):
                                _PENDING_BATCHES_TLS.needs_bg_probe = needs_bg_probe
                                _PENDING_BATCHES_TLS.raw_non_visible = merged_raw
                                _PENDING_BATCHES_TLS.raw_updated_at = merged_updated_at
                                _PENDING_BATCHES_TLS.did_full_scan = False
                                return snapshot

            with workload_scope(BACKGROUND_WORKLOAD if background else None):
                rows = self.query_non_visible_batches(service_id, stale_s=self._pub_fence_stale_s)
            candidates_by_dom = {}
            stale_by_dom = {}
            raw_non_visible: dict[tuple[str, str, str], tuple[int, bool]] = {}
            raw_updated_at: dict[tuple[str, str, str], datetime | None] = {}
            for r in rows:
                dom = str(r.get("domain") or "")
                gen = str(r.get("generation") or "")
                bid = str(r.get("batch_id") or "")
                if dom and re.fullmatch(r"[0-9a-fA-F-]+", bid):
                    is_stale = int(r.get("is_stale") or 0) == 1
                    latest_version = _safe_count(r.get("latest_version"))
                    candidates_by_dom.setdefault(dom, []).append((bid, is_stale))
                    if is_stale:
                        stale_by_dom.setdefault(dom, {})[bid] = latest_version
                    try:
                        norm_bid = str(UUID(bid))
                    except ValueError:
                        continue
                    raw_dt_val = r.get("latest_updated_at")
                    row_dt = parse_iso_utc(raw_dt_val) if isinstance(raw_dt_val, str) else None
                    key = (dom, gen, norm_bid)
                    prev = raw_non_visible.get(key)
                    if prev is None:
                        raw_non_visible[key] = (latest_version, is_stale)
                        raw_updated_at[key] = row_dt
                    else:
                        prev_ver, prev_stale = prev
                        prev_dt = raw_updated_at.get(key)
                        if latest_version > prev_ver:
                            raw_updated_at[key] = row_dt
                        elif latest_version == prev_ver and row_dt is not None:
                            raw_updated_at[key] = max(prev_dt, row_dt) if prev_dt is not None else row_dt
                        raw_non_visible[key] = (max(prev_ver, latest_version), prev_stale and is_stale)
            snapshot, _by_dom, needs_bg_probe = self._finalize_pending_snapshot(
                service_id,
                taken_at,
                candidates_by_dom,
                stale_by_dom,
                defer_stale_probe=defer_stale_probe,
            )
            _PENDING_BATCHES_TLS.needs_bg_probe = needs_bg_probe
            _PENDING_BATCHES_TLS.raw_non_visible = raw_non_visible
            _PENDING_BATCHES_TLS.raw_updated_at = raw_updated_at
            _PENDING_BATCHES_TLS.did_full_scan = True
            return snapshot
        except Exception:
            _PENDING_BATCHES_TLS.needs_bg_probe = False
            _PENDING_BATCHES_TLS.raw_non_visible = None
            _PENDING_BATCHES_TLS.raw_updated_at = None
            _PENDING_BATCHES_TLS.did_full_scan = False
            return None

    def _record_pub_fence_result(
        self,
        service_id: str,
        seq: int,
        snapshot: PendingBatchSnapshot | None,
        raw_non_visible: dict[tuple[str, str, str], tuple[int, bool]] | None,
        raw_updated_at: dict[tuple[str, str, str], datetime | None] | None,
        *,
        did_full_scan: bool,
        elapsed_s: float,
    ) -> PendingBatchSnapshot | None:
        finished = time.monotonic()
        with self._pub_fence_lock:
            if seq <= self._pub_fence_applied_seq.get(service_id, -1):
                newer = self._pub_fence_cache.get(service_id)
                return newer[1] if newer is not None else snapshot
            self._pub_fence_cache[service_id] = (finished, snapshot)
            has_pending = snapshot is not None and bool(snapshot.by_domain)
            refresh_age_s = _PUB_FENCE_PENDING_REFRESH_AGE_S if has_pending else _PUB_FENCE_REFRESH_AGE_S
            self._pub_fence_refresh_due[service_id] = _jitter_interval(refresh_age_s)
            if snapshot is not None and raw_non_visible is not None:
                self._pub_fence_raw_non_visible[service_id] = (snapshot.taken_at, raw_non_visible)
                self._pub_fence_raw_updated_at[service_id] = raw_updated_at or {}
                if did_full_scan:
                    self._pub_fence_full_reconcile_at[service_id] = finished + _jitter_interval(
                        _PUB_FENCE_FULL_RECONCILE_INTERVAL_S
                    )
            else:
                self._pub_fence_raw_non_visible.pop(service_id, None)
                self._pub_fence_raw_updated_at.pop(service_id, None)
                self._pub_fence_full_reconcile_at.pop(service_id, None)
            if snapshot is None:
                failures = self._pub_fence_failures.get(service_id, 0) + 1
                self._pub_fence_failures[service_id] = failures
                backoff_s = min(
                    _PUB_FENCE_FAILURE_BACKOFF_MAX_S,
                    _PUB_FENCE_FAILURE_BACKOFF_S * (2 ** (failures - 1)),
                )
                self._pub_fence_retry_after[service_id] = finished + _jitter_interval(backoff_s)
            else:
                self._pub_fence_failures.pop(service_id, None)
                if elapsed_s >= self._STALE_BATCH_SLOW_SCAN_THRESHOLD_S:
                    backoff_s = min(
                        self._STALE_BATCH_SLOW_BACKOFF_MAX_S,
                        max(
                            self._STALE_BATCH_SLOW_BACKOFF_MIN_S,
                            elapsed_s * self._STALE_BATCH_SLOW_BACKOFF_MULTIPLIER,
                        ),
                    )
                    self._pub_fence_retry_after[service_id] = finished + _jitter_interval(backoff_s)
                elif did_full_scan or finished >= self._pub_fence_retry_after.get(service_id, 0.0):
                    self._pub_fence_retry_after.pop(service_id, None)
            self._pub_fence_applied_seq[service_id] = seq
            return snapshot

    def _refresh_pending_batches_bg(self, service_id: str) -> None:
        prev_bg = getattr(_PENDING_BATCHES_TLS, "background", False)
        prev_defer = getattr(_PENDING_BATCHES_TLS, "defer_stale_probe", False)
        prev_delta = getattr(_PENDING_BATCHES_TLS, "allow_delta", False)
        prev_needs = getattr(_PENDING_BATCHES_TLS, "needs_bg_probe", False)
        prev_raw = getattr(_PENDING_BATCHES_TLS, "raw_non_visible", None)
        prev_raw_dt = getattr(_PENDING_BATCHES_TLS, "raw_updated_at", None)
        prev_full = getattr(_PENDING_BATCHES_TLS, "did_full_scan", False)
        _PENDING_BATCHES_TLS.background = True
        _PENDING_BATCHES_TLS.defer_stale_probe = False
        _PENDING_BATCHES_TLS.allow_delta = True
        _PENDING_BATCHES_TLS.needs_bg_probe = False
        _PENDING_BATCHES_TLS.raw_non_visible = None
        _PENDING_BATCHES_TLS.raw_updated_at = None
        _PENDING_BATCHES_TLS.did_full_scan = False
        try:
            with self._pub_fence_lock:
                self._pub_fence_seq += 1
                seq = self._pub_fence_seq
            started = time.monotonic()
            snapshot = self._compute_pending_batches(service_id)
            elapsed_s = time.monotonic() - started
            raw_non_visible = getattr(_PENDING_BATCHES_TLS, "raw_non_visible", None)
            raw_updated_at = getattr(_PENDING_BATCHES_TLS, "raw_updated_at", None)
            did_full_scan = bool(getattr(_PENDING_BATCHES_TLS, "did_full_scan", False))
            self._record_pub_fence_result(
                service_id,
                seq,
                snapshot,
                raw_non_visible,
                raw_updated_at,
                did_full_scan=did_full_scan,
                elapsed_s=elapsed_s,
            )
        finally:
            _PENDING_BATCHES_TLS.background = prev_bg
            _PENDING_BATCHES_TLS.defer_stale_probe = prev_defer
            _PENDING_BATCHES_TLS.allow_delta = prev_delta
            _PENDING_BATCHES_TLS.needs_bg_probe = prev_needs
            _PENDING_BATCHES_TLS.raw_non_visible = prev_raw
            _PENDING_BATCHES_TLS.raw_updated_at = prev_raw_dt
            _PENDING_BATCHES_TLS.did_full_scan = prev_full
            with self._pub_fence_lock:
                self._pub_fence_refreshing.discard(service_id)

    def _get_pending_batches(self, service_id: str) -> PendingBatchSnapshot | None:
        if isinstance(self._http._transport, httpx.MockTransport):
            return None
        with self._pub_fence_lock:
            now = time.monotonic()
            cached = self._pub_fence_cache.get(service_id)
            age = now - cached[0] if cached is not None else 0.0
            has_pending = cached is not None and cached[1] is not None and bool(cached[1].by_domain)
            default_refresh_age = _PUB_FENCE_PENDING_REFRESH_AGE_S if has_pending else _PUB_FENCE_REFRESH_AGE_S
            refresh_age_s = self._pub_fence_refresh_due.get(service_id, default_refresh_age)
            max_age_s = _PUB_FENCE_PENDING_MAX_AGE_S if has_pending else _PUB_FENCE_MAX_AGE_S
            retry_after = self._pub_fence_retry_after.get(service_id, 0.0)
            if cached is not None and age < max_age_s:
                if age >= refresh_age_s and now >= retry_after and service_id not in self._pub_fence_refreshing:
                    self._pub_fence_refreshing.add(service_id)
                    threading.Thread(target=self._refresh_pending_batches_bg, args=(service_id,), daemon=True).start()
                return cached[1]
            if cached is not None and now < retry_after:
                return cached[1]
            flight = self._pub_fence_inflight.get(service_id)
            leader = flight is None
            if flight is None:
                flight = self._pub_fence_inflight[service_id] = threading.Event()
                self._pub_fence_seq += 1
                seq = self._pub_fence_seq
        if not leader:
            if not flight.wait(timeout=_PUB_FENCE_PENDING_WAIT_TIMEOUT_S if has_pending else None):
                return None
            with self._pub_fence_lock:
                cached = self._pub_fence_cache.get(service_id)
            return cached[1] if cached is not None else None
        prev_bg = getattr(_PENDING_BATCHES_TLS, "background", False)
        prev_defer = getattr(_PENDING_BATCHES_TLS, "defer_stale_probe", False)
        prev_delta = getattr(_PENDING_BATCHES_TLS, "allow_delta", False)
        prev_needs = getattr(_PENDING_BATCHES_TLS, "needs_bg_probe", False)
        prev_raw = getattr(_PENDING_BATCHES_TLS, "raw_non_visible", None)
        prev_raw_dt = getattr(_PENDING_BATCHES_TLS, "raw_updated_at", None)
        prev_full = getattr(_PENDING_BATCHES_TLS, "did_full_scan", False)
        _PENDING_BATCHES_TLS.background = False
        _PENDING_BATCHES_TLS.defer_stale_probe = True
        _PENDING_BATCHES_TLS.allow_delta = False
        _PENDING_BATCHES_TLS.needs_bg_probe = False
        _PENDING_BATCHES_TLS.raw_non_visible = None
        _PENDING_BATCHES_TLS.raw_updated_at = None
        _PENDING_BATCHES_TLS.did_full_scan = False
        snapshot: PendingBatchSnapshot | None = None
        spawn_bg = False
        try:
            started = time.monotonic()
            snapshot = self._compute_pending_batches(service_id)
            elapsed_s = time.monotonic() - started
            needs_bg_probe = bool(getattr(_PENDING_BATCHES_TLS, "needs_bg_probe", False))
            raw_non_visible = getattr(_PENDING_BATCHES_TLS, "raw_non_visible", None)
            raw_updated_at = getattr(_PENDING_BATCHES_TLS, "raw_updated_at", None)
            did_full_scan = bool(getattr(_PENDING_BATCHES_TLS, "did_full_scan", False))
            snapshot = self._record_pub_fence_result(
                service_id,
                seq,
                snapshot,
                raw_non_visible,
                raw_updated_at,
                did_full_scan=did_full_scan,
                elapsed_s=elapsed_s,
            )
            with self._pub_fence_lock:
                if needs_bg_probe and service_id not in self._pub_fence_refreshing:
                    self._pub_fence_refreshing.add(service_id)
                    spawn_bg = True
        finally:
            _PENDING_BATCHES_TLS.background = prev_bg
            _PENDING_BATCHES_TLS.defer_stale_probe = prev_defer
            _PENDING_BATCHES_TLS.allow_delta = prev_delta
            _PENDING_BATCHES_TLS.needs_bg_probe = prev_needs
            _PENDING_BATCHES_TLS.raw_non_visible = prev_raw
            _PENDING_BATCHES_TLS.raw_updated_at = prev_raw_dt
            _PENDING_BATCHES_TLS.did_full_scan = prev_full
            with self._pub_fence_lock:
                self._pub_fence_inflight.pop(service_id, None)
            flight.set()
        if spawn_bg:
            threading.Thread(target=self._refresh_pending_batches_bg, args=(service_id,), daemon=True).start()
        return snapshot

    @staticmethod
    def _replicated_profile() -> bool:
        from backend.high_scale.archive.topology import topology_from_environment

        try:
            return topology_from_environment().clickhouse_replicas_per_shard > 1
        except ValueError:
            return True

    def _publication_table_replicated(self) -> bool:
        if self._pub_fence_table_replicated is None:
            try:
                rows = self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT max(total_replicas) AS replicas FROM system.replicas "
                            "WHERE database = currentDatabase() AND table = 'high_scale_batch_publications'"
                        )
                    },
                    settings=None,
                )
                self._pub_fence_table_replicated = _safe_count((rows or [{}])[0].get("replicas")) > 1
            except Exception as exc:
                logger.warning("clickhouse.publication_replicas_probe_failed", error=str(exc))
                self._pub_fence_table_replicated = self._replicated_profile()
        return self._pub_fence_table_replicated

    @staticmethod
    def _cf_cache_attrs(table: str) -> tuple[str, str, str]:
        if table == REQUEST_FACTS_V2_TABLE:
            return ("_cf_materialized_v2_cache", "_cf_materialized_v2_refreshing", "_cf_materialized_v2_flight")
        return ("_cf_materialized_cache", "_cf_materialized_refreshing", "_cf_materialized_flight")

    @staticmethod
    def _resolve_request_facts_table(table: str | None) -> str:
        target = request_facts_read_table() if table is None else table
        if target not in (REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE):
            raise ValueError(f"unsupported request facts table: {target!r}")
        return target

    def _refresh_materialized_cf_keys_bg(self, table: str = REQUEST_FACTS_TABLE) -> None:
        cache_attr, refreshing_attr, _ = self._cf_cache_attrs(table)
        try:
            ready_keys = self._probe_materialized_cf_keys(table=table)
            with self._pub_fence_lock:
                setattr(self, cache_attr, (time.monotonic(), ready_keys))
        finally:
            with self._pub_fence_lock:
                setattr(self, refreshing_attr, False)

    def _ready_materialized_cf_keys(self, table: str | None = None) -> frozenset[str]:
        target = self._resolve_request_facts_table(table)
        allowlist = _materialized_cf_allowlist(target)
        if isinstance(self._http._transport, httpx.MockTransport):
            return allowlist if getattr(self, "_enable_cf_rewrite_in_tests", False) else frozenset()
        if os.getenv("PYTEST_CURRENT_TEST") and not getattr(self, "_enable_cf_rewrite_in_tests", False):
            return frozenset()
        cache_attr, refreshing_attr, flight_attr = self._cf_cache_attrs(target)
        with self._pub_fence_lock:
            now = time.monotonic()
            cached = getattr(self, cache_attr)
            if cached is not None:
                cached_at, cached_val = cached
                if isinstance(cached_val, frozenset):
                    ttl = 600.0 if cached_val >= allowlist else 60.0
                    if (now - cached_at) >= ttl and not getattr(self, refreshing_attr):
                        setattr(self, refreshing_attr, True)
                        threading.Thread(
                            target=self._refresh_materialized_cf_keys_bg,
                            args=(target,),
                            name="ch-cf-mat-swr" if target == REQUEST_FACTS_TABLE else "ch-cf-mat-v2-swr",
                            daemon=True,
                        ).start()
                    return cached_val
            flight = getattr(self, flight_attr)
            leader = flight is None
            if flight is None:
                flight = threading.Event()
                setattr(self, flight_attr, flight)
        if not leader:
            flight.wait()
            with self._pub_fence_lock:
                cached = getattr(self, cache_attr)
            return cached[1] if cached is not None else frozenset()
        ready_keys: frozenset[str] = frozenset()
        try:
            ready_keys = self._probe_materialized_cf_keys(table=target)
        finally:
            with self._pub_fence_lock:
                setattr(self, cache_attr, (time.monotonic(), ready_keys))
                setattr(self, flight_attr, None)
            flight.set()
        return ready_keys

    @workload_scope(None)
    def _probe_materialized_cf_keys(self, table: str | None = None) -> frozenset[str]:
        target = self._resolve_request_facts_table(table)
        is_v2 = target == REQUEST_FACTS_V2_TABLE
        allowlist = _materialized_cf_allowlist(target)
        col_select = (
            "name, type, default_kind, default_expression" if is_v2 else "name, default_kind, default_expression"
        )
        try:
            col_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            f"SELECT {col_select} FROM system.columns "
                            f"WHERE database = currentDatabase() AND table = '{target}' AND name LIKE '_cf_%'"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            present_cols = {
                str(r["name"]).removeprefix("_cf_")
                for r in col_rows
                if isinstance(r, Mapping)
                and str(r.get("name") or "").startswith("_cf_")
                and (not is_v2 or str(r.get("type") or "") in _STRING_CF_CH_TYPES)
            }
            mut_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT command FROM system.mutations "
                            f"WHERE database = currentDatabase() AND table = '{target}' "
                            "AND is_done = 0 AND command LIKE '%MATERIALIZE COLUMN%'"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            mutating_cols: set[str] = set()
            for mr in mut_rows:
                cmd = str(mr.get("command") or "") if isinstance(mr, Mapping) else ""
                mutating_cols.update(m.removeprefix("_cf_") for m in re.findall(r"\b_cf_[A-Za-z0-9_]+\b", cmd))
            active_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT count() AS active_parts "
                            "FROM system.parts "
                            f"WHERE database = currentDatabase() AND table = '{target}' AND active = 1"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            active_parts = (
                int(active_rows[0].get("active_parts") or 0)
                if active_rows and isinstance(active_rows[0], Mapping)
                else 0
            )
            part_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT column, count() AS with_col "
                            "FROM system.parts_columns "
                            f"WHERE database = currentDatabase() AND table = '{target}' "
                            "AND active = 1 AND column LIKE '_cf_%' "
                            "GROUP BY column"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            if part_rows and isinstance(part_rows[0], Mapping) and "active_parts" in part_rows[0]:
                active_parts = int(part_rows[0].get("active_parts") or 0)
            if active_parts > 0:
                part_ready = {
                    str(r["column"]).removeprefix("_cf_")
                    for r in part_rows
                    if isinstance(r, Mapping)
                    and int(r.get("with_col") or 0) >= active_parts
                    and str(r.get("column") or "").startswith("_cf_")
                }
                # Old parts predate this marker. ClickHouse evaluates its map lookup lazily on
                # those parts (missing = ''), while new parts can read just the stored mask.
                if not is_v2 and any(
                    isinstance(r, Mapping)
                    and r.get("name") == "_cf__fla_insight_capture_v1"
                    and r.get("default_kind") == "MATERIALIZED"
                    and r.get("default_expression")
                    in (
                        "custom_fields['_fla_insight_capture_v1']",
                        "arrayElement(custom_fields, '_fla_insight_capture_v1')",
                    )
                    for r in col_rows
                ):
                    part_ready.add("_fla_insight_capture_v1")
                # Direct DEFAULT '' columns are filled lazily on older parts with zero map lookup.
                direct_default_ready = {
                    str(r["name"]).removeprefix("_cf_")
                    for r in col_rows
                    if isinstance(r, Mapping)
                    and str(r.get("name") or "").startswith("_cf_")
                    and r.get("default_kind") == "DEFAULT"
                    and r.get("default_expression") == "''"
                }
                candidate = present_cols & (part_ready | direct_default_ready)
            else:
                candidate = present_cols
            return frozenset((candidate - mutating_cols) & allowlist)
        except Exception:
            return frozenset()

    def _has_materialized_cf_columns(self, table: str | None = None) -> bool:
        target = self._resolve_request_facts_table(table)
        return self._ready_materialized_cf_keys(table=target) >= _materialized_cf_allowlist(target)

    def _refresh_materialized_cmcd_cols_bg(self) -> None:
        try:
            ready_cols = self._probe_materialized_cmcd_cols()
            with self._pub_fence_lock:
                self._cmcd_materialized_cache = (time.monotonic(), ready_cols)
        finally:
            with self._pub_fence_lock:
                self._cmcd_materialized_refreshing = False

    def ready_materialized_cmcd_cols(self) -> frozenset[str]:
        if isinstance(self._http._transport, httpx.MockTransport):
            return MATERIALIZED_CMCD_COLS if getattr(self, "_enable_cmcd_mat_in_tests", False) else frozenset()
        if os.getenv("PYTEST_CURRENT_TEST") and not getattr(self, "_enable_cmcd_mat_in_tests", False):
            return frozenset()
        lock = getattr(self, "_pub_fence_lock", None)
        if lock is None:
            return frozenset()
        with lock:
            now = time.monotonic()
            if self._cmcd_materialized_cache is not None:
                cached_at, cached_val = self._cmcd_materialized_cache
                ttl = 600.0 if cached_val >= MATERIALIZED_CMCD_COLS else 60.0
                if (now - cached_at) >= ttl and not self._cmcd_materialized_refreshing:
                    self._cmcd_materialized_refreshing = True
                    threading.Thread(
                        target=self._refresh_materialized_cmcd_cols_bg,
                        name="ch-cmcd-mat-swr",
                        daemon=True,
                    ).start()
                return cached_val
            flight = self._cmcd_materialized_flight
            leader = flight is None
            if flight is None:
                flight = self._cmcd_materialized_flight = threading.Event()
        if not leader:
            flight.wait()
            with lock:
                cached = self._cmcd_materialized_cache
            return cached[1] if cached is not None else frozenset()
        ready_cols: frozenset[str] = frozenset()
        try:
            ready_cols = self._probe_materialized_cmcd_cols()
        finally:
            with lock:
                self._cmcd_materialized_cache = (time.monotonic(), ready_cols)
                self._cmcd_materialized_flight = None
            flight.set()
        return ready_cols

    @workload_scope(None)
    def _probe_materialized_cmcd_cols(self) -> frozenset[str]:
        try:
            col_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT name, default_kind FROM system.columns "
                            "WHERE database = currentDatabase() AND table = 'cmcd_projection_facts' "
                            "AND name LIKE '_cmcd_%'"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            present_cols = {
                str(r["name"])
                for r in col_rows
                if isinstance(r, Mapping)
                and str(r.get("name") or "").startswith("_cmcd_")
                and r.get("default_kind") in {"MATERIALIZED", "DEFAULT"}
            }
            mut_rows = (
                self._request(
                    "execute",
                    data={
                        "query": (
                            "SELECT command FROM system.mutations "
                            "WHERE database = currentDatabase() AND table = 'cmcd_projection_facts' "
                            "AND is_done = 0 AND command LIKE '%MATERIALIZE COLUMN%'"
                        ),
                    },
                    settings=None,
                )
                or []
            )
            mutating_cols: set[str] = set()
            for mr in mut_rows:
                cmd = str(mr.get("command") or "") if isinstance(mr, Mapping) else ""
                mutating_cols.update(re.findall(r"\b_cmcd_[A-Za-z0-9_]+\b", cmd))
            return frozenset((present_cols - mutating_cols) & MATERIALIZED_CMCD_COLS)
        except Exception:
            return frozenset()

    @staticmethod
    def _pending_delta_subquery(snapshot: PendingBatchSnapshot, service_cond: str, domain_cond: str) -> str:
        cutoff = snapshot.taken_at.astimezone(UTC) - timedelta(seconds=_PUB_FENCE_DELTA_MARGIN_S)
        cutoff_sql = f"toDateTime64('{cutoff:%Y-%m-%d %H:%M:%S}.{cutoff.microsecond // 1000:03d}', 3, 'UTC')"
        return (
            "SELECT toUUID(batch_id) FROM high_scale_batch_publications "
            f"PREWHERE updated_at >= {cutoff_sql} "
            f"WHERE {service_cond} AND {domain_cond} "
            "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) != 'visible'"
        )

    def _valid_pending_ids(self, snapshot: PendingBatchSnapshot, dom: str) -> tuple[str, ...] | None:
        pending_ids = snapshot.by_domain.get(dom, ())
        if len(pending_ids) > _PUB_FENCE_MAX_IDS or not all(
            isinstance(bid, str) and _PUB_FENCE_ID_RE.fullmatch(bid) for bid in pending_ids
        ):
            return None
        return pending_ids

    def unpublished_batch_clause(self, service_id: str, domain: str, domain_param: str) -> str | None:
        """Return a non-FINAL ``batch_id`` predicate matching non-visible batches for ``domain``."""
        if (
            not service_id
            or not domain
            or self._replicated_profile()
            or (snapshot := self._get_pending_batches(service_id)) is None
            or self._publication_table_replicated()
        ):
            return None
        pending_ids = self._valid_pending_ids(snapshot, domain)
        if pending_ids is None:
            return None
        delta = self._pending_delta_subquery(
            snapshot, "service_id = {service_id:String}", f"domain = {{{domain_param}:String}}"
        )
        if not pending_ids:
            return f"batch_id IN ({delta})"
        quoted = ", ".join(f"toUUID('{bid}')" for bid in pending_ids)
        return f"(batch_id IN ({quoted}) OR batch_id IN ({delta}))"

    def rewrite_publication_fence(self, sql: str, params: dict | None = None, *, rewrite_cf: bool = True) -> str:
        """Swap the positive publication fence for a cached non-visible deny-list plus a since-snapshot delta check."""
        svc_id = (params or {}).get("service_id")
        if (
            isinstance(svc_id, str)
            and svc_id
            and "high_scale_batch_publications" in sql
            and _PUB_FENCE_RE.search(sql)
            and not self._replicated_profile()
            and (snapshot := self._get_pending_batches(svc_id)) is not None
            and not self._publication_table_replicated()
        ):

            def _replace_fence(match: re.Match[str]) -> str:
                where_body = match.group(1) or match.group(2)
                services = list(_PUB_FENCE_SERVICE_RE.finditer(where_body))
                domains = list(_PUB_FENCE_DOMAIN_RE.finditer(where_body))
                if len(services) != 1 or len(domains) != 1:
                    return match.group(0)
                service_ref = services[0].group(1)
                if service_ref != "{service_id:String}":
                    from backend.high_scale._common import clickhouse_string_literal

                    if service_ref != clickhouse_string_literal(svc_id):
                        return match.group(0)
                dom = domains[0].group(1) or (params or {}).get(domains[0].group(2))
                if not isinstance(dom, str) or not dom:
                    return match.group(0)
                pending_ids = self._valid_pending_ids(snapshot, dom)
                if pending_ids is None:
                    return match.group(0)
                delta = self._pending_delta_subquery(snapshot, services[0].group(0), domains[0].group(0))
                if not pending_ids:
                    return f"(batch_id NOT IN ({delta}))"
                # MergeTree can compare the literal before IN converts strings to the column type.
                quoted = ", ".join(f"toUUID('{bid}')" for bid in pending_ids)
                return f"(batch_id NOT IN ({quoted}) AND batch_id NOT IN ({delta}))"

            sql = _PUB_FENCE_RE.sub(_replace_fence, sql)

        upper_sql = sql.lstrip().upper()
        sql_nostr = _SQL_STRING_LIT_RE.sub("''", sql)
        upper_sql_nostr = sql_nostr.lstrip().upper()
        is_fact_query = bool(_REQUEST_FACTS_WORD_RE.search(sql_nostr)) and upper_sql.startswith(
            ("SELECT", "WITH", "/*")
        )
        is_where_fragment = not upper_sql.startswith(
            ("SELECT", "WITH", "/*", "INSERT", "ALTER", "CREATE", "DROP", "OPTIMIZE", "SYSTEM", "TRUNCATE")
        )
        is_console_wrapper = bool(re.match(r"^SELECT\s+\*\s+FROM\s*\(\s*\n", upper_sql_nostr))
        has_star_subquery = bool(
            re.search(r"(?:\bSELECT\s+(?:DISTINCT\s+|ALL\s+)?\*|\.\s*\*)", upper_sql_nostr)
            and (
                upper_sql_nostr.startswith("WITH")
                or re.search(r"\b(?:FROM|JOIN)\s*\(\s*(?:WITH|SELECT)\b", upper_sql_nostr)
            )
        )
        if (
            rewrite_cf
            and not is_console_wrapper
            and not has_star_subquery
            and (is_fact_query or is_where_fragment)
            and "custom_fields[" in sql
            and "SELECT custom_fields FROM" not in sql
            and "SELECT event_timestamp, custom_fields FROM" not in sql
        ):
            target_table = (
                REQUEST_FACTS_V2_TABLE
                if _REQUEST_FACTS_V2_WORD_RE.search(sql_nostr)
                else (request_facts_read_table() if is_where_fragment else REQUEST_FACTS_TABLE)
            )
            overridden_checker = (
                type(self)._has_materialized_cf_columns is not ClickHouseClient._has_materialized_cf_columns
            )
            ready_keys = (
                (_materialized_cf_allowlist(target_table) if self._has_materialized_cf_columns() else frozenset())
                if overridden_checker
                else self._ready_materialized_cf_keys(table=target_table)
            )
            if ready_keys:
                sql = rewrite_materialized_cf_sql(sql, params, ready_keys=ready_keys, table=target_table)
        return sql

    def execute(
        self,
        sql: str,
        params: dict | None = None,
        *,
        settings: Mapping[str, str] | None = None,
        rewrite_cf: bool = True,
    ) -> list[dict]:
        """Run internal SQL. SELECT-like statements return JSON rows; DDL returns [].

        ``settings`` adds allow-listed per-query ClickHouse settings (see ``_QUERY_SETTINGS``).
        """
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("ClickHouse SQL must be nonempty")
        for name, value in (settings or {}).items():
            if name not in _QUERY_SETTINGS:
                raise ValueError(f"ClickHouse query setting {name!r} is not allowed")
            if not isinstance(value, str) or not value:
                raise ValueError(f"ClickHouse query setting {name!r} needs a nonempty string value")
            if name == "schema_inference_mode" and value not in {"default", "union"}:
                raise ValueError("ClickHouse query setting 'schema_inference_mode' must be 'default' or 'union'")
            if name == "optimize_read_in_order" and value not in {"0", "1"}:
                raise ValueError("ClickHouse query setting 'optimize_read_in_order' must be '0' or '1'")
            if name == "ignore_data_skipping_indices" and not re.fullmatch(r"[A-Za-z0-9_]+(?:,[A-Za-z0-9_]+)*", value):
                raise ValueError("ClickHouse query setting 'ignore_data_skipping_indices' contains invalid index names")
            if name == "max_block_size":
                _parse_max_block_size(value)
            if name == "max_execution_time":
                _parse_max_execution_time(value)
            if name == "max_bytes_before_external_group_by":
                _parse_max_bytes_setting(name, value)
            if name == "join_algorithm":
                _validate_join_algorithm(value)
            if name == "max_bytes_before_external_join":
                _validate_max_bytes_before_external_join(value)
        if re.search(r"\{[^{}]+:\s*Identifier\s*\}", sql, re.IGNORECASE):
            raise ValueError("ClickHouse identifier parameters are forbidden")
        sql = self.rewrite_publication_fence(sql, params, rewrite_cf=rewrite_cf)
        sql_bytes = sql.encode("utf-8")
        param_fields: dict[str, str] = {}
        for name, value in (params or {}).items():
            if not isinstance(name, str) or not _PARAM_NAME.fullmatch(name):
                raise ValueError("invalid ClickHouse parameter name")
            param_fields[f"param_{name}"] = _parameter(value)
        if len(sql_bytes) > _MULTIPART_QUERY_LIMIT_BYTES and (
            sum(len(k.encode("utf-8")) + len(v.encode("utf-8")) + 2 for k, v in param_fields.items())
            <= _URL_PARAMS_LIMIT_BYTES
        ):
            return self._request(
                "execute",
                sql=sql,
                content=sql_bytes,
                headers={"Content-Type": "text/plain; charset=utf-8"},
                query_params=param_fields,
                settings=settings,
            )
        form = {"query": sql, **param_fields}
        return self._request("execute", data=form, settings=settings)

    def _invalidate_empty_stale_batches(self, table: str, batch_ids: set[str]) -> None:
        if not batch_ids or table not in CLICKHOUSE_HIGH_SCALE_TABLES or table == "high_scale_batch_publications":
            return
        removed_any = False
        with self._stale_batch_lock:
            stale_keys = [item for item in self._empty_stale_batches if item[2] in batch_ids]
            for item in stale_keys:
                self._empty_stale_batches.pop(item, None)
                removed_any = True
            if table == REQUEST_FACTS_TABLE:
                frozen_keys = [item for item in self._frozen_v1_empty_batches if item[2] in batch_ids]
                for item in frozen_keys:
                    self._frozen_v1_empty_batches.pop(item, None)
                    removed_any = True
        if removed_any:
            with self._pub_fence_lock:
                self._pub_fence_cache.clear()
                self._pub_fence_raw_non_visible.clear()
                self._pub_fence_raw_updated_at.clear()
                self._pub_fence_full_reconcile_at.clear()
                self._pub_fence_probe_overflow.clear()
                self._pub_fence_refresh_due.clear()
                self._pub_fence_retry_after.clear()
                self._pub_fence_failures.clear()

    def insert_rowbinary(
        self,
        table: str,
        columns: list[str],
        body: bytes,
        rows_written: int,
        *,
        batch_ids: set[str] | None = None,
        compressed: bool = False,
    ) -> int | None:
        """Insert a pre-encoded ClickHouse RowBinary batch without automatic retry."""
        validate_insert_target(table, columns)
        if rows_written <= 0 or not body:
            return None
        headers: dict[str, str] | None = None
        if compressed:
            headers = {"Content-Encoding": "zstd"}
        elif (zstd_body := _compress_insert_zstd(body)) is not None:
            body = zstd_body
            headers = {"Content-Encoding": "zstd"}
        quoted_columns = ", ".join(f"`{c}`" for c in columns)
        sql = f"INSERT INTO `{table}` ({quoted_columns}) FORMAT RowBinary"
        if batch_ids:
            self._invalidate_empty_stale_batches(table, batch_ids)
        written_out: list[int | None] = []
        self._request(
            "insert",
            sql=sql,
            content=body,
            headers=headers,
            rows_written=rows_written,
            written_rows_out=written_out,
            async_insert=_use_derived_async_insert(table),
        )
        return written_out[0] if written_out else None

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> int | None:
        """Insert a caller-bounded batch synchronously, without any automatic retry."""
        validate_insert_target(table, columns)
        if any(len(row) != len(columns) for row in rows):
            raise ValueError("ClickHouse row width does not match columns")
        if not rows:
            return None
        is_mock = "MockTransport" in type(self._http._transport).__name__
        use_rowbinary = (
            not is_mock
            and os.getenv("CLICKHOUSE_INSERT_FORMAT", "auto").strip().lower() != "json"
            and can_encode_rowbinary(table, columns)
        )
        use_async_insert = _use_derived_async_insert(table)
        batch_ids: set[str] | None = None
        if table in CLICKHOUSE_HIGH_SCALE_TABLES and table != "high_scale_batch_publications" and "batch_id" in columns:
            b_idx = columns.index("batch_id")
            batch_ids = {str(r[b_idx]) for r in rows}
        headers: dict[str, str] | None = None
        if use_rowbinary:
            try:
                content = encode_rowbinary(table, columns, rows)
            except (ValueError, TypeError, UnicodeError):
                use_rowbinary = False
            else:
                if (zstd_body := _compress_insert_zstd(content)) is not None:
                    content = zstd_body
                    headers = {"Content-Encoding": "zstd"}
                quoted_columns = ", ".join(f"`{c}`" for c in columns)
                sql = f"INSERT INTO `{table}` ({quoted_columns}) FORMAT RowBinary"
                if batch_ids:
                    self._invalidate_empty_stale_batches(table, batch_ids)
                written_out: list[int | None] = []
                self._request(
                    "insert",
                    sql=sql,
                    content=content,
                    headers=headers,
                    rows_written=len(rows),
                    written_rows_out=written_out,
                    async_insert=use_async_insert,
                )
                return written_out[0] if written_out else None
        try:
            chunks: list[bytes] = []
            for row in rows:
                encoded_row = None
                for i, v in enumerate(row):
                    if isinstance(v, (datetime, date)):
                        if encoded_row is None:
                            encoded_row = list(row)
                        encoded_row[i] = _json_value(v)
                    elif (
                        isinstance(v, (bytes, bytearray, memoryview, set, frozenset))
                        or (isinstance(v, float) and not math.isfinite(v))
                        or (isinstance(v, int) and not -(2**63) <= v < 2**64)
                    ):
                        raise ValueError("invalid ClickHouse insert value")
                chunks.append(
                    _fast_to_json(encoded_row if encoded_row is not None else row, fallback=_json_value) + b"\n"
                )
            content = b"".join(chunks)
        except (ValueError, TypeError, UnicodeError):
            raise ValueError("invalid ClickHouse insert value") from None
        if not is_mock and (zstd_body := _compress_insert_zstd(content)) is not None:
            content = zstd_body
            headers = {"Content-Encoding": "zstd"}
        quoted_columns = ", ".join(f"`{c}`" for c in columns)
        sql = f"INSERT INTO `{table}` ({quoted_columns}) FORMAT JSONCompactEachRow"
        if batch_ids:
            self._invalidate_empty_stale_batches(table, batch_ids)
        written_out = []
        self._request(
            "insert",
            sql=sql,
            content=content,
            headers=headers,
            rows_written=len(rows),
            written_rows_out=written_out,
            async_insert=use_async_insert,
        )
        return written_out[0] if written_out else None

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        """Synchronously remove a failed high-scale batch before a retry."""
        if table not in CLICKHOUSE_HIGH_SCALE_TABLES:
            raise ValueError("ClickHouse table is not internally allowlisted")
        if table in {"request_aggregates", "request_aggregates_v2"}:
            from backend.high_scale.hourly_rollup import mark_batch_hours_dirty

            mark_batch_hours_dirty(self, table, batch_id)
        elif table in {"request_facts", "request_facts_v2"}:
            from backend.high_scale.insights.settled_rollup import mark_insight_batch_hours_dirty

            mark_insight_batch_hours_dirty(self, table, batch_id)
        elif table == SESSION_GAP_BUCKETS_TABLE:
            from backend.high_scale.session_settled_rollup import mark_session_batch_buckets_dirty

            mark_session_batch_buckets_dirty(self, table, batch_id)
        elif table == "network_minute_dimensions":
            from backend.high_scale.network_hourly_rollup import mark_network_batch_hours_dirty

            mark_network_batch_hours_dirty(self, table, batch_id)
        elif table in {"performance_minute_dimensions", "performance_minute_dimensions_v2"}:
            from backend.high_scale.performance_hourly_rollup import mark_perf_batch_hours_dirty

            mark_perf_batch_hours_dirty(self, table, batch_id)
        elif table == "origin_minute_dimensions":
            from backend.high_scale.origin_hourly_rollup import mark_origin_batch_hours_dirty

            mark_origin_batch_hours_dirty(self, table, batch_id)
        elif table == "cmcd_session_minute":
            from backend.high_scale.cmcd_session_hourly_rollup import mark_cmcd_session_batch_hours_dirty

            mark_cmcd_session_batch_hours_dirty(self, table, batch_id)
        failure: ClickHouseError | None = None
        targets = (table, *_batch_derived_tables(table))
        for target in targets:
            try:
                self._delete_batch_from(target, batch_id)
            except ClickHouseError as exc:
                # ClickHouse still finishes a delete that timed out here; the other tables need theirs too.
                failure = failure or exc
        notify_batch_deleted(targets, batch_id)
        if failure is not None:
            raise failure

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str) -> None:
        """Clear what an earlier attempt at a batch left in the tables its views fill, before it is inserted again.

        A cleanup can be cut off between tables, and a second copy there would count twice.
        """
        for target in _batch_derived_tables(table):
            where = "service_id={service_id:String} AND batch_id={batch_id:UUID}"
            if self.execute(
                f"SELECT 1 AS found FROM `{target}` WHERE {where} LIMIT 1",
                {"service_id": service_id, "batch_id": batch_id},
            ):
                self._delete_batch_from(target, batch_id)
                notify_batch_deleted(target, batch_id)

    def _delete_batch_from(self, target: str, batch_id: str) -> None:
        self.execute(
            f"ALTER TABLE `{target}` DELETE WHERE batch_id={{batch_id:UUID}} SETTINGS mutations_sync=2",
            {"batch_id": batch_id},
        )

    def health(self) -> dict:
        """Exercise authenticated database access; unavailable is an explicit exception."""
        started = time.perf_counter()
        self._request("health", data={"query": "SELECT 1 AS ok"})
        return {"ok": True, "duration_ms": (time.perf_counter() - started) * 1000}

    def storage_health(self) -> dict:
        """Cheap authenticated probe; no fact scan or readiness proof."""
        rows = self._request(
            "observe",
            data={"query": "SELECT free_space, total_space FROM system.disks WHERE name = 'default'"},
        )
        if len(rows) != 1:
            raise ValueError("ClickHouse default disk missing")
        free, total = int(rows[0]["free_space"]), int(rows[0]["total_space"])
        if not 0 <= free <= total or total <= 0:
            raise ValueError("ClickHouse disk capacity invalid")
        return {"up": 1, "disk_free": free, "disk_total": total}

    def close(self) -> None:
        """Stop admission immediately; the last active request closes its own pool."""
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            if not self._active:
                self._close_http()

    def _close_http(self) -> None:
        try:
            self._http.close()
        except httpx.HTTPError:
            raise ClickHouseError("close error", query_id=uuid4().hex) from None

    def _drop_refused_setting(self, response: httpx.Response, query: dict[str, str]) -> bool:
        """Remove from ``query`` the optional setting this server refused, and remember it; False if none was."""
        code = response.headers.get("X-ClickHouse-Exception-Code", "0")
        if "workload" in query and code in _SETTING_REFUSED_CODES and "workload" in response.text:
            self._workload_refused = True
            del query["workload"]
            return True
        if (
            response.status_code == 500
            and query.get("enable_analyzer") == "0"
            and (code == "452" or "enable_analyzer" in response.text)
        ):
            self._analyzer_mandatory = True
            del query["enable_analyzer"]
            return True
        return False

    def _request(
        self,
        operation: str,
        *,
        data: dict | None = None,
        sql: str | None = None,
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
        rows_written: int = 0,
        settings: Mapping[str, str] | None = None,
        query_params: Mapping[str, str] | None = None,
        written_rows_out: list[int | None] | None = None,
        async_insert: bool = False,
    ) -> list[dict]:
        started = time.perf_counter()
        query_id = uuid4().hex
        registry_id = -1
        acquired = False
        active = False
        stats: dict[str, Any] = {
            **current_clickhouse_scope(),
            "admission_wait_ms": None,
            "network_ms": None,
            "decode_ms": None,
            "server_cpu_ms": None,
            "server_elapsed_ms": None,
            "server_elapsed_source": None,
            "timing_kind": "client_operation_wall",
            "operation": operation,
            "query_id": query_id,
            "outcome": "error",
            "status_code": None,
            "ch_code": None,
            "rows_read": 0,
            "bytes_read": 0,
            "rows_written": 0,
            "response_bytes": 0,
        }
        try:
            if operation in {"execute", "insert"}:
                try:
                    # No client/connection handle: shared HTTP pools cannot be
                    # safely interrupted. Avoid SQL values in the monitor too.
                    if operation == "execute":
                        raw_sql = str((data or {}).get("query") or sql or "").strip()
                        monitor_sql = _redact_ddl_secrets(raw_sql) or "ClickHouse execute"
                    else:
                        raw_sql = (sql or "").strip()
                        monitor_sql = _redact_ddl_secrets(raw_sql) or "ClickHouse insert"
                    registry_id = query_registry.register(
                        "ClickHouse",
                        monitor_sql,
                        service_id=stats["service_id"],
                        con=None,
                    )
                except Exception:
                    logger.debug("_request: query_registry.register failed (ignored)", exc_info=True)
            with self._state_lock:
                if self._closed:
                    raise ClickHouseError("client closed", query_id=query_id)
            admission_started = time.perf_counter()
            try:
                acquired = self._slots.acquire(timeout=self._settings.pool_timeout_s)
            finally:
                stats["admission_wait_ms"] = (time.perf_counter() - admission_started) * 1000
            if not acquired:
                raise ClickHouseError("pool acquisition timeout", query_id=query_id)
            with self._state_lock:
                if self._closed:
                    raise ClickHouseError("client closed", query_id=query_id)
                self._active += 1
                active = True
            timeout = self._settings.insert_timeout_s if operation == "insert" else self._settings.query_timeout_s
            http_timeout = float(timeout)
            workload = current_workload() or self.default_workload
            raw_max_threads = os.getenv("CLICKHOUSE_QUERY_MAX_THREADS", "2")
            default_max_threads = (
                _background_max_threads(raw_max_threads) if workload == BACKGROUND_WORKLOAD else raw_max_threads
            )
            query = {
                "database": self._settings.database,
                "query_id": query_id,
                "max_execution_time": str(timeout),
                "timeout_overflow_mode": "throw",
                "timeout_before_checking_execution_speed": "0",
                "wait_end_of_query": "1",
                "default_format": "JSON",
                "output_format_json_quote_64bit_integers": "0",
                "max_memory_usage": os.getenv("CLICKHOUSE_QUERY_MAX_MEMORY_BYTES", "1073741824"),
                "max_threads": default_max_threads,
                "memory_overcommit_ratio_denominator": "0",
                "memory_overcommit_ratio_denominator_for_user": "0",
                "max_bytes_before_external_group_by": os.getenv(
                    "CLICKHOUSE_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", "134217728"
                ),
                "max_bytes_before_external_sort": os.getenv("CLICKHOUSE_MAX_BYTES_BEFORE_EXTERNAL_SORT", "134217728"),
            }
            if not self._workload_refused:
                query["workload"] = workload
            if query_params:
                query.update(query_params)
            if settings:
                query.update(settings)
                raw_max_exec = settings.get("max_execution_time")
                if isinstance(raw_max_exec, str) and _DECIMAL_SETTING_RE.fullmatch(raw_max_exec):
                    parsed_max_exec = float(raw_max_exec)
                    if math.isfinite(parsed_max_exec) and parsed_max_exec > 0:
                        http_timeout = max(http_timeout, min(parsed_max_exec + 5.0, _MAX_QUERY_EXECUTION_TIME_S))
                if (
                    "additional_table_filters" in settings
                    and " IN (SELECT " in str(settings["additional_table_filters"])
                    and "MockTransport" not in type(self._http._transport).__name__
                    and not getattr(self, "_analyzer_mandatory", False)
                ):
                    query.setdefault("enable_analyzer", "0")
            if operation == "insert":
                is_mock = "MockTransport" in type(self._http._transport).__name__
                query.update(
                    {
                        "query": sql or "",
                        "async_insert": "0",
                        "date_time_input_format": "best_effort",
                        "max_memory_usage": os.getenv("CLICKHOUSE_INSERT_MAX_MEMORY_BYTES", "536870912"),
                        "max_threads": "2" if is_mock else os.getenv("CLICKHOUSE_INSERT_MAX_THREADS", "1"),
                        "max_insert_threads": "1" if is_mock else os.getenv("CLICKHOUSE_INSERT_THREADS", "1"),
                        "max_block_size": "2048" if is_mock else os.getenv("CLICKHOUSE_INSERT_MAX_BLOCK_SIZE", "65536"),
                    }
                )
                if async_insert:
                    query.update(_DERIVED_ASYNC_INSERT_SETTINGS)
            network_started = time.perf_counter()
            try:
                while True:
                    response = self._http.post(
                        "/",
                        params=query,
                        # ClickHouse parses POST query parameters as multipart forms,
                        # not URL-encoded SQL bodies. Keep values out of URLs/logs.
                        files={key: (None, value) for key, value in data.items()} if data else None,
                        content=content,
                        headers=headers,
                        timeout=httpx.Timeout(
                            http_timeout, connect=self._settings.connect_timeout_s, pool=self._settings.pool_timeout_s
                        ),
                    )
                    if not self._drop_refused_setting(response, query):
                        break
            finally:
                stats["network_ms"] = (time.perf_counter() - network_started) * 1000
            stats["status_code"] = response.status_code
            stats["response_bytes"] = len(response.content)
            if not response.is_success or response.headers.get("X-ClickHouse-Exception-Code", "0") != "0":
                ch_code: int | None = None
                raw_ch_code = response.headers.get("X-ClickHouse-Exception-Code")
                if raw_ch_code:
                    try:
                        parsed_ch_code = int(raw_ch_code.strip())
                        if parsed_ch_code != 0:
                            ch_code = parsed_ch_code
                    except ValueError:
                        pass
                if ch_code is None:
                    if m_ch_code := re.search(r"\bCode:\s*(\d+)\b", response.text):
                        ch_code = int(m_ch_code.group(1))
                stats["ch_code"] = ch_code
                raise ClickHouseError(
                    "server error", query_id=query_id, status_code=response.status_code, ch_code=ch_code
                )
            decode_started = time.perf_counter()
            try:
                result = []
                if response.content and not response.content.isspace():
                    payload = (
                        json_compat.loads(response.content)
                        if type(response) is httpx.Response and "json" not in response.__dict__
                        else response.json()
                    )
                    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                        raise ValueError("invalid response shape")
                    result = payload["data"]
                    if not all(isinstance(row, dict) for row in result):
                        raise ValueError("invalid row shape")
                    summary = payload.get("statistics") or {}
                    if isinstance(summary, dict):
                        stats["rows_read"] = _safe_count(summary.get("rows_read"))
                        stats["bytes_read"] = _safe_count(summary.get("bytes_read"))
                        stats["server_elapsed_ms"] = _server_elapsed_ms(summary.get("elapsed"))
                        if stats["server_elapsed_ms"] is not None:
                            stats["server_elapsed_source"] = "statistics.elapsed"
                elif (data and _READ_QUERY_RE.match(data["query"])) or (
                    content is not None and sql and _READ_QUERY_RE.match(sql)
                ):
                    raise ValueError("missing query response")
                if operation == "health" and result != [{"ok": 1}]:
                    raise ValueError("invalid health response")
            finally:
                stats["decode_ms"] = (time.perf_counter() - decode_started) * 1000
            summary_header = response.headers.get("X-ClickHouse-Summary")
            if summary_header:
                # Statistics are observational: malformed metadata cannot break a write.
                try:
                    summary = json_compat.loads(summary_header)
                    stats["rows_read"] = _safe_count(summary.get("read_rows"))
                    stats["bytes_read"] = _safe_count(summary.get("read_bytes"))
                    if written_rows_out is not None and isinstance(summary, Mapping):
                        written_rows_out.append(_parse_written_rows(summary))
                except (ValueError, AttributeError):
                    pass
            stats.update(outcome="success", rows_written=rows_written)
            return result
        except ClickHouseError as exc:
            if "timeout" in exc.reason:
                stats["outcome"] = "timeout"
            raise
        except httpx.TimeoutException:
            stats["outcome"] = "timeout"
            raise ClickHouseError("timeout", query_id=query_id) from None
        except httpx.HTTPError:
            raise ClickHouseError("transport error", query_id=query_id) from None
        except (ValueError, UnicodeError):
            raise ClickHouseError("invalid response", query_id=query_id, status_code=stats["status_code"]) from None
        finally:
            try:
                if active:
                    with self._state_lock:
                        self._active -= 1
                        if self._closed and not self._active:
                            self._close_http()
            finally:
                if acquired:
                    self._slots.release()
                stats["duration_ms"] = (time.perf_counter() - started) * 1000
                stats["client_elapsed_ms"] = stats["duration_ms"]
                if operation == "execute" and data and "query" in data:
                    try:
                        redacted_sql = _redact_ddl_secrets(data["query"].strip())
                        dur_ms = round(stats["duration_ms"], 2)
                        track_query(
                            {
                                "sql": redacted_sql,
                                "time_ms": dur_ms,
                                "engine": "ClickHouse",
                                "clickhouse": {
                                    key: stats[key]
                                    for key in (
                                        "query_id",
                                        "request_id",
                                        "page_load_id",
                                        "service_id",
                                        "component",
                                        "section",
                                        "section_id",
                                        "parent_section_id",
                                        "source",
                                        "outcome",
                                        "admission_wait_ms",
                                        "network_ms",
                                        "decode_ms",
                                        "client_elapsed_ms",
                                        "server_cpu_ms",
                                        "server_elapsed_ms",
                                        "server_elapsed_source",
                                        "timing_kind",
                                    )
                                },
                            }
                        )
                        from backend.utils.telemetry import record_telemetry_query

                        record_telemetry_query(
                            "clickhouse",
                            redacted_sql,
                            dur_ms,
                            service_id=stats["service_id"],
                            request_id=stats["request_id"],
                            allow_active_service_fallback=False,
                        )
                    except Exception:
                        logger.debug("_request: query tracking failed (ignored)", exc_info=True)
                try:
                    _record_operation(**stats)
                except Exception:
                    logger.debug("_request: _record_operation failed (ignored)", exc_info=True)
                try:
                    record_operation(stats)
                except Exception:
                    logger.debug("_request: record_operation failed (ignored)", exc_info=True)
                try:
                    query_registry.deregister(
                        registry_id,
                        error=None if stats["outcome"] == "success" else RuntimeError(stats["outcome"]),
                    )
                except Exception:
                    logger.debug("_request: query_registry.deregister failed (ignored)", exc_info=True)


_client: ClickHouseClient | None = None
_client_lock = threading.Lock()


def get_clickhouse_client() -> ClickHouseClient | None:
    """Lazy process singleton; disabled means no client and no socket."""
    global _client
    with _client_lock:
        settings = config.load_clickhouse_config()
        if settings is None:
            return None
        if _client is None:
            new_client = ClickHouseClient(settings)
            _client = new_client
            setattr(sys.modules[__name__], "_client", new_client)
        return _client


def close_clickhouse_client() -> None:
    global _client
    with _client_lock:
        client, _client = _client, None
        setattr(sys.modules[__name__], "_client", None)
    if client is not None:
        client.close()


def _require_client(client: ClickHouseClient | None) -> ClickHouseClient:
    result = client if client is not None else get_clickhouse_client()
    if result is None:
        raise RuntimeError("ClickHouse prototype disabled")
    return result


@cache
def _instrument(name: str, kind: str, unit: str = "") -> Any:
    meter = get_meter()
    create = meter.create_histogram if kind == "histogram" else meter.create_counter
    return create(f"app.clickhouse_{name}", unit=unit)


def record_operation(stats: dict) -> None:
    if stats["operation"] not in {"execute", "insert"}:
        return
    try:
        insert = stats["operation"] == "insert"
        _instrument("insert_duration_ms" if insert else "query_duration_ms", "histogram", "ms").record(
            stats["duration_ms"], {"outcome": stats["outcome"]}
        )
        for phase in ("admission_wait_ms", "network_ms", "decode_ms", "server_elapsed_ms"):
            value = stats.get(phase)
            if value is not None:
                _instrument(phase, "histogram", "ms").record(
                    value, {"operation": stats["operation"], "outcome": stats["outcome"]}
                )
        if not insert:
            _instrument("queries_total", "counter").add(1, {"outcome": stats["outcome"]})
        elif stats["outcome"] == "success":
            # Physical acknowledged rows, including identical retry copies.
            _instrument("rows_inserted_total", "counter").add(stats["rows_written"])
        _instrument("bytes_read", "counter", "By").add(stats["bytes_read"])
    except Exception:
        logger.debug("record_operation: _instrument failed (ignored)", exc_info=True)


def record_publication(outcome: str) -> None:
    try:
        _instrument("publications_total", "counter").add(1, {"outcome": outcome})
    except Exception:
        logger.debug("record_publication: _instrument failed (ignored)", exc_info=True)


class FosArtifacts:
    """Bucket/prefix confinement and bounded hash-verified I/O, through existing telemetry."""

    def __init__(self, source: dict, *, client: Any = None):
        self.service_id = source["service_id"]
        self.bucket = source["bucket"]
        if not self.bucket:
            raise ValueError("configured Fastly Object Storage bucket required")
        root = (source.get("prefix") or "").strip("/")
        tenant = hashlib.sha256(self.service_id.encode()).hexdigest()
        self.prefix = f"{root + '/' if root else ''}clickhouse-prototype/{tenant}/"
        self.client = client if client is not None else _get_fos_client(source)

    def _key(self, artifact: Artifact) -> str:
        uri = urlsplit(artifact.artifact_uri)
        if uri.scheme != "s3" or uri.netloc != self.bucket or uri.query or uri.fragment:
            raise ValueError("artifact bucket must match configured Fastly Object Storage bucket")
        key = uri.path.lstrip("/")
        expected = f"{self.prefix}{artifact.dataset_id}/{artifact.content_hash}.parquet"
        if key != expected or artifact.service_id != self.service_id:
            raise ValueError("artifact outside service prototype prefix")
        return key

    def put(self, dataset: Dataset, rows: tuple, *, max_bytes: int = MAX_ARTIFACT_BYTES) -> Artifact:
        table_rows = [dict(zip(PAYLOAD_COLUMNS, (*row[:2], utc(row[2]), *row[3:]), strict=True)) for row in rows]
        table = pa.Table.from_pylist(table_rows, schema=ARTIFACT_SCHEMA)
        sink = pa.BufferOutputStream()
        pq.write_table(table, sink, compression="zstd", row_group_size=MAX_BATCH_ROWS, version="2.6")
        payload = sink.getvalue().to_pybytes()
        if len(payload) > max_bytes:
            raise ValueError("artifact exceeds byte limit")
        content_hash = hashlib.sha256(payload).hexdigest()
        artifact = Artifact(
            dataset.service_id,
            dataset.dataset_id,
            build_batch_id(dataset.service_id, dataset.dataset_id, content_hash),
            f"s3://{self.bucket}/{self.prefix}{dataset.dataset_id}/{content_hash}.parquet",
            content_hash,
            digest_rows(rows),
            len(payload),
            rows[0][1],
            len(rows),
        )
        key = self._key(artifact)
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=payload,
                IfNoneMatch="*",
                ContentType="application/vnd.apache.parquet",
                Metadata={"sha256": content_hash, "expires-at": dataset.expires_at.isoformat()},
            )
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise RuntimeError("Fastly Object Storage artifact PUT failed") from None
            # A content-addressed retry may encounter an already-present object.
            # It is success only if its bytes and metadata are exactly correct.
            self.load(artifact)
        head = self.client.head_object(Bucket=self.bucket, Key=key)
        if head["ContentLength"] != artifact.byte_size or head.get("Metadata", {}).get("sha256") != content_hash:
            raise ValueError("artifact HEAD verification failed")
        logger.info("clickhouse.artifact", operation="put", rows=len(rows), bytes=artifact.byte_size)
        return artifact

    def load(self, artifact: Artifact) -> DurableBatch:
        if not 1 <= artifact.byte_size <= MAX_ARTIFACT_BYTES or not 1 <= artifact.row_count <= MAX_BATCH_ROWS:
            raise ValueError("artifact exceeds bounds")
        key = self._key(artifact)
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        body = response["Body"]
        try:
            if response["ContentLength"] != artifact.byte_size:
                raise ValueError("artifact size mismatch")
            payload = body.read(MAX_ARTIFACT_BYTES + 1)
        finally:
            body.close()
        if len(payload) != artifact.byte_size or hashlib.sha256(payload).hexdigest() != artifact.content_hash:
            raise ValueError("artifact hash mismatch")
        parquet = pq.ParquetFile(pa.BufferReader(payload))
        if (
            parquet.metadata.num_rows != artifact.row_count
            or parquet.schema_arrow != ARTIFACT_SCHEMA
            or sum(parquet.metadata.row_group(i).total_byte_size for i in range(parquet.metadata.num_row_groups))
            > MAX_ARTIFACT_BYTES
        ):
            raise ValueError("artifact decoded schema or size mismatch")
        rows = tuple(canonical_row(row) for batch in parquet.iter_batches(batch_size=1000) for row in batch.to_pylist())
        if digest_rows(rows) != artifact.canonical_digest:
            raise ValueError("artifact canonical hash mismatch")
        logger.info("clickhouse.artifact", operation="get", rows=len(rows), bytes=artifact.byte_size)
        return DurableBatch(artifact, rows)
