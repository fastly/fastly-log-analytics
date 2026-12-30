"""Chunked backfill and per-(service_id, hour) parity audit for ``request_facts_v2``.

Dry run by default:

    uv run python -m backend.high_scale.request_facts_v2_migration --days 29
    uv run python -m backend.high_scale.request_facts_v2_migration --days 29 --apply
    uv run python -m backend.high_scale.request_facts_v2_migration --days 29 --verify
"""

from __future__ import annotations

import argparse
import inspect
import json
import re
import string
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol, cast
from uuid import UUID

from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import REQUEST_TIMESTAMP_SQL, clickhouse_string_literal
from backend.repositories.insights.shaping import NEW_PROBES
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour, iso_z, parse_iso_utc

SOURCE_TABLE = "request_facts"
TARGET_TABLE = "request_facts_v2"
# Stay inside the 30-day TTL on both request_facts and request_facts_v2.
MAX_BACKFILL_AGE_DAYS = 29
# Keep each INSERT ... SELECT under ClickHouse's 512 MiB default insert memory cap (~4.4 KiB/row live peak).
MAX_INSERT_CHUNK_ROWS = 100_000
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

ChunkSize = Literal["hour", "day"]
MigrationMode = Literal["dry-run", "apply", "verify"]
MismatchKind = Literal["missing_in_v2", "extra_in_v2", "value_mismatch"]

DROPPED_V1_COLUMNS: frozenset[str] = frozenset({"publication_state", "_cf_ts_ms"})

_CF_LC_TO_STRING: tuple[str, ...] = (
    "_cf_cid",
    "_cf_edge_sid",
    "_cf_prid",
    "_cf_waf_blocked_rules",
    "_cf_waf_logged_rules",
    "_cf_waf_sig",
)
_CF_KEEP_STRING: tuple[str, ...] = (
    "_cf_digest",
    "_cf_rid",
    "_cf_span_id",
    "_cf_trace_id",
    "_cf_waf_req_id",
)
_CF_KEEP_LC: tuple[str, ...] = (
    "_cf__bot_name",
    "_cf_backend",
    "_cf_c_speed",
    "_cf_c_type",
    "_cf_cache",
    "_cf_cc_flags",
    "_cf_city",
    "_cf_content_type",
    "_cf_edge_cookie_compliance",
    "_cf_edge_score_reason",
    "_cf_fastly_error",
    "_cf_host",
    "_cf_io_input_format",
    "_cf_io_output_format",
    "_cf_ja3",
    "_cf_ja4",
    "_cf_method",
    "_cf_ngwaf_bot",
    "_cf_ngwaf_bot_category",
    "_cf_ngwaf_wellknown_bot",
    "_cf_oip",
    "_cf_p_desc",
    "_cf_p_type",
    "_cf_pop",
    "_cf_proto",
    "_cf_protocol",
    "_cf_referer",
    "_cf_region",
    "_cf_resp_header_content_encoding",
    "_cf_resp_vary",
    "_cf_server_region",
    "_cf_tls",
    "_cf_tls_cipher",
    "_cf_tls_ciphers_sha",
    "_cf_tls_version",
    "_cf_transport",
    "_cf_ua",
)
_CF_UINT32_DEFAULT_ZERO: tuple[str, ...] = ("_cf__fla_insight_capture_v1",)
_CF_BOOL_DEFAULT_ZERO: tuple[str, ...] = ("_cf__fla_encoding_captured_v1",)
_CF_NULLABLE_UINT8: tuple[str, ...] = ("_cf_oretries",)
_CF_NULLABLE_UINT16: tuple[str, ...] = ("_cf_ost", "_cf_status", "_cf_waf_resp")
_CF_NULLABLE_UINT32: tuple[str, ...] = (
    "_cf_asn",
    "_cf_conn_requests",
    "_cf_data_segs_out",
    "_cf_hits",
    "_cf_metro",
    "_cf_oconnect_ms",
    "_cf_req_header_bytes",
    "_cf_rtt_min",
    "_cf_rtt_var",
    "_cf_tcp_rtt",
    "_cf_vcl_generation",
    "_cf_waf_ms",
)
_CF_NULLABLE_UINT64: tuple[str, ...] = (
    "_cf_bytes",
    "_cf_delivery_rate",
    "_cf_elapsed",
    "_cf_obytes",
    "_cf_ottfb",
    "_cf_ottlb",
    "_cf_req_bytes",
    "_cf_resp_bytes",
    "_cf_retrans",
)
_CF_NULLABLE_INT64: tuple[str, ...] = ("_cf_edge_score_exec_us", "_cf_edge_score_rtt_us")
_CF_NULLABLE_BOOL: tuple[str, ...] = (
    "_cf_ddos_detected",
    "_cf_edge",
    "_cf_ipv6",
    "_cf_is_bot",
    "_cf_is_ipv6",
    "_cf_is_shield",
    "_cf_is_ssl",
    "_cf_req_is_range",
    "_cf_waf",
)
_CF_NULLABLE_FLOAT64: tuple[str, ...] = (
    "_cf_age",
    "_cf_edge_score",
    "_cf_edge_score_l1",
    "_cf_edge_score_l2",
    "_cf_lat",
    "_cf_lon",
    "_cf_ploss",
    "_cf_sample_prob",
    "_cf_ttfb",
    "_cf_ttl",
)

# Match query.py's fallback so legacy rows with ts_ms only in custom_fields also recover sub-second precision.
_V1_EVENT_TIMESTAMP_SQL = REQUEST_TIMESTAMP_SQL.replace(
    "custom_fields['ts_ms']", "if(`_cf_ts_ms` != '', `_cf_ts_ms`, custom_fields['ts_ms'])"
)


def _cf_src_expr(col: str) -> str:
    raw_key = col.removeprefix("_cf_")
    return f"if(`{col}` != '', `{col}`, custom_fields['{raw_key}'])"


def _bool_expr(expr: str, *, nullable: bool) -> str:
    if nullable:
        return (
            f"multiIf(lower({expr}) IN ('true', '1', 't', 'yes'), CAST(1, 'Nullable(UInt8)'), "
            f"lower({expr}) IN ('false', '0', 'f', 'no'), CAST(0, 'Nullable(UInt8)'), "
            "CAST(NULL, 'Nullable(UInt8)'))"
        )
    return f"multiIf(lower({expr}) IN ('true', '1', 't', 'yes'), toUInt8(1), toUInt8(0))"


URL_IS_PROBE_COLUMN = "url_is_probe"
_ASCII_LOWER_TRANS = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)
_URL_IS_PROBE_NEEDLES_LOWER: tuple[str, ...] = tuple(p.translate(_ASCII_LOWER_TRANS) for p in NEW_PROBES)


def is_url_probe(url: str) -> int:
    """Return 1 iff ``url`` contains any ``NEW_PROBES`` substring (ASCII case-insensitive)."""
    folded = url.translate(_ASCII_LOWER_TRANS)
    return 1 if any(needle in folded for needle in _URL_IS_PROBE_NEEDLES_LOWER) else 0


def _build_url_is_probe_expr_sql(needles: Sequence[str] | None = None) -> str:
    items = NEW_PROBES if needles is None else needles
    needles_sql = "[" + ", ".join(clickhouse_string_literal(p) for p in items) + "]"
    return f"toUInt8(multiSearchAnyCaseInsensitive(url, {needles_sql}))"


URL_IS_PROBE_EXPR_SQL = _build_url_is_probe_expr_sql()
URL_IS_PROBE_ADD_COLUMN_SQL = (
    f"ALTER TABLE {TARGET_TABLE} ADD COLUMN IF NOT EXISTS {URL_IS_PROBE_COLUMN} UInt8 DEFAULT 0 CODEC(ZSTD(1))"
)
URL_IS_PROBE_MODIFY_COLUMN_SQL = (
    f"ALTER TABLE {TARGET_TABLE} MODIFY COLUMN {URL_IS_PROBE_COLUMN} UInt8 DEFAULT 0 CODEC(ZSTD(1))"
)


def _column_specs() -> tuple[tuple[str, str, str], ...]:
    """Return ``(column_name, v1_select_expr, hash_kind)`` in schema column order."""
    specs: list[tuple[str, str, str]] = [
        ("service_id", "service_id", "string"),
        ("event_id", "event_id", "uuid"),
        ("event_timestamp", _V1_EVENT_TIMESTAMP_SQL, "timestamp_ms"),
        ("ingest_timestamp", "ingest_timestamp", "timestamp_ms"),
        ("source_object_key", "source_object_key", "string"),
        ("source_object_version", "source_object_version", "string"),
        ("line_ordinal", "line_ordinal", "direct"),
        ("transform_version", "transform_version", "string"),
        ("batch_id", "batch_id", "uuid"),
        ("country", "country", "string"),
        # IPv4 literals are normalized to IPv4-mapped IPv6 (e.g. '1.2.3.4' -> '::ffff:1.2.3.4') by toIPv6OrNull.
        ("client_ip", "toIPv6OrNull(client_ip)", "nullable_ipv6"),
        ("url", "url", "string"),
        ("url_is_probe", URL_IS_PROBE_EXPR_SQL, "direct"),
        ("custom_fields", "custom_fields", "map"),
        ("cmcd", "cmcd", "map"),
        ("capture_v1", "capture_v1", "direct"),
    ]
    cf_map: dict[str, tuple[str, str]] = {}
    for col in _CF_LC_TO_STRING:
        cf_map[col] = (f"toString({_cf_src_expr(col)})", "string")
    for col in _CF_KEEP_STRING:
        cf_map[col] = (_cf_src_expr(col), "string")
    for col in _CF_KEEP_LC:
        cf_map[col] = (_cf_src_expr(col), "string")
    for col in _CF_UINT32_DEFAULT_ZERO:
        cf_map[col] = (f"ifNull(toUInt32OrNull({_cf_src_expr(col)}), toUInt32(0))", "direct")
    for col in _CF_BOOL_DEFAULT_ZERO:
        cf_map[col] = (_bool_expr(_cf_src_expr(col), nullable=False), "direct")
    for col in _CF_NULLABLE_UINT8:
        cf_map[col] = (f"toUInt8OrNull({_cf_src_expr(col)})", "nullable_uint8")
    for col in _CF_NULLABLE_UINT16:
        cf_map[col] = (f"toUInt16OrNull({_cf_src_expr(col)})", "nullable_uint16")
    for col in _CF_NULLABLE_UINT32:
        cf_map[col] = (f"toUInt32OrNull({_cf_src_expr(col)})", "nullable_uint32")
    for col in _CF_NULLABLE_UINT64:
        cf_map[col] = (f"toUInt64OrNull({_cf_src_expr(col)})", "nullable_uint64")
    for col in _CF_NULLABLE_INT64:
        cf_map[col] = (f"toInt64OrNull({_cf_src_expr(col)})", "nullable_int64")
    for col in _CF_NULLABLE_BOOL:
        cf_map[col] = (_bool_expr(_cf_src_expr(col), nullable=True), "nullable_uint8")
    for col in _CF_NULLABLE_FLOAT64:
        cf_map[col] = (f"toFloat64OrNull({_cf_src_expr(col)})", "nullable_float64")
    for col in sorted(cf_map):
        expr, kind = cf_map[col]
        specs.append((col, expr, kind))
    return tuple(specs)


_COLUMN_SPECS = _column_specs()
REQUEST_FACTS_V2_COLUMNS: tuple[str, ...] = tuple(name for name, _, _ in _COLUMN_SPECS)


def _column_types() -> dict[str, str]:
    types: dict[str, str] = {
        "service_id": "LowCardinality(String)",
        "event_id": "UUID",
        "event_timestamp": "DateTime64(3, 'UTC')",
        "ingest_timestamp": "DateTime64(3, 'UTC')",
        "source_object_key": "LowCardinality(String)",
        "source_object_version": "LowCardinality(String)",
        "line_ordinal": "UInt64",
        "transform_version": "LowCardinality(String)",
        "batch_id": "UUID",
        "country": "LowCardinality(String)",
        "client_ip": "Nullable(IPv6)",
        "url": "String",
        "url_is_probe": "UInt8",
        "custom_fields": "Map(String, String)",
        "cmcd": "Map(String, String)",
        "capture_v1": "UInt32",
    }
    for group, ch_type in (
        (_CF_LC_TO_STRING, "String"),
        (_CF_KEEP_STRING, "String"),
        (_CF_KEEP_LC, "LowCardinality(String)"),
        (_CF_UINT32_DEFAULT_ZERO, "UInt32"),
        (_CF_BOOL_DEFAULT_ZERO, "UInt8"),
        (_CF_NULLABLE_UINT8, "Nullable(UInt8)"),
        (_CF_NULLABLE_UINT16, "Nullable(UInt16)"),
        (_CF_NULLABLE_UINT32, "Nullable(UInt32)"),
        (_CF_NULLABLE_UINT64, "Nullable(UInt64)"),
        (_CF_NULLABLE_INT64, "Nullable(Int64)"),
        (_CF_NULLABLE_BOOL, "Nullable(UInt8)"),
        (_CF_NULLABLE_FLOAT64, "Nullable(Float64)"),
    ):
        for col in group:
            types[col] = ch_type
    return {name: types[name] for name in REQUEST_FACTS_V2_COLUMNS}


REQUEST_FACTS_V2_COLUMN_TYPES: dict[str, str] = _column_types()
_TARGET_COLUMNS_SQL = ", ".join(f"`{name}`" if name.startswith("_cf_") else name for name in REQUEST_FACTS_V2_COLUMNS)
_INSERT_SELECT_SQL = ", ".join(expr for _, expr, _ in _COLUMN_SPECS)

_ZERO_SENTINELS: dict[str, str] = {
    "nullable_uint8": "toUInt8(0)",
    "nullable_uint16": "toUInt16(0)",
    "nullable_uint32": "toUInt32(0)",
    "nullable_uint64": "toUInt64(0)",
    "nullable_int64": "toInt64(0)",
    "nullable_float64": "toFloat64(0.0)",
    "nullable_ipv6": "toIPv6('::')",
}


def _hash_arg(expr: str, kind: str) -> str:
    if kind == "string":
        return f"toString({expr})"
    if kind == "uuid":
        return f"toString({expr})"
    if kind == "timestamp_ms":
        return f"toUnixTimestamp64Milli({expr})"
    if kind == "map":
        return f"arraySort(mapKeys({expr})), arrayMap(k -> {expr}[k], arraySort(mapKeys({expr})))"
    if kind in _ZERO_SENTINELS:
        return f"isNull({expr}), ifNull({expr}, {_ZERO_SENTINELS[kind]})"
    return expr


def _build_row_hash_sql(*, normalized_v1: bool) -> str:
    args: list[str] = []
    for name, v1_expr, kind in _COLUMN_SPECS:
        expr = v1_expr if normalized_v1 else (f"`{name}`" if name.startswith("_cf_") else name)
        args.append(_hash_arg(expr, kind))
    return f"groupBitXor(sipHash64({', '.join(args)}))"


_V1_ROW_HASH_SQL = _build_row_hash_sql(normalized_v1=True)
_V2_ROW_HASH_SQL = _build_row_hash_sql(normalized_v1=False)

_URL_IS_PROBE_EXPR_RES = (
    re.compile(r"^toUInt8\(\s*multiSearchAnyCaseInsensitive\(\s*`?url`?\s*,\s*\[(.*)\]\s*\)\s*\)$", re.DOTALL),
    re.compile(
        r"^CAST\(\s*multiSearchAnyCaseInsensitive\(\s*`?url`?\s*,\s*\[(.*)\]\s*\)\s*,\s*'UInt8'\s*\)$",
        re.DOTALL,
    ),
    re.compile(
        r"^CAST\(\s*multiSearchAnyCaseInsensitive\(\s*`?url`?\s*,\s*\[(.*)\]\s*\)\s+AS\s+UInt8\s*\)$",
        re.DOTALL,
    ),
)
_SQL_SIMPLE_ESCAPES: dict[str, str] = {"\\": "\\", "'": "'", "n": "\n", "r": "\r", "t": "\t", "0": "\0"}


def _parse_sql_string_list(raw: str) -> frozenset[str] | None:
    literals: list[str] = []
    i = 0
    n = len(raw)
    while i < n:
        while i < n and raw[i].isspace():
            i += 1
        if i >= n:
            break
        if raw[i] != "'":
            return None
        i += 1
        chars: list[str] = []
        closed = False
        while i < n:
            ch = raw[i]
            if ch == "\\":
                i += 1
                if i >= n or raw[i] not in _SQL_SIMPLE_ESCAPES:
                    return None
                chars.append(_SQL_SIMPLE_ESCAPES[raw[i]])
                i += 1
                continue
            if ch == "'":
                closed = True
                i += 1
                break
            chars.append(ch)
            i += 1
        if not closed:
            return None
        literals.append("".join(chars))
        while i < n and raw[i].isspace():
            i += 1
        if i < n:
            if raw[i] != ",":
                return None
            i += 1
            while i < n and raw[i].isspace():
                i += 1
            if i >= n:
                return None
    return frozenset(literals)


def url_is_probe_expr_covers_needles(default_expr: str, needles: Sequence[str] | None = None) -> bool:
    """Return True iff ``default_expr`` evaluates ``multiSearchAnyCaseInsensitive(url, [...])`` covering ``needles``."""
    stripped = default_expr.strip()
    inner: str | None = None
    for pattern in _URL_IS_PROBE_EXPR_RES:
        match = pattern.fullmatch(stripped)
        if match is not None:
            inner = match.group(1)
            break
    if inner is None:
        return False
    parsed = _parse_sql_string_list(inner)
    if parsed is None:
        return False
    expected = NEW_PROBES if needles is None else needles
    return all(needle in parsed for needle in expected)


def url_is_probe_column_ready(client: _MigrationClient, *, table: str = TARGET_TABLE) -> bool:
    """Return True when ``request_facts_v2.url_is_probe`` is ready for prefiltering with no in-flight mutation."""
    if table != TARGET_TABLE:
        return False
    try:
        rows = client.execute(
            "SELECT type, default_kind, default_expression FROM system.columns "
            f"WHERE database = currentDatabase() AND table = '{TARGET_TABLE}' AND name = '{URL_IS_PROBE_COLUMN}'"
        )
        if len(rows) != 1:
            return False
        row = rows[0]
        if str(row.get("type") or "") != "UInt8":
            return False
        default_kind = str(row.get("default_kind") or "")
        default_expr = str(row.get("default_expression") or "").strip()
        is_default_zero = default_kind == "DEFAULT" and default_expr == "0"
        is_covering_mat = default_kind == "MATERIALIZED" and url_is_probe_expr_covers_needles(default_expr)
        if not (is_default_zero or is_covering_mat):
            return False
        mut_rows = client.execute(
            "SELECT count() AS pending FROM system.mutations "
            f"WHERE database = currentDatabase() AND table = '{TARGET_TABLE}' "
            f"AND is_done = 0 AND command LIKE '%{URL_IS_PROBE_COLUMN}%'"
        )
        return len(mut_rows) == 1 and _require_uint(mut_rows[0], "pending") == 0
    except Exception:
        return False


def ensure_url_is_probe_column(client: _MigrationClient) -> bool:
    """Ensure ``request_facts_v2.url_is_probe`` is ``UInt8 DEFAULT 0``.

    Returns True when an ``ALTER TABLE`` statement was executed, False when already up to date
    or when ``request_facts_v2`` does not exist yet. Converting from ``MATERIALIZED`` preserves
    existing stored values on disk without rewriting parts.
    """
    rows = client.execute(
        "SELECT name, type, default_kind, default_expression FROM system.columns "
        f"WHERE database = currentDatabase() AND table = '{TARGET_TABLE}' "
        f"AND name IN ('url', '{URL_IS_PROBE_COLUMN}')"
    )
    by_name = {str(r["name"]): r for r in rows if r.get("name")}
    if "url" not in by_name:
        return False
    if URL_IS_PROBE_COLUMN not in by_name:
        client.execute(URL_IS_PROBE_ADD_COLUMN_SQL)
        return True
    col = by_name[URL_IS_PROBE_COLUMN]
    col_type = str(col.get("type") or "")
    default_kind = str(col.get("default_kind") or "")
    default_expr = str(col.get("default_expression") or "").strip()
    if col_type == "UInt8" and default_kind == "DEFAULT" and default_expr == "0":
        return False
    if col_type == "UInt8" and default_kind == "MATERIALIZED":
        client.execute(URL_IS_PROBE_MODIFY_COLUMN_SQL)
        return True
    raise ValueError(
        f"existing {TARGET_TABLE}.{URL_IS_PROBE_COLUMN} has incompatible definition: "
        f"type={col_type!r} default_kind={default_kind!r} default_expression={default_expr!r}"
    )


PROJ_PROBES_NAME = "proj_probes"
PROJ_PROBES_BODY_SQL = (
    "SELECT service_id, event_timestamp, batch_id, client_ip, url, url_is_probe, "
    "`_cf_sample_prob`, `_cf_status` "
    "WHERE url_is_probe = 1 "
    "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
)
PROJ_PROBES_ADD_SQL = (
    f"ALTER TABLE {TARGET_TABLE} ADD PROJECTION IF NOT EXISTS {PROJ_PROBES_NAME} ({PROJ_PROBES_BODY_SQL})"
)
PROJ_PROBES_MATERIALIZE_SQL = (
    f"ALTER TABLE {TARGET_TABLE} MATERIALIZE PROJECTION {PROJ_PROBES_NAME} SETTINGS mutations_sync = 0"
)


def ensure_proj_probes_projection(client: _MigrationClient) -> bool:
    """Add and asynchronously materialize ``request_facts_v2.proj_probes`` once ``url_is_probe`` exists.

    Returns True when the projection was added and materialization scheduled, False when already
    present or when ``request_facts_v2.url_is_probe`` does not exist yet.
    """
    col_rows = client.execute(
        "SELECT name FROM system.columns "
        f"WHERE database = currentDatabase() AND table = '{TARGET_TABLE}' AND name = '{URL_IS_PROBE_COLUMN}'"
    )
    if not col_rows:
        return False
    proj_rows = client.execute(
        "SELECT name FROM system.projections "
        f"WHERE database = currentDatabase() AND table = '{TARGET_TABLE}' AND name = '{PROJ_PROBES_NAME}'"
    )
    if any(str(row.get("name") or "") == PROJ_PROBES_NAME for row in proj_rows):
        return False
    client.execute(PROJ_PROBES_ADD_SQL)
    client.execute(PROJ_PROBES_MATERIALIZE_SQL)
    return True


class _MigrationClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class ResolvedWindow:
    window_start: datetime
    window_end: datetime
    ttl_clamped: bool
    skipped_ttl_hours: int


@dataclass(frozen=True)
class BucketStats:
    service_id: str
    hour: datetime
    row_count: int
    batch_count: int
    row_hash_xor: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "service_id": self.service_id,
            "hour": iso_z(self.hour),
            "row_count": self.row_count,
            "batch_count": self.batch_count,
            "row_hash_xor": str(self.row_hash_xor),
        }


@dataclass(frozen=True)
class BucketMismatch:
    service_id: str
    hour: datetime
    kind: MismatchKind
    diff_fields: tuple[str, ...]
    source: BucketStats | None
    v2: BucketStats | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "service_id": self.service_id,
            "hour": iso_z(self.hour),
            "kind": self.kind,
            "diff_fields": list(self.diff_fields),
            "source": self.source.to_dict() if self.source is not None else None,
            "v2": self.v2.to_dict() if self.v2 is not None else None,
        }


@dataclass(frozen=True)
class ChunkReport:
    chunk_start: datetime
    chunk_end: datetime
    source_rows: int
    source_batches: int
    skipped_existing_batches: int
    skipped_existing_rows: int
    candidate_batches: int
    candidate_rows: int
    applied: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_start": iso_z(self.chunk_start),
            "chunk_end": iso_z(self.chunk_end),
            "source_rows": self.source_rows,
            "source_batches": self.source_batches,
            "skipped_existing_batches": self.skipped_existing_batches,
            "skipped_existing_rows": self.skipped_existing_rows,
            "candidate_batches": self.candidate_batches,
            "candidate_rows": self.candidate_rows,
            "applied": self.applied,
        }


@dataclass(frozen=True)
class ParityReport:
    window_start: datetime
    window_end: datetime
    service_id: str | None
    chunk_size: ChunkSize
    ttl_clamped: bool
    skipped_ttl_hours: int
    buckets_checked: int
    source_rows: int
    v2_rows: int
    source_batches: int
    v2_batches: int
    mismatches: tuple[BucketMismatch, ...]

    @property
    def ok(self) -> bool:
        return not self.mismatches

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "window_start": iso_z(self.window_start),
            "window_end": iso_z(self.window_end),
            "service_id": self.service_id,
            "chunk_size": self.chunk_size,
            "ttl_clamped": self.ttl_clamped,
            "skipped_ttl_hours": self.skipped_ttl_hours,
            "buckets_checked": self.buckets_checked,
            "source_rows": self.source_rows,
            "v2_rows": self.v2_rows,
            "source_batches": self.source_batches,
            "v2_batches": self.v2_batches,
            "mismatch_count": len(self.mismatches),
            "mismatches": [m.to_dict() for m in self.mismatches],
        }


@dataclass(frozen=True)
class MigrationReport:
    mode: MigrationMode
    window_start: datetime
    window_end: datetime
    service_id: str | None
    chunk_size: ChunkSize
    ttl_clamped: bool
    skipped_ttl_hours: int
    chunks: tuple[ChunkReport, ...]
    parity: ParityReport | None

    @property
    def ok(self) -> bool:
        return self.parity is None or self.parity.ok

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "ok": self.ok,
            "window_start": iso_z(self.window_start),
            "window_end": iso_z(self.window_end),
            "service_id": self.service_id,
            "chunk_size": self.chunk_size,
            "ttl_clamped": self.ttl_clamped,
            "skipped_ttl_hours": self.skipped_ttl_hours,
            "source_rows": sum(c.source_rows for c in self.chunks),
            "skipped_existing_batches": sum(c.skipped_existing_batches for c in self.chunks),
            "skipped_existing_rows": sum(c.skipped_existing_rows for c in self.chunks),
            "candidate_batches": sum(c.candidate_batches for c in self.chunks),
            "candidate_rows": sum(c.candidate_rows for c in self.chunks),
            "applied_chunks": sum(1 for c in self.chunks if c.applied),
            "chunks": [c.to_dict() for c in self.chunks],
            "parity": self.parity.to_dict() if self.parity is not None else None,
        }


def _now_utc(now: datetime | None) -> datetime:
    return ensure_utc(now or datetime.now(UTC))


def _validate_service_id(service_id: str | None) -> str | None:
    if service_id is None:
        return None
    if not _SERVICE_ID_RE.fullmatch(service_id):
        raise ValueError(f"invalid service_id: {service_id!r}")
    return service_id


def _validate_chunk_size(chunk_size: str) -> ChunkSize:
    if chunk_size == "hour":
        return "hour"
    if chunk_size == "day":
        return "day"
    raise ValueError(f"chunk_size must be 'hour' or 'day', got {chunk_size!r}")


def resolve_window(
    *,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
) -> ResolvedWindow:
    """Resolve and clamp a migration/audit window inside the 29-day TTL bound."""
    if days <= 0:
        raise ValueError("days must be positive")
    current = _now_utc(now)
    ttl_floor = floor_utc_hour(current - timedelta(days=MAX_BACKFILL_AGE_DAYS))
    effective_end = ceil_utc_hour(end) if end is not None else floor_utc_hour(current)
    requested_start = (
        floor_utc_hour(start) if start is not None else floor_utc_hour(effective_end - timedelta(days=days))
    )
    if effective_end <= requested_start:
        raise ValueError("window end must be after window start")
    if effective_end <= ttl_floor:
        raise ValueError(f"requested window ends before the {MAX_BACKFILL_AGE_DAYS}-day TTL bound ({iso_z(ttl_floor)})")
    if requested_start < ttl_floor:
        skipped = int((ttl_floor - requested_start).total_seconds() // 3600)
        return ResolvedWindow(
            window_start=ttl_floor, window_end=effective_end, ttl_clamped=True, skipped_ttl_hours=skipped
        )
    return ResolvedWindow(
        window_start=requested_start, window_end=effective_end, ttl_clamped=False, skipped_ttl_hours=0
    )


def iter_chunks(window_start: datetime, window_end: datetime, chunk_size: ChunkSize) -> list[tuple[datetime, datetime]]:
    """Split ``[window_start, window_end)`` into UTC hour or day-aligned chunks."""
    start = ensure_utc(window_start)
    end = ensure_utc(window_end)
    chunks: list[tuple[datetime, datetime]] = []
    cursor = start
    while cursor < end:
        if chunk_size == "hour":
            nxt = min(cursor + timedelta(hours=1), end)
        else:
            next_midnight = datetime(cursor.year, cursor.month, cursor.day, tzinfo=UTC) + timedelta(days=1)
            nxt = min(next_midnight, end)
        chunks.append((cursor, nxt))
        cursor = nxt
    return chunks


def _range_params(chunk_start: datetime, chunk_end: datetime, service_id: str | None) -> dict[str, Any]:
    params: dict[str, Any] = {"chunk_start": chunk_start, "chunk_end": chunk_end}
    if service_id is not None:
        params["service_id"] = service_id
    return params


def _where_clause(service_id: str | None) -> str:
    clauses = [
        "event_timestamp >= {chunk_start:DateTime64(3, 'UTC')}",
        "event_timestamp < {chunk_end:DateTime64(3, 'UTC')}",
    ]
    if service_id is not None:
        clauses.append("service_id = {service_id:String}")
    return " AND ".join(clauses)


def _require_uint(row: dict[str, Any], key: str) -> int:
    if key not in row or row[key] is None or isinstance(row[key], bool):
        raise ValueError(f"missing or invalid integer column {key!r} in ClickHouse response")
    raw = row[key]
    if isinstance(raw, int):
        val = raw
    elif isinstance(raw, str) and raw.isdigit():
        val = int(raw)
    else:
        raise ValueError(f"invalid unsigned integer value for {key!r}: {raw!r}")
    if val < 0:
        raise ValueError(f"negative unsigned integer value for {key!r}: {val}")
    return val


def _require_hour(row: dict[str, Any]) -> datetime:
    if "hour" not in row or row["hour"] is None:
        raise ValueError("missing 'hour' column in ClickHouse response")
    raw = row["hour"]
    if isinstance(raw, datetime):
        return floor_utc_hour(raw)
    parsed = parse_iso_utc(str(raw))
    if parsed is None:
        raise ValueError(f"invalid 'hour' value in ClickHouse response: {raw!r}")
    return floor_utc_hour(parsed)


def _execute_raw(
    client: _MigrationClient,
    sql: str,
    params: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    exec_fn: Any = client.execute
    sig_params = inspect.signature(exec_fn).parameters
    if "rewrite_cf" in sig_params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig_params.values()):
        return cast(list[dict[str, Any]], exec_fn(sql, params, rewrite_cf=False))
    return cast(list[dict[str, Any]], exec_fn(sql, params))


def _inspect_chunk(
    client: _MigrationClient,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> tuple[int, int, int, int]:
    where = _where_clause(service_id)
    sql = (
        "SELECT "
        "count() AS source_rows, "
        "uniqExact(src.batch_id) AS source_batches, "
        "countIf(coalesce(existing.present, 0) = 1) AS skipped_existing_rows, "
        "uniqExactIf(src.batch_id, coalesce(existing.present, 0) = 1) AS skipped_existing_batches "
        "FROM ("
        f"SELECT batch_id FROM {SOURCE_TABLE} WHERE {where}"
        ") AS src "
        "LEFT ANY JOIN ("
        f"SELECT DISTINCT batch_id, toUInt8(1) AS present FROM {TARGET_TABLE} WHERE {where}"
        ") AS existing ON src.batch_id = existing.batch_id"
    )
    rows = _execute_raw(client, sql, _range_params(chunk_start, chunk_end, service_id))
    if len(rows) != 1:
        raise ValueError(f"expected 1 inspect row for chunk {iso_z(chunk_start)}, got {len(rows)}")
    row = rows[0]
    return (
        _require_uint(row, "source_rows"),
        _require_uint(row, "source_batches"),
        _require_uint(row, "skipped_existing_batches"),
        _require_uint(row, "skipped_existing_rows"),
    )


def _list_missing_batches(
    client: _MigrationClient,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> list[tuple[str, int]]:
    where = _where_clause(service_id)
    sql = (
        "SELECT toString(src.batch_id) AS batch_id, src.row_count AS row_count "
        "FROM ("
        f"SELECT batch_id, count() AS row_count FROM {SOURCE_TABLE} WHERE {where} GROUP BY batch_id"
        ") AS src "
        "LEFT ANY JOIN ("
        f"SELECT DISTINCT batch_id, toUInt8(1) AS present FROM {TARGET_TABLE} WHERE {where}"
        ") AS existing ON src.batch_id = existing.batch_id "
        "WHERE coalesce(existing.present, 0) = 0 "
        "ORDER BY row_count DESC, batch_id ASC"
    )
    rows = _execute_raw(client, sql, _range_params(chunk_start, chunk_end, service_id))
    batches: list[tuple[str, int]] = []
    for row in rows:
        raw_bid = row.get("batch_id")
        if raw_bid is None:
            raise ValueError("missing 'batch_id' column in ClickHouse response")
        canonical_bid = str(UUID(str(raw_bid)))
        row_count = _require_uint(row, "row_count")
        if row_count > 0:
            batches.append((canonical_bid, row_count))
    return batches


def _pack_batch_chunks(
    batches: Sequence[tuple[str, int]],
    max_rows: int = MAX_INSERT_CHUNK_ROWS,
) -> list[list[str]]:
    if max_rows <= 0:
        raise ValueError("max_rows must be positive")
    ordered = sorted(
        ((bid, count) for bid, count in batches if count > 0),
        key=lambda item: (-item[1], item[0]),
    )
    chunks: list[list[str]] = []
    bins: list[tuple[list[str], int]] = []
    for bid, count in ordered:
        if count > max_rows:
            # Keep oversized single batches isolated so retries remain idempotent per batch_id.
            chunks.append([bid])
            continue
        placed = False
        for idx, (bin_bids, bin_rows) in enumerate(bins):
            if bin_rows + count <= max_rows:
                bin_bids.append(bid)
                bins[idx] = (bin_bids, bin_rows + count)
                placed = True
                break
        if not placed:
            bins.append(([bid], count))
    chunks.extend(bin_bids for bin_bids, _ in bins)
    return chunks


def _insert_chunk(
    client: _MigrationClient,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
    batch_ids: Sequence[str],
) -> None:
    if not batch_ids:
        return
    canonical_ids = [str(UUID(bid)) for bid in batch_ids]
    if len(canonical_ids) == 1:
        batch_pred = f"batch_id = toUUID('{canonical_ids[0]}')"
    else:
        uuid_list = ", ".join(f"toUUID('{bid}')" for bid in canonical_ids)
        batch_pred = f"batch_id IN ({uuid_list})"
    where = _where_clause(service_id)
    sql = (
        f"INSERT INTO {TARGET_TABLE} ({_TARGET_COLUMNS_SQL}) "
        f"SELECT {_INSERT_SELECT_SQL} "
        f"FROM {SOURCE_TABLE} "
        f"WHERE {where} AND {batch_pred} "
        "AND batch_id NOT IN ("
        f"SELECT DISTINCT batch_id FROM {TARGET_TABLE} WHERE {where} AND {batch_pred}"
        ")"
    )
    _execute_raw(client, sql, _range_params(chunk_start, chunk_end, service_id))


def _fetch_bucket_stats(
    client: _MigrationClient,
    table: str,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> dict[tuple[str, datetime], BucketStats]:
    where = _where_clause(service_id)
    hash_sql = _V1_ROW_HASH_SQL if table == SOURCE_TABLE else _V2_ROW_HASH_SQL
    sql = (
        "SELECT "
        "service_id, "
        "toStartOfHour(event_timestamp) AS hour, "
        "count() AS row_count, "
        "uniqExact(batch_id) AS batch_count, "
        f"{hash_sql} AS row_hash_xor "
        f"FROM {table} "
        f"WHERE {where} "
        "GROUP BY service_id, hour"
    )
    rows = _execute_raw(client, sql, _range_params(chunk_start, chunk_end, service_id))
    buckets: dict[tuple[str, datetime], BucketStats] = {}
    for row in rows:
        if "service_id" not in row or row["service_id"] is None:
            raise ValueError("missing 'service_id' column in ClickHouse response")
        sid = str(row["service_id"])
        hour = _require_hour(row)
        key = (sid, hour)
        if key in buckets:
            raise ValueError(f"duplicate parity bucket returned for ({sid!r}, {iso_z(hour)}) from {table}")
        buckets[key] = BucketStats(
            service_id=sid,
            hour=hour,
            row_count=_require_uint(row, "row_count"),
            batch_count=_require_uint(row, "batch_count"),
            row_hash_xor=_require_uint(row, "row_hash_xor"),
        )
    return buckets


def _compare_bucket(src: BucketStats | None, dst: BucketStats | None) -> BucketMismatch | None:
    if src is not None and dst is None:
        return BucketMismatch(
            service_id=src.service_id,
            hour=src.hour,
            kind="missing_in_v2",
            diff_fields=("bucket_present",),
            source=src,
            v2=None,
        )
    if src is None and dst is not None:
        return BucketMismatch(
            service_id=dst.service_id,
            hour=dst.hour,
            kind="extra_in_v2",
            diff_fields=("bucket_present",),
            source=None,
            v2=dst,
        )
    if src is None or dst is None:
        raise RuntimeError("_compare_bucket called with missing source and destination buckets")
    diffs: list[str] = []
    if src.row_count != dst.row_count:
        diffs.append("row_count")
    if src.batch_count != dst.batch_count:
        diffs.append("batch_count")
    if src.row_hash_xor != dst.row_hash_xor:
        diffs.append("row_hash_xor")
    if not diffs:
        return None
    return BucketMismatch(
        service_id=src.service_id,
        hour=src.hour,
        kind="value_mismatch",
        diff_fields=tuple(diffs),
        source=src,
        v2=dst,
    )


def verify_parity(
    client: _MigrationClient,
    *,
    service_id: str | None = None,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
    chunk_size: ChunkSize = "hour",
) -> ParityReport:
    """Compare ``request_facts`` (normalized) and ``request_facts_v2`` per ``(service_id, hour)``."""
    sid = _validate_service_id(service_id)
    validated_chunk_size = _validate_chunk_size(chunk_size)
    window = resolve_window(days=days, start=start, end=end, now=now)

    mismatches: list[BucketMismatch] = []
    buckets_checked = 0
    source_rows = 0
    v2_rows = 0
    source_batches = 0
    v2_batches = 0

    for chunk_start, chunk_end in iter_chunks(window.window_start, window.window_end, validated_chunk_size):
        src_buckets = _fetch_bucket_stats(client, SOURCE_TABLE, chunk_start, chunk_end, sid)
        dst_buckets = _fetch_bucket_stats(client, TARGET_TABLE, chunk_start, chunk_end, sid)
        for key in sorted(set(src_buckets) | set(dst_buckets)):
            buckets_checked += 1
            src = src_buckets.get(key)
            dst = dst_buckets.get(key)
            if src is not None:
                source_rows += src.row_count
                source_batches += src.batch_count
            if dst is not None:
                v2_rows += dst.row_count
                v2_batches += dst.batch_count
            mismatch = _compare_bucket(src, dst)
            if mismatch is not None:
                mismatches.append(mismatch)

    return ParityReport(
        window_start=window.window_start,
        window_end=window.window_end,
        service_id=sid,
        chunk_size=validated_chunk_size,
        ttl_clamped=window.ttl_clamped,
        skipped_ttl_hours=window.skipped_ttl_hours,
        buckets_checked=buckets_checked,
        source_rows=source_rows,
        v2_rows=v2_rows,
        source_batches=source_batches,
        v2_batches=v2_batches,
        mismatches=tuple(mismatches),
    )


def backfill_request_facts_v2(
    client: _MigrationClient,
    *,
    service_id: str | None = None,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
    chunk_size: ChunkSize = "hour",
    apply: bool = False,
    verify: bool = True,
) -> MigrationReport:
    """Inspect (dry-run by default) or backfill missing ``batch_id``s into ``request_facts_v2``."""
    sid = _validate_service_id(service_id)
    validated_chunk_size = _validate_chunk_size(chunk_size)
    window = resolve_window(days=days, start=start, end=end, now=now)

    chunk_reports: list[ChunkReport] = []
    for chunk_start, chunk_end in iter_chunks(window.window_start, window.window_end, validated_chunk_size):
        source_rows, source_batches, skipped_batches, skipped_rows = _inspect_chunk(client, chunk_start, chunk_end, sid)
        candidate_batches = max(0, source_batches - skipped_batches)
        candidate_rows = max(0, source_rows - skipped_rows)
        applied = False
        if apply and candidate_rows > 0:
            missing_batches = _list_missing_batches(client, chunk_start, chunk_end, sid)
            for batch_chunk in _pack_batch_chunks(missing_batches, max_rows=MAX_INSERT_CHUNK_ROWS):
                _insert_chunk(client, chunk_start, chunk_end, sid, batch_chunk)
                applied = True
        chunk_reports.append(
            ChunkReport(
                chunk_start=chunk_start,
                chunk_end=chunk_end,
                source_rows=source_rows,
                source_batches=source_batches,
                skipped_existing_batches=skipped_batches,
                skipped_existing_rows=skipped_rows,
                candidate_batches=candidate_batches,
                candidate_rows=candidate_rows,
                applied=applied,
            )
        )

    parity: ParityReport | None = None
    if apply and verify:
        parity = verify_parity(
            client,
            service_id=sid,
            start=window.window_start,
            end=window.window_end,
            now=now or window.window_end,
            chunk_size=validated_chunk_size,
        )

    return MigrationReport(
        mode="apply" if apply else "dry-run",
        window_start=window.window_start,
        window_end=window.window_end,
        service_id=sid,
        chunk_size=validated_chunk_size,
        ttl_clamped=window.ttl_clamped,
        skipped_ttl_hours=window.skipped_ttl_hours,
        chunks=tuple(chunk_reports),
        parity=parity,
    )


def _parse_utc_arg(value: str) -> datetime:
    parsed = parse_iso_utc(value)
    if parsed is None:
        raise argparse.ArgumentTypeError(f"invalid ISO-8601 UTC timestamp: {value!r}")
    return parsed


def _format_report(report: MigrationReport, *, as_json: bool) -> str:
    if as_json:
        return json.dumps(report.to_dict(), sort_keys=True) + "\n"
    svc = report.service_id or "*"
    ttl_note = f" ttl_clamped=true skipped_ttl_hours={report.skipped_ttl_hours}" if report.ttl_clamped else ""
    lines: list[str] = []
    if report.mode != "verify":
        source_rows = sum(c.source_rows for c in report.chunks)
        skipped_batches = sum(c.skipped_existing_batches for c in report.chunks)
        skipped_rows = sum(c.skipped_existing_rows for c in report.chunks)
        candidate_batches = sum(c.candidate_batches for c in report.chunks)
        candidate_rows = sum(c.candidate_rows for c in report.chunks)
        applied_chunks = sum(1 for c in report.chunks if c.applied)
        lines.append(
            f"request_facts_v2_migration ({report.mode}) service={svc} "
            f"window={iso_z(report.window_start)}..{iso_z(report.window_end)} "
            f"chunk_size={report.chunk_size} chunks={len(report.chunks)} applied_chunks={applied_chunks} "
            f"source_rows={source_rows} skipped_batches={skipped_batches} skipped_rows={skipped_rows} "
            f"candidate_batches={candidate_batches} candidate_rows={candidate_rows}{ttl_note}"
        )
    if report.parity is not None:
        p = report.parity
        lines.append(
            f"request_facts_v2_parity service={svc} "
            f"window={iso_z(p.window_start)}..{iso_z(p.window_end)} "
            f"buckets_checked={p.buckets_checked} source_rows={p.source_rows} v2_rows={p.v2_rows} "
            f"source_batches={p.source_batches} v2_batches={p.v2_batches} "
            f"mismatches={len(p.mismatches)} ok={str(p.ok).lower()}{ttl_note if report.mode == 'verify' else ''}"
        )
        for mismatch in p.mismatches:
            lines.append(json.dumps(mismatch.to_dict(), sort_keys=True))
    return "\n".join(lines) + "\n"


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill and verify parity for request_facts_v2.")
    parser.add_argument("--service-id", default=None, help="Optional single service_id to scope backfill/parity.")
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_AGE_DAYS)
    parser.add_argument("--start", type=_parse_utc_arg, default=None, help="Window start (ISO-8601 UTC).")
    parser.add_argument("--end", type=_parse_utc_arg, default=None, help="Window end (ISO-8601 UTC, exclusive).")
    parser.add_argument("--chunk-size", choices=("hour", "day"), default="hour")
    parser.add_argument("--json", action="store_true", help="Emit JSON report output.")
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run", action="store_true", help="Inspect candidate chunks without writing (default)."
    )
    mode_group.add_argument("--apply", action="store_true", help="Insert missing batch_ids and verify parity.")
    mode_group.add_argument("--verify", action="store_true", help="Run per-(service_id, hour) parity audit only.")
    args = parser.parse_args(argv)

    _validate_service_id(args.service_id)
    now = _now_utc(None)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1

    if args.verify:
        parity = verify_parity(
            client,
            service_id=args.service_id,
            days=args.days,
            start=args.start,
            end=args.end,
            now=now,
            chunk_size=args.chunk_size,
        )
        report = MigrationReport(
            mode="verify",
            window_start=parity.window_start,
            window_end=parity.window_end,
            service_id=parity.service_id,
            chunk_size=parity.chunk_size,
            ttl_clamped=parity.ttl_clamped,
            skipped_ttl_hours=parity.skipped_ttl_hours,
            chunks=(),
            parity=parity,
        )
    else:
        report = backfill_request_facts_v2(
            client,
            service_id=args.service_id,
            days=args.days,
            start=args.start,
            end=args.end,
            now=now,
            chunk_size=args.chunk_size,
            apply=args.apply,
        )

    sys.stdout.write(_format_report(report, as_json=args.json))
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
