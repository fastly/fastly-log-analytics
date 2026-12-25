"""ClickHouse RowBinary encoders for high-scale insert tables."""

from __future__ import annotations

import math
import struct
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.utils.date_utils import ensure_utc, parse_iso_utc

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_PUB_STATE = {"pending": 1, "visible": 2}
_ASSET_KIND = {"large": 1, "low_ttl": 2}
_PACK_B = struct.Struct("<B").pack
_PACK_b = struct.Struct("<b").pack
_PACK_i = struct.Struct("<i").pack
_PACK_I = struct.Struct("<I").pack
_PACK_Q = struct.Struct("<Q").pack
_PACK_q = struct.Struct("<q").pack
_PACK_d = struct.Struct("<d").pack
_UUID_PARSE = uuid.UUID
_STR_TYPE = str
_INT_TYPE = int
_FLOAT_TYPE = float
_DICT_TYPE = dict
_DATETIME_TYPE = datetime
_VARUINT_SINGLE = tuple(bytes((i,)) for i in range(128))


def _encode_varuint(out: bytearray, n: int) -> None:
    if n < 128:
        out.extend(_VARUINT_SINGLE[n])
        return
    while n >= 128:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)


def _enc_str(out: bytearray, value: Any) -> None:
    if type(value) is not _STR_TYPE:
        if not isinstance(value, str):
            raise ValueError("expected str for RowBinary String column")
    b = value.encode("utf-8")
    _encode_varuint(out, len(b))
    out.extend(b)


def _enc_uuid(out: bytearray, value: Any) -> None:
    if type(value) is uuid.UUID:
        b = value.bytes
    elif isinstance(value, str):
        b = _UUID_PARSE(value).bytes
    else:
        raise ValueError("expected UUID for RowBinary UUID column")
    out.extend(b[7::-1])
    out.extend(b[15:7:-1])


def _coerce_utc_datetime(value: Any, col_type: str) -> datetime:
    if type(value) is _DATETIME_TYPE:
        return value if value.tzinfo is UTC else ensure_utc(value)
    if isinstance(value, str):
        dt = parse_iso_utc(value.strip())
        if dt is None:
            raise ValueError(f"invalid datetime string for RowBinary {col_type} column")
        return dt
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    raise ValueError(f"expected datetime for RowBinary {col_type} column")


def _enc_dt64_ms(out: bytearray, value: Any) -> None:
    dt = _coerce_utc_datetime(value, "DateTime64(3)")
    delta = dt - _EPOCH
    ms = (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000
    out.extend(_PACK_q(ms))


def _enc_dt_s(out: bytearray, value: Any) -> None:
    dt = _coerce_utc_datetime(value, "DateTime")
    delta = dt - _EPOCH
    sec = delta.days * 86400 + delta.seconds
    if sec < 0 or sec > 0xFFFFFFFF:
        raise ValueError("DateTime out of UInt32 range")
    out.extend(_PACK_I(sec))


def _enc_u8(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, _INT_TYPE) or value < 0 or value > 0xFF:
        raise ValueError("expected UInt8")
    out.extend(_PACK_B(value))


def _enc_u32(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, _INT_TYPE) or value < 0 or value > 0xFFFFFFFF:
        raise ValueError("expected UInt32")
    out.extend(_PACK_I(value))


def _enc_i32(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, _INT_TYPE) or value < -0x80000000 or value > 0x7FFFFFFF:
        raise ValueError("expected Int32")
    out.extend(_PACK_i(value))


def _enc_asset_kind(out: bytearray, value: Any) -> None:
    code = _ASSET_KIND.get(value)
    if code is None:
        raise ValueError("invalid assets hotspot kind")
    out.extend(_PACK_b(code))


def _enc_u64(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, _INT_TYPE) or value < 0 or value > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("expected UInt64")
    out.extend(_PACK_Q(value))


def _enc_f64(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, (_INT_TYPE, _FLOAT_TYPE)):
        raise ValueError("expected Float64")
    f = float(value)
    if not math.isfinite(f):
        raise ValueError("non-finite Float64")
    out.extend(_PACK_d(f))


def _enc_pub_state(out: bytearray, value: Any) -> None:
    code = _PUB_STATE.get(value)
    if code is None:
        raise ValueError("invalid publication_state")
    out.extend(_PACK_b(code))


def _enc_nullable_f64(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_f64(out, value)


def _enc_nullable_u32(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_u32(out, value)


def _enc_arr_f64(out: bytearray, value: Any) -> None:
    if not isinstance(value, (list, tuple)):
        raise ValueError("expected Array(Float64)")
    _encode_varuint(out, len(value))
    for item in value:
        _enc_f64(out, item)


def _enc_arr_u32(out: bytearray, value: Any) -> None:
    if not isinstance(value, (list, tuple)):
        raise ValueError("expected Array(UInt32)")
    _encode_varuint(out, len(value))
    for item in value:
        _enc_u32(out, item)


def _enc_map_str_str(out: bytearray, value: Any) -> None:
    if type(value) is _DICT_TYPE:
        if not value:
            out.append(0)
            return
    elif isinstance(value, Mapping):
        if not value:
            out.append(0)
            return
    else:
        raise ValueError("expected Map(String, String)")
    _encode_varuint(out, len(value))
    for k, v in value.items():
        if type(k) is not _STR_TYPE or type(v) is not _STR_TYPE:
            if not isinstance(k, str) or not isinstance(v, str):
                raise ValueError("expected Map(String, String) entries")
        kb = k.encode("utf-8")
        _encode_varuint(out, len(kb))
        out.extend(kb)
        vb = v.encode("utf-8")
        _encode_varuint(out, len(vb))
        out.extend(vb)


_Encoder = Callable[[bytearray, Any], None]

_REQUEST_FACTS_TYPES: dict[str, _Encoder] = {
    "service_id": _enc_str,
    "event_id": _enc_uuid,
    "event_timestamp": _enc_dt64_ms,
    "ingest_timestamp": _enc_dt64_ms,
    "source_object_key": _enc_str,
    "source_object_version": _enc_str,
    "line_ordinal": _enc_u64,
    "transform_version": _enc_str,
    "batch_id": _enc_uuid,
    "publication_state": _enc_pub_state,
    "capture_v1": _enc_u32,
    "country": _enc_str,
    "client_ip": _enc_str,
    "url": _enc_str,
    "custom_fields": _enc_map_str_str,
    "cmcd": _enc_map_str_str,
    **dict.fromkeys(PROMOTED_CF_COLUMNS, _enc_str),
}

_REQUEST_AGGREGATES_TYPES: dict[str, _Encoder] = {
    "service_id": _enc_str,
    "bucket_start": _enc_dt_s,
    "dimension": _enc_str,
    "value": _enc_str,
    "request_count": _enc_u64,
    "batch_id": _enc_uuid,
    "publication_state": _enc_pub_state,
}

_PERFORMANCE_MINUTE_DIMENSIONS_TYPES: dict[str, _Encoder] = {
    "service_id": _enc_str,
    "bucket_start": _enc_dt_s,
    "dimension": _enc_str,
    "value": _enc_str,
    "requests": _enc_u64,
    "latency_count": _enc_u64,
    "latency_sum_ms": _enc_nullable_f64,
    "latency_p50_ms": _enc_nullable_f64,
    "latency_p95_ms": _enc_nullable_f64,
    "latency_p99_ms": _enc_nullable_f64,
    "latency_min_us": _enc_nullable_f64,
    "latency_max_us": _enc_nullable_f64,
    "latency_sk_v": _enc_arr_f64,
    "latency_sk_w": _enc_arr_u32,
    "semantic_version": _enc_u8,
    "batch_id": _enc_uuid,
    "publication_state": _enc_pub_state,
}

_TABLE_ENCODERS: dict[str, dict[str, _Encoder]] = {
    "high_scale_batch_publications": {
        "batch_id": _enc_str,
        "service_id": _enc_str,
        "domain": _enc_str,
        "generation": _enc_str,
        "batch_digest": _enc_str,
        "expected_rows": _enc_u64,
        "visible_rows": _enc_u64,
        "quorum_acked": _enc_u8,
        "publication_state": _enc_pub_state,
        "manifest_version": _enc_u64,
        "updated_at": _enc_dt64_ms,
    },
    "request_facts": _REQUEST_FACTS_TYPES,
    "request_aggregates": _REQUEST_AGGREGATES_TYPES,
    "request_aggregates_v2": _REQUEST_AGGREGATES_TYPES,
    "cmcd_projection_facts": {
        "service_id": _enc_str,
        "projection_key": _enc_uuid,
        "request_event_id": _enc_uuid,
        "event_timestamp": _enc_dt64_ms,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
        "cmcd": _enc_map_str_str,
        "country": _enc_str,
        "asn": _enc_nullable_u32,
    },
    "origin_minute_summary": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "requests": _enc_u64,
        "misses": _enc_u64,
        "passes": _enc_u64,
        "origin_5xx": _enc_u64,
        "status_count": _enc_u64,
        "origin_bytes": _enc_u64,
        "latency_count": _enc_u64,
        "ttlb_count": _enc_u64,
        "overhead_count": _enc_u64,
        "origin_bytes_count": _enc_u64,
        "latency_p50_us": _enc_nullable_f64,
        "latency_p75_us": _enc_nullable_f64,
        "latency_p95_us": _enc_nullable_f64,
        "latency_p99_us": _enc_nullable_f64,
        "ttlb_p50_us": _enc_nullable_f64,
        "ttlb_p95_us": _enc_nullable_f64,
        "cdn_overhead_p50_us": _enc_nullable_f64,
        "origin_bytes_p50": _enc_nullable_f64,
        "latency_sk_v": _enc_arr_f64,
        "latency_sk_w": _enc_arr_u32,
        "ttlb_sk_v": _enc_arr_f64,
        "ttlb_sk_w": _enc_arr_u32,
        "overhead_sk_v": _enc_arr_f64,
        "overhead_sk_w": _enc_arr_u32,
        "origin_bytes_sk_v": _enc_arr_f64,
        "origin_bytes_sk_w": _enc_arr_u32,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
        "capture_v1": _enc_u32,
        "semantic_version": _enc_u8,
    },
    "origin_minute_dimensions": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "dimension": _enc_str,
        "value": _enc_str,
        "requests": _enc_u64,
        "origin_5xx": _enc_u64,
        "origin_bytes": _enc_u64,
        "latency_count": _enc_u64,
        "latency_p50_us": _enc_nullable_f64,
        "latency_p95_us": _enc_nullable_f64,
        "latency_p99_us": _enc_nullable_f64,
        "latency_sk_v": _enc_arr_f64,
        "latency_sk_w": _enc_arr_u32,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
        "capture_v1": _enc_u32,
        "semantic_version": _enc_u8,
    },
    "performance_minute_dimensions": _PERFORMANCE_MINUTE_DIMENSIONS_TYPES,
    "performance_minute_dimensions_v2": _PERFORMANCE_MINUTE_DIMENSIONS_TYPES,
    "performance_minute_summary": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "component_count": _enc_u64,
        "edge_processing_sum_ms": _enc_f64,
        "origin_wait_sum_ms": _enc_f64,
        "origin_download_sum_ms": _enc_f64,
        "client_download_sum_ms": _enc_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
        "first_byte_count": _enc_u64,
        "last_byte_count": _enc_u64,
        "semantic_version": _enc_u8,
        "ttl_lt_60s": _enc_u64,
        "ttl_1m_1h": _enc_u64,
        "ttl_1h_1d": _enc_u64,
        "ttl_gt_1d": _enc_u64,
        "ttl_semantic_version": _enc_u8,
    },
    "performance_scatter_samples": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "sample_key": _enc_u64,
        "origin_ms": _enc_f64,
        "edge_ms": _enc_f64,
        "cache": _enc_str,
        "semantic_version": _enc_u8,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "assets_minute_dims": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "asset_type": _enc_str,
        "cache_status": _enc_str,
        "content_encoding_norm": _enc_str,
        "is_compressed": _enc_u8,
        "is_compressible": _enc_u8,
        "requests": _enc_u64,
        "bytes": _enc_u64,
        "missing_ttl": _enc_u64,
        "missing_encoding": _enc_u64,
        "capture_v1": _enc_u32,
        "semantic_version": _enc_u8,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "assets_minute_hotspots": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "kind": _enc_asset_kind,
        "url": _enc_str,
        "status": _enc_i32,
        "asset_type": _enc_str,
        "requests": _enc_u64,
        "bytes": _enc_u64,
        "ttl_sum": _enc_f64,
        "ttl_count": _enc_u64,
        "semantic_version": _enc_u8,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "security_minute_dimensions": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "dimension": _enc_str,
        "value": _enc_str,
        "requests": _enc_u64,
        "wellknown_bot_name": _enc_str,
        "bot_category": _enc_str,
        "verified_count": _enc_u64,
        "impersonator_count": _enc_u64,
        "unverified_count": _enc_u64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "network_minute_dimensions": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "dimension": _enc_str,
        "value": _enc_str,
        "c_speed": _enc_str,
        "requests": _enc_u64,
        "errors": _enc_u64,
        "tcp_rtt_count": _enc_u64,
        "tcp_rtt_sum": _enc_nullable_f64,
        "tcp_rtt_p50_us": _enc_nullable_f64,
        "tcp_rtt_p95_us": _enc_nullable_f64,
        "tcp_rtt_p99_us": _enc_nullable_f64,
        "ploss_sum": _enc_nullable_f64,
        "ploss_count": _enc_u64,
        "ttfb_p50_us": _enc_nullable_f64,
        "ttfb_p95_us": _enc_nullable_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
}


def can_encode_rowbinary(table: str, columns: Sequence[str]) -> bool:
    spec = _TABLE_ENCODERS.get(table)
    return spec is not None and all(c in spec for c in columns)


def encode_rowbinary(table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> bytes:
    """Encode ``rows`` for ``table`` into ClickHouse RowBinary wire format."""
    spec = _TABLE_ENCODERS.get(table)
    if spec is None:
        raise ValueError(f"no RowBinary encoder for table {table}")
    encoders = tuple(spec[c] for c in columns)
    out = bytearray()
    if table == "request_facts" and len(encoders) == len(columns):
        # Fast path: inline String encoding avoids per-column indirect calls for ~80 _cf_* columns.
        n_cols = len(encoders)
        str_enc = _enc_str
        str_flags = tuple(e is str_enc for e in encoders)
        pairs = tuple(zip(encoders, str_flags, strict=True))
        for row in rows:
            if len(row) != n_cols:
                raise ValueError("RowBinary row width does not match columns")
            for idx, (enc, is_str) in enumerate(pairs):
                if is_str:
                    val = row[idx]
                    if type(val) is _STR_TYPE:
                        b = val.encode("utf-8")
                        bl = len(b)
                        if bl < 128:
                            out.extend(_VARUINT_SINGLE[bl])
                        else:
                            _encode_varuint(out, bl)
                        out.extend(b)
                    else:
                        str_enc(out, val)
                else:
                    enc(out, row[idx])
        return bytes(out)
    n_cols = len(encoders)
    for row in rows:
        if len(row) != n_cols:
            raise ValueError("RowBinary row width does not match columns")
        for idx in range(n_cols):
            encoders[idx](out, row[idx])
    return bytes(out)
