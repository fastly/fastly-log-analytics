"""ClickHouse RowBinary encoders for high-scale insert tables."""

from __future__ import annotations

import ipaddress
import math
import re
import struct
import uuid
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.utils.date_utils import ensure_utc, parse_iso_utc

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_PUB_STATE = {"pending": 1, "visible": 2, "retired": 3}
_ASSET_KIND = {"large": 1, "low_ttl": 2}
_PACK_B = struct.Struct("<B").pack
_PACK_H = struct.Struct("<H").pack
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


def _enc_u16(out: bytearray, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, _INT_TYPE) or value < 0 or value > 0xFFFF:
        raise ValueError("expected UInt16")
    out.extend(_PACK_H(value))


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


def _enc_i64(out: bytearray, value: Any) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, _INT_TYPE)
        or value < -0x8000000000000000
        or value > 0x7FFFFFFFFFFFFFFF
    ):
        raise ValueError("expected Int64")
    out.extend(_PACK_q(value))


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


_IPV4_MAPPED_PREFIX = b"\x00" * 10 + b"\xff\xff"
_CH_UINT_RE = re.compile(r"\+?[0-9]+")
_CH_INT_RE = re.compile(r"[+-]?[0-9]+")
_CH_NAN_PAYLOAD_RE = re.compile(r"([+-]?)nan\([A-Za-z0-9_]*\)", re.IGNORECASE)
_CH_POS_NAN = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000000))[0]
_CH_NEG_NAN = struct.unpack("<d", struct.pack("<Q", 0xFFF8000000000000))[0]
_CMCD_TRUE_VALUES = frozenset({"true", "1", "True", "TRUE"})
_U64_MASK = 0xFFFFFFFFFFFFFFFF
_CITY_K0 = 0xC3A5C85C97CB3127
_CITY_K1 = 0xB492B66FBE98F273
_CITY_K2 = 0x9AE16A3B2F90404F
_CITY_K3 = 0xC949D7C7509E6557
_CITY_KMUL = 0x9DDFEA08EB382D69
_UNPACK_Q = struct.Struct("<Q").unpack_from
_UNPACK_I = struct.Struct("<I").unpack_from

CMCD_DERIVED_COLUMNS: tuple[str, ...] = (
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
)


def _parse_ch_ipv6_or_null(value: str) -> bytes | None:
    """Match ClickHouse ``toIPv6OrNull`` bytes, normalizing IPv4 to ``::ffff:a.b.c.d``."""
    if not value or not value.isascii() or value[0].isspace() or value[-1].isspace():
        return None
    try:
        return _IPV4_MAPPED_PREFIX + ipaddress.IPv4Address(value).packed
    except ipaddress.AddressValueError:
        pass
    try:
        return ipaddress.IPv6Address(value).packed
    except ipaddress.AddressValueError:
        pass
    if len(value) > 7 and value[:7].lower() == "::ffff:":
        parts = value[7:].split(".")
        if len(parts) == 4 and all(p.isdigit() and len(p) <= 3 and int(p) <= 255 for p in parts):
            return _IPV4_MAPPED_PREFIX + bytes(int(p) for p in parts)
    return None


def _parse_ch_uint_or_null(value: str, max_value: int) -> int | None:
    if not value or not value.isascii() or _CH_UINT_RE.fullmatch(value) is None:
        return None
    parsed = int(value)
    return parsed if 0 <= parsed <= max_value else None


def _parse_ch_i64_or_null(value: str) -> int | None:
    if not value or not value.isascii() or _CH_INT_RE.fullmatch(value) is None:
        return None
    parsed = int(value)
    return parsed if -0x8000000000000000 <= parsed <= 0x7FFFFFFFFFFFFFFF else None


def _parse_ch_f64_or_null(value: str) -> float | None:
    if not value or not value.isascii() or value[0].isspace() or value[-1].isspace():
        return None
    if (nan_match := _CH_NAN_PAYLOAD_RE.fullmatch(value)) is not None:
        return _CH_NEG_NAN if nan_match.group(1) == "-" else _CH_POS_NAN
    if "_" in value or "x" in value.lower():
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _rotr64(val: int, shift: int) -> int:
    return val if shift == 0 else ((val >> shift) | ((val << (64 - shift)) & _U64_MASK))


def _city_shift_mix(val: int) -> int:
    return val ^ (val >> 47)


def _city_hash_len_16(u: int, v: int) -> int:
    a = ((u ^ v) * _CITY_KMUL) & _U64_MASK
    a ^= a >> 47
    b = ((v ^ a) * _CITY_KMUL) & _U64_MASK
    b ^= b >> 47
    return (b * _CITY_KMUL) & _U64_MASK


def _city_weak_hash_len_32(buf: bytes, off: int, a: int, b: int) -> tuple[int, int]:
    w = _UNPACK_Q(buf, off)[0]
    x = _UNPACK_Q(buf, off + 8)[0]
    y = _UNPACK_Q(buf, off + 16)[0]
    z = _UNPACK_Q(buf, off + 24)[0]
    a = (a + w) & _U64_MASK
    b = _rotr64((b + a + z) & _U64_MASK, 21)
    c = a
    a = (a + x + y) & _U64_MASK
    b = (b + _rotr64(a, 44)) & _U64_MASK
    return ((a + z) & _U64_MASK, (b + c) & _U64_MASK)


def cityhash64(data: bytes) -> int:
    """CityHash64 v1.0.2 matching ClickHouse ``cityHash64(String)`` byte-for-byte."""
    n = len(data)
    if n <= 16:
        if n > 8:
            a = _UNPACK_Q(data, 0)[0]
            b = _UNPACK_Q(data, n - 8)[0]
            return _city_hash_len_16(a, _rotr64((b + n) & _U64_MASK, n)) ^ b
        if n >= 4:
            a = _UNPACK_I(data, 0)[0]
            return _city_hash_len_16((n + (a << 3)) & _U64_MASK, _UNPACK_I(data, n - 4)[0])
        if n > 0:
            y = (data[0] + (data[n >> 1] << 8)) & 0xFFFFFFFF
            z = (n + (data[n - 1] << 2)) & 0xFFFFFFFF
            return (_city_shift_mix(((y * _CITY_K2) & _U64_MASK) ^ ((z * _CITY_K3) & _U64_MASK)) * _CITY_K2) & _U64_MASK
        return _CITY_K2
    if n <= 32:
        a = (_UNPACK_Q(data, 0)[0] * _CITY_K1) & _U64_MASK
        b = _UNPACK_Q(data, 8)[0]
        c = (_UNPACK_Q(data, n - 8)[0] * _CITY_K2) & _U64_MASK
        d = (_UNPACK_Q(data, n - 16)[0] * _CITY_K0) & _U64_MASK
        return _city_hash_len_16(
            (_rotr64((a - b) & _U64_MASK, 43) + _rotr64(c, 30) + d) & _U64_MASK,
            (a + _rotr64(b ^ _CITY_K3, 20) - c + n) & _U64_MASK,
        )
    if n <= 64:
        z = _UNPACK_Q(data, 24)[0]
        a = (_UNPACK_Q(data, 0)[0] + ((n + _UNPACK_Q(data, n - 16)[0]) * _CITY_K0)) & _U64_MASK
        b = _rotr64((a + z) & _U64_MASK, 52)
        c = _rotr64(a, 37)
        a = (a + _UNPACK_Q(data, 8)[0]) & _U64_MASK
        c = (c + _rotr64(a, 7)) & _U64_MASK
        a = (a + _UNPACK_Q(data, 16)[0]) & _U64_MASK
        vf = (a + z) & _U64_MASK
        vs = (b + _rotr64(a, 31) + c) & _U64_MASK
        a = (_UNPACK_Q(data, 16)[0] + _UNPACK_Q(data, n - 32)[0]) & _U64_MASK
        z = _UNPACK_Q(data, n - 8)[0]
        b = _rotr64((a + z) & _U64_MASK, 52)
        c = _rotr64(a, 37)
        a = (a + _UNPACK_Q(data, n - 24)[0]) & _U64_MASK
        c = (c + _rotr64(a, 7)) & _U64_MASK
        a = (a + _UNPACK_Q(data, n - 16)[0]) & _U64_MASK
        wf = (a + z) & _U64_MASK
        ws = (b + _rotr64(a, 31) + c) & _U64_MASK
        r = _city_shift_mix((((vf + ws) * _CITY_K2) + ((wf + vs) * _CITY_K0)) & _U64_MASK)
        return (_city_shift_mix(((r * _CITY_K0) + vs) & _U64_MASK) * _CITY_K2) & _U64_MASK
    x = _UNPACK_Q(data, 0)[0]
    y = _UNPACK_Q(data, n - 16)[0] ^ _CITY_K1
    z = _UNPACK_Q(data, n - 56)[0] ^ _CITY_K0
    v = _city_weak_hash_len_32(data, n - 64, n, y)
    w = _city_weak_hash_len_32(data, n - 32, (n * _CITY_K1) & _U64_MASK, _CITY_K0)
    z = (z + ((_city_shift_mix(v[1]) * _CITY_K1) & _U64_MASK)) & _U64_MASK
    x = (_rotr64((z + x) & _U64_MASK, 39) * _CITY_K1) & _U64_MASK
    y = (_rotr64(y, 33) * _CITY_K1) & _U64_MASK
    rem = (n - 1) & ~63
    off = 0
    while True:
        x = (_rotr64((x + y + v[0] + _UNPACK_Q(data, off + 16)[0]) & _U64_MASK, 37) * _CITY_K1) & _U64_MASK
        y = (_rotr64((y + v[1] + _UNPACK_Q(data, off + 48)[0]) & _U64_MASK, 42) * _CITY_K1) & _U64_MASK
        x ^= w[1]
        y ^= v[0]
        z = _rotr64(z ^ w[0], 33)
        v = _city_weak_hash_len_32(data, off, (v[1] * _CITY_K1) & _U64_MASK, (x + w[0]) & _U64_MASK)
        w = _city_weak_hash_len_32(data, off + 32, (z + w[1]) & _U64_MASK, y)
        z, x = x, z
        off += 64
        rem -= 64
        if rem == 0:
            break
    return _city_hash_len_16(
        (_city_hash_len_16(v[0], w[0]) + ((_city_shift_mix(y) * _CITY_K1) & _U64_MASK) + z) & _U64_MASK,
        (_city_hash_len_16(v[1], w[1]) + x) & _U64_MASK,
    )


def _parse_cmcd_bool(value: str) -> int | None:
    if not value:
        return None
    return 1 if value in _CMCD_TRUE_VALUES else 0


def cmcd_derived_values(cmcd: Mapping[str, str]) -> tuple[Any, ...]:
    """Compute the 13 ``_cmcd_*`` columns matching legacy ClickHouse MATERIALIZED expressions."""
    sid = cmcd.get("sid", "")
    return (
        sid,
        cityhash64(sid.encode("utf-8")),
        cmcd.get("cid", ""),
        cmcd.get("ot", ""),
        cmcd.get("sf", ""),
        cmcd.get("st", ""),
        _parse_ch_f64_or_null(cmcd.get("bl", "")),
        _parse_ch_f64_or_null(cmcd.get("br", "")),
        _parse_ch_f64_or_null(cmcd.get("mtp", "")),
        _parse_ch_f64_or_null(cmcd.get("tb", "")),
        _parse_cmcd_bool(cmcd.get("bs", "")),
        _parse_cmcd_bool(cmcd.get("su", "")),
        1 if (sid != "" or "br" in cmcd or "bl" in cmcd or "ot" in cmcd) else 0,
    )


def _parse_ch_bool(value: str) -> int | None:
    low = value.lower()
    if low in {"true", "1", "t", "yes"}:
        return 1
    if low in {"false", "0", "f", "no"}:
        return 0
    return None


def _enc_nullable_u8(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_u8(out, value)


def _enc_nullable_u16(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_u16(out, value)


def _enc_nullable_u32(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_u32(out, value)


def _enc_nullable_u64(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_u64(out, value)


def _enc_nullable_i64(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    out.append(0)
    _enc_i64(out, value)


def _enc_nullable_f64_ch(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    if isinstance(value, bool) or not isinstance(value, (_INT_TYPE, _FLOAT_TYPE)):
        raise ValueError("expected Float64")
    out.append(0)
    out.extend(_PACK_d(float(value)))


def _parse_ipv6_bytes(value: Any) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        if len(value) != 16:
            raise ValueError("expected 16-byte IPv6 value")
        return bytes(value)
    if isinstance(value, ipaddress.IPv6Address):
        return value.packed
    if isinstance(value, ipaddress.IPv4Address):
        return _IPV4_MAPPED_PREFIX + value.packed
    if isinstance(value, str):
        parsed = _parse_ch_ipv6_or_null(value)
        if parsed is None:
            raise ValueError("invalid IPv6 string")
        return parsed
    raise ValueError("expected IPv6 value")


def _enc_ipv6(out: bytearray, value: Any) -> None:
    out.extend(_parse_ipv6_bytes(value))


def _enc_nullable_ipv6(out: bytearray, value: Any) -> None:
    if value is None:
        out.append(1)
        return
    raw = _parse_ipv6_bytes(value)
    out.append(0)
    out.extend(raw)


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


def _enc_map_u16_u64(out: bytearray, value: Any) -> None:
    if not isinstance(value, Mapping):
        raise ValueError("expected Map(UInt16, UInt64)")
    if not value:
        out.append(0)
        return
    items = sorted(value.items(), key=lambda kv: kv[0])
    _encode_varuint(out, len(items))
    for k, v in items:
        _enc_u16(out, k)
        _enc_u64(out, v)


def _enc_map_u16_f64(out: bytearray, value: Any) -> None:
    if not isinstance(value, Mapping):
        raise ValueError("expected Map(UInt16, Float64)")
    if not value:
        out.append(0)
        return
    items = sorted(value.items(), key=lambda kv: kv[0])
    _encode_varuint(out, len(items))
    for k, v in items:
        _enc_u16(out, k)
        _enc_f64(out, v)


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

_REQUEST_FACTS_V2_TYPES: dict[str, _Encoder] | None = None


def _get_table_spec(table: str) -> dict[str, _Encoder] | None:
    global _REQUEST_FACTS_V2_TYPES
    if table == "request_facts_v2":
        if _REQUEST_FACTS_V2_TYPES is None:
            # Import lazily so backend.core.clickhouse finishes initializing before backend.high_scale loads.
            from backend.high_scale.request_facts_v2_migration import (
                _CF_BOOL_DEFAULT_ZERO,
                _CF_KEEP_LC,
                _CF_KEEP_STRING,
                _CF_LC_TO_STRING,
                _CF_NULLABLE_BOOL,
                _CF_NULLABLE_FLOAT64,
                _CF_NULLABLE_INT64,
                _CF_NULLABLE_UINT8,
                _CF_NULLABLE_UINT16,
                _CF_NULLABLE_UINT32,
                _CF_NULLABLE_UINT64,
                _CF_UINT32_DEFAULT_ZERO,
            )

            _REQUEST_FACTS_V2_TYPES = {
                "service_id": _enc_str,
                "event_id": _enc_uuid,
                "event_timestamp": _enc_dt64_ms,
                "ingest_timestamp": _enc_dt64_ms,
                "source_object_key": _enc_str,
                "source_object_version": _enc_str,
                "line_ordinal": _enc_u64,
                "transform_version": _enc_str,
                "batch_id": _enc_uuid,
                "country": _enc_str,
                "client_ip": _enc_nullable_ipv6,
                "url": _enc_str,
                "url_is_probe": _enc_u8,
                "custom_fields": _enc_map_str_str,
                "cmcd": _enc_map_str_str,
                "capture_v1": _enc_u32,
                **dict.fromkeys(_CF_LC_TO_STRING, _enc_str),
                **dict.fromkeys(_CF_KEEP_STRING, _enc_str),
                **dict.fromkeys(_CF_KEEP_LC, _enc_str),
                **dict.fromkeys(_CF_UINT32_DEFAULT_ZERO, _enc_u32),
                **dict.fromkeys(_CF_BOOL_DEFAULT_ZERO, _enc_u8),
                **dict.fromkeys(_CF_NULLABLE_UINT8, _enc_nullable_u8),
                **dict.fromkeys(_CF_NULLABLE_UINT16, _enc_nullable_u16),
                **dict.fromkeys(_CF_NULLABLE_UINT32, _enc_nullable_u32),
                **dict.fromkeys(_CF_NULLABLE_UINT64, _enc_nullable_u64),
                **dict.fromkeys(_CF_NULLABLE_INT64, _enc_nullable_i64),
                **dict.fromkeys(_CF_NULLABLE_BOOL, _enc_nullable_u8),
                **dict.fromkeys(_CF_NULLABLE_FLOAT64, _enc_nullable_f64_ch),
            }
        return _REQUEST_FACTS_V2_TYPES
    return _TABLE_ENCODERS.get(table)


_REQUEST_AGGREGATES_TYPES: dict[str, _Encoder] = {
    "service_id": _enc_str,
    "bucket_start": _enc_dt_s,
    "dimension": _enc_str,
    "value": _enc_str,
    "request_count": _enc_u64,
    "w_request_count": _enc_f64,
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
    "w_requests": _enc_f64,
    "w_latency_count": _enc_f64,
    "w_latency_sum_ms": _enc_nullable_f64,
    "latency_sk_wf": _enc_arr_f64,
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
        "sample_prob": _enc_f64,
        "_cmcd_sid": _enc_str,
        "_cmcd_sid_h": _enc_u64,
        "_cmcd_cid": _enc_str,
        "_cmcd_ot": _enc_str,
        "_cmcd_sf": _enc_str,
        "_cmcd_st": _enc_str,
        "_cmcd_bl": _enc_nullable_f64_ch,
        "_cmcd_br": _enc_nullable_f64_ch,
        "_cmcd_mtp": _enc_nullable_f64_ch,
        "_cmcd_tb": _enc_nullable_f64_ch,
        "_cmcd_bs": _enc_nullable_u8,
        "_cmcd_su": _enc_nullable_u8,
        "_cmcd_has_event": _enc_u8,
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
        "w_requests": _enc_f64,
        "w_misses": _enc_f64,
        "w_passes": _enc_f64,
        "w_origin_5xx": _enc_f64,
        "w_status_count": _enc_f64,
        "w_origin_bytes": _enc_f64,
        "w_latency_count": _enc_f64,
        "w_ttlb_count": _enc_f64,
        "w_overhead_count": _enc_f64,
        "w_origin_bytes_count": _enc_f64,
        "latency_sk_wf": _enc_arr_f64,
        "ttlb_sk_wf": _enc_arr_f64,
        "overhead_sk_wf": _enc_arr_f64,
        "origin_bytes_sk_wf": _enc_arr_f64,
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
        "w_requests": _enc_f64,
        "w_origin_5xx": _enc_f64,
        "w_origin_bytes": _enc_f64,
        "w_latency_count": _enc_f64,
        "latency_sk_wf": _enc_arr_f64,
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
        "w_component_count": _enc_f64,
        "w_first_byte_count": _enc_f64,
        "w_last_byte_count": _enc_f64,
        "w_edge_processing_sum_ms": _enc_f64,
        "w_origin_wait_sum_ms": _enc_f64,
        "w_origin_download_sum_ms": _enc_f64,
        "w_client_download_sum_ms": _enc_f64,
        "w_ttl_lt_60s": _enc_f64,
        "w_ttl_1m_1h": _enc_f64,
        "w_ttl_1h_1d": _enc_f64,
        "w_ttl_gt_1d": _enc_f64,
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
        "w_requests": _enc_f64,
        "w_bytes": _enc_f64,
        "w_missing_ttl": _enc_f64,
        "w_missing_encoding": _enc_f64,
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
        "w_requests": _enc_f64,
        "w_bytes": _enc_f64,
        "w_ttl_sum": _enc_f64,
        "w_ttl_count": _enc_f64,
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
        "w_requests": _enc_f64,
        "w_verified_count": _enc_f64,
        "w_impersonator_count": _enc_f64,
        "w_unverified_count": _enc_f64,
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
        "bytes": _enc_u64,
        "cache_hits": _enc_u64,
        "cache_cacheable": _enc_u64,
        "delivery_rate_sum": _enc_f64,
        "delivery_rate_count": _enc_u64,
        "non_tq_count": _enc_u64,
        "retrans_pos_count": _enc_u64,
        "retrans_unverified_count": _enc_u64,
        "tcp_count": _enc_u64,
        "lat": _enc_nullable_f64,
        "lon": _enc_nullable_f64,
        "ttfb_count": _enc_u64,
        "tcp_rtt_sk_v": _enc_arr_f64,
        "tcp_rtt_sk_w": _enc_arr_u32,
        "ttfb_sk_v": _enc_arr_f64,
        "ttfb_sk_w": _enc_arr_u32,
        "rtt_min_sk_v": _enc_arr_f64,
        "rtt_min_sk_w": _enc_arr_u32,
        "rtt_cong_sk_v": _enc_arr_f64,
        "rtt_cong_sk_w": _enc_arr_u32,
        "rtt_var_sk_v": _enc_arr_f64,
        "rtt_var_sk_w": _enc_arr_u32,
        "throughput_sk_v": _enc_arr_f64,
        "throughput_sk_w": _enc_arr_u32,
        "w_requests": _enc_f64,
        "w_errors": _enc_f64,
        "w_tcp_rtt_count": _enc_f64,
        "w_ploss_count": _enc_f64,
        "w_bytes": _enc_f64,
        "w_cache_hits": _enc_f64,
        "w_cache_cacheable": _enc_f64,
        "w_delivery_rate_sum": _enc_f64,
        "w_delivery_rate_count": _enc_f64,
        "w_non_tq_count": _enc_f64,
        "w_retrans_pos_count": _enc_f64,
        "w_retrans_unverified_count": _enc_f64,
        "w_tcp_count": _enc_f64,
        "w_ttfb_count": _enc_f64,
        "w_tcp_rtt_sum": _enc_nullable_f64,
        "w_ploss_sum": _enc_nullable_f64,
        "tcp_rtt_sk_wf": _enc_arr_f64,
        "ttfb_sk_wf": _enc_arr_f64,
        "rtt_min_sk_wf": _enc_arr_f64,
        "rtt_cong_sk_wf": _enc_arr_f64,
        "rtt_var_sk_wf": _enc_arr_f64,
        "throughput_sk_wf": _enc_arr_f64,
        "semantic_version": _enc_u8,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "value_minute_summary": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "semantic_version": _enc_u8,
        "requests": _enc_u64,
        "hit_cnt": _enc_u64,
        "miss_cnt": _enc_u64,
        "pass_cnt": _enc_u64,
        "synth_cnt": _enc_u64,
        "origin_cnt": _enc_u64,
        "shield_hit": _enc_u64,
        "shield_cacheable": _enc_u64,
        "bandwidth_saved": _enc_i64,
        "total_bytes": _enc_i64,
        "sum_hit_elapsed": _enc_f64,
        "cnt_hit_elapsed": _enc_u64,
        "sum_miss_elapsed": _enc_f64,
        "cnt_miss_elapsed": _enc_u64,
        "elapsed_hist": _enc_map_u16_u64,
        "waf_sample_cnt": _enc_u64,
        "waf_inspected": _enc_u64,
        "waf_blocked": _enc_u64,
        "waf_logged": _enc_u64,
        "waf_passed": _enc_u64,
        "waf_sig_cnt": _enc_u64,
        "proto_sample_cnt": _enc_u64,
        "http3_cnt": _enc_u64,
        "h2_cnt": _enc_u64,
        "h11_cnt": _enc_u64,
        "tls_sample_cnt": _enc_u64,
        "tls_cnt": _enc_u64,
        "ipv6_sample_cnt": _enc_u64,
        "ipv6_cnt": _enc_u64,
        "bot_requests": _enc_u64,
        "verified_bots": _enc_u64,
        "ua_cnt": _enc_u64,
        "w_requests": _enc_f64,
        "w_hit_cnt": _enc_f64,
        "w_miss_cnt": _enc_f64,
        "w_pass_cnt": _enc_f64,
        "w_synth_cnt": _enc_f64,
        "w_origin_cnt": _enc_f64,
        "w_shield_hit": _enc_f64,
        "w_shield_cacheable": _enc_f64,
        "w_bandwidth_saved": _enc_f64,
        "w_total_bytes": _enc_f64,
        "w_sum_hit_elapsed": _enc_f64,
        "w_cnt_hit_elapsed": _enc_f64,
        "w_sum_miss_elapsed": _enc_f64,
        "w_cnt_miss_elapsed": _enc_f64,
        "w_waf_sample_cnt": _enc_f64,
        "w_waf_inspected": _enc_f64,
        "w_waf_blocked": _enc_f64,
        "w_waf_logged": _enc_f64,
        "w_waf_passed": _enc_f64,
        "w_waf_sig_cnt": _enc_f64,
        "w_proto_sample_cnt": _enc_f64,
        "w_http3_cnt": _enc_f64,
        "w_h2_cnt": _enc_f64,
        "w_h11_cnt": _enc_f64,
        "w_tls_sample_cnt": _enc_f64,
        "w_tls_cnt": _enc_f64,
        "w_ipv6_sample_cnt": _enc_f64,
        "w_ipv6_cnt": _enc_f64,
        "w_bot_requests": _enc_f64,
        "w_verified_bots": _enc_f64,
        "w_ua_cnt": _enc_f64,
        "w_elapsed_hist": _enc_map_u16_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "cmcd_minute_summary": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "ot": _enc_str,
        "semantic_version": _enc_u8,
        "events": _enc_u64,
        "presence_bits": _enc_u32,
        "bs_true_cnt": _enc_u64,
        "su_true_cnt": _enc_u64,
        "br_sum": _enc_f64,
        "br_cnt": _enc_u64,
        "bl_sum": _enc_f64,
        "bl_cnt": _enc_u64,
        "util_sum": _enc_f64,
        "util_cnt": _enc_u64,
        "bl_hist": _enc_map_u16_u64,
        "mtp_hist": _enc_map_u16_u64,
        "w_events": _enc_f64,
        "w_bs_true_cnt": _enc_f64,
        "w_su_true_cnt": _enc_f64,
        "w_br_sum": _enc_f64,
        "w_br_cnt": _enc_f64,
        "w_bl_sum": _enc_f64,
        "w_bl_cnt": _enc_f64,
        "w_util_sum": _enc_f64,
        "w_util_cnt": _enc_f64,
        "w_bl_hist": _enc_map_u16_f64,
        "w_mtp_hist": _enc_map_u16_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "cmcd_minute_dims": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "dimension": _enc_str,
        "value": _enc_str,
        "semantic_version": _enc_u8,
        "request_count": _enc_u64,
        "bs_true_cnt": _enc_u64,
        "br_sum": _enc_f64,
        "br_cnt": _enc_u64,
        "w_request_count": _enc_f64,
        "w_bs_true_cnt": _enc_f64,
        "w_br_sum": _enc_f64,
        "w_br_cnt": _enc_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "cmcd_session_minute": {
        "service_id": _enc_str,
        "bucket_start": _enc_dt_s,
        "sid_h": _enc_u64,
        "cid": _enc_str,
        "country": _enc_str,
        "asn": _enc_u32,
        "sf": _enc_str,
        "st": _enc_str,
        "semantic_version": _enc_u8,
        "first_ts_ms": _enc_i64,
        "last_ts_ms": _enc_i64,
        "events": _enc_u64,
        "bs_true_cnt": _enc_u64,
        "ladder_mask": _enc_u16,
        "br_sum_v": _enc_f64,
        "br_cnt_v": _enc_u64,
        "br_sum_all": _enc_f64,
        "br_cnt_all": _enc_u64,
        "bl_sum_v": _enc_f64,
        "bl_cnt_v": _enc_u64,
        "bl_sum_all": _enc_f64,
        "bl_cnt_all": _enc_u64,
        "mtp_hist_v": _enc_map_u16_u64,
        "mtp_hist_all": _enc_map_u16_u64,
        "w_events": _enc_f64,
        "w_bs_true_cnt": _enc_f64,
        "w_br_sum_v": _enc_f64,
        "w_br_cnt_v": _enc_f64,
        "w_br_sum_all": _enc_f64,
        "w_br_cnt_all": _enc_f64,
        "w_bl_sum_v": _enc_f64,
        "w_bl_cnt_v": _enc_f64,
        "w_bl_sum_all": _enc_f64,
        "w_bl_cnt_all": _enc_f64,
        "w_mtp_hist_v": _enc_map_u16_f64,
        "w_mtp_hist_all": _enc_map_u16_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
    "session_gap_buckets": {
        "service_id": _enc_str,
        "gap_bucket": _enc_dt_s,
        "has_ip": _enc_u8,
        "client_ip": _enc_ipv6,
        "ja4": _enc_str,
        "b_min_ms": _enc_i64,
        "b_max_ms": _enc_i64,
        "b_reqs": _enc_u64,
        "w_b_reqs": _enc_f64,
        "batch_id": _enc_uuid,
        "publication_state": _enc_pub_state,
    },
}


def can_encode_rowbinary(table: str, columns: Sequence[str]) -> bool:
    spec = _get_table_spec(table)
    return spec is not None and all(c in spec for c in columns)


def encode_rowbinary(table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> bytes:
    """Encode ``rows`` for ``table`` into ClickHouse RowBinary wire format."""
    spec = _get_table_spec(table)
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
