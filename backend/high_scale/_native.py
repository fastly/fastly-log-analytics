"""Optional ctypes bridge to the Rust ``hs_fast`` ClickHouse RowBinary + zstd encoder."""

from __future__ import annotations

import atexit
import base64
import ctypes
import logging
import os
import struct
import sys
import threading
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from backend.high_scale.request_projections import RequestProjections

from pydantic_core import from_json as _fast_from_json
from pydantic_core import to_json as _fast_to_json

from backend.core.clickhouse.constants import PROMOTED_CF_KEYS
from backend.high_scale._common import _parse_iso_utc_cached, recover_request_timestamp
from backend.high_scale.capture import (
    _BITS,
    _INSIGHT_BITS,
    _PRESENCE_BITS,
    PROXY_TYPE_OBSERVED,
    WAF_RULE_FIELDS,
)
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
    DROPPED_V1_COLUMNS,
)
from backend.repositories.insights.shaping import NEW_PROBES

logger = logging.getLogger("backend.high_scale.native")

# Must stay in sync with clickhouse_batch._EVENT_NAMESPACE (single source imported lazily to avoid cycle).
_EVENT_NAMESPACE: uuid.UUID | None = None
_CORE_FACT_KEYS = (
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
)
# Core keys that are also absent from capture/insight/WAF masks, safe to strip before sending to Rust.
_DROP_SAFE_CORE_KEYS = (
    "raw_json",
    "cmcd",
    "event_id",
    "timestamp",
    "ingest_timestamp",
    "source_object_key",
    "source_object_version",
    "line_ordinal",
    "transform_version",
    "service_id",
    "domain",
    "ngwaf_bot_verification_state",
)
V2_TYPE_DROP = 0
V2_TYPE_STRING = 1
V2_TYPE_UINT32_DEFAULT_ZERO = 2
V2_TYPE_BOOL_DEFAULT_ZERO = 3
V2_TYPE_NULLABLE_UINT8 = 4
V2_TYPE_NULLABLE_UINT16 = 5
V2_TYPE_NULLABLE_UINT32 = 6
V2_TYPE_NULLABLE_UINT64 = 7
V2_TYPE_NULLABLE_INT64 = 8
V2_TYPE_NULLABLE_BOOL = 9
V2_TYPE_NULLABLE_FLOAT64 = 10


def _build_promoted_v2_types() -> tuple[int, ...]:
    col_type: dict[str, int] = {}
    for col in DROPPED_V1_COLUMNS:
        if col.startswith("_cf_"):
            col_type[col] = V2_TYPE_DROP
    for col in (*_CF_LC_TO_STRING, *_CF_KEEP_STRING, *_CF_KEEP_LC):
        col_type[col] = V2_TYPE_STRING
    for col in _CF_UINT32_DEFAULT_ZERO:
        col_type[col] = V2_TYPE_UINT32_DEFAULT_ZERO
    for col in _CF_BOOL_DEFAULT_ZERO:
        col_type[col] = V2_TYPE_BOOL_DEFAULT_ZERO
    for col in _CF_NULLABLE_UINT8:
        col_type[col] = V2_TYPE_NULLABLE_UINT8
    for col in _CF_NULLABLE_UINT16:
        col_type[col] = V2_TYPE_NULLABLE_UINT16
    for col in _CF_NULLABLE_UINT32:
        col_type[col] = V2_TYPE_NULLABLE_UINT32
    for col in _CF_NULLABLE_UINT64:
        col_type[col] = V2_TYPE_NULLABLE_UINT64
    for col in _CF_NULLABLE_INT64:
        col_type[col] = V2_TYPE_NULLABLE_INT64
    for col in _CF_NULLABLE_BOOL:
        col_type[col] = V2_TYPE_NULLABLE_BOOL
    for col in _CF_NULLABLE_FLOAT64:
        col_type[col] = V2_TYPE_NULLABLE_FLOAT64
    result: list[int] = []
    for key in PROMOTED_CF_KEYS:
        col = f"_cf_{key}"
        if col not in col_type:
            raise ValueError(f"missing request_facts_v2 type mapping for {col}")
        result.append(col_type[col])
    return tuple(result)


PROMOTED_V2_TYPES: tuple[int, ...] = _build_promoted_v2_types()

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_LIB_EXT = ".dylib" if sys.platform == "darwin" else ".so"
_BASE_CONFIG_DICT: dict[str, Any] = {
    "promoted_keys": list(PROMOTED_CF_KEYS),
    "promoted_v2_types": list(PROMOTED_V2_TYPES),
    "url_probe_needles": list(NEW_PROBES),
    "presence_bits": list(_PRESENCE_BITS.items()),
    "insight_bits": list(_INSIGHT_BITS.items()),
    "core_keys": list(_CORE_FACT_KEYS),
    "waf_rule_fields": [(k, _BITS[k]) for k in WAF_RULE_FIELDS],
    "encoding_bit": _BITS["resp_header_content_encoding"],
    "retrans_bit": _BITS["retrans_verified"],
    "map_verified_bit": _BITS["map_verified"],
    "ip_bit": _BITS["ip"],
    "proxy_type_bit": PROXY_TYPE_OBSERVED,
    "zstd_level": 1,
}

_LIB: ctypes.CDLL | None = None
_HANDLE: ctypes.c_void_p | None = None
_LIB_CHECKED = False
_LOAD_LOCK = threading.Lock()


def _close_handle() -> None:
    global _HANDLE
    if _LIB is not None and _HANDLE is not None and _HANDLE.value:
        _LIB.hs_fast_handle_free(_HANDLE)
    _HANDLE = None


atexit.register(_close_handle)


def _find_library() -> Path | None:
    env_path = os.getenv("FLA_HS_FAST_LIB", "").strip()
    if env_path:
        p = Path(env_path)
        return p if p.is_file() else None
    repo_root = Path(__file__).resolve().parents[2]
    candidates = (
        Path(f"/usr/local/lib/libhs_fast{_LIB_EXT}"),
        repo_root / "compute" / "target" / "release" / f"libhs_fast{_LIB_EXT}",
    )
    for path in candidates:
        if path.is_file():
            return path
    return None


_HS_FAST_ABI_VERSION = 13
_SUPPORTED_ABI_VERSIONS = (6, 7, 8, 9, 10, 11, 12, 13)
FINALIZE_FLAG_EMIT_V2 = 1 << 0
FINALIZE_FLAG_EMIT_PROJECTIONS = 1 << 1
FINALIZE_FLAG_EMIT_ASSETS_ROLLUP = 1 << 2
FINALIZE_FLAG_EMIT_DERIVED_RB = 1 << 3
FINALIZE_FLAG_OMIT_PROJECTIONS_JSON = 1 << 4
FINALIZE_FLAG_EMIT_VALUE_ROLLUP = 1 << 5
FINALIZE_FLAG_EMIT_CMCD_ROLLUP = 1 << 6
FINALIZE_FLAG_EMIT_SESSION_ROLLUP = 1 << 7
FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS = 1 << 8
FINALIZE_FLAG_EMIT_CMCD_COLS = 1 << 9
FINALIZE_FLAG_OMIT_V1 = 1 << 10
_DEFAULT_MAX_DECOMPRESSED_BYTES = 128 * 1024 * 1024
_DEFAULT_MAX_CHUNK_BYTES = 17 * 512 * 1024
_NGWAF_CORE_AND_EXTRA_PROJECTION_KEYS = (
    "event_id",
    "service_id",
    "timestamp",
    "url",
    "country",
    "client_ip",
    "ip",
    "cmcd_version",
    "waf_req_id",
    "_ngwaf_bot_name",
    "ngwaf_bot",
    "_ngwaf_bot_category",
    "ngwaf_bot_category",
    "_ngwaf_wellknown_bot_name",
    "ngwaf_wellknown_bot",
    "ngwaf_bot_verification_state",
    "content_encoding",
    "resp_bytes",
    "status",
    "ttl",
    "ttfb",
    "ottfb",
    "ottlb",
    "elapsed",
    "asn",
    "tcp_rtt",
    "ploss",
    "c_speed",
    "pop",
    "region",
    "ost",
    "obytes",
    "oip",
    "edge",
    "cache",
    "rtt_min",
    "rtt_var",
    "delivery_rate",
    "transport",
    "city",
    "metro",
    "lat",
    "lon",
    "retrans",
    "bytes",
    "is_shield",
    "waf",
    "waf_resp",
    "waf_sig",
    "proto",
    "protocol",
    "tls_version",
    "tls",
    "is_ssl",
    "is_ipv6",
    "ipv6",
    "_bot_name",
    "ua",
    "sample_prob",
    "_cf_sample_prob",
)


def _build_handle_config_bytes() -> bytes:
    global _EVENT_NAMESPACE
    if _EVENT_NAMESPACE is None:
        from backend.high_scale.archive.clickhouse_batch import _EVENT_NAMESPACE as cb_ns

        _EVENT_NAMESPACE = cb_ns
    from backend.core.cache_state import _BASE_PREFIXES, _BASE_STATES, _SUFFIXES, _UNKNOWN
    from backend.core.log_fields import LOG_FIELD_CATALOG
    from backend.high_scale._common import (
        _BOOLEAN_DIMENSIONS,
        _ROUNDED_INT_DIMENSIONS,
        _SENTINEL_EMPTY_VALUES,
        _VCL_ENUM_DECODE_MAP,
        _VIRTUAL_CSV_COLUMNS,
        HIST_BOUNDS,
        HIST_BUCKETS,
    )
    from backend.high_scale.ingest_controller.service import (
        _ASSET_TYPE_BY_EXT,
        _COMPRESSED_ENCODINGS,
        _COMPRESSIBLE_EXT_SET,
        _REQUEST_DIMENSION_SPECS,
        ASSETS_ROLLUP_SEMANTIC_VERSION,
    )
    from backend.high_scale.origin import ORIGIN_UNWEIGHTED_SEMANTIC_VERSION
    from backend.high_scale.performance import (
        DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION,
        SCATTER_SAMPLE_SIZE,
        SCATTER_SEMANTIC_VERSION,
        TTL_UNWEIGHTED_SEMANTIC_VERSION,
        WATERFALL_UNWEIGHTED_SEMANTIC_VERSION,
    )
    from backend.high_scale.query import (
        _FIELD_ALIASES,
        _PASSTHROUGH_NON_CATALOG_KEYS,
        _SKIP_REQUEST_KEYS,
        _get_request_key_action,
    )

    request_key_actions: dict[str, int] = {}
    for entry in LOG_FIELD_CATALOG:
        k = entry["id"]
        action = _get_request_key_action(k)
        if action != 6:
            request_key_actions[k] = action
    for k in _FIELD_ALIASES:
        action = _get_request_key_action(k)
        if action != 6:
            request_key_actions[k] = action
    for k in _SKIP_REQUEST_KEYS | _PASSTHROUGH_NON_CATALOG_KEYS:
        action = _get_request_key_action(k)
        if action != 6:
            request_key_actions[k] = action

    vcl_enum_maps: list[dict[str, str]] = []
    vcl_enum_idx: dict[str, int] = {}
    for dim_name, mapping in _VCL_ENUM_DECODE_MAP.items():
        vcl_enum_idx[dim_name] = len(vcl_enum_maps)
        vcl_enum_maps.append(dict(mapping))

    dimension_specs: list[list[Any]] = []
    for dim, src, _is_plain in _REQUEST_DIMENSION_SPECS:
        enum_idx: int | None = None
        if dim in _VIRTUAL_CSV_COLUMNS:
            rule_tag = 1
        elif dim == "conn_requests":
            rule_tag = 2
        elif dim in _BOOLEAN_DIMENSIONS:
            rule_tag = 3
        elif dim in _ROUNDED_INT_DIMENSIONS:
            rule_tag = 4
        elif dim in vcl_enum_idx:
            rule_tag = 5
            enum_idx = vcl_enum_idx[dim]
        elif dim == "content_type":
            rule_tag = 6
        elif dim == "cc_flags":
            rule_tag = 7
        elif dim == "resp_vary":
            rule_tag = 8
        else:
            rule_tag = 0
        dimension_specs.append([dim, src, rule_tag, enum_idx])

    projection_config: dict[str, Any] = {
        "dimension_specs": dimension_specs,
        "sentinel_empty_values": sorted(_SENTINEL_EMPTY_VALUES),
        "vcl_enum_maps": vcl_enum_maps,
        "cache_state": {
            "suffixes": [[tok, flag] for tok, flag in _SUFFIXES.items()],
            "base_states": {k: {"outcome": v[0], "origin": v[1]} for k, v in _BASE_STATES.items()},
            "base_prefixes": [[k, {"outcome": v[0], "origin": v[1]}] for k, v in _BASE_PREFIXES.items()],
            "unknown_state": {"outcome": _UNKNOWN[0], "origin": _UNKNOWN[1]},
        },
        "assets": {
            "asset_type_by_ext": dict(_ASSET_TYPE_BY_EXT),
            "compressed_encodings": sorted(_COMPRESSED_ENCODINGS),
            "compressible_exts": sorted(_COMPRESSIBLE_EXT_SET),
            "semantic_version": ASSETS_ROLLUP_SEMANTIC_VERSION,
        },
        "ttl_bit": _BITS["ttl"],
        "hist_bounds": list(HIST_BOUNDS),
        "hist_buckets": HIST_BUCKETS,
        "versions": {
            "origin": ORIGIN_UNWEIGHTED_SEMANTIC_VERSION,
            "perf_dimensions": DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION,
            "perf_scatter_sample_size": SCATTER_SAMPLE_SIZE,
            "perf_scatter": SCATTER_SEMANTIC_VERSION,
            "perf_waterfall": WATERFALL_UNWEIGHTED_SEMANTIC_VERSION,
            "perf_ttl": TTL_UNWEIGHTED_SEMANTIC_VERSION,
        },
    }

    projection_keys = sorted(
        {
            *_NGWAF_CORE_AND_EXTRA_PROJECTION_KEYS,
            *(src for _, src, _ in _REQUEST_DIMENSION_SPECS),
            *_PRESENCE_BITS.keys(),
            *_INSIGHT_BITS.keys(),
            *WAF_RULE_FIELDS,
        }
    )
    return _fast_to_json(
        {
            **_BASE_CONFIG_DICT,
            "event_ns_hex": _EVENT_NAMESPACE.hex,
            "request_key_actions": request_key_actions,
            "vcl_enum_decode": list(_VCL_ENUM_DECODE_MAP.items()),
            "projection_keys": projection_keys,
            "projection_config": projection_config,
        }
    )


def _bind_abi(lib: ctypes.CDLL, abi_version: int = _HS_FAST_ABI_VERSION) -> None:
    lib.hs_fast_free.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    lib.hs_fast_free.restype = None
    lib.hs_fast_handle_create.argtypes = [
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.hs_fast_handle_create.restype = ctypes.c_int32
    lib.hs_fast_handle_free.argtypes = [ctypes.c_void_p]
    lib.hs_fast_handle_free.restype = None
    lib.hs_fast_encode_request_facts_v3.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.hs_fast_encode_request_facts_v3.restype = ctypes.c_int32
    lib.hs_fast_prepare_request_batch_v5.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.hs_fast_prepare_request_batch_v5.restype = ctypes.c_int32
    lib.hs_fast_prepared_batch_free.argtypes = [ctypes.c_void_p]
    lib.hs_fast_prepared_batch_free.restype = None
    lib.hs_fast_finalize_request_batch_v5.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_size_t,
        ctypes.c_uint8,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.hs_fast_finalize_request_batch_v5.restype = ctypes.c_int32
    lib.hs_fast_finalize_request_batch_v6.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_size_t,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.hs_fast_finalize_request_batch_v6.restype = ctypes.c_int32
    if abi_version >= 7:
        lib.hs_fast_finalize_request_batch_v7.argtypes = [
            ctypes.c_void_p,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t),
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(ctypes.c_size_t),
        ]
        lib.hs_fast_finalize_request_batch_v7.restype = ctypes.c_int32
    if abi_version >= 8:
        lib.hs_fast_finalize_request_batch_v8.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v8.restype = ctypes.c_int32
    if abi_version >= 9:
        lib.hs_fast_finalize_request_batch_v9.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v9.restype = ctypes.c_int32
    if abi_version >= 10:
        lib.hs_fast_finalize_request_batch_v10.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v10.restype = ctypes.c_int32
    if abi_version >= 11:
        lib.hs_fast_finalize_request_batch_v11.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v11.restype = ctypes.c_int32
    if abi_version >= 12:
        lib.hs_fast_finalize_request_batch_v12.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v12.restype = ctypes.c_int32
    if abi_version >= 13:
        lib.hs_fast_finalize_request_batch_v13.argtypes = lib.hs_fast_finalize_request_batch_v7.argtypes
        lib.hs_fast_finalize_request_batch_v13.restype = ctypes.c_int32


def _load_library() -> tuple[ctypes.CDLL, ctypes.c_void_p] | None:
    global _LIB, _HANDLE, _LIB_CHECKED
    if _LIB_CHECKED:
        return (_LIB, _HANDLE) if _LIB is not None and _HANDLE is not None else None
    with _LOAD_LOCK:
        if _LIB_CHECKED:
            return (_LIB, _HANDLE) if _LIB is not None and _HANDLE is not None else None
        _LIB_CHECKED = True
        _LIB = None
        _HANDLE = None
        if os.getenv("FLA_DISABLE_NATIVE_INGEST", "").strip().lower() in {"1", "true", "yes"}:
            return None
        path = _find_library()
        if path is None:
            return None
        try:
            lib = ctypes.CDLL(str(path))
            lib.hs_fast_version.argtypes = []
            lib.hs_fast_version.restype = ctypes.c_uint32
            abi_version = int(lib.hs_fast_version())
            if abi_version not in _SUPPORTED_ABI_VERSIONS:
                logger.warning("hs_fast library %s has unsupported ABI version %s", path, abi_version)
                return None
            _bind_abi(lib, abi_version)
            cfg_bytes = _build_handle_config_bytes()
            handle = ctypes.c_void_p()
            rc = lib.hs_fast_handle_create(cfg_bytes, len(cfg_bytes), ctypes.byref(handle))
            if rc != 0 or not handle.value:
                logger.warning("hs_fast handle initialization failed for %s (rc=%s)", path, rc)
                return None
            _LIB = lib
            _HANDLE = handle
            logger.info("Loaded native hs_fast encoder (ABI v%d) from %s", abi_version, path)
        except OSError as exc:
            logger.debug("hs_fast library unavailable (%s); using Python encoder", exc)
            _LIB = None
            _HANDLE = None
        return (_LIB, _HANDLE) if _LIB is not None and _HANDLE is not None else None


def native_abi_version() -> int:
    loaded = _load_library()
    return int(loaded[0].hs_fast_version()) if loaded is not None else 0


def native_available() -> bool:
    return _load_library() is not None


def _ts_to_ms(value: Any) -> int | None:
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        try:
            dt = _parse_iso_utc_cached(s)
        except ValueError:
            return None
    elif isinstance(value, datetime):
        dt = (value.replace(tzinfo=UTC) if value.tzinfo is None else value).astimezone(UTC)
    elif isinstance(value, date):
        dt = datetime(value.year, value.month, value.day, tzinfo=UTC)
    else:
        return None
    delta = dt - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def _ts_dt_to_ms(dt: datetime) -> int:
    delta = dt - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000


def encode_request_facts_rb_zstd(
    service_id: str,
    batch_uuid: str,
    rows: Sequence[dict[str, Any]],
) -> tuple[bytes, datetime, datetime] | None:
    """Encode a chunk of ``request_facts`` rows into zstd-compressed ClickHouse RowBinary.

    Returns ``(compressed_bytes, min_event_ts, max_event_ts)``, or ``None`` whenever the native
    library is unavailable or any row requires the Python fallback path.
    """
    loaded = _load_library()
    if loaded is None or not rows:
        return None
    lib, handle = loaded
    drop_keys = _DROP_SAFE_CORE_KEYS
    meta: list[Any] = []
    min_dt: datetime | None = None
    max_dt: datetime | None = None
    for row in rows:
        if not isinstance(row, dict) or row.get("_record_kind") == "event":
            return None
        event_id = row.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            return None
        raw_json = row.get("raw_json")
        if not isinstance(raw_json, str) or not raw_json or "\n" in raw_json:
            return None
        ts_val = row.get("timestamp")
        if isinstance(ts_val, str):
            s = ts_val.strip()
            if not s:
                return None
            try:
                ts_dt = _parse_iso_utc_cached(s)
            except ValueError:
                return None
        elif isinstance(ts_val, datetime):
            ts_dt = (ts_val.replace(tzinfo=UTC) if ts_val.tzinfo is None else ts_val).astimezone(UTC)
        elif isinstance(ts_val, date):
            ts_dt = datetime(ts_val.year, ts_val.month, ts_val.day, tzinfo=UTC)
        else:
            return None
        ts_ms_field = row.get("ts_ms")
        if isinstance(ts_ms_field, int) and not isinstance(ts_ms_field, bool):
            ts_dt = recover_request_timestamp(ts_dt, ts_ms_field)
        if min_dt is None or ts_dt < min_dt:
            min_dt = ts_dt
        if max_dt is None or ts_dt > max_dt:
            max_dt = ts_dt
        event_ms = _ts_dt_to_ms(ts_dt)
        ingest_ms = _ts_to_ms(row["ingest_timestamp"]) if "ingest_timestamp" in row else event_ms
        if ingest_ms is None:
            return None
        src_key = row.get("source_object_key")
        src_ver = row.get("source_object_version")
        line_ord = row.get("line_ordinal")
        xform_ver = row.get("transform_version")
        if (
            not isinstance(src_key, str)
            or not isinstance(src_ver, str)
            or isinstance(line_ord, bool)
            or not isinstance(line_ord, int)
            or line_ord < 0
            or not isinstance(xform_ver, str)
        ):
            return None
        country = row.get("country")
        if country is None:
            country = ""
        elif not isinstance(country, str):
            return None
        client_ip = row.get("client_ip") or row.get("ip")
        if client_ip is None:
            client_ip = ""
        elif not isinstance(client_ip, str):
            return None
        url = row.get("url")
        if url is None:
            url = ""
        elif not isinstance(url, str):
            return None
        cmcd_raw = row.get("cmcd") or {}
        if not isinstance(cmcd_raw, dict):
            return None
        cmcd_pairs: list[tuple[str, str]] | None = None
        if cmcd_raw:
            cmcd_pairs = []
            for k, v in cmcd_raw.items():
                if v is None and isinstance(k, str):
                    continue
                if not isinstance(k, str) or not isinstance(v, str):
                    return None
                cmcd_pairs.append((k, v))
        if "retrans" in row:
            raw_for_retrans: str | None = raw_json if row["retrans"] is not None else None
        else:
            cf = row.get("custom_fields")
            raw_for_retrans = (
                raw_json if (type(cf) is dict or isinstance(cf, Mapping)) and cf.get("retrans") is not None else None
            )
        payload_row = row.copy()
        for dk in drop_keys:
            payload_row.pop(dk, None)
        meta.append(
            [
                event_id,
                event_ms,
                ingest_ms,
                src_key,
                src_ver,
                line_ord,
                xform_ver,
                country,
                client_ip,
                url,
                payload_row,
                cmcd_pairs,
                raw_for_retrans,
            ]
        )

    service_bytes = service_id.encode("utf-8")
    batch_uuid_bytes = uuid.UUID(batch_uuid).bytes
    try:
        meta_bytes = _fast_to_json(meta)
    except (TypeError, ValueError):
        return None

    out_ptr = ctypes.c_void_p()
    out_len = ctypes.c_size_t()
    rc = lib.hs_fast_encode_request_facts_v3(
        handle,
        service_bytes,
        len(service_bytes),
        batch_uuid_bytes,
        meta_bytes,
        len(meta_bytes),
        ctypes.byref(out_ptr),
        ctypes.byref(out_len),
    )
    if rc != 0 or not out_ptr.value or min_dt is None or max_dt is None:
        return None
    try:
        return (ctypes.string_at(out_ptr.value, out_len.value), min_dt, max_dt)
    finally:
        lib.hs_fast_free(out_ptr, out_len.value)


@dataclass(frozen=True)
class PreparedSourceInfo:
    """Per-source metadata returned by Phase B.2 multi-source prepare."""

    source_object_key: str
    source_object_version: str
    waf_req_ids: tuple[str, ...]
    dead_letters: tuple[tuple[int, bytes, str], ...]
    decoded_rows: int
    accepted_rows: int
    quarantined_rows: int
    decoded_bytes: int
    log_lines: int
    error: str | None = None


class PreparedRequestBatch:
    """Owns a native ``HsFastPreparedBatch`` handle from Phase B.2 step 1."""

    def __init__(
        self,
        *,
        lib: ctypes.CDLL,
        handle: ctypes.c_void_p,
        ptr: ctypes.c_void_p,
        sources: tuple[PreparedSourceInfo, ...],
        waf_req_ids: tuple[str, ...],
        deferred_from_index: int | None,
        abi_version: int = _HS_FAST_ABI_VERSION,
    ) -> None:
        self._lib = lib
        self._handle = handle
        self._abi_version = abi_version
        self._prepared_free = lib.hs_fast_prepared_batch_free
        self._ptr: ctypes.c_void_p | None = ptr
        self._lock = threading.Lock()
        self.sources = sources
        self.waf_req_ids = waf_req_ids
        self.deferred_from_index = deferred_from_index

    def close(self) -> None:
        with self._lock:
            ptr = self._ptr
            self._ptr = None
        if ptr is not None and ptr.value:
            self._prepared_free(ptr)

    def __enter__(self) -> PreparedRequestBatch:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        ptr = getattr(self, "_ptr", None)
        if ptr is not None and ptr.value:
            self._ptr = None
            self._prepared_free(ptr)


class PreparedRequestObject:
    """Single-source wrapper over ``PreparedRequestBatch``."""

    def __init__(self, batch: PreparedRequestBatch) -> None:
        src = batch.sources[0]
        self._batch = batch
        self.waf_req_ids = batch.waf_req_ids
        self.dead_letters = src.dead_letters
        self.decoded_rows = src.decoded_rows
        self.accepted_rows = src.accepted_rows
        self.quarantined_rows = src.quarantined_rows
        self.decoded_bytes = src.decoded_bytes
        self.log_lines = src.log_lines

    def close(self) -> None:
        self._batch.close()

    def __enter__(self) -> PreparedRequestObject:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


@dataclass(frozen=True)
class PreEncodedDerivedTable:
    """Pre-encoded zstd RowBinary chunk and canonical SHA-256 digest for an aggregate or CMCD table."""

    domain: str
    rb_zstd: bytes
    uncomp_bytes: int
    row_count: int
    digest: str
    min_ts: datetime
    max_ts: datetime
    touched_hours: tuple[datetime, ...] = ()
    weighted: bool = False
    cmcd_cols: bool = False


@dataclass(frozen=True)
class FinalizedRequestObject:
    """Outputs of Phase B/C/D step 2: pre-split zstd RowBinary chunks, digest, bounds, projections, and derived RB."""

    rb_zstd_chunks: tuple[tuple[bytes, int], ...]
    chunk_uncomp_bytes: tuple[int, ...]
    digest: str
    row_count: int
    min_ts: datetime | None
    max_ts: datetime | None
    slim_rows: list[dict[str, Any]] = field(default_factory=list)
    rb_zstd_chunks_v2: tuple[tuple[bytes, int], ...] = ()
    chunk_uncomp_bytes_v2: tuple[int, ...] = ()
    projections: RequestProjections | None = None
    cmcd_events: list[dict[str, Any]] = field(default_factory=list)
    derived_rb: dict[str, PreEncodedDerivedTable] = field(default_factory=dict)


def _take_native_bytes(lib: ctypes.CDLL, ptr: ctypes.c_void_p, length: ctypes.c_size_t) -> bytes:
    if not ptr.value:
        return b""
    try:
        return ctypes.string_at(ptr.value, length.value)
    finally:
        lib.hs_fast_free(ptr, length.value)


def prepare_request_batch(
    sources: Sequence[tuple[str, str, bytes]],
    *,
    service_id: str,
    transform_version: str,
    max_batch_decoded_bytes: int = _DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> PreparedRequestBatch | None:
    """Run Phase B.2 multi-source step 1 in Rust over one contiguous payload buffer.

    Returns ``None`` when the native library is unavailable or any row needs Python fallback.
    Raises ``ValueError`` on fatal single-source / source-0 payload errors.
    """
    loaded = _load_library()
    if loaded is None:
        return None
    if not sources:
        raise ValueError("sources must be non-empty")
    if max_batch_decoded_bytes <= 0:
        raise ValueError("max_batch_decoded_bytes must be positive")
    lib, handle = loaded
    service_b = service_id.encode("utf-8")
    xform_b = transform_version.encode("utf-8")

    sources_meta: list[list[Any]] = []
    offset = 0
    for obj_key, obj_ver, payload in sources:
        sources_meta.append([obj_key, obj_ver, offset, len(payload)])
        offset += len(payload)
    raw_concat = sources[0][2] if len(sources) == 1 else b"".join(p for _, _, p in sources)
    sources_meta_b = _fast_to_json(sources_meta)

    out_prepared = ctypes.c_void_p()
    out_waf_ptr = ctypes.c_void_p()
    out_waf_len = ctypes.c_size_t()
    out_meta_ptr = ctypes.c_void_p()
    out_meta_len = ctypes.c_size_t()
    rc = lib.hs_fast_prepare_request_batch_v5(
        handle,
        raw_concat if raw_concat else None,
        len(raw_concat),
        sources_meta_b,
        len(sources_meta_b),
        max_batch_decoded_bytes,
        service_b,
        len(service_b),
        xform_b,
        len(xform_b),
        ctypes.byref(out_prepared),
        ctypes.byref(out_waf_ptr),
        ctypes.byref(out_waf_len),
        ctypes.byref(out_meta_ptr),
        ctypes.byref(out_meta_len),
    )
    if rc == 3:
        err_bytes = _take_native_bytes(lib, out_meta_ptr, out_meta_len)
        _take_native_bytes(lib, out_waf_ptr, out_waf_len)
        msg = "invalid source payload"
        if err_bytes:
            parsed_err = _fast_from_json(err_bytes)
            if isinstance(parsed_err, dict) and isinstance(parsed_err.get("error"), str):
                msg = parsed_err["error"]
        raise ValueError(msg)
    if rc != 0 or not out_prepared.value:
        _take_native_bytes(lib, out_waf_ptr, out_waf_len)
        _take_native_bytes(lib, out_meta_ptr, out_meta_len)
        if out_prepared.value:
            lib.hs_fast_prepared_batch_free(out_prepared)
        return None
    waf_bytes = _take_native_bytes(lib, out_waf_ptr, out_waf_len)
    meta_bytes = _take_native_bytes(lib, out_meta_ptr, out_meta_len)
    waf_ids = tuple(_fast_from_json(waf_bytes))
    meta = _fast_from_json(meta_bytes)
    prepared_sources: list[PreparedSourceInfo] = []
    for idx, entry in enumerate(meta["sources"]):
        obj_key, obj_ver, _ = sources[idx]
        dead_letters = tuple(
            (int(ord_), base64.b64decode(b64), str(reason)) for ord_, b64, reason in entry["dead_letters"]
        )
        prepared_sources.append(
            PreparedSourceInfo(
                source_object_key=obj_key,
                source_object_version=obj_ver,
                waf_req_ids=tuple(entry["waf_req_ids"]),
                dead_letters=dead_letters,
                decoded_rows=int(entry["decoded_rows"]),
                accepted_rows=int(entry["accepted_rows"]),
                quarantined_rows=int(entry["quarantined_rows"]),
                decoded_bytes=int(entry["decoded_bytes"]),
                log_lines=int(entry["log_lines"]),
                error=None if entry["error"] is None else str(entry["error"]),
            )
        )
    deferred_raw = meta["deferred_from_index"]
    deferred_from = None if deferred_raw is None else int(deferred_raw)
    return PreparedRequestBatch(
        lib=lib,
        handle=handle,
        ptr=out_prepared,
        sources=tuple(prepared_sources),
        waf_req_ids=waf_ids,
        deferred_from_index=deferred_from,
        abi_version=int(lib.hs_fast_version()),
    )


def prepare_request_object(
    raw_payload: bytes,
    *,
    service_id: str,
    source_object_key: str,
    source_object_version: str,
    transform_version: str,
    max_decompressed_bytes: int = _DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> PreparedRequestObject | None:
    """Single-source wrapper around ``prepare_request_batch``."""
    batch = prepare_request_batch(
        [(source_object_key, source_object_version, raw_payload)],
        service_id=service_id,
        transform_version=transform_version,
        max_batch_decoded_bytes=max_decompressed_bytes,
    )
    if batch is None:
        return None
    return PreparedRequestObject(batch)


def _build_request_projections_from_native(raw: Mapping[str, Any]) -> RequestProjections:
    from backend.high_scale.network import NetworkProjection
    from backend.high_scale.origin import OriginProjection
    from backend.high_scale.performance import PerformanceProjection
    from backend.high_scale.request_projections import AssetsProjection, RequestProjections
    from backend.high_scale.security import SecurityProjection

    origin = raw["origin"]
    perf = raw["performance"]
    sec = raw["security"]
    net = raw["network"]
    assets = raw["assets"]
    return RequestProjections(
        dimension_counts=tuple(raw["dimension_counts"]),
        origin=OriginProjection(
            summary_rows=tuple(origin["summary_rows"]),
            dimension_rows=tuple(origin["dimension_rows"]),
        ),
        performance=PerformanceProjection(
            dimension_rows=tuple(perf["dimension_rows"]),
            summary_rows=tuple(perf["summary_rows"]),
            scatter_rows=tuple(perf["scatter_rows"]),
        ),
        security=SecurityProjection(dimension_rows=tuple(sec["dimension_rows"])),
        network=NetworkProjection(dimension_rows=tuple(net["dimension_rows"])),
        assets=AssetsProjection(
            dimension_rows=tuple(assets["dimension_rows"]),
            hotspot_rows=tuple(assets["hotspot_rows"]),
        ),
    )


def finalize_request_batch(
    prepared: PreparedRequestBatch,
    source_indices: Sequence[int],
    batch_uuid: str,
    *,
    ngwaf_bots: Mapping[str, tuple[Any, Any, Any]] | None = None,
    max_chunk_bytes: int = _DEFAULT_MAX_CHUNK_BYTES,
    emit_v2: bool = False,
    emit_projections: bool = False,
    emit_assets_rollup: bool = False,
    derived_batch_uuids: Mapping[str, str] | None = None,
    omit_projections_json: bool = False,
    emit_value_rollup: bool = False,
    emit_cmcd_rollup: bool = False,
    emit_session_rollup: bool = False,
    emit_weighted_rollups: bool = False,
    emit_cmcd_cols: bool = False,
    omit_v1: bool = False,
) -> FinalizedRequestObject | None:
    """Run Phase B/C/D step 2 in Rust for surviving ``source_indices`` without re-preparing."""
    ptr = prepared._ptr
    if ptr is None or not ptr.value:
        raise ValueError("PreparedRequestBatch is already closed")
    if not source_indices:
        raise ValueError("source_indices must be non-empty")
    want_derived = derived_batch_uuids is not None
    if want_derived and not emit_projections:
        raise ValueError("derived_batch_uuids requires emit_projections=True")
    if omit_projections_json and not want_derived:
        raise ValueError("omit_projections_json requires derived_batch_uuids")
    if (emit_value_rollup or emit_cmcd_rollup or emit_session_rollup or emit_cmcd_cols) and not want_derived:
        raise ValueError(
            "emit_value_rollup/emit_cmcd_rollup/emit_session_rollup/emit_cmcd_cols require derived_batch_uuids"
        )
    if emit_weighted_rollups and not emit_projections:
        raise ValueError("emit_weighted_rollups requires emit_projections=True")
    if omit_v1 and not emit_v2:
        raise ValueError("omit_v1 requires emit_v2=True")
    if (want_derived or omit_projections_json) and prepared._abi_version < 7:
        return None
    if (emit_value_rollup or emit_cmcd_rollup) and prepared._abi_version < 8:
        return None
    if emit_session_rollup and prepared._abi_version < 9:
        return None
    if emit_weighted_rollups and prepared._abi_version < 10:
        return None
    if emit_v2 and prepared._abi_version < 11:
        return None
    if emit_cmcd_cols and prepared._abi_version < 12:
        return None
    if omit_v1 and prepared._abi_version < 13:
        return None
    indices_arr = (ctypes.c_size_t * len(source_indices))(*source_indices)
    batch_uuid_bytes = uuid.UUID(batch_uuid).bytes
    ngwaf_bytes = _fast_to_json({str(k): list(v) for k, v in ngwaf_bots.items()}) if ngwaf_bots else b""
    flags = 0
    if emit_v2:
        flags |= FINALIZE_FLAG_EMIT_V2
    if emit_projections:
        flags |= FINALIZE_FLAG_EMIT_PROJECTIONS
    if emit_projections and emit_assets_rollup:
        flags |= FINALIZE_FLAG_EMIT_ASSETS_ROLLUP
    if want_derived:
        flags |= FINALIZE_FLAG_EMIT_DERIVED_RB
    if omit_projections_json:
        flags |= FINALIZE_FLAG_OMIT_PROJECTIONS_JSON
    if emit_value_rollup:
        flags |= FINALIZE_FLAG_EMIT_VALUE_ROLLUP
    if emit_cmcd_rollup:
        flags |= FINALIZE_FLAG_EMIT_CMCD_ROLLUP
    if emit_session_rollup:
        flags |= FINALIZE_FLAG_EMIT_SESSION_ROLLUP
    if emit_weighted_rollups:
        flags |= FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS
    if emit_cmcd_cols:
        flags |= FINALIZE_FLAG_EMIT_CMCD_COLS
    if omit_v1:
        flags |= FINALIZE_FLAG_OMIT_V1
    out_ptr = ctypes.c_void_p()
    out_len = ctypes.c_size_t()
    if prepared._abi_version >= 7:
        derived_bytes = (
            _fast_to_json({str(k): str(v) for k, v in derived_batch_uuids.items()}) if derived_batch_uuids else b""
        )
        fn = (
            prepared._lib.hs_fast_finalize_request_batch_v13
            if prepared._abi_version >= 13
            else prepared._lib.hs_fast_finalize_request_batch_v12
            if prepared._abi_version >= 12
            else prepared._lib.hs_fast_finalize_request_batch_v11
            if prepared._abi_version >= 11
            else prepared._lib.hs_fast_finalize_request_batch_v10
            if prepared._abi_version >= 10
            else prepared._lib.hs_fast_finalize_request_batch_v9
            if prepared._abi_version >= 9
            else prepared._lib.hs_fast_finalize_request_batch_v8
            if prepared._abi_version >= 8
            else prepared._lib.hs_fast_finalize_request_batch_v7
        )
        rc = fn(
            prepared._handle,
            ptr,
            indices_arr,
            len(source_indices),
            batch_uuid_bytes,
            ngwaf_bytes if ngwaf_bytes else None,
            len(ngwaf_bytes),
            derived_bytes if derived_bytes else None,
            len(derived_bytes),
            max(0, int(max_chunk_bytes)),
            flags,
            ctypes.byref(out_ptr),
            ctypes.byref(out_len),
        )
    else:
        rc = prepared._lib.hs_fast_finalize_request_batch_v6(
            prepared._handle,
            ptr,
            indices_arr,
            len(source_indices),
            batch_uuid_bytes,
            ngwaf_bytes if ngwaf_bytes else None,
            len(ngwaf_bytes),
            max(0, int(max_chunk_bytes)),
            flags,
            ctypes.byref(out_ptr),
            ctypes.byref(out_len),
        )
    if rc != 0 or not out_ptr.value:
        _take_native_bytes(prepared._lib, out_ptr, out_len)
        return None
    envelope = _take_native_bytes(prepared._lib, out_ptr, out_len)
    if len(envelope) < 4:
        return None
    (meta_len,) = struct.unpack_from("<I", envelope, 0)
    meta_end = 4 + meta_len
    if meta_end > len(envelope):
        return None
    meta = _fast_from_json(envelope[4:meta_end])
    offset = meta_end
    chunks: list[tuple[bytes, int]] = []
    uncomp_sizes: list[int] = []
    for entry in meta["chunks"]:
        zlen = int(entry["zstd_len"])
        chunks.append((envelope[offset : offset + zlen], int(entry["row_count"])))
        uncomp_sizes.append(int(entry["uncomp_bytes"]))
        offset += zlen
    chunks_v2: list[tuple[bytes, int]] = []
    uncomp_sizes_v2: list[int] = []
    if "chunks_v2" in meta:
        for entry in meta["chunks_v2"]:
            zlen = int(entry["zstd_len"])
            chunks_v2.append((envelope[offset : offset + zlen], int(entry["row_count"])))
            uncomp_sizes_v2.append(int(entry["uncomp_bytes"]))
            offset += zlen
    derived_rb: dict[str, PreEncodedDerivedTable] = {}
    if "derived_rb" in meta:
        for entry in meta["derived_rb"]:
            zlen = int(entry["zstd_len"])
            domain = str(entry["domain"])
            hours_raw = entry.get("touched_hours_ms")
            hours = tuple(_EPOCH + timedelta(milliseconds=int(ms)) for ms in hours_raw) if hours_raw else ()
            derived_rb[domain] = PreEncodedDerivedTable(
                domain=domain,
                rb_zstd=envelope[offset : offset + zlen],
                uncomp_bytes=int(entry["uncomp_bytes"]),
                row_count=int(entry["row_count"]),
                digest=str(entry["digest"]),
                min_ts=_EPOCH + timedelta(milliseconds=int(entry["min_ts_ms"])),
                max_ts=_EPOCH + timedelta(milliseconds=int(entry["max_ts_ms"])),
                touched_hours=hours,
                weighted=bool(entry.get("weighted", False)),
                cmcd_cols=bool(entry.get("cmcd_cols", False)),
            )
            offset += zlen
    if offset != len(envelope):
        return None
    min_ms = meta["min_ts_ms"]
    max_ms = meta["max_ts_ms"]
    if emit_projections:
        if "slim_rows" in meta:
            return None
        if omit_projections_json:
            if "projections" in meta or "cmcd_events" in meta:
                return None
            return FinalizedRequestObject(
                rb_zstd_chunks=tuple(chunks),
                chunk_uncomp_bytes=tuple(uncomp_sizes),
                digest=str(meta["digest"]),
                row_count=int(meta["row_count"]),
                min_ts=None if min_ms is None else _EPOCH + timedelta(milliseconds=int(min_ms)),
                max_ts=None if max_ms is None else _EPOCH + timedelta(milliseconds=int(max_ms)),
                slim_rows=[],
                rb_zstd_chunks_v2=tuple(chunks_v2),
                chunk_uncomp_bytes_v2=tuple(uncomp_sizes_v2),
                projections=None,
                cmcd_events=[],
                derived_rb=derived_rb,
            )
        if "projections" not in meta or "cmcd_events" not in meta:
            return None
        return FinalizedRequestObject(
            rb_zstd_chunks=tuple(chunks),
            chunk_uncomp_bytes=tuple(uncomp_sizes),
            digest=str(meta["digest"]),
            row_count=int(meta["row_count"]),
            min_ts=None if min_ms is None else _EPOCH + timedelta(milliseconds=int(min_ms)),
            max_ts=None if max_ms is None else _EPOCH + timedelta(milliseconds=int(max_ms)),
            slim_rows=[],
            rb_zstd_chunks_v2=tuple(chunks_v2),
            chunk_uncomp_bytes_v2=tuple(uncomp_sizes_v2),
            projections=_build_request_projections_from_native(meta["projections"]),
            cmcd_events=meta["cmcd_events"],
            derived_rb=derived_rb,
        )
    return FinalizedRequestObject(
        rb_zstd_chunks=tuple(chunks),
        chunk_uncomp_bytes=tuple(uncomp_sizes),
        digest=str(meta["digest"]),
        row_count=int(meta["row_count"]),
        min_ts=None if min_ms is None else _EPOCH + timedelta(milliseconds=int(min_ms)),
        max_ts=None if max_ms is None else _EPOCH + timedelta(milliseconds=int(max_ms)),
        slim_rows=meta["slim_rows"],
        rb_zstd_chunks_v2=tuple(chunks_v2),
        chunk_uncomp_bytes_v2=tuple(uncomp_sizes_v2),
    )


def finalize_request_object(
    prepared: PreparedRequestObject,
    batch_uuid: str,
    *,
    ngwaf_bots: Mapping[str, tuple[Any, Any, Any]] | None = None,
    max_chunk_bytes: int = _DEFAULT_MAX_CHUNK_BYTES,
    emit_v2: bool = False,
    emit_projections: bool = False,
    emit_assets_rollup: bool = False,
    derived_batch_uuids: Mapping[str, str] | None = None,
    omit_projections_json: bool = False,
    emit_value_rollup: bool = False,
    emit_cmcd_rollup: bool = False,
    emit_session_rollup: bool = False,
    emit_weighted_rollups: bool = False,
    emit_cmcd_cols: bool = False,
    omit_v1: bool = False,
) -> FinalizedRequestObject | None:
    """Single-source wrapper around ``finalize_request_batch``."""
    return finalize_request_batch(
        prepared._batch,
        (0,),
        batch_uuid,
        ngwaf_bots=ngwaf_bots,
        max_chunk_bytes=max_chunk_bytes,
        emit_v2=emit_v2,
        emit_projections=emit_projections,
        emit_assets_rollup=emit_assets_rollup,
        derived_batch_uuids=derived_batch_uuids,
        omit_projections_json=omit_projections_json,
        emit_value_rollup=emit_value_rollup,
        emit_cmcd_rollup=emit_cmcd_rollup,
        emit_session_rollup=emit_session_rollup,
        emit_weighted_rollups=emit_weighted_rollups,
        emit_cmcd_cols=emit_cmcd_cols,
        omit_v1=omit_v1,
    )
