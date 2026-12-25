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
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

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


_HS_FAST_ABI_VERSION = 5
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
)


def _build_handle_config_bytes() -> bytes:
    global _EVENT_NAMESPACE
    if _EVENT_NAMESPACE is None:
        from backend.high_scale.archive.clickhouse_batch import _EVENT_NAMESPACE as cb_ns

        _EVENT_NAMESPACE = cb_ns
    from backend.core.log_fields import LOG_FIELD_CATALOG
    from backend.high_scale._common import _VCL_ENUM_DECODE_MAP
    from backend.high_scale.ingest_controller.service import _REQUEST_DIMENSION_SPECS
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
        }
    )


def _bind_abi(lib: ctypes.CDLL) -> None:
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
            if lib.hs_fast_version() != _HS_FAST_ABI_VERSION:
                logger.warning("hs_fast library %s has unsupported ABI version", path)
                return None
            _bind_abi(lib)
            cfg_bytes = _build_handle_config_bytes()
            handle = ctypes.c_void_p()
            rc = lib.hs_fast_handle_create(cfg_bytes, len(cfg_bytes), ctypes.byref(handle))
            if rc != 0 or not handle.value:
                logger.warning("hs_fast handle initialization failed for %s (rc=%s)", path, rc)
                return None
            _LIB = lib
            _HANDLE = handle
            logger.info("Loaded native hs_fast encoder from %s", path)
        except OSError as exc:
            logger.debug("hs_fast library unavailable (%s); using Python encoder", exc)
            _LIB = None
            _HANDLE = None
        return (_LIB, _HANDLE) if _LIB is not None and _HANDLE is not None else None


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
    ) -> None:
        self._lib = lib
        self._handle = handle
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
class FinalizedRequestObject:
    """Outputs of Phase B step 2: pre-split zstd RowBinary chunks, digest, bounds, and slim dicts."""

    rb_zstd_chunks: tuple[tuple[bytes, int], ...]
    chunk_uncomp_bytes: tuple[int, ...]
    digest: str
    row_count: int
    min_ts: datetime | None
    max_ts: datetime | None
    slim_rows: list[dict[str, Any]]
    rb_zstd_chunks_v2: tuple[tuple[bytes, int], ...] = ()
    chunk_uncomp_bytes_v2: tuple[int, ...] = ()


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


def finalize_request_batch(
    prepared: PreparedRequestBatch,
    source_indices: Sequence[int],
    batch_uuid: str,
    *,
    ngwaf_bots: Mapping[str, tuple[Any, Any, Any]] | None = None,
    max_chunk_bytes: int = _DEFAULT_MAX_CHUNK_BYTES,
    emit_v2: bool = False,
) -> FinalizedRequestObject | None:
    """Run Phase B.2 step 2 in Rust for surviving ``source_indices`` without re-preparing."""
    ptr = prepared._ptr
    if ptr is None or not ptr.value:
        raise ValueError("PreparedRequestBatch is already closed")
    if not source_indices:
        raise ValueError("source_indices must be non-empty")
    indices_arr = (ctypes.c_size_t * len(source_indices))(*source_indices)
    batch_uuid_bytes = uuid.UUID(batch_uuid).bytes
    ngwaf_bytes = _fast_to_json({str(k): list(v) for k, v in ngwaf_bots.items()}) if ngwaf_bots else b""
    out_ptr = ctypes.c_void_p()
    out_len = ctypes.c_size_t()
    rc = prepared._lib.hs_fast_finalize_request_batch_v5(
        prepared._handle,
        ptr,
        indices_arr,
        len(source_indices),
        batch_uuid_bytes,
        ngwaf_bytes if ngwaf_bytes else None,
        len(ngwaf_bytes),
        max(0, int(max_chunk_bytes)),
        1 if emit_v2 else 0,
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
    if offset != len(envelope):
        return None
    min_ms = meta["min_ts_ms"]
    max_ms = meta["max_ts_ms"]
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
) -> FinalizedRequestObject | None:
    """Single-source wrapper around ``finalize_request_batch``."""
    return finalize_request_batch(
        prepared._batch,
        (0,),
        batch_uuid,
        ngwaf_bots=ngwaf_bots,
        max_chunk_bytes=max_chunk_bytes,
        emit_v2=emit_v2,
    )
