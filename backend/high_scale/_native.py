"""Optional ctypes bridge to the Rust ``hs_fast`` ClickHouse RowBinary + zstd encoder."""

from __future__ import annotations

import atexit
import ctypes
import logging
import os
import sys
import threading
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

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
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_LIB_EXT = ".dylib" if sys.platform == "darwin" else ".so"
_BASE_CONFIG_DICT: dict[str, Any] = {
    "promoted_keys": list(PROMOTED_CF_KEYS),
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


def _load_library() -> tuple[ctypes.CDLL, ctypes.c_void_p] | None:
    global _LIB, _HANDLE, _LIB_CHECKED, _EVENT_NAMESPACE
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
            if lib.hs_fast_version() != 3:
                logger.warning("hs_fast library %s has unsupported ABI version", path)
                return None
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
            if _EVENT_NAMESPACE is None:
                from backend.high_scale.archive.clickhouse_batch import _EVENT_NAMESPACE as cb_ns

                _EVENT_NAMESPACE = cb_ns
            cfg_bytes = _fast_to_json(
                {
                    **_BASE_CONFIG_DICT,
                    "event_ns_hex": _EVENT_NAMESPACE.hex,
                }
            )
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
