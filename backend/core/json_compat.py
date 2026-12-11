"""JSON codec with the exact orjson semantics persisted digests and manifests were built with.

orjson was removed for unpatched critical vulnerabilities (CDTOOL-1949). Event digests, batch digests and
rebuilt manifests compare against values produced by orjson, so decoding and encoding here must match it
value-for-value and byte-for-byte; ``tests/core/test_json_compat.py`` fuzzes that parity.
"""

from __future__ import annotations

import dataclasses
import enum
import json
import math
import uuid
from datetime import date, datetime, time
from typing import Any

from pydantic_core import from_json, to_json

_I64_MIN = -(2**63)
_U64_MAX = 2**64 - 1
# Only a 19+ digit run or a 3+ digit positive exponent can leave orjson's int range or overflow a double
# (negative exponents underflow to 0.0 in both). Folding digits first keeps this to two substring searches.
_DIGITS_AS_ZERO = bytes.maketrans(b"0123456789E", b"0000000000e")
_WIDE_INT = b"0" * 19
_SCALAR_TYPES = frozenset({str, int, float, bool, type(None)})
_STR_TYPE = frozenset({str})


def _has_wide_number(raw: bytes) -> bool:
    shape = raw.translate(_DIGITS_AS_ZERO, b"+")
    return _WIDE_INT in shape or b"e000" in shape


def _has_wide_int(encoded: bytes) -> bool:
    return _WIDE_INT in encoded.translate(_DIGITS_AS_ZERO)


_MAX_DEPTH = 1024


def loads(data: bytes | bytearray | str) -> Any:
    """Parse like ``orjson.loads``: strict JSON, wide ints become floats, overflowing numbers are errors."""
    try:
        value = from_json(data, allow_inf_nan=False)
    except ValueError as exc:
        # pydantic_core stops at depth 200; orjson accepted up to 1024.
        if "recursion limit exceeded" not in str(exc):
            raise
        return _loads_deep(data)
    raw = data.encode("utf-8", "surrogatepass") if isinstance(data, str) else bytes(data)
    if _has_wide_number(raw):
        value = _narrow_numbers(value)
    return value


def _reject_constant(name: str) -> Any:
    raise ValueError(f"invalid JSON constant {name}")


def _parse_int(text: str) -> int | float:
    value = int(text)
    return value if _I64_MIN <= value <= _U64_MAX else _parse_float(text)


def _parse_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("number is infinity when parsed as double")
    return value


def _loads_deep(data: bytes | bytearray | str) -> Any:
    text = bytes(data).decode("utf-8") if not isinstance(data, str) else data
    text.encode("utf-8")
    try:
        value = json.loads(text, parse_constant=_reject_constant, parse_int=_parse_int, parse_float=_parse_float)
    except RecursionError:
        raise ValueError("depth limit exceeded") from None
    stack = [(value, 1)]
    while stack:
        item, depth = stack.pop()
        if type(item) is str:
            item.encode("utf-8")
            continue
        if type(item) is dict:
            children = [*item.keys(), *item.values()]
        elif type(item) is list:
            children = item
        else:
            continue
        if depth > _MAX_DEPTH:
            raise ValueError("depth limit exceeded")
        stack.extend((child, depth + 1) for child in children)
    return value


def _narrow_numbers(value: Any) -> Any:
    kind = type(value)
    if kind is int and not _I64_MIN <= value <= _U64_MAX:
        try:
            value = float(value)
        except OverflowError:
            raise ValueError("number is infinity when parsed as double") from None
        if not math.isfinite(value):
            raise ValueError("number is infinity when parsed as double")
        return value
    if kind is float:
        if not math.isfinite(value):
            raise ValueError("number is infinity when parsed as double")
        return value
    if kind is dict:
        return {key: _narrow_numbers(item) for key, item in value.items()}
    if kind is list:
        return [_narrow_numbers(item) for item in value]
    return value


def dumps(value: Any, *, sort_keys: bool = False) -> bytes:
    """Serialize like ``orjson.dumps`` (optionally ``OPT_SORT_KEYS``); unsupported values raise ``TypeError``."""
    normalized = _normalize(value, sort_keys)
    try:
        encoded = to_json(normalized, inf_nan_mode="null")
    except ValueError as exc:
        raise TypeError(str(exc)) from None
    # Ints outside orjson's 64-bit range print as 19+ digit runs; only then walk to confirm and reject.
    if _has_wide_int(encoded):
        _reject_wide_ints(normalized)
    return encoded


def _reject_wide_ints(value: Any) -> None:
    stack = [value]
    while stack:
        item = stack.pop()
        kind = type(item)
        if kind is int and not _I64_MIN <= item <= _U64_MAX:
            raise TypeError("Integer exceeds 64-bit range")
        if kind is dict:
            stack.extend(item.values())
        elif kind is list:
            stack.extend(item)


def _normalize(value: Any, sort_keys: bool) -> Any:
    kind = type(value)
    if kind in _SCALAR_TYPES:
        return value
    if kind is dict and set(map(type, value)) <= _STR_TYPE:
        scalars_only = set(map(type, value.values())) <= _SCALAR_TYPES
        if scalars_only and not sort_keys:
            return value
        normalized = {key: value[key] for key in sorted(value)} if sort_keys else dict(value)
        if not scalars_only:
            for key, item in normalized.items():
                if type(item) not in _SCALAR_TYPES:
                    normalized[key] = _normalize(item, sort_keys)
        return normalized
    if kind is list or kind is tuple:
        return [item if type(item) in _SCALAR_TYPES else _normalize(item, sort_keys) for item in value]
    return _normalize_other(value, sort_keys)


def _normalize_other(value: Any, sort_keys: bool) -> Any:
    if isinstance(value, dict) and not isinstance(value, enum.Enum):
        return _normalize_dict(value, sort_keys)
    if isinstance(value, (list, tuple)):
        return [_normalize(item, sort_keys) for item in value]
    if isinstance(value, enum.Enum):
        return _normalize(value.value, sort_keys)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        if value.tzinfo is not None:
            raise TypeError("datetime.time must not have tzinfo set")
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        # orjson emits dataclass fields in definition order, even with OPT_SORT_KEYS.
        return {f.name: _normalize(getattr(value, f.name), sort_keys) for f in dataclasses.fields(value)}
    raise TypeError(f"Type is not JSON serializable: {type(value).__name__}")


def _normalize_dict(value: dict, sort_keys: bool) -> dict[str, Any]:
    for key in value:
        if not isinstance(key, str):
            raise TypeError("Dict key must be str")
    items = sorted(value.items(), key=lambda item: item[0]) if sort_keys else value.items()
    return {str(key): _normalize(item, sort_keys) for key, item in items}
