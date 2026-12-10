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
import re
import uuid
from datetime import date, datetime, time
from typing import Any

from pydantic_core import from_json, to_json

_I64_MIN = -(2**63)
_U64_MAX = 2**64 - 1
# Only a digit run this long or a 3-digit exponent can leave orjson's int range or overflow a double.
_WIDE_NUMBER = re.compile(rb"\d{19,}|[eE][+-]?\d{3,}")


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
    if _WIDE_NUMBER.search(raw):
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
    try:
        return to_json(_normalize(value, sort_keys), inf_nan_mode="null")
    except ValueError as exc:
        raise TypeError(str(exc)) from None


def _normalize(value: Any, sort_keys: bool) -> Any:
    kind = type(value)
    if value is None or kind is bool or kind is float:
        return value
    if kind is str:
        return value
    if kind is int:
        if not _I64_MIN <= value <= _U64_MAX:
            raise TypeError("Integer exceeds 64-bit range")
        return value
    if kind is dict or (isinstance(value, dict) and not isinstance(value, enum.Enum)):
        return _normalize_dict(value, sort_keys)
    if kind is list or kind is tuple or isinstance(value, (list, tuple)):
        return [_normalize(item, sort_keys) for item in value]
    if isinstance(value, enum.Enum):
        return _normalize(value.value, sort_keys)
    if isinstance(value, bool):
        return bool(value)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, int):
        return _normalize(int(value), sort_keys)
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
    raise TypeError(f"Type is not JSON serializable: {kind.__name__}")


def _normalize_dict(value: dict, sort_keys: bool) -> dict[str, Any]:
    for key in value:
        if type(key) is not str and not isinstance(key, str):
            raise TypeError("Dict key must be str")
    items = sorted(value.items(), key=lambda item: item[0]) if sort_keys else value.items()
    return {str(key): _normalize(item, sort_keys) for key, item in items}
