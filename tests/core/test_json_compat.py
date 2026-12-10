"""Golden vectors captured from orjson 3.13.0, the codec persisted digests and manifests were built with."""

from __future__ import annotations

import dataclasses
import enum
from datetime import UTC, date, datetime, time, timedelta
from uuid import UUID

import pytest

from backend.core import json_compat


class _Color(enum.Enum):
    RED = "red"


class _Level(enum.IntEnum):
    HIGH = 3


class _Str(str):
    pass


class _Float(float):
    pass


@dataclasses.dataclass
class _Point:
    b: int
    a: str


@pytest.mark.parametrize(
    ("value", "sort_keys", "expected"),
    [
        (
            {"b": 1, "a": {"d": [1.5, None, True], "c": "é \x01"}},
            True,
            b'{"a":{"c":"\xc3\xa9\xe2\x80\xa8\\u0001","d":[1.5,null,true]},"b":1}',
        ),
        ({"b": 1, "a": 2}, False, b'{"b":1,"a":2}'),
        (
            [1e16, 1e-7, 7.062615472551387e-05, -0.0, float("nan"), float("-inf"), 2**64 - 1, -(2**63)],
            False,
            b"[1e+16,1e-7,0.00007062615472551387,-0.0,null,null,18446744073709551615,-9223372036854775808]",
        ),
        (
            (
                datetime(2026, 1, 2, 3, 4, 5),
                datetime(2026, 1, 2, 3, 4, 5, 7, tzinfo=UTC),
                date(2026, 1, 2),
                time(1, 2, 3, 4),
            ),
            False,
            b'["2026-01-02T03:04:05","2026-01-02T03:04:05.000007+00:00","2026-01-02","01:02:03.000004"]',
        ),
        (
            [UUID(int=5), _Color.RED, _Level.HIGH, _Str("s")],
            False,
            b'["00000000-0000-0000-0000-000000000005","red",3,"s"]',
        ),
        (_Point(b=1, a="z"), True, b'{"b":1,"a":"z"}'),
    ],
)
def test_dumps_matches_orjson_bytes(value, sort_keys, expected):
    assert json_compat.dumps(value, sort_keys=sort_keys) == expected


@pytest.mark.parametrize(
    "value",
    [2**64, -(2**63) - 1, "\ud800", {1: 2}, b"x", {1}, timedelta(1), _Float(1.5), time(1, 2, tzinfo=UTC)],
)
def test_dumps_rejects_what_orjson_rejected_with_type_error(value):
    with pytest.raises(TypeError):
        json_compat.dumps(value)


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b'{"a":[1,2.5,"x\\u00e9"],"b":null}', {"a": [1, 2.5, "xé"], "b": None}),
        (b"18446744073709551615", 18446744073709551615),
        (b"18446744073709551616", 1.8446744073709552e19),
        (b"-9223372036854775809", -9.223372036854776e18),
        (b"12345678901234567890.5", 1.2345678901234567e19),
        (b"1e-400", 0.0),
    ],
)
@pytest.mark.parametrize("as_text", [False, True])
def test_loads_matches_orjson_values(data, expected, as_text):
    result = json_compat.loads(data.decode() if as_text else data)
    assert result == expected and type(result) is type(expected)


def test_loads_accepts_orjson_max_depth():
    value = json_compat.loads(b"[" * 1024 + b"]" * 1024)
    for _ in range(1023):
        value = value[0]
    assert value == []


@pytest.mark.parametrize(
    "data",
    [
        b'{"a": NaN}',
        b"[Infinity]",
        b"[-Infinity]",
        b"[1e400]",
        b"1" + b"0" * 400,
        b'"\\ud800"',
        b"\xef\xbb\xbf{}",
        b'{"a":"\xff"}',
        b"[" * 1025 + b"]" * 1025,
        b'{"a": [' * 300 + b"NaN" + b"]}" * 300,
        b'{"a":1} x',
        b'"\x01"',
    ],
)
def test_loads_rejects_what_orjson_rejected_with_value_error(data):
    with pytest.raises(ValueError):
        json_compat.loads(data)
