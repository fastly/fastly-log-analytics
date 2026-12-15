from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from backend.high_scale import cold_start_restore
from backend.high_scale.postgres_control import control_plane
from backend.repositories.utils import response_shaping
from backend.repositories.utils.response_shaping import asn, domains

pytestmark = pytest.mark.no_postgres

_FLOAT_OR_ZERO_CASES: list[tuple[Any, int | None, float]] = [
    (None, None, 0.0),
    ("1.5", None, 1.5),
    ("abc", None, 0.0),
    (float("nan"), None, 0.0),
    (float("inf"), None, 0.0),
    (float("-inf"), 2, 0.0),
    ("nan", None, 0.0),
    ("inf", None, 0.0),
    (True, None, 1.0),
    (False, None, 0.0),
    (Decimal("2.345"), 2, 2.35),
    (1.23456, 3, 1.235),
    (7, None, 7.0),
    (object(), None, 0.0),
    ([], None, 0.0),
    ("  3.25 ", 1, 3.2),
    (b"4.5", None, 4.5),
    (2.5, 0, 2.0),
]


@pytest.mark.parametrize("fn", [asn.float_or_zero, domains.float_or_zero, response_shaping.float_or_zero])
@pytest.mark.parametrize(("val", "ndigits", "expected"), _FLOAT_OR_ZERO_CASES)
def test_float_or_zero_values(fn: Any, val: Any, ndigits: int | None, expected: float) -> None:
    result = fn(val) if ndigits is None else fn(val, ndigits)
    assert type(result) is float
    assert result == expected


@pytest.mark.parametrize("fn", [asn.float_or_zero, domains.float_or_zero, response_shaping.float_or_zero])
def test_float_or_zero_keeps_negative_zero_and_overflow(fn: Any) -> None:
    assert str(fn(-0.0)) == "-0.0"
    with pytest.raises(OverflowError):
        fn(10**400)


@pytest.mark.parametrize("fn", [cold_start_restore._source_object_id, control_plane._source_object_id])
def test_source_object_id_matches_the_control_plane_format(fn: Any) -> None:
    assert (
        fn("svc-1", "request", "2026/01/01/obj.log.gz", "abc123")
        == "1ca59b97f2922d2f4cdf22474291f783d0ad387772554130896e47d9ece3839d"
    )
    assert fn("", "", "", "") == "709e80c88487a2411e1ee4dfb9f22a861492d20c4765150c0c794abd70f8147c"
