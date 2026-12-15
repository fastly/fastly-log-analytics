from __future__ import annotations

import json
import re

import pytest

from backend.core.cache_state import (
    ORIGINS,
    OUTCOMES,
    RATIOS,
    SPEC_PATH,
    VCL_ORIGIN_FETCHED_REGEX,
    CacheState,
    ch_base_state,
    ch_origin_is,
    ch_outcome_in,
    ch_ratio,
    classify,
    ratio,
    ratio_value,
)

pytestmark = pytest.mark.no_postgres

_SPEC = json.loads(SPEC_PATH.read_text(encoding="utf-8"))
_CASES = _SPEC["cases"]
_PROBES = (
    "\tmiss-cluster\r\n",
    "-CLUSTER",
    "BG-ERROR-CLUSTER",
    "ERROR-",
    "ERROR-CLUSTER",
    "HIT-CLUSTER-CLUSTER",
    "hit-refresh-wait",
    "HIT-SYNTH-REFRESH",
    "HITPASS-WAIT-REFRESH",
    "MISS-",
    "MISS -CLUSTER",
    "HIT-STALE-WAIT",
    "UPGRADE-CLUSTER",
    "NONE-CLUSTER",
    "x",
    " hit-cluster \v\f",
    "\nPASS ",
    "hıt",
    "\u00a0HIT",
)


def _expected(case: dict) -> CacheState:
    return CacheState(**{k: case[k] for k in ("outcome", "origin", "clustered", "collapsed", "refreshed")})


@pytest.mark.parametrize("case", _CASES, ids=lambda c: repr(c["state"]))
def test_classify_matches_every_spec_case(case: dict) -> None:
    assert classify(case["state"]) == _expected(case)


def test_spec_cases_cover_every_outcome_and_origin() -> None:
    assert {c["outcome"] for c in _CASES} == set(OUTCOMES)
    assert {c["origin"] for c in _CASES} == set(ORIGINS)


def test_vcl_origin_fetched_regex_matches_exactly_fetched_states() -> None:
    for state in [c["state"] for c in _CASES if c["state"]] + list(_PROBES):
        canonical = state.strip().upper()
        matched = re.search(VCL_ORIGIN_FETCHED_REGEX, canonical) is not None
        assert matched == (classify(state).origin == "fetched"), state


def test_sql_builders_reject_unsafe_columns_and_unknown_values() -> None:
    for bad in ("cache; DROP TABLE x", "custom_fields['a') OR 1=1 --']", "f(x)"):
        with pytest.raises(ValueError):
            ch_base_state(bad)
    with pytest.raises(ValueError):
        ch_outcome_in("cache", "stale")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        ch_outcome_in("cache")
    with pytest.raises(ValueError):
        ch_origin_is("cache", "maybe")  # type: ignore[arg-type]


def test_ratios_match_spec_and_python_ratio_semantics() -> None:
    assert RATIOS == {name: (tuple(r["numerator"]), tuple(r["denominator"])) for name, r in _SPEC["ratios"].items()}
    assert RATIOS["hit_ratio"] == (("hit",), ("hit", "miss"))
    counts = {"hit": 6, "miss": 2, "pass": 100, "synthetic": 7, "error": 3, "other": 9}
    assert ratio("hit_ratio", counts) == 0.75
    assert ratio("hit_ratio", counts, scale=100) == 75.0
    assert ratio("hit_ratio", {"pass": 5, "synthetic": 1}) is None
    assert ratio_value(0, 0) is None and ratio_value(1, 4, scale=100) == 25.0
    with pytest.raises(ValueError):
        ratio("miss_ratio", counts)
    with pytest.raises(ValueError):
        ch_ratio("miss_ratio", "cache")


def _sql_literal(value: str | None) -> str:
    if value is None:
        return "NULL"
    escaped = value.replace("\\", "\\\\").replace("'", "\\'").replace("\t", "\\t").replace("\n", "\\n")
    return "'" + escaped.replace("\r", "\\r") + "'"


def _clickhouse_rows(column: str, source: str) -> list[dict]:
    chdb = pytest.importorskip("chdb")
    selects = [f"toUInt8({ch_outcome_in(column, o)}) AS outcome_{o}" for o in OUTCOMES]
    selects += [f"toUInt8({ch_origin_is(column, g)}) AS origin_{g}" for g in ORIGINS]
    sql = f"SELECT i, {', '.join(selects)} FROM ({source}) ORDER BY i"
    return [json.loads(line) for line in str(chdb.query(sql, "JSONEachRow")).splitlines() if line.strip()]


def _assert_sql_agrees(rows: list[dict], states: list[str | None]) -> None:
    assert len(rows) == len(states)
    for row, state in zip(rows, states, strict=True):
        expected = classify(state)
        assert [o for o in OUTCOMES if row[f"outcome_{o}"]] == [expected.outcome], repr(state)
        assert [g for g in ORIGINS if row[f"origin_{g}"]] == [expected.origin], repr(state)


def test_clickhouse_sql_agrees_with_every_spec_case_and_probe() -> None:
    states: list[str | None] = [c["state"] for c in _CASES] + list(_PROBES)
    values = ", ".join(f"({i}, {_sql_literal(s)})" for i, s in enumerate(states))
    nullable = f"SELECT * FROM values('i UInt32, state Nullable(String)', {values})"
    _assert_sql_agrees(_clickhouse_rows("state", nullable), states)

    low_cardinality = f"SELECT i, toLowCardinality(ifNull(state, '')) AS state FROM ({nullable})"
    _assert_sql_agrees(_clickhouse_rows("state", low_cardinality), states)

    in_map = (
        f"SELECT i, if(isNull(state), map(), map('cache', assumeNotNull(state))) AS custom_fields FROM ({nullable})"
    )
    _assert_sql_agrees(_clickhouse_rows("custom_fields['cache']", in_map), states)


def test_clickhouse_ratio_agrees_with_python_ratio_over_spec_cases() -> None:
    chdb = pytest.importorskip("chdb")
    states: list[str | None] = [c["state"] for c in _CASES] + list(_PROBES)
    weights = [(i % 4) + 1 for i in range(len(states))]
    rows = ", ".join(f"({w}, {_sql_literal(s)})" for w, s in zip(weights, states, strict=True))
    source = f"values('n UInt32, state Nullable(String)', {rows})"
    for name in RATIOS:
        counts: dict[str, int] = {}
        weighted: dict[str, int] = {}
        for state, w in zip(states, weights, strict=True):
            outcome = classify(state).outcome
            counts[outcome] = counts.get(outcome, 0) + 1
            weighted[outcome] = weighted.get(outcome, 0) + w
        sql = (
            f"SELECT {ch_ratio(name, 'state')} AS plain, {ch_ratio(name, 'state', scale=100)} AS pct, "
            f"{ch_ratio(name, 'state', weight='n')} AS weighted, "
            f"{ch_ratio(name, 'state', where='n > 100')} AS empty FROM {source}"
        )
        got = json.loads(str(chdb.query(sql, "JSONEachRow")).strip())
        assert got["plain"] == pytest.approx(ratio(name, counts))
        assert got["pct"] == pytest.approx(ratio(name, counts, scale=100))
        assert got["weighted"] == pytest.approx(ratio(name, weighted))
        assert got["empty"] is None
