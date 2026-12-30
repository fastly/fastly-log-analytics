"""Computing only the metric variant the streaming page reads must not change the page."""

from __future__ import annotations

import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.constants import MATERIALIZED_CMCD_COLS
from backend.core.clickhouse.rowbinary import CMCD_DERIVED_COLUMNS, cmcd_derived_values
from backend.high_scale import cmcd as hs_cmcd
from backend.models.analytics import CmcdRequest
from tests.high_scale._ch_test_helpers import make_ch_test_service
from tests.high_scale.test_cmcd_rollup import (
    _ALL_SECTIONS,
    _ch_literal,
    _ChdbClient,
    _insert_publication,
    _isolated_chdb,
    _stub_and_clear,  # noqa: F401
)

pytestmark = pytest.mark.no_postgres

_BASE = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
_BATCH = "00000000-0000-0000-0000-0000000000a1"
_HIDDEN_BATCH = "00000000-0000-0000-0000-0000000000a2"
_TIMESERIES = {"sessions_ts", "buffer_health_ts", "bitrate_ts", "throughput_ts", "startup_ts"}
_SERVICES = {
    "mixed": ["v", "v", "v", "a", "m", ""],
    "untyped": [""],
    "no-video": ["a", "m", ""],
    "untyped-except-hidden": [""],
    "typed-only-in-fr": [""],
}


def _seed(db: Any, service_id: str, object_types: list[str]) -> None:
    rng = random.Random(service_id)
    values: list[str] = []

    def _sql_cmcd_val(val: Any) -> str:
        if val is None:
            return "NULL"
        if isinstance(val, str):
            return _ch_literal(val, "String")
        return str(val)

    def add(country: str, cmcd: dict[str, str], asn: int | None, batch: str = _BATCH) -> None:
        pairs = ", ".join(f"{_ch_literal(k, 'String')}, {_ch_literal(v, 'String')}" for k, v in cmcd.items())
        derived = ", ".join(_sql_cmcd_val(v) for v in cmcd_derived_values(cmcd))
        ts = _BASE + timedelta(milliseconds=rng.randrange(0, 1_800_000))
        values.append(
            f"('{service_id}', generateUUIDv4(), generateUUIDv4(), {_ch_literal(ts, 'String')}, '{batch}', 'visible', "
            f"map({pairs}), '{country}', {'NULL' if asn is None else asn}, {derived})"
        )

    for _ in range(900):
        cmcd = {"sid": f"s{rng.randrange(60)}"}
        for key, choices in {
            "ot": object_types,
            "cid": ["", "c1", "c2", "c3", "c4", "é'x"],
            "br": ["", "0", "800", "2400.5", "4999", "5000", "12000"],
            "bl": ["", "0", "1500", "20300", "33.25"],
            "mtp": ["", "900", "7200", "25000.5", "48000"],
            "tb": ["", "0", "6000", "12000"],
            "bs": ["", "1", "0"],
            "su": ["", "1", "0"],
            "sf": ["", "h", "d"],
            "st": ["", "v", "l"],
        }.items():
            if value := rng.choice(choices):
                cmcd[key] = value
        add(rng.choice(["US", "DE", "BR", "JP", ""]), cmcd, rng.choice([None, 0, 1, 7922, 13335, 4294967295]))
    if service_id == "untyped-except-hidden":
        add("US", {"sid": "s1", "ot": "v", "mtp": "1", "br": "1", "bl": "1"}, 1, _HIDDEN_BATCH)
    if service_id == "typed-only-in-fr":
        add("FR", {"sid": "s1", "ot": "v", "mtp": "1", "br": "1", "bl": "1"}, 1)
    derived_cols = ", ".join(CMCD_DERIVED_COLUMNS)
    db.query(
        "INSERT INTO cmcd_projection_facts (service_id, projection_key, request_event_id, event_timestamp, batch_id, "
        f"publication_state, cmcd, country, asn, {derived_cols}) VALUES {', '.join(values)}"
    )
    _insert_publication(db, service_id, "cmcd", _BATCH)
    _insert_publication(db, service_id, "cmcd", _HIDDEN_BATCH, state="pending")


class _MaterializedClient(_ChdbClient):
    def ready_materialized_cmcd_cols(self) -> frozenset[str]:
        return MATERIALIZED_CMCD_COLS


@pytest.fixture(scope="module")
def seeded_db() -> Iterator[Any]:
    with _isolated_chdb() as (db, _):
        for service_id, object_types in _SERVICES.items():
            _seed(db, service_id, object_types)
        yield db


@pytest.fixture(autouse=True)
def _live_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
    monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _client: True)


def _page(
    client: _ChdbClient, service_id: str, sections: set[str] | None, top_n: int = 10, **filters: Any
) -> dict[str, Any]:
    result = hs_cmcd._cmcd_aggregates_compute(
        make_ch_test_service(client, service_id, b"s" * 32),
        CmcdRequest(bucket_seconds=300, top_n=top_n, filters=filters),
        _BASE.isoformat(),
        (_BASE + timedelta(minutes=30)).isoformat(),
        sections,
        False,
        allow_sampling=False,
    )
    result.pop("section_timings", None)
    return result


@pytest.mark.parametrize("service_id", list(_SERVICES))
@pytest.mark.parametrize(
    "sections",
    [
        None,
        _ALL_SECTIONS - {"overview"},
        _ALL_SECTIONS - _TIMESERIES,
        {"overview", "sessions_ts"},
        {"rebuffer_by_country", "rebuffer_by_asn"},
        {"rebuffer_by_country", "top_content", "session_duration_dist", "throughput_ts"},
        {"top_content", "rebuffer_by_asn", "bitrate_ts"},
        {"startup_ts"},
    ],
    ids=["all", "no-overview", "no-timeseries", "overview", "country-asn", "country-content", "content-asn", "startup"],
)
@pytest.mark.parametrize("top_n", [2, 10])
def test_page_matches_the_two_variant_queries(
    seeded_db: Any, service_id: str, sections: set[str] | None, top_n: int
) -> None:
    client = _MaterializedClient(seeded_db)
    page = _page(client, service_id, sections, top_n)

    assert page == _page(_ChdbClient(seeded_db), service_id, sections, top_n)
    assert page["has_data"] is True


def test_country_filter_decides_the_variant_within_the_filtered_events(seeded_db: Any) -> None:
    for country in ("US", "FR"):
        page = _page(_MaterializedClient(seeded_db), "typed-only-in-fr", None, country=[country])
        assert page == _page(_ChdbClient(seeded_db), "typed-only-in-fr", None, country=[country])
        assert page["overview"]["median_throughput"] is not None


def test_each_digest_is_computed_once(seeded_db: Any) -> None:
    client = _MaterializedClient(seeded_db)
    _page(client, "mixed", None)
    sql = {
        name: q for q, _ in client.calls for name in ("timeseries", "sessions_and_breakdowns") if f"cmcd:{name}" in q
    }

    assert sql["timeseries"].count("TDigest") == 2
    assert sql["sessions_and_breakdowns"].count("TDigest") == 1


def test_one_variant_hoists_has_ot_probe_out_of_queries(seeded_db: Any) -> None:
    client = _MaterializedClient(seeded_db)
    _page(client, "mixed", None)
    probes = [q for q, _ in client.calls if "cmcd:has_ot_probe" in q]
    assert len(probes) == 1
    assert "LIMIT 1" in probes[0]
    for name in ("timeseries", "sessions_and_breakdowns"):
        q = next(q for q, _ in client.calls if f"cmcd:{name}" in q)
        assert "SELECT count() FROM (SELECT 1 FROM cmcd_projection_facts" not in q
        assert "(_cmcd_ot = 'v') AS vid" in q

    untyped_client = _MaterializedClient(seeded_db)
    _page(untyped_client, "untyped", None)
    for name in ("timeseries", "sessions_and_breakdowns"):
        q = next(q for q, _ in untyped_client.calls if f"cmcd:{name}" in q)
        assert "SELECT count() FROM (SELECT 1 FROM cmcd_projection_facts" not in q
        assert "toUInt8(1) AS vid" in q


@pytest.mark.parametrize("service_id", ["mixed", "untyped"])
@pytest.mark.parametrize("materialized", [True, False])
def test_folded_breakdowns_match_unfolded_in_one_scan(
    monkeypatch: pytest.MonkeyPatch, seeded_db: Any, service_id: str, materialized: bool
) -> None:
    def _run(sections: set[str] | None, *, live: bool) -> tuple[dict[str, Any], list[str]]:
        monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _c: live)
        client = _MaterializedClient(seeded_db) if materialized else _ChdbClient(seeded_db)
        page = _page(client, service_id, sections)
        return page, [q for q, _ in client.calls]

    full_live, full_sqls = _run(None, live=True)
    full_unfolded, _ = _run(None, live=False)
    assert full_live == full_unfolded
    assert not any("/* cmcd:breakdowns */" in q for q in full_sqls)
    ts_sql = next(q for q in full_sqls if "/* cmcd:timeseries */" in q)
    assert "GROUP BY GROUPING SETS ((bucket_ts), (), (ot), (sf), (ladder_k), (st))" in ts_sql
    assert "has_sf_f" not in ts_sql and "has_st_f" not in ts_sql
    if materialized:
        assert "_cmcd_sf AS sf" in ts_sql and "_cmcd_st AS st" in ts_sql
    scan_markers = [q for q in full_sqls if "/* cmcd:timeseries */" in q or "/* cmcd:sessions_and_breakdowns */" in q]
    assert len(scan_markers) == 2

    minimal_sections = {
        "startup_ts",
        "object_type_dist",
        "streaming_format_dist",
        "bitrate_ladder",
        "stream_type_dist",
    }
    min_live, min_sqls = _run(minimal_sections, live=True)
    min_unfolded, _ = _run(minimal_sections, live=False)
    assert min_live == min_unfolded
    assert not any("/* cmcd:breakdowns */" in q for q in min_sqls)
    assert sum(1 for q in min_sqls if "/* cmcd:timeseries */" in q) == 1
    min_ts_sql = next(q for q in min_sqls if "/* cmcd:timeseries */" in q)
    assert "_ladder_avg_br" in min_ts_sql
    assert "uniqExact(sid_h) AS sessions" in min_ts_sql
    assert "starvation_rate" in min_ts_sql
