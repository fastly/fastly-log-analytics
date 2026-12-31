"""chDB parity and query-count tests for High-Scale 30d GROUPING SETS and non-FINAL publication lookups."""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from backend.high_scale.capture import _BITS, ALL_CAPTURED
from backend.high_scale.origin import _origin_memo, origin_aggregates
from backend.high_scale.performance import (
    _facts_histogram_percentile_batch,
    _facts_histogram_percentile_rows,
    _perf_memo,
    performance_aggregates,
)
from backend.high_scale.publication_reaper import clickhouse_visible_receipts
from backend.models.analytics import OriginAggregatesRequest, PerformanceRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres


class _RealLikeCHClient(EmbeddedInsightClient):
    """Wraps chDB so ``is_real_clickhouse_client`` returns True while recording executed SQL."""

    def __init__(self, db: Any) -> None:
        super().__init__(db)
        self._http = SimpleNamespace(_transport=object())
        self.calls: list[str] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        return super().execute(sql, params or {}, settings=settings)


class _CountingCHClient(EmbeddedInsightClient):
    def __init__(self, db: Any) -> None:
        super().__init__(db)
        self.calls: list[str] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        return super().execute(sql, params or {}, settings=settings)


def _strip_timing(payload: dict[str, Any]) -> dict[str, Any]:
    out = {
        k: v for k, v in payload.items() if k not in ("section_timings", "is_cached", "_is_cached", "_response_cache")
    }
    if "status_codes" in out and isinstance(out["status_codes"], dict) and "rows" in out["status_codes"]:
        out["status_codes"] = {
            **out["status_codes"],
            "rows": sorted(out["status_codes"]["rows"], key=lambda r: (-r["count"], r["status"])),
        }
    return out


def _assert_no_grouping_alias_collision(sql: str) -> None:
    """ClickHouse 26.9 rejects SELECT aliases using grouping(...) that shadow GROUP BY input keys (Code 184)."""
    for match in re.finditer(r"GROUP BY GROUPING SETS \(([^;]+?)\)(?:\s+HAVING|\s+ORDER BY|\))", sql):
        keys = set(re.findall(r"[a-zA-Z_][a-zA-Z0-9_]*", match.group(1)))
        # Only verify alias names directly paired with grouping(...) expressions in the query.
        for alias in re.findall(r"grouping\([^)]+\)[^,]*?\bAS\s+([a-zA-Z_][a-zA-Z0-9_]*)", sql):
            assert alias not in keys, f"grouping() alias {alias!r} shadows GROUP BY key in {keys}"


def _setup_publications(db: Any, service_id: str, domains: list[str]) -> None:
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation String, batch_id String, "
        "visible_rows UInt64, publication_state String, manifest_version UInt64, "
        "updated_at DateTime64(3, 'UTC')"
        ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
    )
    vals = ", ".join(
        f"('{service_id}', '{d}', '1', 'b1', 100, 'visible', 1, toDateTime64('2026-12-01 00:00:00', 3, 'UTC'))"
        for d in domains
    )
    db.query(f"INSERT INTO high_scale_batch_publications VALUES {vals}")


def _setup_origin_facts(db: Any, service_id: str, *, capture_mask: int = ALL_CAPTURED) -> None:
    _setup_publications(db, service_id, ["request", "origin_summary", "origin_dimensions"])
    db.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_id UInt64, event_timestamp DateTime64(3, 'UTC'), url String, "
        "capture_v1 UInt64, custom_fields Map(String, String)"
        ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
    )
    rows: list[str] = []
    eid = 0

    def add(ts: str, url: str, cf: dict[str, str], cap: int = capture_mask) -> None:
        nonlocal eid
        eid += 1
        m = ", ".join(f"'{k}', '{v}'" for k, v in cf.items())
        rows.append(
            f"('{service_id}', 'b1', 'visible', {eid}, toDateTime64('{ts}', 3, 'UTC'), '{url}', {cap}, map({m}))"
        )

    for i in range(12):
        add(
            f"2026-12-01 00:{i % 4:02d}:15.000",
            "/slow",
            {
                "ottfb": str(10000 + i * 1000),
                "ottlb": str(20000 + i * 1000),
                "elapsed": str(30000 + i * 1000),
                "obytes": str(1000 + i * 100),
                "ost": "502" if i % 4 == 0 else "200",
                "cache": "MISS",
                "pop": "SJC" if i % 2 == 0 else "IAD",
                "edge": "true" if i % 3 != 0 else "false",
                "oip": "198.51.100.1",
            },
        )
    for i in range(11):
        add(
            f"2026-12-01 00:{i % 4:02d}:30.000",
            "/fast",
            {
                "ottfb": str(2000 + i * 100),
                "ottlb": str(4000 + i * 100),
                "elapsed": str(6000 + i * 100),
                "obytes": "512",
                "ost": "200",
                "cache": "PASS",
                "pop": "LHR",
                "edge": "true",
                "oip": "198.51.100.2",
            },
        )
    # Row with status & oip but no latency_us (tests oip latency_n == 0 handling)
    for i in range(10):
        add(
            "2026-12-01 00:05:10.000",
            "/no-lat",
            {"ost": "503", "cache": "HIT", "pop": "FRA", "edge": "true", "oip": "198.51.100.3"},
        )
    # Below min_requests threshold for url
    add(
        "2026-12-01 00:05:20.000",
        "/rare",
        {"ottfb": "50000", "ost": "404", "cache": "MISS", "pop": "NRT", "edge": "false", "oip": "198.51.100.4"},
    )
    # Non-standard status (maps to -1)
    add(
        "2026-12-01 00:05:30.000",
        "/rare",
        {"ottfb": "40000", "ost": "999", "cache": "MISS", "pop": "NRT", "edge": "true", "oip": "198.51.100.4"},
    )
    db.query(f"INSERT INTO request_facts VALUES {', '.join(rows)}")
    db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")


def _setup_perf_facts(db: Any, service_id: str) -> None:
    _setup_publications(db, service_id, ["request", "performance_dimensions", "performance_summary"])
    db.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_id UInt64, event_timestamp DateTime64(3, 'UTC'), url String, "
        "capture_v1 UInt64, custom_fields Map(String, String)"
        ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
    )
    rows: list[str] = []
    eid = 0

    def add(url: str, cf: dict[str, str]) -> None:
        nonlocal eid
        eid += 1
        m = ", ".join(f"'{k}', '{v}'" for k, v in cf.items())
        rows.append(
            f"('{service_id}', 'b1', 'visible', {eid}, toDateTime64('2026-12-01 00:01:00.000', 3, 'UTC'), "
            f"'{url}', {ALL_CAPTURED}, map({m}))"
        )

    for i in range(15):
        add(
            "/a",
            {
                "asn": "100",
                "elapsed": str(10000 + i * 2000),
                "ttl": "30",
                "ttfb": "0.005",
                "ottfb": "3000",
                "ottlb": "6000",
                "cache": "MISS",
            },
        )
    for i in range(12):
        add(
            "/b",
            {
                "asn": "200",
                "elapsed": str(50000 + i * 5000),
                "ttl": "120",
                "ttfb": "0.002",
                "cache": "HIT",
            },
        )
    for i in range(11):
        add(
            "/c",
            {
                "asn": "300",
                "elapsed": str(5000 + i * 500),
                "ttl": "7200",
                "ttfb": "0.010",
                "ottfb": "4000",
                "ottlb": "8000",
                "cache": "PASS",
            },
        )
    for i in range(8):
        add(
            "/d",
            {
                "asn": "400",  # below ASN min (10), above URL min (5)
                "elapsed": "20000",
                "ttl": "172800",
                "ttfb": "0.004",
                "cache": "HIT",
            },
        )
    # Row with NULL ttl and NULL elapsed/ttfb
    add("/ignored", {"asn": "500"})
    db.query(f"INSERT INTO request_facts VALUES {', '.join(rows)}")
    db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"hs_30d_gs_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            yield db
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.parametrize("metric", ["ttfb", "ttlb"])
def test_origin_facts_grouping_sets_parity_and_query_reduction(metric: str) -> None:
    _origin_memo.cache.clear()
    with _isolated_chdb() as db:
        _setup_origin_facts(db, "svc-orig")
        base_client = _CountingCHClient(db)
        real_client = _RealLikeCHClient(db)
        base_svc = make_ch_test_service(base_client, "svc-orig", b"")
        real_svc = make_ch_test_service(real_client, "svc-orig", b"")
        req = OriginAggregatesRequest(
            bucket_minutes=1,
            timeseries_metric=metric,
            slow_urls_min_requests=5,
            slow_urls_limit=10,
            pop_latency_limit=10,
            ip_health_limit=10,
            filters={"pop": ["SJC", "IAD", "LHR", "FRA", "NRT"]},
        )
        sections = {
            "summary",
            "timeseries",
            "slow_urls",
            "status_codes",
            "path_breakdown",
            "pop_latency",
            "ip_health",
        }
        expected = origin_aggregates(base_svc, req, "2026-12-01T00:00:00Z", "2026-12-01T00:10:00Z", sections=sections)
        actual = origin_aggregates(real_svc, req, "2026-12-01T00:00:00Z", "2026-12-01T00:10:00Z", sections=sections)

    assert len(base_client.calls) == 7
    assert len(real_client.calls) == 3
    assert any("/* origin:facts_dimensions_stage1 */" in sql for sql in real_client.calls)
    for sql in real_client.calls:
        assert "GROUP BY GROUPING SETS" in sql
        _assert_no_grouping_alias_collision(sql)
    assert _strip_timing(actual) == _strip_timing(expected)
    assert actual["summary"]["has_data"] is True
    assert actual["path_breakdown"]["shielding_detected"] is True
    assert len(actual["ip_health"]["rows"]) == 3
    no_lat_ip = next(r for r in actual["ip_health"]["rows"] if r["oip"] == "198.51.100.3")
    assert no_lat_ip["p50_ms"] is None and no_lat_ip["p95_ms"] is None


def test_origin_facts_grouping_sets_respects_missing_capture_bits_and_empty_window() -> None:
    _origin_memo.cache.clear()
    with _isolated_chdb() as db:
        missing_oip_mask = ALL_CAPTURED & ~_BITS["oip"]
        _setup_origin_facts(db, "svc-cap", capture_mask=missing_oip_mask)
        base_client = _CountingCHClient(db)
        real_client = _RealLikeCHClient(db)
        req = OriginAggregatesRequest(
            bucket_minutes=1,
            slow_urls_min_requests=5,
            filters={"pop": ["SJC", "IAD", "LHR", "FRA", "NRT"]},
        )
        sections = {"summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}
        exp = origin_aggregates(
            make_ch_test_service(base_client, "svc-cap", b""),
            req,
            "2026-12-01T00:00:00Z",
            "2026-12-01T00:10:00Z",
            sections=sections,
        )
        act = origin_aggregates(
            make_ch_test_service(real_client, "svc-cap", b""),
            req,
            "2026-12-01T00:00:00Z",
            "2026-12-01T00:10:00Z",
            sections=sections,
        )
        assert _strip_timing(act) == _strip_timing(exp)
        assert act["ip_health"]["rows"] == []
        assert act["pop_latency"]["rows"]

        _origin_memo.cache.clear()
        empty_exp = origin_aggregates(
            make_ch_test_service(base_client, "svc-cap", b""),
            req,
            "2026-12-02T00:00:00Z",
            "2026-12-02T00:10:00Z",
            sections=sections,
        )
        empty_act = origin_aggregates(
            make_ch_test_service(real_client, "svc-cap", b""),
            req,
            "2026-12-02T00:00:00Z",
            "2026-12-02T00:10:00Z",
            sections=sections,
        )
        assert _strip_timing(empty_act) == _strip_timing(empty_exp)
        assert empty_act["has_data"] is False


@pytest.mark.parametrize("sort_by", ["p50", "p95"])
def test_performance_facts_grouping_sets_parity_and_query_reduction(
    monkeypatch: pytest.MonkeyPatch, sort_by: str
) -> None:
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
    _perf_memo.cache.clear()
    with _isolated_chdb() as db:
        _setup_perf_facts(db, "svc-perf")
        base_client = _CountingCHClient(db)
        real_client = _RealLikeCHClient(db)
        req = PerformanceRequest(sort_by=sort_by, filters={"url": ["/a", "/b", "/c", "/d", "/ignored"]})
        expected = performance_aggregates(
            make_ch_test_service(base_client, "svc-perf", b""),
            req,
            "2026-12-01T00:00:00Z",
            "2026-12-01T00:10:00Z",
        )
        _perf_memo.cache.clear()
        actual = performance_aggregates(
            make_ch_test_service(real_client, "svc-perf", b""),
            req,
            "2026-12-01T00:00:00Z",
            "2026-12-01T00:10:00Z",
        )
        perf_real_calls = list(real_client.calls)
        assert len(base_client.calls) == 4
        assert len(perf_real_calls) == 2
        assert not any("performance_scatter" in s or "perf:scatter" in s for s in base_client.calls)
        assert not any("performance_scatter" in s or "perf:scatter" in s for s in perf_real_calls)
        gs_calls = [s for s in perf_real_calls if "GROUP BY GROUPING SETS" in s]
        assert len(gs_calls) == 2
        for sql in gs_calls:
            _assert_no_grouping_alias_collision(sql)

        # Also verify legacy histogram GROUPING SETS batch parity against single-dimension queries.
        hist_svc = make_ch_test_service(real_client, "svc-perf", b"")
        hist_urls = _facts_histogram_percentile_rows(
            hist_svc,
            marker="top_urls_fallback",
            dimension="url",
            start_time="2026-12-01T00:00:00Z",
            end_time="2026-12-01T00:10:00Z",
            sort_column=f"{sort_by}_ms",
            min_requests=5,
        )
        hist_asns = _facts_histogram_percentile_rows(
            hist_svc,
            marker="top_asns_fallback",
            dimension="asn",
            start_time="2026-12-01T00:00:00Z",
            end_time="2026-12-01T00:10:00Z",
            sort_column=f"{sort_by}_ms",
            min_requests=10,
        )
        real_client.calls.clear()
        hist_batch = _facts_histogram_percentile_batch(
            hist_svc,
            dimensions=["url", "asn"],
            start_time="2026-12-01T00:00:00Z",
            end_time="2026-12-01T00:10:00Z",
            sort_column=f"{sort_by}_ms",
        )
        assert len(real_client.calls) == 1
        _assert_no_grouping_alias_collision(real_client.calls[0])
        assert [{k: v for k, v in r.items() if k != "dimension"} for r in hist_batch["url"]] == hist_urls
        assert [{k: v for k, v in r.items() if k != "dimension"} for r in hist_batch["asn"]] == hist_asns
        hist_batch_sql = real_client.calls[0]
        assert "GROUP BY GROUPING SETS ((url_key, slot), (asn_key, slot))" in hist_batch_sql
        assert hist_batch_sql.count("assumeNotNull(round(raw_elapsed))") == 1
        pre_group = hist_batch_sql.split("GROUP BY GROUPING SETS", 1)[0].split("count() AS cnt", 1)[1]
        assert "sqrt(" not in pre_group and "pow(" not in pre_group

    exp_dump = expected.model_dump(exclude={"section_timings", "response_cache"})
    act_dump = actual.model_dump(exclude={"section_timings", "response_cache"})
    assert act_dump == exp_dump
    assert [r.url for r in actual.top_urls] == ["/b", "/a", "/d", "/c"]
    assert [r.asn for r in actual.top_asns] == [200, 100, 300]
    assert {b.bucket for b in actual.ttl_dist} == {"< 60s", "1m - 1h", "1h - 1d", "> 1d"}
    assert actual.scatter == []
    assert len(actual.waterfall.timeseries) >= 1


def test_performance_projection_legacy_fallback_batches_urls_and_asns() -> None:
    calls: list[str] = []

    class _LegacyRealCHClient:
        _http = SimpleNamespace(_transport=object())

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
        ) -> list[dict[str, Any]]:
            calls.append(sql)
            if "/* perf:top_dims_fallback */" in sql:
                return [
                    {
                        "dimension": "url",
                        "value": "/recomputed",
                        "req_count": 12,
                        "avg_ms": 50.0,
                        "p50_ms": 49.0,
                        "p95_ms": 80.0,
                        "p99_ms": 90.0,
                    },
                    {
                        "dimension": "asn",
                        "value": "13335",
                        "req_count": 15,
                        "avg_ms": 40.0,
                        "p50_ms": 38.0,
                        "p95_ms": 70.0,
                        "p99_ms": 85.0,
                    },
                ]
            if "/* perf:top_dims */" in sql or "/* perf:top_dims_candidates */" in sql:
                return [
                    {"dimension": "url", "value": "/legacy", "req_count": 10, "legacy_rows": 2},
                    {"dimension": "asn", "value": "13335", "req_count": 15, "legacy_rows": 2},
                ]
            return [{"value": "/legacy", "req_count": 10, "legacy_rows": 2}]

    _perf_memo.cache.clear()
    svc = make_ch_test_service(_LegacyRealCHClient(), "svc-legacy-batch", b"")
    res = performance_aggregates(
        svc,
        PerformanceRequest(sort_by="p50"),
        "2026-12-01T00:00:00Z",
        "2026-12-01T01:00:00Z",
        sections={"top_urls", "top_asns"},
    )
    fallback_calls = [s for s in calls if "fallback" in s]
    assert len(fallback_calls) == 1
    assert "/* perf:top_dims_fallback */" in fallback_calls[0]
    _assert_no_grouping_alias_collision(fallback_calls[0])
    assert [r.url for r in res.top_urls] == ["/recomputed"]
    assert [r.asn for r in res.top_asns] == [13335]


def test_visible_receipts_uses_non_final_argmax_on_replacing_merge_tree() -> None:
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation String, batch_id String, "
            "visible_rows UInt64, publication_state String, manifest_version UInt64, "
            "updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        b_promoted = str(UUID(int=1))
        b_pending = str(UUID(int=2))
        b_other_svc = str(UUID(int=3))
        b_unrequested = str(UUID(int=4))
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-a', 'request', '1', '{b_promoted}', 0, 'pending', 1, toDateTime64('2026-12-01 00:00:00', 3, 'UTC')), "
            f"('svc-a', 'request', '1', '{b_promoted}', 42, 'visible', 2, toDateTime64('2026-12-01 00:00:05', 3, 'UTC')), "
            f"('svc-a', 'request', '1', '{b_pending}', 0, 'pending', 1, toDateTime64('2026-12-01 00:00:00', 3, 'UTC')), "
            f"('svc-b', 'request', '1', '{b_other_svc}', 99, 'visible', 2, toDateTime64('2026-12-01 00:00:05', 3, 'UTC')), "
            f"('svc-a', 'request', '1', '{b_unrequested}', 7, 'visible', 2, toDateTime64('2026-12-01 00:00:05', 3, 'UTC'))"
        )
        client = _CountingCHClient(db)
        receipts = clickhouse_visible_receipts(client)
        wanted = frozenset({b_promoted, b_pending, b_other_svc})
        assert receipts("svc-a", wanted) == {b_promoted}
        assert receipts.with_rows("svc-a", wanted) == {b_promoted: 42}  # type: ignore[attr-defined]

    assert len(client.calls) == 2
    for sql in client.calls:
        assert " FINAL" not in sql
        assert "PREWHERE service_id={service_id:String} AND batch_id IN" in sql
        assert "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql


def test_shared_publication_predicates_match_final_on_unmerged_replacing_merge_tree() -> None:
    from backend.high_scale._common import (
        VISIBLE_PUBLICATION_FENCE_SQL,
        build_published_projection_where,
        unpublished_batch_fence_sql,
        visible_fact_clauses,
        visible_literal_publication_fence_sql,
        visible_publication_fence_sql,
        visible_rollup_publication_fence_sql,
    )

    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
            "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
            "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) "
            "ORDER BY (service_id, domain, generation, batch_id) "
            "TTL toDateTime(updated_at) + INTERVAL 120 DAY"
        )
        db.query(
            "CREATE TABLE request_facts (service_id String, batch_id String, publication_state String) "
            "ENGINE = MergeTree ORDER BY (service_id, batch_id)"
        )
        b_prom, b_dem, b_pend, b_xdom, b_xgen, b_xsvc = (str(UUID(int=i)) for i in range(1, 7))
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_prom}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3)), "
            f"('{b_dem}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3)), "
            f"('{b_pend}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3)), "
            f"('{b_xdom}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3)), "
            f"('{b_xgen}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3)), "
            f"('{b_xsvc}', 'svc-b', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3))"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_prom}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 2, now64(3)), "
            f"('{b_dem}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 2, now64(3)), "
            f"('{b_xdom}', 'svc-a', 'cmcd', '1', 'd', 1, 0, 0, 'pending', 2, now64(3)), "
            f"('{b_xgen}', 'svc-a', 'request', '2', 'd', 1, 0, 0, 'pending', 2, now64(3)), "
            f"('{b_xsvc}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            + ", ".join(f"('svc-a', '{b}', 'visible')" for b in (b_prom, b_dem, b_pend, b_xdom, b_xgen, b_xsvc))
        )

        def _query(where_sql: str) -> list[str]:
            bound = where_sql.replace("{service_id:String}", "'svc-a'").replace(
                "{publication_domain:String}", "'request'"
            )
            raw = db.query(f"SELECT batch_id FROM request_facts WHERE {bound} ORDER BY batch_id", "TabSeparated")
            return raw.bytes().decode().splitlines()

        expected_domain = sorted([b_prom, b_xdom, b_xgen])
        final_domain = (
            "publication_state='visible' AND batch_id IN ("
            "SELECT batch_id FROM high_scale_batch_publications FINAL "
            "WHERE service_id={service_id:String} AND domain='request' AND publication_state='visible')"
        )
        final_any_domain = (
            "publication_state='visible' AND batch_id IN ("
            "SELECT batch_id FROM high_scale_batch_publications FINAL "
            "WHERE service_id={service_id:String} AND publication_state='visible')"
        )
        assert _query(final_domain) == expected_domain
        assert _query(final_any_domain) == expected_domain

        proj_where, _ = build_published_projection_where("svc-a", "request", None, None)
        predicates = [
            VISIBLE_PUBLICATION_FENCE_SQL,
            visible_publication_fence_sql(),
            visible_publication_fence_sql("request"),
            visible_rollup_publication_fence_sql("request"),
            visible_literal_publication_fence_sql("svc-a", "request"),
            " AND ".join(visible_fact_clauses("request")),
            proj_where,
        ]
        for pred in predicates:
            assert " FINAL" not in pred
            assert _query(pred) == expected_domain

        db.query(
            "CREATE TABLE request_facts_uuid (service_id String, batch_id UUID, publication_state String) "
            "ENGINE = MergeTree ORDER BY (service_id, batch_id)"
        )
        db.query(
            "INSERT INTO request_facts_uuid VALUES "
            + ", ".join(f"('svc-a', toUUID('{b}'), 'visible')" for b in (b_prom, b_dem, b_pend, b_xdom, b_xgen, b_xsvc))
        )

        def _query_uuid(where_sql: str) -> list[str]:
            bound = where_sql.replace("{service_id:String}", "'svc-a'").replace("{domain_0:String}", "'request'")
            raw = db.query(
                f"SELECT toString(batch_id) FROM request_facts_uuid WHERE {bound} ORDER BY batch_id", "TabSeparated"
            )
            return raw.bytes().decode().splitlines()

        expected_unpublished = sorted([b_dem, b_pend, b_xgen, b_xsvc])
        final_unpublished = (
            "batch_id IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications FINAL "
            "WHERE service_id={service_id:String} AND domain={domain_0:String} AND publication_state != 'visible')"
        )
        unpub_pred = unpublished_batch_fence_sql("domain_0")
        assert " FINAL" not in unpub_pred
        assert _query_uuid(final_unpublished) == expected_unpublished
        assert _query_uuid(unpub_pred) == expected_unpublished
