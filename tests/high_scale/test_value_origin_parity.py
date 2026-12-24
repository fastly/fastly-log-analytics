from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import ch_outcome_in
from backend.high_scale._common import build_published_projection_where

pytestmark = pytest.mark.no_postgres
from backend.high_scale.ingest_controller.service import assets_aggregates
from backend.high_scale.performance import value_summary
from backend.models.analytics import AssetsRequest, ValueSummaryRequest


def _empty_service(client: Any, service_id: str = "svc-parity-test") -> SimpleNamespace:
    empty_wm = SimpleNamespace(coverage_start=None, coverage_end=None, last_visible_event_id=None)
    return SimpleNamespace(
        service_id=service_id,
        client=client,
        watermark=lambda: empty_wm,
        watermark_for=lambda domain="request": empty_wm,
    )


@pytest.mark.parametrize(
    ("buckets", "expected"),
    [
        ([], None),
        ([{"total": 2, "ipv6_cnt": 0, "ipv6_sample_cnt": 0}], None),
        ([{"total": 2, "ipv6_cnt": 1, "ipv6_sample_cnt": 1}], None),
        ([{"total": 2, "ipv6_cnt": 0, "ipv6_sample_cnt": 2}], 0.0),
        (
            [
                {"total": 1, "ipv6_cnt": 1, "ipv6_sample_cnt": 1},
                {"total": 1, "ipv6_cnt": 0, "ipv6_sample_cnt": 1},
            ],
            50.0,
        ),
    ],
)
def test_value_summary_ipv6_coverage_across_buckets(buckets, expected) -> None:
    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            return [{"bucket": "2026-11-24T16:00:00Z", **bucket} for bucket in buckets]

    req = ValueSummaryRequest(filters={}, sections=["network"])
    result = value_summary(_empty_service(_Client()), req, None, None, sections={"network"})
    assert result.network is not None
    assert result.network.model_dump()["ipv6_pct"] == expected


@pytest.mark.parametrize(
    ("records", "expected"),
    [
        ([], None),
        ([("16:00", {}), ("16:01", {"is_ipv6": None})], None),
        ([("16:00", {"is_ipv6": "true"}), ("16:01", {})], None),
        ([("16:00", {"is_ipv6": "true"}), ("16:00", {"is_ipv6": None})], None),
        ([("16:00", {"is_ipv6": "false"}), ("16:01", {"is_ipv6": "-"})], None),
        ([("16:00", {"is_ipv6": False}), ("16:01", {"ipv6": "0"})], 0.0),
        ([("16:00", {"is_ipv6": "", "ipv6": "TRUE"}), ("16:01", {"is_ipv6": "0"})], 50.0),
    ],
)
def test_value_summary_ipv6_requires_complete_coverage(records, expected) -> None:
    assert _network_from_records(records).ipv6_pct == expected


def test_value_network_requires_protocol_and_tls_evidence() -> None:
    missing = _network_from_records([("16:00", {}), ("16:01", {"proto": "-", "tls": "-"})])
    assert (missing.http3_pct, missing.h2_pct, missing.tls_pct) == (None, None, None)
    assert missing.protocol_time_series == []
    first = ("16:00", {"proto": "2.0", "tls": "TLSv1.3"})
    partial = _network_from_records([first, ("16:01", {})])
    assert (partial.http3_pct, partial.h2_pct, partial.tls_pct) == (0, 50, None)
    logged = _network_from_records([first, ("16:01", {"protocol": "3.0", "is_ssl": False})])
    assert (logged.http3_pct, logged.h2_pct, logged.tls_pct) == (50, 50, 50)


def _network_from_records(records: list[tuple[str, dict[str, Any]]]) -> Any:
    chdb = pytest.importorskip("chdb")
    from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            assert "value:combined_buckets" in sql
            sources = []
            for time, fields in records:
                field_map = _extract_custom_fields({"custom_fields": fields})
                args = ", ".join(f"'{key}', '{value}'" for key, value in field_map.items())
                sources.append(
                    f"SELECT toDateTime('2026-11-24 {time}:00', 'UTC') AS event_timestamp, "
                    f"CAST(map({args}), 'Map(String, String)') AS custom_fields"
                )
            source = " UNION ALL ".join(sources) or (
                "SELECT toDateTime('2026-11-24 16:00:00', 'UTC') AS event_timestamp, "
                "CAST(map(), 'Map(String, String)') AS custom_fields WHERE 0"
            )
            select, _ = sql.split(" FROM request_facts WHERE ", 1)
            query = f"{select} FROM ({source}) GROUP BY bucket ORDER BY bucket"
            output = str(chdb.query(query, "JSONEachRow"))
            return [json.loads(line) for line in output.splitlines()]

    req = ValueSummaryRequest(filters={}, sections=["network"], chart_interval="1 minute")
    result = value_summary(
        _empty_service(_Client()), req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"network"}
    )
    assert result.network is not None
    assert result.network.total_requests == len(records)
    return result.network


def test_value_waf_uses_historical_observations_not_current_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _: [])

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            return [
                {
                    "bucket": "2026-11-24T16:00:00Z",
                    "total": 4,
                    "hit_cnt": 2,
                    "miss_cnt": 2,
                    "pass_cnt": 0,
                    "waf_sample_cnt": 4,
                    "waf_inspected": 3,
                    "threats_cnt": 2,
                    "waf_blocked": 2,
                    "waf_logged": 1,
                }
            ]

    req = ValueSummaryRequest(filters={}, sections=["overview", "security"])
    result = value_summary(_empty_service(_Client()), req, None, None, sections={"overview", "security"})
    assert result.overview and result.security
    assert result.overview.threats_blocked == result.security.waf_blocked == 2
    assert result.security.waf_logged == 1
    assert [point.value for point in result.security.threat_time_series] == [2, 1]


def test_projection_where_uses_half_open_end_bound() -> None:
    sql, params = build_published_projection_where(
        "svc-parity-test",
        "origin_summary",
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
    )
    assert "bucket_start >= {start:DateTime64(3)}" in sql
    assert "bucket_start < {end:DateTime64(3)}" in sql
    assert "bucket_start <=" not in sql
    assert params["end"] == datetime(2026, 11, 24, 18, 0, tzinfo=UTC)


def test_assets_aggregates_uses_half_open_end_bound() -> None:
    sqls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            sqls.append(sql)
            return []

    svc = _empty_service(_Client())
    req = AssetsRequest(filters={}, start_time="2026-11-24T16:00:00Z", end_time="2026-11-24T18:00:00Z")
    assets_aggregates(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z")  # type: ignore[arg-type]
    assert sqls and all("event_timestamp < {end_time:DateTime64(3)}" in s for s in sqls)
    assert all("event_timestamp <=" not in s for s in sqls)


def test_value_summary_performance_only_prefix_cache_waf_null_and_half_open() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append((sql, dict(params or {})))
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 100,
                        "hit_cnt": 80,
                        "miss_cnt": 10,
                        "pass_cnt": 10,
                        "synth_cnt": 0,
                        "bandwidth_saved": 8000,
                        "total_bytes": 10000,
                        "origin_cnt": 20,
                        "shield_hit": 0,
                        "shield_cacheable": 0,
                        "threats_cnt": 0,
                        "sum_hit_elapsed": 80000.0,
                        "cnt_hit_elapsed": 80,
                        "sum_miss_elapsed": 100000.0,
                        "cnt_miss_elapsed": 10,
                        "waf_sample_cnt": 0,
                        "waf_inspected": 0,
                        "waf_blocked": 0,
                        "waf_logged": 0,
                        "waf_passed": 0,
                        "waf_sig_cnt": 0,
                        "http3_cnt": 10,
                        "h2_cnt": 80,
                        "h11_cnt": 10,
                        "other_proto_cnt": 0,
                        "tls_cnt": 100,
                        "ipv6_cnt": 0,
                    }
                ]
            if "value:p99" in sql:
                return [{"p99_ms": 42.5}]
            return []

    svc = _empty_service(_Client(), service_id="svc-perf-only")
    req_perf = ValueSummaryRequest(
        filters={},
        sections=["performance"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res_perf = value_summary(svc, req_perf, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"performance"})
    assert res_perf.performance is not None
    assert res_perf.performance.cache_accel_factor == 10.0
    assert res_perf.performance.avg_hit_latency_ms == 1.0
    assert res_perf.performance.avg_miss_latency_ms == 10.0
    assert res_perf.performance.p99_latency_ms == 42.5

    bucket_sql = next(sql for sql, _ in calls if "value:combined_buckets" in sql)
    assert "event_timestamp < {end:DateTime64(3)}" in bucket_sql
    cache = "custom_fields['cache']"
    assert f"countIf({ch_outcome_in(cache, 'hit')}) AS hit_cnt" in bucket_sql
    assert f"countIf({ch_outcome_in(cache, 'miss')}) AS miss_cnt" in bucket_sql

    req_sec = ValueSummaryRequest(
        filters={},
        sections=["overview", "security"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res_sec = value_summary(
        svc, req_sec, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"overview", "security"}
    )
    assert res_sec.overview is not None and res_sec.overview.threats_blocked is None
    assert res_sec.security is not None
    assert res_sec.security.waf_blocked is None
    assert res_sec.security.waf_logged is None
    assert res_sec.security.waf_passed is None


def test_value_summary_populates_io_section() -> None:
    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "value:combined_buckets" in sql:
                return [{"bucket": "2026-11-24T16:00:00Z", "total": 50}]
            if "value:io_summary" in sql:
                return [
                    {
                        "image_requests": 20,
                        "image_bytes": 400000,
                        "io_count": 15,
                        "io_bytes": 150000,
                        "io_shield_bytes": 50000,
                        "input_bytes": 300000,
                        "output_bytes": 150000,
                        "actual_saved": 150000,
                    }
                ]
            if "value:io_formats" in sql:
                return [{"format": "webp", "cnt": 15}, {"format": "png", "cnt": 5}]
            if "value:io_opportunities" in sql:
                return [{"url": "/img/hero.png", "request_count": 5, "total_bytes": 250000, "avg_kb": 48.8}]
            if "value:io_conversions" in sql:
                return [{"input_format": "png", "output_format": "webp", "cnt": 15, "avg_ratio": 2.0}]
            if "value:io_series" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "io_count": 15,
                        "io_bytes": 150000,
                        "actual_saved": 150000,
                    }
                ]
            return []

    svc = _empty_service(_Client(), service_id="svc-io")
    req = ValueSummaryRequest(
        filters={},
        sections=["io"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"io"})
    assert res.io is not None
    assert res.io.total_requests == 50
    assert res.io.image_request_count == 20
    assert res.io.image_bandwidth_bytes == 400000
    assert res.io.io_transforms == 15
    assert res.io.io_actual_bandwidth_saved_bytes == 150000
    assert res.io.io_actual_compression_ratio == 2.0
    assert res.io.modern_format_pct == 75.0
    assert len(res.io.format_distribution) == 2
    assert len(res.io.optimization_opportunities) == 1
    assert len(res.io.io_format_conversion_pairs) == 1


def test_value_summary_preserves_observed_zero_io_and_bucket_values() -> None:
    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "value:combined_buckets" in sql:
                return [{"bucket": "2026-11-24T16:00:00Z", "total": 50}]
            if "value:io_summary" in sql:
                return [
                    {
                        "image_requests": 0,
                        "image_bytes": None,
                        "io_count": 0,
                        "io_bytes": None,
                        "io_shield_bytes": None,
                        "input_bytes": None,
                        "output_bytes": None,
                        "actual_saved": None,
                    }
                ]
            if "value:io_series" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "io_count": 0,
                        "io_bytes": 0,
                        "actual_saved": None,
                    }
                ]
            return []

    svc = _empty_service(_Client(), service_id="svc-zero-io")
    req = ValueSummaryRequest(
        filters={},
        sections=["io"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"io"})
    assert res.io is not None
    assert res.io.io_transforms == 0
    assert res.io.io_pct_of_traffic == 0
    assert [point.model_dump() for point in res.io.io_time_series] == [
        {"time": "2026-11-24T16:00:00Z", "value": 0, "category": None}
    ]
    assert [point.model_dump() for point in res.io.io_bandwidth_time_series] == [
        {"time": "2026-11-24T16:00:00Z", "value": 0, "category": None}
    ]


def test_value_summary_waf_case_insensitive_and_ua_bot_fallback() -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 10,
                        "hit_cnt": 5,
                        "miss_cnt": 5,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "bandwidth_saved": 500,
                        "total_bytes": 1000,
                        "origin_cnt": 5,
                        "shield_hit": 0,
                        "shield_cacheable": 0,
                        "threats_cnt": 2,
                        "sum_hit_elapsed": 5000.0,
                        "cnt_hit_elapsed": 5,
                        "sum_miss_elapsed": 25000.0,
                        "cnt_miss_elapsed": 5,
                        "waf_sample_cnt": 10,
                        "waf_inspected": 9,
                        "waf_blocked": 2,
                        "waf_logged": 1,
                        "waf_passed": 6,
                        "waf_sig_cnt": 3,
                        "http3_cnt": 2,
                        "h2_cnt": 8,
                        "h11_cnt": 0,
                        "other_proto_cnt": 0,
                        "tls_cnt": 10,
                        "ipv6_cnt": 0,
                    }
                ]
            if "value:bots" in sql:
                return [{"bot_requests": 0, "verified_bots": 1, "ua_cnt": 10, "waf_sig_cnt": 3}]
            if "value:bot_uas" in sql:
                return [
                    {"ua": "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", "cnt": 4},
                    {"ua": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", "cnt": 6},
                ]
            return []

    svc = _empty_service(_Client(), service_id="svc-waf-bots")
    req = ValueSummaryRequest(
        filters={},
        sections=["overview", "security", "bots"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = value_summary(
        svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"overview", "security", "bots"}
    )
    bucket_sql = next(sql for sql in calls if "value:combined_buckets" in sql)
    assert "lower(custom_fields['waf']) IN ('1', 'true')" in bucket_sql
    assert res.overview is not None and res.overview.threats_blocked == 2
    assert res.security is not None
    assert (res.security.waf_blocked, res.security.waf_logged, res.security.waf_passed) == (2, 1, 6)
    assert res.bots is not None
    assert res.bots.bot_requests == 4
    assert res.bots.verified_bots == 1
    assert [b.name for b in res.bots.top_bots] == ["Google Crawler"]
    assert res.bots.top_bots[0].count == 4


def test_value_summary_limits_top_bots_to_10_matching_cloud() -> None:
    bot_uas = [
        {"ua": f"Mozilla/5.0 (compatible; Googlebot/{i}.0; +http://www.google.com/bot.html)", "cnt": 100 - i}
        for i in range(15)
    ]
    # Use 15 distinct catalog bots so top_bots would have > 10 entries if limit were 20.
    distinct_uas = [
        {"ua": ua, "cnt": 200 - idx}
        for idx, ua in enumerate(
            [
                "Googlebot/2.1",
                "Bingbot/2.0",
                "YandexBot/3.0",
                "DuckDuckBot/1.0",
                "Baiduspider/2.0",
                "Slurp",
                "Sogou web spider/4.0",
                "Exabot/3.0",
                "facebot",
                "ia_archiver",
                "Applebot/0.1",
                "CCBot/2.0",
                "AhrefsBot/7.0",
                "SemrushBot/7~bl",
                "MJ12bot/v1.4.8",
            ]
        )
    ]

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "value:bots" in sql:
                return [{"bot_requests": 0, "verified_bots": 0, "ua_cnt": 15, "waf_sig_cnt": 0}]
            if "value:bot_uas" in sql:
                return distinct_uas if len(distinct_uas) > len(bot_uas) else distinct_uas
            return []

    svc = _empty_service(_Client(), service_id="svc-top-bots-limit")
    req = ValueSummaryRequest(
        filters={},
        sections=["bots"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"bots"})
    assert res.bots is not None
    assert len(res.bots.top_bots) == 10


def test_value_summary_prunes_unused_bucket_columns_and_reuses_matching_reported_window(monkeypatch) -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 40,
                        "hit_cnt": 30,
                        "miss_cnt": 10,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "bandwidth_saved": 3000,
                        "total_bytes": 4000,
                        "origin_cnt": 10,
                        "shield_hit": 5,
                        "shield_cacheable": 10,
                        "threats_cnt": 0,
                        "sum_hit_elapsed": 1000.0,
                        "cnt_hit_elapsed": 30,
                        "sum_miss_elapsed": 5000.0,
                        "cnt_miss_elapsed": 10,
                        "waf_sample_cnt": 0,
                        "waf_inspected": 0,
                        "http3_cnt": 10,
                        "h2_cnt": 30,
                        "h11_cnt": 0,
                        "other_proto_cnt": 0,
                        "tls_cnt": 40,
                        "ipv6_cnt": 20,
                    }
                ]
            if "value:fastly_reported_window" in sql:
                return [{"requests": 25, "bandwidth_bytes": 2500}]
            return []

    from backend.repositories import value as value_repo

    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-11-24T16:00:00Z",
            "window_end": "2026-11-24T17:00:00Z",
            "requests": 42,
            "bandwidth_bytes": 4200,
            "hit_requests": 30,
        },
    )
    svc = _empty_service(_Client(), service_id="svc-prune-match")
    req = ValueSummaryRequest(
        filters={},
        sections=["overview", "caching", "network"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T17:00:00Z",
    )
    res = value_summary(
        svc,
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T17:00:00Z",
        sections={"overview", "caching", "network"},
    )
    bucket_sql = next(sql for sql in calls if "value:combined_buckets" in sql)
    assert "waf_logged" not in bucket_sql
    assert "waf_passed" not in bucket_sql
    assert "waf_sig" not in bucket_sql
    assert "custom_fields['ua']" not in bucket_sql
    assert "custom_fields['_bot_name']" not in bucket_sql
    assert not any("value:fastly_reported_window" in sql for sql in calls)
    assert res.fastly_reported is not None
    assert res.fastly_reported.logged_requests == 40
    assert res.fastly_reported.logged_bandwidth_bytes == 4000

    calls.clear()
    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-11-24T16:00:00Z",
            "window_end": "2026-11-24T16:45:00Z",
            "requests": 26,
            "bandwidth_bytes": 2600,
            "hit_requests": 18,
        },
    )
    svc2 = _empty_service(_Client(), service_id="svc-prune-narrow")
    res2 = value_summary(
        svc2,
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T17:00:00Z",
        sections={"overview", "caching", "network"},
    )
    assert any("value:fastly_reported_window" in sql for sql in calls)
    assert res2.fastly_reported is not None
    assert res2.fastly_reported.logged_requests == 25
    assert res2.fastly_reported.logged_bandwidth_bytes == 2500


def test_value_summary_prefers_cf_tls_before_tls_version_ready_and_reuses_aligned_subwindow(monkeypatch) -> None:
    calls: list[str] = []

    class _RealClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset({"tls"})

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": f"2026-11-24T{h}:00:00Z",
                        "total": tot,
                        "hit_cnt": tot,
                        "miss_cnt": 0,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "total_bytes": tot * 100,
                    }
                    for h, tot in ((16, 10), (17, 20), (18, 30))
                ]
            return []

    from backend.repositories import value as value_repo

    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-11-24T16:00:00Z",
            "window_end": "2026-11-24T18:00:00Z",
            "requests": 32,
            "bandwidth_bytes": 3200,
            "hit_requests": 15,
        },
    )
    svc = _empty_service(_RealClient(), service_id="svc-tls-subwin")
    req = ValueSummaryRequest(
        filters={},
        sections=["overview", "network"],
        chart_interval="1 hour",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T19:00:00Z",
    )
    res = value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T19:00:00Z", sections={"overview", "network"})
    bucket_sql = next(sql for sql in calls if "value:combined_buckets" in sql)
    assert "custom_fields['tls_version']" not in bucket_sql
    assert "custom_fields['tls']" in bucket_sql
    assert not any("value:fastly_reported_window" in sql for sql in calls)
    assert res.fastly_reported is not None
    assert res.fastly_reported.logged_requests == 30
    assert res.fastly_reported.logged_bandwidth_bytes == 3000


def test_value_summary_daily_chart_reuses_hourly_buckets_for_fastly_reported(monkeypatch) -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": f"2026-11-24T{h:02d}:00:00Z",
                        "total": tot,
                        "hit_cnt": tot,
                        "miss_cnt": 0,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "total_bytes": tot * 100,
                        "bandwidth_saved": tot * 100,
                    }
                    for h, tot in ((0, 10), (1, 20), (2, 30))
                ]
            return []

    from backend.repositories import value as value_repo

    monkeypatch.setattr(
        value_repo,
        "fetch_fastly_reported",
        lambda *_a, **_kw: {
            "window_start": "2026-11-24T01:00:00Z",
            "window_end": "2026-11-24T03:00:00Z",
            "requests": 55,
            "bandwidth_bytes": 5500,
            "hit_requests": 40,
        },
    )
    svc = _empty_service(_Client(), service_id="svc-daily-reuse")
    req = ValueSummaryRequest(
        filters={},
        sections=["overview", "caching"],
        chart_interval="1 day",
        start_time="2026-11-24T00:15:00Z",
        end_time="2026-11-24T23:45:00Z",
    )
    res = value_summary(svc, req, "2026-11-24T00:15:00Z", "2026-11-24T23:45:00Z", sections={"overview", "caching"})
    bucket_sql = next(sql for sql in calls if "value:combined_buckets" in sql)
    assert "3600" in bucket_sql
    assert not any("value:fastly_reported_window" in sql for sql in calls)
    assert res.fastly_reported is not None
    assert res.fastly_reported.logged_requests == 50
    assert res.fastly_reported.logged_bandwidth_bytes == 5000
    assert res.overview is not None and res.overview.total_requests == 60
    assert res.caching is not None and {p.time for p in res.caching.cache_state_time_series} == {"2026-11-24T00:00:00Z"}


def test_value_summary_io_url_extension_fallback_and_ctype_precedence() -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:combined_buckets" in sql:
                return [{"bucket": "2026-11-24T16:00:00Z", "total": 10}]
            if "value:io_summary" in sql:
                return [{"image_requests": 4, "image_bytes": 120000, "io_count": 0}]
            return []

    svc = _empty_service(_Client(), service_id="svc-io-fallback")
    req = ValueSummaryRequest(
        filters={},
        sections=["io"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"io"})

    io_summary_sql = next(sql for sql in calls if "value:io_summary" in sql)
    io_formats_sql = next(sql for sql in calls if "value:io_formats" in sql)
    io_opps_sql = next(sql for sql in calls if "value:io_opportunities" in sql)

    for ext in (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico"):
        assert f"endsWith(lower(url), '{ext}')" in io_summary_sql
        assert f"endsWith(lower(url), '{ext}')" in io_formats_sql
    assert "= '' AND" in io_summary_sql
    assert "THEN 'jpeg'" in io_formats_sql
    for ext in (".jpg", ".jpeg", ".png", ".gif"):
        assert f"endsWith(lower(url), '{ext}')" in io_opps_sql
    assert "endsWith(lower(url), '.svg')" not in io_opps_sql
    assert "= '' AND" in io_opps_sql


def test_assets_aggregates_strips_query_includes_zstd_and_reports_missing_fields(monkeypatch) -> None:
    from backend import config as svcconfig

    sqls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            sqls.append(sql)
            return []

    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"service_id": "svc-assets-parity"})
    monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda _cfg: ["url", "cache"])
    svc = _empty_service(_Client(), service_id="svc-assets-parity")
    req = AssetsRequest(
        filters={},
        sections=["summary"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = assets_aggregates(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z")
    dims_sql = next(s for s in sqls if "assets:summary_dims" in s)
    assert "_asset_ext IN" in dims_sql and "'js', 'mjs', 'css'" in dims_sql
    assert "url_lower LIKE '%.js'" not in dims_sql
    assert "'zstd'" in dims_sql
    assert res.missing_fields == ["ttl", "resp_header_content_encoding"]
