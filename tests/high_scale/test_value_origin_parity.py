from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import ch_base_state, ch_outcome_in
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
            select, _ = sql.split(" FROM request_facts PREWHERE ", 1)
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
    assert "PREWHERE service_id={service_id:String}" in bucket_sql
    assert "event_timestamp < {end:DateTime64(3)}" in bucket_sql
    assert "1=1" not in bucket_sql
    assert "GROUP BY bucket, _cache_raw" in bucket_sql
    cache_base = ch_base_state("_cache_raw")
    assert f"{cache_base} AS _cache_base" in bucket_sql
    assert f"{ch_outcome_in('_cache_raw', 'hit').replace(cache_base, '_cache_base')} AS _is_hit" in bucket_sql
    assert f"{ch_outcome_in('_cache_raw', 'miss').replace(cache_base, '_cache_base')} AS _is_miss" in bucket_sql
    assert "sumIf(_rows, _is_hit) AS hit_cnt" in bucket_sql
    assert "sumIf(_rows, _is_miss) AS miss_cnt" in bucket_sql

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
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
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
                        "total": 20,
                        "image_requests": 8,
                        "image_bytes": 150000,
                        "io_count": 6,
                        "io_bytes": 60000,
                        "io_shield_bytes": 20000,
                        "input_bytes": 120000,
                        "output_bytes": 60000,
                        "actual_saved": 60000,
                        "io_pair_count": 6,
                    },
                    {
                        "bucket": "2026-11-24T17:00:00Z",
                        "total": 30,
                        "image_requests": 12,
                        "image_bytes": 250000,
                        "io_count": 9,
                        "io_bytes": 90000,
                        "io_shield_bytes": 30000,
                        "input_bytes": 180000,
                        "output_bytes": 90000,
                        "actual_saved": 90000,
                        "io_pair_count": 9,
                    },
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
    assert not any("value:combined_buckets" in sql for sql in calls)
    assert not any("value:io_summary" in sql for sql in calls)
    assert res.io is not None
    assert res.io.total_requests == 50
    assert res.io.image_request_count == 20
    assert res.io.image_bandwidth_bytes == 400000
    assert res.io.io_transforms == 15
    assert res.io.io_bandwidth_bytes == 150000
    assert res.io.io_shield_bandwidth_bytes == 50000
    assert res.io.io_actual_bandwidth_saved_bytes == 150000
    assert res.io.io_actual_compression_ratio == 2.0
    assert res.io.modern_format_pct == 75.0
    assert len(res.io.format_distribution) == 2
    assert len(res.io.optimization_opportunities) == 1
    assert len(res.io.io_format_conversion_pairs) == 1


def test_value_summary_preserves_observed_zero_io_and_bucket_values() -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "value:io_series" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 50,
                        "image_requests": 0,
                        "image_bytes": None,
                        "io_count": 0,
                        "io_bytes": 0,
                        "io_shield_bytes": None,
                        "input_bytes": None,
                        "output_bytes": None,
                        "actual_saved": None,
                        "io_pair_count": 0,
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
    assert not any("value:combined_buckets" in sql for sql in calls)
    assert not any("value:io_summary" in sql for sql in calls)
    assert res.io is not None
    assert res.io.total_requests == 50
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
            if "value:io_series" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 10,
                        "image_requests": 4,
                        "image_bytes": 120000,
                        "io_count": 0,
                        "io_pair_count": 0,
                    }
                ]
            return []

    svc = _empty_service(_Client(), service_id="svc-io-fallback")
    req = ValueSummaryRequest(
        filters={},
        sections=["io"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(svc, req, "2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", sections={"io"})

    assert not any("value:combined_buckets" in sql for sql in calls)
    assert not any("value:io_summary" in sql for sql in calls)
    io_series_sql = next(sql for sql in calls if "value:io_series" in sql)
    io_formats_sql = next(sql for sql in calls if "value:io_formats" in sql)
    io_opps_sql = next(sql for sql in calls if "value:io_opportunities" in sql)
    io_conv_sql = next(sql for sql in calls if "value:io_conversions" in sql)

    for sql in (io_series_sql, io_formats_sql, io_opps_sql, io_conv_sql):
        assert "FROM request_facts PREWHERE service_id={service_id:String}" in sql

    for ext in (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico"):
        assert f"endsWith(lower(url), '{ext}')" in io_series_sql
        assert f"endsWith(lower(url), '{ext}')" in io_formats_sql
    assert "= '' AND" in io_series_sql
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


def test_value_summary_combined_buckets_chdb_parity_and_prewhere() -> None:
    pytest.importorskip("chdb")
    import re

    from chdb.session import Session

    from backend.core.cache_state import ch_ratio_predicates
    from backend.high_scale._common import build_published_facts_where

    def _bind(sql: str, params: dict[str, Any]) -> str:
        def _repl(match: re.Match[str]) -> str:
            key, ch_type = match.group(1), match.group(2)
            val = params[key]
            if isinstance(val, datetime):
                formatted = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                return f"toDateTime64('{formatted}', 3, 'UTC')"
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'" if ch_type == "String" else str(val)

        return re.sub(r"\{([A-Za-z0-9_]+):([A-Za-z0-9()]+)\}", _repl, sql)

    def _legacy_combined_buckets_sql(
        service_id: str,
        start_time: str,
        end_time: str,
        filters: dict[str, Any],
        bucket_sec: int,
        wanted: set[str],
    ) -> tuple[str, dict[str, Any]]:
        where, params = build_published_facts_where(service_id, start_time, end_time, filters, end_inclusive=False)
        cache = "custom_fields['cache']"
        hit_cond = ch_outcome_in(cache, "hit")
        miss_cond = ch_outcome_in(cache, "miss")
        pass_cond = ch_outcome_in(cache, "pass")
        synth_cond = ch_outcome_in(cache, "synthetic")
        origin_cond = ch_outcome_in(cache, "miss", "pass", "error")
        hit_ratio_num, hit_ratio_den = ch_ratio_predicates("hit_ratio", cache)
        shield_cond = (
            "(lower(custom_fields['is_shield']) IN ('true', '1') OR lower(custom_fields['edge']) IN ('false', '0'))"
        )
        waf_cond = "lower(custom_fields['waf']) IN ('1', 'true')"
        info_waf_re = (
            "^(bot-analysis|datacenter|site-flagged-ip|tor-exit|corporate-proxy|"
            "residential-proxy|public-proxy|vpn|verified-bot([.][a-z0-9_.-]+)?|"
            "suspected-(bad-)?bot([.][a-z0-9_.-]+)?|site[.][a-z0-9_.-]+)$"
        )
        has_attack_waf_sig = (
            f"arrayExists(t -> t != '' AND NOT match(lower(t), '{info_waf_re}'), "
            "splitByRegexp('[,[:space:]]+', custom_fields['waf_sig']))"
        )
        waf_block_cond = f"{waf_cond} AND custom_fields['waf_resp'] = '406'"
        waf_log_cond = (
            f"{waf_cond} AND custom_fields['waf_resp'] != '406' "
            f"AND custom_fields['waf_sig'] != '' AND {has_attack_waf_sig}"
        )
        waf_pass_cond = (
            f"{waf_cond} AND custom_fields['waf_resp'] = '200' "
            f"AND (custom_fields['waf_sig'] = '' OR NOT ({has_attack_waf_sig}))"
        )
        elapsed_us_expr = "(toFloat64OrNull(custom_fields['elapsed']) / 1000.0 * 1000.0)"
        bytes_expr = "toInt64OrZero(coalesce(nullIf(custom_fields['resp_bytes'], ''), custom_fields['bytes']))"
        proto_expr = "upper(trimBoth(coalesce(nullIf(custom_fields['proto'], ''), custom_fields['protocol'])))"
        tls_expr = "lower(trimBoth(coalesce(nullIf(custom_fields['tls_version'], ''), custom_fields['tls'])))"
        ssl_expr = "lower(custom_fields['is_ssl'])"
        ipv6_expr = "coalesce(nullIf(custom_fields['is_ipv6'], ''), custom_fields['ipv6'])"
        cols = [
            f"toDateTime(intDiv(toUInt32(event_timestamp), {bucket_sec}) * {bucket_sec}, 'UTC') AS bucket",
            "count() AS total",
        ]
        if {"overview", "caching", "performance"} & wanted:
            cols.extend(
                [
                    f"countIf({hit_cond}) AS hit_cnt",
                    f"countIf({miss_cond}) AS miss_cnt",
                    f"countIf({pass_cond}) AS pass_cnt",
                    f"countIf({synth_cond}) AS synth_cnt",
                ]
            )
        if {"overview", "caching"} & wanted:
            cols.extend(
                [
                    f"sumIf({bytes_expr}, {hit_cond}) AS bandwidth_saved",
                    f"sum({bytes_expr}) AS total_bytes",
                    f"countIf({origin_cond}) AS origin_cnt",
                ]
            )
        if "caching" in wanted:
            cols.extend(
                [
                    f"countIf({shield_cond} AND {hit_ratio_num}) AS shield_hit",
                    f"countIf({shield_cond} AND {hit_ratio_den}) AS shield_cacheable",
                ]
            )
        if "overview" in wanted:
            cols.append(f"countIf({waf_block_cond}) AS threats_cnt")
        if {"overview", "security", "bots"} & wanted:
            cols.append("countIf(custom_fields['waf'] != '' AND custom_fields['waf'] != '-') AS waf_sample_cnt")
        if {"overview", "performance"} & wanted:
            cols.extend(
                [
                    f"sumIf({elapsed_us_expr}, {hit_cond}) AS sum_hit_elapsed",
                    f"countIf({elapsed_us_expr} IS NOT NULL AND {hit_cond}) AS cnt_hit_elapsed",
                    f"sumIf({elapsed_us_expr}, {miss_cond}) AS sum_miss_elapsed",
                    f"countIf({elapsed_us_expr} IS NOT NULL AND {miss_cond}) AS cnt_miss_elapsed",
                ]
            )
        if "security" in wanted:
            cols.extend(
                [
                    f"countIf({waf_cond}) AS waf_inspected",
                    f"countIf({waf_block_cond}) AS waf_blocked",
                    f"countIf({waf_log_cond}) AS waf_logged",
                    f"countIf({waf_pass_cond}) AS waf_passed",
                ]
            )
        if {"security", "bots"} & wanted:
            cols.append("countIf(custom_fields['waf_sig'] != '') AS waf_sig_cnt")
        if "network" in wanted:
            cols.extend(
                [
                    f"countIf({proto_expr} NOT IN ('', '-', 'NULL')) AS proto_sample_cnt",
                    f"countIf({proto_expr} IN ('3.0', '3', 'HTTP/3', 'HTTP/3.0', 'H3')) AS http3_cnt",
                    f"countIf({proto_expr} IN ('2.0', '2', 'HTTP/2', 'HTTP/2.0', 'H2')) AS h2_cnt",
                    f"countIf({proto_expr} IN ('1.1', 'HTTP/1.1')) AS h11_cnt",
                    "total - http3_cnt - h2_cnt - h11_cnt AS other_proto_cnt",
                    f"countIf({ssl_expr} IN ('true', '1', 'false', '0') OR {tls_expr} NOT IN ('', '-', 'null')) AS tls_sample_cnt",
                    f"countIf({ssl_expr} IN ('true', '1') OR ({ssl_expr} NOT IN ('false', '0') AND {tls_expr} NOT IN ('', '-', 'null'))) AS tls_cnt",
                    f"countIf(lower({ipv6_expr}) IN ('true', '1')) AS ipv6_cnt",
                    f"countIf(lower({ipv6_expr}) IN ('true', '1', 'false', '0')) AS ipv6_sample_cnt",
                ]
            )
        if "bots" in wanted:
            cols.extend(
                [
                    "countIf(custom_fields['_bot_name'] != '') AS bot_requests",
                    "countIf(positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0) AS verified_bots",
                    "countIf(custom_fields['ua'] != '') AS ua_cnt",
                ]
            )
        return (f"SELECT {', '.join(cols)} FROM request_facts WHERE {where} GROUP BY bucket ORDER BY bucket", params)

    rows = [
        (
            "2026-11-24 16:00:10",
            "US",
            {
                "cache": "HIT",
                "resp_bytes": "100",
                "elapsed": "1200",
                "is_shield": "true",
                "waf": "1",
                "waf_resp": "406",
                "waf_sig": "sqli",
                "proto": "HTTP/3",
                "tls": "TLSv1.3",
                "is_ipv6": "true",
                "_bot_name": "BotA",
                "ua": "ua1",
            },
        ),
        (
            "2026-11-24 16:00:20",
            "US",
            {
                "cache": " hit-cluster ",
                "resp_bytes": "200",
                "elapsed": "",
                "edge": "false",
                "waf": "true",
                "waf_resp": "200",
                "waf_sig": "bot-analysis,sqli",
                "proto": "2.0",
                "is_ssl": "true",
                "ipv6": "1",
            },
        ),
        (
            "2026-11-24 16:00:30",
            "US",
            {
                "cache": "HIT-WAIT-CLUSTER",
                "bytes": "300",
                "elapsed": "2500",
                "edge": "0",
                "waf": "1",
                "waf_resp": "200",
                "waf_sig": "verified-bot.search",
                "protocol": "1.1",
                "is_ssl": "false",
                "is_ipv6": "0",
                "ua": "ua2",
            },
        ),
        (
            "2026-11-24 16:00:40",
            "US",
            {
                "cache": "HIT-STALE-REFRESH",
                "resp_bytes": "400",
                "elapsed": "notnum",
                "is_shield": "1",
                "waf": "true",
                "waf_resp": "200",
                "waf_sig": "",
                "proto": "1.0",
                "tls_version": "TLSv1.2",
                "is_ipv6": "false",
            },
        ),
        (
            "2026-11-24 16:00:50",
            "US",
            {
                "cache": "MISS-WAIT-CLUSTER",
                "resp_bytes": "500",
                "elapsed": "9000",
                "edge": "false",
                "waf": "0",
                "proto": "-",
                "tls": "-",
            },
        ),
        (
            "2026-11-24 16:01:05",
            "US",
            {
                "cache": "MISS-REFRESH",
                "resp_bytes": "600",
                "elapsed": "null",
                "is_shield": "true",
                "waf": "1",
                "waf_resp": "200",
                "waf_sig": "bot-analysis",
                "proto": "HTTP/2",
            },
        ),
        (
            "2026-11-24 16:01:15",
            "US",
            {
                "cache": "PASS-CLUSTER",
                "resp_bytes": "700",
                "elapsed": "4000",
                "edge": "true",
                "waf": "1",
                "waf_resp": "406",
                "waf_sig": "xss",
            },
        ),
        (
            "2026-11-24 16:01:25",
            "CA",
            {
                "cache": "HIT-SYNTH-CLUSTER",
                "resp_bytes": "800",
                "elapsed": "500",
                "is_shield": "1",
                "proto": "HTTP/3.0",
            },
        ),
        (
            "2026-11-24 16:01:35",
            "US",
            {
                "cache": "ERROR-LOSTHDR",
                "resp_bytes": "900",
                "elapsed": "3000",
                "edge": "false",
                "waf": "-",
                "proto": "H3",
            },
        ),
        ("2026-11-24 16:01:45", "US", {"cache": "BG-ERROR-PASS", "resp_bytes": "50", "elapsed": "700"}),
        ("2026-11-24 16:01:55", "US", {"cache": "NONE", "resp_bytes": "60"}),
        (
            "2026-11-24 16:02:05",
            "US",
            {"cache": "", "resp_bytes": "70", "waf": "true", "waf_resp": "200", "waf_sig": "VERIFIED-BOT.crawler"},
        ),
        ("2026-11-24 16:02:15", "US", {"cache": "FOO-CLUSTER", "resp_bytes": "80", "proto": "QUIC"}),
        ("2026-11-24 16:02:25", "US", {"resp_bytes": "90", "elapsed": ""}),
    ]

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-val-par', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, country String, url String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )
        values_sql = []
        for ts, country, cf in rows:
            pairs = ", ".join(f"'{k}', '{v}'" for k, v in cf.items())
            values_sql.append(
                f"('svc-val-par', '{ts}', 1, 'visible', '{country}', '/a', CAST(map({pairs}), 'Map(String, String)'))"
            )
        db.query(f"INSERT INTO request_facts VALUES {', '.join(values_sql)}")

        for wanted, filters in (
            ({"overview", "caching", "security", "bots", "performance", "network"}, {}),
            (
                {"overview", "caching", "security", "bots", "performance", "network"},
                {"country": {"values": ["US"], "mode": "include"}},
            ),
            ({"security", "network"}, {}),
            ({"bots"}, {}),
            ({"overview", "bots"}, {}),
        ):
            captured: list[tuple[str, dict[str, Any]]] = []
            seen_tags: list[str] = []

            class _ChdbClient:
                def __init__(self) -> None:
                    self._http = type("_H", (), {"_transport": object()})()

                def _ready_materialized_cf_keys(self) -> frozenset[str]:
                    return frozenset()

                def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
                    seen_tags.append(sql)
                    if "value:combined_buckets" in sql:
                        captured.append((sql, dict(params or {})))
                        out = str(db.query(_bind(sql, params or {}), "JSONEachRow"))
                        return [json.loads(line) for line in out.splitlines() if line.strip()]
                    return []

            req = ValueSummaryRequest(
                filters=filters,
                sections=sorted(wanted),
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:05:00Z",
            )
            value_summary(
                _empty_service(_ChdbClient(), service_id="svc-val-par"),
                req,
                "2026-11-24T16:00:00Z",
                "2026-11-24T16:05:00Z",
                sections=wanted,
            )
            assert len(captured) == 1
            assert not any("value:p99" in s for s in seen_tags)
            new_sql, new_params = captured[0]
            prewhere_part, where_part = new_sql.split(" WHERE ", 1)
            assert "PREWHERE service_id={service_id:String}" in prewhere_part
            assert "publication_state='visible'" not in prewhere_part
            assert "batch_id IN (" not in prewhere_part
            assert "publication_state='visible'" in where_part
            assert "batch_id IN (" in where_part
            if "security" in wanted:
                assert (
                    "if(_is_waf AND custom_fields['waf_resp'] != '406' AND custom_fields['waf_sig'] != ''," in new_sql
                )
                assert "splitByChar(',', custom_fields['waf_sig'])" in new_sql
                assert "splitByRegexp" not in new_sql
                assert "waf_inspected" in new_sql
                assert "waf_logged" in new_sql
                assert "waf_passed" in new_sql
            else:
                assert "_has_atk_sig" not in new_sql
                assert "splitByChar(',', custom_fields['waf_sig'])" not in new_sql
                assert "waf_inspected" not in new_sql
                assert "waf_logged" not in new_sql
                assert "waf_passed" not in new_sql
                if "overview" not in wanted:
                    assert "_is_waf" not in new_sql
                    assert "waf_blocked" not in new_sql
                    assert "threats_cnt" not in new_sql
                if "bots" in wanted:
                    assert "waf_sample_cnt" in new_sql
                    assert "waf_sig_cnt" in new_sql
            if "bots" in wanted:
                assert (
                    "custom_fields['waf_sig'] != '' AND positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0"
                    in new_sql
                )
            if "network" in wanted:
                assert " AS _proto" in new_sql
                assert " AS _tls" in new_sql
                assert " AS _ssl" in new_sql
                assert " AS _ipv6" in new_sql
            assert "1=1" not in new_sql
            if filters:
                assert " WHERE (" in new_sql
            else:
                assert " WHERE (" not in new_sql
                assert " WHERE 1=1" not in new_sql
            if "overview" in wanted:
                assert "GROUP BY bucket, _cache_raw" in new_sql
                assert " AS _cache_base" in new_sql
            else:
                assert "_cache_raw" not in new_sql
                assert "_cache_base" not in new_sql
            new_out = [
                json.loads(line)
                for line in str(db.query(_bind(new_sql, new_params), "JSONEachRow")).splitlines()
                if line.strip()
            ]
            old_sql, old_params = _legacy_combined_buckets_sql(
                "svc-val-par", "2026-11-24T16:00:00Z", "2026-11-24T16:05:00Z", filters, 60, wanted
            )
            old_out = [
                json.loads(line)
                for line in str(db.query(_bind(old_sql, old_params), "JSONEachRow")).splitlines()
                if line.strip()
            ]
            if "performance" in wanted:
                old_where, p99_params = build_published_facts_where(
                    "svc-val-par", "2026-11-24T16:00:00Z", "2026-11-24T16:05:00Z", filters, end_inclusive=False
                )
                p99_sql = (
                    "SELECT quantileTDigest(0.99)(toFloat64OrNull(custom_fields['elapsed']) / 1000.0) AS p99_ms "
                    f"FROM request_facts WHERE {old_where}"
                )
                expected_p99 = json.loads(str(db.query(_bind(p99_sql, p99_params), "JSONEachRow")))["p99_ms"]
                for row in new_out:
                    assert "p99_ms" in row
                    if expected_p99 is None:
                        assert row["p99_ms"] is None
                    else:
                        assert row["p99_ms"] == pytest.approx(expected_p99, rel=1e-6, abs=1e-6)
                new_out = [{k: v for k, v in row.items() if k != "p99_ms"} for row in new_out]
            assert new_out == old_out


@pytest.mark.parametrize(
    ("ready_keys", "mode"),
    [
        (frozenset({"resp_bytes", "proto", "tls_version", "is_ipv6", "is_shield"}), "primary"),
        (frozenset({"bytes", "protocol", "tls", "ipv6", "edge"}), "alias"),
        (frozenset(), "fallback"),
        (
            frozenset(
                {
                    "resp_bytes",
                    "bytes",
                    "proto",
                    "protocol",
                    "tls_version",
                    "tls",
                    "is_ipv6",
                    "ipv6",
                    "is_shield",
                    "edge",
                }
            ),
            "fallback",
        ),
    ],
)
def test_value_summary_single_alias_ready_cf_keys_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch, ready_keys: frozenset[str], mode: str
) -> None:
    from backend.repositories import value as value_repo

    monkeypatch.setattr(value_repo, "fetch_fastly_reported", lambda *_a, **_kw: None)
    calls: list[str] = []

    class _RealClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return ready_keys

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            return []

    req = ValueSummaryRequest(
        filters={},
        sections=["overview", "caching", "network"],
        chart_interval="1 hour",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(
        _empty_service(_RealClient(), service_id=f"svc-cf-{mode}-{len(ready_keys)}"),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"overview", "caching", "network"},
    )
    sql = next(s for s in calls if "value:combined_buckets" in s)
    prewhere_part, where_part = sql.split(" WHERE ", 1)
    assert "PREWHERE service_id={service_id:String}" in prewhere_part
    assert "event_timestamp >= {start:DateTime64(3)}" in prewhere_part
    assert "event_timestamp < {end:DateTime64(3)}" in prewhere_part
    assert "publication_state='visible'" not in prewhere_part
    assert "batch_id IN (" not in prewhere_part
    assert "publication_state='visible'" in where_part
    assert "batch_id IN (" in where_part

    if mode == "primary":
        assert "coalesce(nullIf(" not in sql
        assert "toInt64OrZero(custom_fields['resp_bytes'])" in sql
        assert "upper(trimBoth(custom_fields['proto']))" in sql
        assert "lower(trimBoth(custom_fields['tls_version']))" in sql
        assert "lower(custom_fields['is_ipv6'])" in sql
        assert "countIf(lower(custom_fields['is_shield']) IN ('true', '1'))" in sql
        for absent in ("'bytes'", "'protocol'", "'tls'", "'ipv6'", "'edge'"):
            assert f"custom_fields[{absent}]" not in sql
    elif mode == "alias":
        assert "coalesce(nullIf(" not in sql
        assert "toInt64OrZero(custom_fields['bytes'])" in sql
        assert "upper(trimBoth(custom_fields['protocol']))" in sql
        assert "lower(trimBoth(custom_fields['tls']))" in sql
        assert "lower(custom_fields['ipv6'])" in sql
        assert "countIf(lower(custom_fields['edge']) IN ('false', '0'))" in sql
        for absent in ("'resp_bytes'", "'proto'", "'tls_version'", "'is_ipv6'", "'is_shield'"):
            assert f"custom_fields[{absent}]" not in sql
    else:
        assert "toInt64OrZero(coalesce(nullIf(custom_fields['resp_bytes'], ''), custom_fields['bytes']))" in sql
        assert "upper(trimBoth(coalesce(nullIf(custom_fields['proto'], ''), custom_fields['protocol'])))" in sql
        assert "lower(trimBoth(coalesce(nullIf(custom_fields['tls_version'], ''), custom_fields['tls'])))" in sql
        assert "lower(coalesce(nullIf(custom_fields['is_ipv6'], ''), custom_fields['ipv6']))" in sql
        assert (
            "countIf((lower(custom_fields['is_shield']) IN ('true', '1') "
            "OR lower(custom_fields['edge']) IN ('false', '0')))" in sql
        )


@pytest.mark.parametrize(
    ("sections", "expect_elapsed", "expect_p99"),
    [
        (["overview"], True, False),
        (["overview", "performance"], True, True),
        (["performance"], True, True),
        (["network"], False, False),
    ],
)
def test_value_summary_hoists_elapsed_us_without_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    sections: list[str],
    expect_elapsed: bool,
    expect_p99: bool,
) -> None:
    from backend.repositories import value as value_repo

    monkeypatch.setattr(value_repo, "fetch_fastly_reported", lambda *_a, **_kw: None)
    calls: list[str] = []

    class _RealClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset()

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            return []

    req = ValueSummaryRequest(
        filters={},
        sections=sections,
        chart_interval="1 hour",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(
        _empty_service(_RealClient(), service_id=f"svc-elapsed-hoist-{'-'.join(sections)}"),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections=set(sections),
    )
    sql = next(s for s in calls if "value:combined_buckets" in s)
    assert "/ 1000.0 * 1000.0" not in sql
    if expect_elapsed:
        assert sql.count("toFloat64OrNull(custom_fields['elapsed'])") == 1
        assert "toFloat64OrNull(custom_fields['elapsed']) AS _elapsed_us" in sql
        assert "sum(_elapsed_us) AS _sum_elapsed" in sql
        assert "count(_elapsed_us) AS _cnt_elapsed" in sql
        assert "* 1000.0" not in sql
    else:
        assert "_elapsed_us" not in sql
        assert "toFloat64OrNull(custom_fields['elapsed'])" not in sql
    if expect_p99:
        assert "quantileTDigestState(0.99)(_elapsed_us) AS _p99_state" in sql
        assert "quantileTDigestMerge(0.99)(_bucket_p99_state) OVER () / 1000.0 AS p99_ms" in sql
    else:
        assert "_p99_state" not in sql


@pytest.mark.parametrize(
    ("by_domain", "expect_in_prewhere"),
    [
        ({}, True),
        ({"request": ("00000000-0000-4000-8000-000000000001",)}, True),
        (None, False),
    ],
)
@pytest.mark.parametrize("with_filter", [False, True])
def test_value_summary_rewritten_pub_fence_moves_to_prewhere(
    by_domain: dict[str, tuple[str, ...]] | None,
    expect_in_prewhere: bool,
    with_filter: bool,
) -> None:
    from backend.core.clickhouse.client import PendingBatchSnapshot
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), by_domain) if by_domain is not None else None
    client = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    filters = {"country": {"values": ["US"], "mode": "include"}} if with_filter else {}
    req = ValueSummaryRequest(
        filters=filters,
        sections=["overview"],
        chart_interval="1 hour",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(
        _empty_service(
            client,
            service_id=f"svc-prewhere-fence-{len(by_domain) if by_domain is not None else 'none'}-{int(with_filter)}",
        ),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"overview"},
    )
    sql = next(s for s, _, _ in client.calls if "value:combined_buckets" in s)
    after_prewhere = sql.split("FROM request_facts PREWHERE ", 1)[1].split(" GROUP BY bucket, _cache_raw", 1)[0]
    if expect_in_prewhere:
        assert "publication_state='visible'" in after_prewhere
        assert "batch_id NOT IN (" in after_prewhere
        if with_filter:
            assert ")) WHERE (" in after_prewhere
        else:
            assert ")) WHERE " not in after_prewhere
    else:
        prewhere_part, where_part = after_prewhere.split(" WHERE ", 1)
        assert "publication_state='visible'" not in prewhere_part
        assert "batch_id IN (" not in prewhere_part
        assert "publication_state='visible'" in where_part
        assert "batch_id IN (" in where_part


def test_value_summary_fold_p99_edge_cases_and_hourly_merge(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pytest.importorskip("chdb")
    import re

    from chdb.session import Session

    from backend.repositories import value as value_repo

    def _bind(sql: str, params: dict[str, Any]) -> str:
        def _repl(match: re.Match[str]) -> str:
            key, ch_type = match.group(1), match.group(2)
            val = params[key]
            if isinstance(val, datetime):
                formatted = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                return f"toDateTime64('{formatted}', 3, 'UTC')"
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'" if ch_type == "String" else str(val)

        return re.sub(r"\{([A-Za-z0-9_]+):([A-Za-z0-9()]+)\}", _repl, sql)

    with Session(str(tmp_path / "p99_edge")) as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-p99-edge', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, country String, url String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )

        def _run_case(label: str) -> Any:
            seen: list[str] = []

            class _ChdbClient:
                def __init__(self) -> None:
                    self._http = type("_H", (), {"_transport": object()})()

                def _ready_materialized_cf_keys(self) -> frozenset[str]:
                    return frozenset()

                def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
                    seen.append(sql)
                    if "value:combined_buckets" in sql:
                        out = str(db.query(_bind(sql, params or {}), "JSONEachRow"))
                        return [json.loads(line) for line in out.splitlines() if line.strip()]
                    return []

            req = ValueSummaryRequest(
                filters={},
                sections=["performance"],
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:10:00Z",
            )
            res = value_summary(
                _empty_service(_ChdbClient(), service_id=label),
                req,
                "2026-11-24T16:00:00Z",
                "2026-11-24T16:10:00Z",
                sections={"performance"},
            )
            assert not any("value:p99" in s for s in seen)
            assert res.performance is not None
            return res.performance.p99_latency_ms

        assert _run_case("svc-p99-empty") is None

        db.query(
            "INSERT INTO request_facts VALUES "
            "('svc-p99-edge', '2026-11-24 16:00:10', 1, 'visible', 'US', '/a', CAST(map('cache', 'HIT', 'elapsed', ''), 'Map(String, String)')), "
            "('svc-p99-edge', '2026-11-24 16:01:10', 1, 'visible', 'US', '/b', CAST(map('cache', 'MISS', 'elapsed', 'bad'), 'Map(String, String)'))"
        )
        assert _run_case("svc-p99-edge") is None

    monkeypatch.setattr(value_repo, "fetch_fastly_reported", lambda *_a, **_kw: None)

    class _HourlyRealClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset()

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            assert "value:p99" not in sql
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": f"2026-11-24T{h:02d}:00:00Z",
                        "total": 10,
                        "hit_cnt": 6,
                        "miss_cnt": 4,
                        "pass_cnt": 0,
                        "synth_cnt": 0,
                        "bandwidth_saved": 600,
                        "total_bytes": 1000,
                        "origin_cnt": 4,
                        "sum_hit_elapsed": 6000.0,
                        "cnt_hit_elapsed": 6,
                        "sum_miss_elapsed": 20000.0,
                        "cnt_miss_elapsed": 4,
                        "p99_ms": 12.345,
                    }
                    for h in (0, 1, 2)
                ]
            return []

    req_daily = ValueSummaryRequest(
        filters={},
        sections=["overview", "performance"],
        chart_interval="1 day",
        start_time="2026-11-24T00:00:00Z",
        end_time="2026-11-25T00:00:00Z",
    )
    res_daily = value_summary(
        _empty_service(_HourlyRealClient(), service_id="svc-p99-hourly-merge"),
        req_daily,
        "2026-11-24T00:00:00Z",
        "2026-11-25T00:00:00Z",
        sections={"overview", "performance"},
    )
    assert res_daily.performance is not None
    assert res_daily.performance.p99_latency_ms == 12.35


def test_value_summary_waf_sig_split_parity_chdb() -> None:
    pytest.importorskip("chdb")
    import re

    from chdb.session import Session

    def _bind(sql: str, params: dict[str, Any]) -> str:
        def _repl(match: re.Match[str]) -> str:
            key, ch_type = match.group(1), match.group(2)
            val = params[key]
            if isinstance(val, datetime):
                formatted = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                return f"toDateTime64('{formatted}', 3, 'UTC')"
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'" if ch_type == "String" else str(val)

        return re.sub(r"\{([A-Za-z0-9_]+):([A-Za-z0-9()]+)\}", _repl, sql)

    cases = [
        ("", False),
        ("bot-analysis", False),
        ("BOT-ANALYSIS, datacenter", False),
        (" \tVPN\n, site-flagged-ip, tor-exit, corporate-proxy, residential-proxy, public-proxy ", False),
        ("verified-bot, suspected-bot, suspected-bad-bot", False),
        ("verified-bot.search, suspected-bot.foo_1, suspected-bad-bot.x-2, site.custom", False),
        ("verified-bot.", True),
        ("site.", True),
        ("site", True),
        ("bot-analysis, SQLI", True),
        ("verified-bot.search, xss", True),
        ("verified-bot.!", True),
    ]

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-waf-split', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, country String, url String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )
        vals = []
        for idx, (sig, _) in enumerate(cases):
            escaped = sig.replace("\\", "\\\\").replace("'", "\\'").replace("\t", "\\t").replace("\n", "\\n")
            vals.append(
                f"('svc-waf-split', '2026-11-24 16:00:{idx:02d}', 1, 'visible', 'US', '/a', "
                f"CAST(map('waf', '1', 'waf_resp', '200', 'waf_sig', '{escaped}'), 'Map(String, String)'))"
            )
        db.query(f"INSERT INTO request_facts VALUES {', '.join(vals)}")

        class _ChdbClient:
            def __init__(self) -> None:
                self._http = type("_H", (), {"_transport": object()})()

            def _ready_materialized_cf_keys(self) -> frozenset[str]:
                return frozenset()

            def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
                if "value:combined_buckets" in sql:
                    assert "custom_fields['waf_sig'] IN (" in sql
                    assert "splitByChar(',', custom_fields['waf_sig'])" in sql
                    assert "splitByRegexp" not in sql
                    out = str(db.query(_bind(sql, params or {}), "JSONEachRow"))
                    return [json.loads(line) for line in out.splitlines() if line.strip()]
                return []

        req = ValueSummaryRequest(
            filters={},
            sections=["security"],
            chart_interval="1 minute",
            start_time="2026-11-24T16:00:00Z",
            end_time="2026-11-24T16:05:00Z",
        )
        res = value_summary(
            _empty_service(_ChdbClient(), service_id="svc-waf-split"),
            req,
            "2026-11-24T16:00:00Z",
            "2026-11-24T16:05:00Z",
            sections={"security"},
        )
        assert res.security is not None
        expected_logged = sum(1 for _, is_attack in cases if is_attack)
        expected_passed = len(cases) - expected_logged
        assert res.security.waf_logged == expected_logged
        assert res.security.waf_passed == expected_passed


@pytest.mark.parametrize(("bot_requests", "ua_cnt", "bot_tag"), [(3, 0, "value:top_bots"), (0, 2, "value:bot_uas")])
def test_value_summary_parallelizes_waf_signals_and_bots_followups(
    bot_requests: int, ua_cnt: int, bot_tag: str
) -> None:
    import threading

    barrier = threading.Barrier(2, timeout=2.0)

    class _ConcurrentClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset()

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 10,
                        "waf_sample_cnt": 10,
                        "waf_inspected": 5,
                        "waf_blocked": 1,
                        "waf_logged": 1,
                        "waf_passed": 3,
                        "waf_sig_cnt": 2,
                        "bot_requests": bot_requests,
                        "verified_bots": 1,
                        "ua_cnt": ua_cnt,
                    }
                ]
            if "value:waf_signals" in sql:
                barrier.wait()
                return [{"signal": "SQLI", "cnt": 2}]
            if bot_tag in sql:
                barrier.wait()
                if bot_tag == "value:top_bots":
                    return [{"name": "Googlebot", "cnt": bot_requests}]
                return [{"ua": "Googlebot/2.1", "cnt": ua_cnt}]
            return []

    req = ValueSummaryRequest(
        filters={},
        sections=["security", "bots"],
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    res = value_summary(
        _empty_service(_ConcurrentClient(), service_id=f"svc-par-fu-{bot_requests}"),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"security", "bots"},
    )
    assert res.security is not None and [s.signal for s in res.security.top_waf_signals] == ["SQLI"]
    assert res.bots is not None and len(res.bots.top_bots) == 1

    class _FailingFollowupClient(_ConcurrentClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "value:combined_buckets" in sql:
                return super().execute(sql, params)
            if "value:waf_signals" in sql:
                return [{"signal": "SQLI", "cnt": 2}]
            if bot_tag in sql:
                raise RuntimeError("bot followup boom")
            return []

    with pytest.raises(RuntimeError, match="bot followup boom"):
        value_summary(
            _empty_service(_FailingFollowupClient(), service_id=f"svc-par-err-{bot_requests}"),
            req,
            "2026-11-24T16:00:00Z",
            "2026-11-24T18:00:00Z",
            sections={"security", "bots"},
        )

    class _ZeroFollowupClient:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()
            self.calls: list[str] = []

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset()

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            if "value:combined_buckets" in sql:
                return [
                    {"bucket": "2026-11-24T16:00:00Z", "total": 10, "waf_sig_cnt": 0, "bot_requests": 0, "ua_cnt": 0}
                ]
            return []

    zero_client = _ZeroFollowupClient()
    value_summary(
        _empty_service(zero_client, service_id=f"svc-par-zero-{bot_requests}"),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"security", "bots"},
    )
    assert len(zero_client.calls) == 1
    assert "value:combined_buckets" in zero_client.calls[0]


@pytest.mark.parametrize(
    ("start_time", "end_time", "filters", "agg_v2", "mode"),
    [
        ("2026-11-24T16:00:00Z", "2026-11-24T18:00:00Z", {}, False, "hourly"),
        ("2026-11-24T16:15:00Z", "2026-11-24T19:30:00Z", {}, True, "hourly_edge"),
        ("2026-11-24T16:00:00Z", "2026-11-24T17:00:00Z", {}, True, "hourly"),
        ("2026-11-24T16:15:00Z", "2026-11-24T17:00:00Z", {}, True, "agg_direct"),
        ("2026-11-24T16:00:15Z", "2026-11-24T18:00:00Z", {}, False, "mixed"),
        ("2026-11-24T16:00:15Z", "2026-11-24T16:00:45Z", {}, False, "facts"),
        (
            "2026-11-24T16:00:00Z",
            "2026-11-24T18:00:00Z",
            {"country": {"values": ["US"], "mode": "include"}},
            False,
            "facts",
        ),
    ],
)
def test_value_summary_followup_rollup_routing_and_v2_read(
    monkeypatch: pytest.MonkeyPatch,
    start_time: str,
    end_time: str,
    filters: dict[str, Any],
    agg_v2: bool,
    mode: str,
) -> None:
    if agg_v2:
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    else:
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    expected_agg = "request_aggregates_v2" if agg_v2 else "request_aggregates"
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def __init__(self) -> None:
            self._http = type("_H", (), {"_transport": object()})()

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return frozenset()

        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append((sql, dict(params or {})))
            if "value:combined_buckets" in sql:
                return [
                    {
                        "bucket": "2026-11-24T16:00:00Z",
                        "total": 10,
                        "waf_sample_cnt": 10,
                        "waf_inspected": 5,
                        "waf_blocked": 1,
                        "waf_logged": 1,
                        "waf_passed": 3,
                        "waf_sig_cnt": 4,
                        "bot_requests": 0,
                        "verified_bots": 1,
                        "ua_cnt": 5,
                    }
                ]
            if "value:waf_signals" in sql:
                return [{"signal": "SQLI", "cnt": 4}]
            if "value:bot_uas" in sql:
                return [{"ua": "Googlebot/2.1", "cnt": 5}]
            return []

    client = _Client()
    req = ValueSummaryRequest(
        filters=filters,
        sections=["security", "bots"],
        start_time=start_time,
        end_time=end_time,
    )
    res = value_summary(
        _empty_service(client, service_id=f"svc-fu-route-{mode}-{int(agg_v2)}"),
        req,
        start_time,
        end_time,
        sections={"security", "bots"},
    )
    assert res.security is not None and [s.signal for s in res.security.top_waf_signals] == ["SQLI"]
    assert res.bots is not None and res.bots.top_bots[0].count == 5

    timings = {t["section"]: t for t in res.section_timings}
    expected_src = "fact" if mode == "facts" else ("mixed" if mode == "mixed" else "projection")
    assert timings["value_summary.security_top_signals"]["source"] == expected_src
    assert timings["value_summary.bot_uas"]["source"] == expected_src

    sig_sql, sig_params = next((s, p) for s, p in calls if "value:waf_signals" in s)
    ua_sql, ua_params = next((s, p) for s, p in calls if "value:bot_uas" in s)
    for sql, q_params, dim in ((sig_sql, sig_params, "waf_sig_ind"), (ua_sql, ua_params, "ua")):
        if mode == "hourly":
            assert f"dimension='{dim}' AND value != ''" in sql
            assert "FROM request_aggregates_1h_v2 " in sql
            assert f"FROM {expected_agg} " in sql
            assert "domain='request_aggregate'" in sql
            assert "h_start" in q_params and "h_end" in q_params
        elif mode == "hourly_edge":
            assert f"dimension='{dim}' AND value != ''" in sql
            assert "FROM request_aggregates_1h_v2 " in sql
            assert sql.count(f"FROM {expected_agg} ") == 2
            assert "publication_state='visible'" in sql
            assert "domain='request_aggregate'" in sql
        elif mode == "agg_direct":
            assert "request_aggregates_1h_v2" not in sql
            assert f"FROM {expected_agg} " in sql
            assert f"dimension='{dim}'" in sql
            assert "value != ''" in sql
            assert "publication_state='visible'" in sql
            assert "domain='request_aggregate'" in sql
            assert "bucket_start >= {start:DateTime64(3)}" in sql
            assert "toStartOfMinute(" not in sql
        elif mode == "mixed":
            assert "toStartOfMinute(" not in sql
            assert "UNION ALL" in sql
            assert f"FROM {expected_agg} " in sql
            assert "FROM request_facts " in sql
            assert q_params["start"] == datetime(2026, 11, 24, 16, 1, 0, tzinfo=UTC)
            assert q_params["end"] == datetime(2026, 11, 24, 18, 0, 0, tzinfo=UTC)
            assert q_params["edge_0_s"] == datetime(2026, 11, 24, 16, 0, 15, tzinfo=UTC)
            assert q_params["edge_0_e"] == datetime(2026, 11, 24, 16, 1, 0, tzinfo=UTC)
        else:
            assert "FROM request_facts " in sql
            assert "request_aggregates" not in sql

    if mode == "hourly_edge":
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
        calls.clear()
        value_summary(
            _empty_service(client, service_id=f"svc-fu-route-{mode}-{int(agg_v2)}"),
            req,
            start_time,
            end_time,
            sections={"security", "bots"},
        )
        assert any("FROM request_aggregates " in s for s, _ in calls)
        assert not any("FROM request_aggregates_v2 " in s for s, _ in calls)


@pytest.mark.parametrize("with_filter", [False, True])
@pytest.mark.parametrize(
    ("by_domain", "expect_in_prewhere"),
    [
        ({}, True),
        ({"request": ("00000000-0000-4000-8000-000000000001",)}, True),
        (None, False),
    ],
)
def test_value_summary_io_only_skips_combined_and_uses_prewhere(
    by_domain: dict[str, tuple[str, ...]] | None,
    expect_in_prewhere: bool,
    with_filter: bool,
) -> None:
    from backend.core.clickhouse.client import PendingBatchSnapshot
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), by_domain) if by_domain is not None else None
    client = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    filters = {"country": {"values": ["US"], "mode": "include"}} if with_filter else {}
    req = ValueSummaryRequest(
        filters=filters,
        sections=["io"],
        chart_interval="1 hour",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
    )
    value_summary(
        _empty_service(
            client,
            service_id=f"svc-io-prewhere-{len(by_domain) if by_domain is not None else 'none'}-{int(with_filter)}",
        ),
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"io"},
    )
    tags = [s for s, _, _ in client.calls]
    assert not any("value:combined_buckets" in s for s in tags)
    assert not any("value:io_summary" in s for s in tags)
    for tag in ("value:io_series", "value:io_formats", "value:io_opportunities", "value:io_conversions"):
        sql = next(s for s in tags if tag in s)
        after_prewhere = sql.split("FROM request_facts PREWHERE ", 1)[1].split(" GROUP BY ", 1)[0]
        if expect_in_prewhere:
            if " WHERE " in after_prewhere:
                pre_part, where_part = after_prewhere.split(" WHERE ", 1)
                assert "publication_state='visible'" in pre_part
                assert "publication_state='visible'" not in where_part
            else:
                assert "publication_state='visible'" in after_prewhere
        else:
            pre_part, where_part = after_prewhere.split(" WHERE ", 1)
            assert "publication_state='visible'" not in pre_part
            assert "batch_id IN (" not in pre_part
            assert "publication_state='visible'" in where_part
            assert "batch_id IN (" in where_part


def test_value_summary_io_folded_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("chdb")
    import re

    from chdb.session import Session

    from backend.repositories import value as value_repo

    monkeypatch.setattr(value_repo, "fetch_fastly_reported", lambda *_a, **_kw: None)

    def _bind(sql: str, params: dict[str, Any]) -> str:
        def _repl(match: re.Match[str]) -> str:
            key, ch_type = match.group(1), match.group(2)
            val = params[key]
            if isinstance(val, datetime):
                formatted = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                return f"toDateTime64('{formatted}', 3, 'UTC')"
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'" if ch_type == "String" else str(val)

        return re.sub(r"\{([A-Za-z0-9_]+):([A-Za-z0-9()]+)\}", _repl, sql)

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-io-par', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, country String, url String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            INSERT INTO request_facts VALUES
                ('svc-io-par', '2026-11-24 16:00:10', 1, 'visible', 'US', '/img/a.png',
                 CAST(map('resp_header_content_type', 'image/png', 'resp_bytes', '80000', 'is_shield', 'true',
                          'io_input_format', 'png', 'io_output_format', 'webp', 'io_input_bytes', '120000', 'io_output_bytes', '80000'), 'Map(String, String)')),
                ('svc-io-par', '2026-11-24 16:01:10', 1, 'visible', 'US', '/img/b.jpg',
                 CAST(map('content_type', 'image/jpeg', 'bytes', '90000'), 'Map(String, String)')),
                ('svc-io-par', '2026-11-24 16:02:10', 1, 'visible', 'US', '/img/c.gif',
                 CAST(map('content_type', '', 'resp_bytes', '60000', 'ofmt', 'avif', 'io_input_bytes', '70000'), 'Map(String, String)')),
                ('svc-io-par', '2026-11-24 16:02:20', 1, 'visible', 'US', '/page',
                 CAST(map('content_type', 'text/html', 'resp_bytes', '1000'), 'Map(String, String)'));
            """
        )

        def _exec_chdb(sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            out = str(db.query(_bind(sql, params or {}), "JSONEachRow"))
            return [json.loads(line) for line in out.splitlines() if line.strip()]

        def _make_client(tag_log: list[str]) -> Any:
            class _ChdbClient:
                def __init__(self) -> None:
                    self._http = type("_H", (), {"_transport": object()})()

                def _ready_materialized_cf_keys(self) -> frozenset[str]:
                    return frozenset()

                def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
                    tag_log.append(sql)
                    return _exec_chdb(sql, params)

            return _ChdbClient()

        io_only_calls: list[str] = []
        io_only_res = value_summary(
            _empty_service(_make_client(io_only_calls), service_id="svc-io-par"),
            ValueSummaryRequest(
                filters={},
                sections=["io"],
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:05:00Z",
            ),
            "2026-11-24T16:00:00Z",
            "2026-11-24T16:05:00Z",
            sections={"io"},
        )
        assert not any("value:combined_buckets" in s for s in io_only_calls)
        assert not any("value:io_summary" in s for s in io_only_calls)

        full_calls: list[str] = []
        full_res = value_summary(
            _empty_service(_make_client(full_calls), service_id="svc-io-par"),
            ValueSummaryRequest(
                filters={},
                sections=["overview", "io"],
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:05:00Z",
            ),
            "2026-11-24T16:00:00Z",
            "2026-11-24T16:05:00Z",
            sections={"overview", "io"},
        )
        assert any("value:combined_buckets" in s for s in full_calls)
        assert any("value:io_summary" in s for s in full_calls)
        assert io_only_res.io is not None and full_res.io is not None
        assert io_only_res.io.model_dump() == full_res.io.model_dump()
        assert io_only_res.io.total_requests == 4
        assert io_only_res.io.image_request_count == 3
        assert io_only_res.io.io_transforms == 2
        assert io_only_res.io.io_shield_bandwidth_bytes == 80000
        assert io_only_res.io.io_actual_bandwidth_saved_bytes == 40000
        assert [o.url for o in io_only_res.io.optimization_opportunities] == ["/img/b.jpg"]

        empty_res = value_summary(
            _empty_service(_make_client([]), service_id="svc-io-empty"),
            ValueSummaryRequest(
                filters={},
                sections=["io"],
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:05:00Z",
            ),
            "2026-11-24T16:00:00Z",
            "2026-11-24T16:05:00Z",
            sections={"io"},
        )
        empty_full_res = value_summary(
            _empty_service(_make_client([]), service_id="svc-io-empty"),
            ValueSummaryRequest(
                filters={},
                sections=["overview", "io"],
                chart_interval="1 minute",
                start_time="2026-11-24T16:00:00Z",
                end_time="2026-11-24T16:05:00Z",
            ),
            "2026-11-24T16:00:00Z",
            "2026-11-24T16:05:00Z",
            sections={"overview", "io"},
        )
        assert empty_res.io is not None and empty_full_res.io is not None
        assert empty_res.io.model_dump() == empty_full_res.io.model_dump()
