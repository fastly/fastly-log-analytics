from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import security as hs_security
from backend.high_scale.capture import captured_sources
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.security import _security_sample_stride
from tests.high_scale._ch_test_helpers import make_ch_test_service

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
)


class _FakeRealCHClient:
    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        if callable(self._handler):
            return self._handler(sql, params or {})
        return list(self._handler or [])


def _service(client: Any, sid: str = "svc-sec-sample") -> HighScaleService:
    return make_ch_test_service(client, sid, b"sec-sample-secret-32-bytes-0000!")


def test_security_sample_stride_tiers() -> None:
    assert _security_sample_stride(3600) == 1
    assert _security_sample_stride(43_200) == 1
    assert _security_sample_stride(86_400) == 4
    assert _security_sample_stride(259_200) == 10
    assert _security_sample_stride(604_800) == 40
    assert _security_sample_stride(1_209_600) == 100
    assert _security_sample_stride(2_592_000) == 200


def test_threat_intel_distinguishes_unobserved_waf_rules_from_zero() -> None:
    complete = captured_sources({"waf_logged_rules": "", "waf_blocked_rules": ""})
    partial = captured_sources({"waf_logged_rules": "", "waf_blocked_rules": None})
    client = _FakeRealCHClient(
        [
            {
                "tls_fingerprint": fp,
                "requests": 3,
                "top_country": "US",
                "matched_waf_rules_count": count,
                "captured": captured,
                "bot_percentage": 0,
                "is_anonymized_proxy": 0,
            }
            for fp, count, captured in [
                ("legacy", 0, 0),
                ("partial", 0, complete & partial),
                ("empty", 0, complete),
                ("matched", 2, 0),
            ]
        ]
    )
    result = hs_security.get_security_threat_intel(_service(client), "2026-11-27T00:00:00Z", "2026-11-27T01:00:00Z")
    assert {r.tls_fingerprint: r.matched_waf_rules_count for r in result.data} == {
        "legacy": None,
        "partial": None,
        "empty": 0,
        "matched": 2,
    }


def test_threat_intel_requires_observed_bot_and_proxy_evidence_per_fingerprint() -> None:
    from chdb.session import Session

    from backend.models.analytics import ThreatIntelListResponse
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import NOW, SERVICE, _Fixture

    fx = _Fixture()
    legacy = fx.request(NOW, ja3="legacy", p_type="")
    del legacy["capture_v1"]
    fx.insert(
        "request_facts",
        "request",
        [
            legacy,
            fx.request(NOW, ja3="negative", is_bot=False, p_type=""),
            fx.request(NOW, ja3="mixed", is_bot=False, p_type=""),
            fx.request(NOW, ja3="mixed"),
            fx.request(NOW, ja3="detected", is_bot=True, p_type="vpn"),
            fx.request(NOW, ja3="detected", is_bot=False),
            fx.request(NOW, ja3="invalid", is_bot="invalid", p_type=None),
        ],
    )
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        result = hs_security.get_security_threat_intel(
            _service(EmbeddedInsightClient(db), SERVICE), NOW.isoformat(), (NOW + timedelta(hours=1)).isoformat()
        )
    response = ThreatIntelListResponse.model_validate(result)
    assert {r.tls_fingerprint: (r.bot_percentage, r.is_anonymized_proxy) for r in response.data} == {
        "legacy": (None, None),
        "negative": (0, False),
        "mixed": (None, None),
        "detected": (50, True),
        "invalid": (None, None),
    }


def test_security_ipv6_omits_unobserved_hours_but_keeps_ipv4_only() -> None:
    client = _FakeRealCHClient(
        [
            {"dimension": "is_ipv6", "bucket_ts": 1_790_002_800, "key": "", "cnt": 0, "cnt2": 0},
            {"dimension": "is_ipv6", "bucket_ts": 1_790_006_400, "key": "", "cnt": 0, "cnt2": 10},
        ]
    )
    result = hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        "2026-09-21T15:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"ipv6_adoption"},
    )
    assert result.model_dump()["ipv6_adoption"] == [{"time": "2026-09-21T16:00:00Z", "pct": 0.0}]
    assert "FROM request_aggregates" in client.calls[0][0]
    assert "request_facts" not in client.calls[0][0]


def test_security_aggregates_samples_30d_and_leaves_24h_unsampled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    t0 = 1_790_002_800

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:security_agg_rollup */" in sql:
            return [
                {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 100, "cnt2": 0},
                {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": 80, "cnt2": 0},
                {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 10, "cnt2": 0},
                {"dimension": "is_ipv6", "bucket_ts": t0, "key": "", "cnt": 25, "cnt2": 50},
                {"dimension": "is_ipv6", "bucket_ts": t0 + 3600, "key": "", "cnt": 0, "cnt2": 0},
                {"dimension": "is_ipv6", "bucket_ts": t0 + 7200, "key": "", "cnt": 0, "cnt2": 10},
            ]
        if "/* hs_security:tls_and_ips */" in sql:
            return [
                {"kind": "fp", "k": "sha-1", "v1": 4, "v2": 50},
                {"kind": "ip", "k": "203.0.113.5", "v1": 8192, "v2": 0},
                {"kind": "ov", "k": "", "v1": 0, "v2": 0, "h_b_0": 100, "c_b_0": 100},
            ]
        if "/* hs_security:proxies_combined */" in sql:
            return [
                {
                    "active_proxies_count": 3,
                    "total_requests_count": 15,
                    "distance_mismatches_count": 2,
                    "q_tunnel": 10,
                    "q_wifi": 20,
                    "q_total": 100,
                    "isp_map": {13335: 7},
                    "top_clients": [],
                }
            ]
        return []

    client = _FakeRealCHClient(_handler)
    req = SimpleNamespace(filters={}, bucket_seconds=3600)
    end = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    res_30d = hs_security.security_aggregates(
        _service(client, "svc-ch-30d"),
        req,
        start_30d.isoformat(),
        end.isoformat(),
        sections={
            "tls_fingerprints",
            "top_ips_header",
            "fingerprint_coverage",
            "req_size_dist",
            "ipv6_adoption",
            "proxy_dist",
            "conn_reuse_dist",
            "proxies",
        },
    ).model_dump()

    assert not any("/* hs_security:overview_5in1 */" in sql for sql, _ in client.calls)
    assert not any("/* hs_network:window_rows */" in sql for sql, _ in client.calls)
    rollup_sql = next(q for q, _ in client.calls if "/* hs_security:security_agg_rollup */" in q)
    assert "request_aggregates" in rollup_sql
    assert "request_facts" not in rollup_sql

    tls_sql = next(q for q, _ in client.calls if "/* hs_security:tls_and_ips */" in q)
    assert "UNION ALL" in tls_sql
    assert "GROUP BY GROUPING SETS" in tls_sql
    assert "GROUP BY k ORDER BY v1 DESC LIMIT 10" in tls_sql
    assert "line_ordinal %" not in tls_sql
    assert "tls_ciphers_sha" in tls_sql
    assert "is_ipv6" not in tls_sql
    assert "p_type" not in tls_sql
    assert "waf_sig" not in tls_sql
    assert "sumIf(_w, _h <= 256) AS h_b_0" in tls_sql
    assert "sumIf(_w, _c > 0 AND _c <= 1) AS c_b_0" in tls_sql
    assert tls_sql.count("FROM request_facts PREWHERE") == 2
    assert 2 <= len(_RANGE_RE.findall(tls_sql)) <= 32

    proxies_sql = next(q for q, _ in client.calls if "/* hs_security:proxies_combined */" in q)
    assert proxies_sql.count("FROM request_facts") == 1
    assert "sumIf(_w, rtt_min > 0 AND tcp_rtt > 0) AS q_total" in proxies_sql
    _, proxy_scan = proxies_sql.split("FROM request_facts PREWHERE", 1)
    dims_part, ip_part = tls_sql.split(" UNION ALL ", 1)
    assert _RANGE_RE.findall(dims_part) == _RANGE_RE.findall(proxy_scan)
    assert _RANGE_RE.findall(ip_part) == _RANGE_RE.findall(proxy_scan)

    assert res_30d["ipv6_adoption"] == [
        {"time": "2026-09-21T15:00:00Z", "pct": 50.0},
        {"time": "2026-09-21T17:00:00Z", "pct": 0.0},
    ]
    assert res_30d["req_size_dist"] == [{"bucket": "0-256B", "count": 20000}]
    assert res_30d["tls_fingerprints"] == [{"fingerprint": "sha-1", "ip_count": 4, "request_count": 10000}]
    assert res_30d["top_ips_header"] == [{"ip": "203.0.113.5", "max_header": 8192}]
    assert res_30d["tunnel_requests_count"] == 3000
    assert res_30d["active_proxies_count"] == 3
    assert res_30d["suspicious_isps"] == [{"isp": "AS13335", "asn": 13335, "count": 1400}]
    assert res_30d["traffic_quality"] == [
        {"label": "Direct Connection", "value": 70.0},
        {"label": "WiFi / Mobile", "value": 20.0},
        {"label": "Active Tunnel / Proxy", "value": 10.0},
    ]

    client.calls.clear()
    start_6h = end - timedelta(hours=6)
    res_6h = hs_security.security_aggregates(
        _service(client, "svc-ch-6h"),
        req,
        start_6h.isoformat(),
        end.isoformat(),
        sections={
            "tls_fingerprints",
            "top_ips_header",
            "fingerprint_coverage",
            "req_size_dist",
            "ipv6_adoption",
            "proxy_dist",
            "conn_reuse_dist",
            "proxies",
        },
    ).model_dump()
    for q, _ in client.calls:
        assert "line_ordinal %" not in q
        assert "toDateTime(" not in q
    assert res_6h["req_size_dist"] == [{"bucket": "0-256B", "count": 100}]
    assert res_6h["tls_fingerprints"] == [{"fingerprint": "sha-1", "ip_count": 4, "request_count": 50}]
    assert res_6h["rdns_verification_available"] is True


def test_security_escalates_1h_burst_over_exact_budget_when_not_under_pytest_guard(monkeypatch) -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:window_budget */" in sql:
            return [{"total_requests": 3_000_000}]
        if "/* hs_security:overview_5in1 */" in sql:
            return [{"bucket_ts": 1790000000, "h_b_0": 10, "c_b_0": 10}]
        return []

    client = _FakeRealCHClient(_handler)
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    res_1h = hs_security.security_aggregates(
        _service(client, "svc-ch-1h-burst"),
        SimpleNamespace(filters={}, bucket_seconds=300),
        "2026-09-21T16:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"conn_reuse_dist", "req_size_dist"},
    ).model_dump()
    assert any("/* hs_security:window_budget */" in sql for sql, _ in client.calls)
    overview_sql = next(sql for sql, _ in client.calls if "/* hs_security:overview_5in1 */" in sql)
    assert "line_ordinal %" not in overview_sql
    assert 1 <= len(_RANGE_RE.findall(overview_sql)) <= 16
    assert res_1h["req_size_dist"] == [{"bucket": "0-256B", "count": 40}]


def test_security_tls_ciphers_only_skips_window_budget_query(monkeypatch: pytest.MonkeyPatch) -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:window_budget */" in sql:
            return [{"total_requests": 3_000_000}]
        return []

    client = _FakeRealCHClient(_handler)
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    res = hs_security.security_aggregates(
        _service(client, "svc-ch-ciphers-only"),
        SimpleNamespace(filters={}, bucket_seconds=300),
        "2026-09-21T16:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"tls_ciphers"},
    ).model_dump(by_alias=True)

    assert not any("/* hs_security:window_budget */" in sql for sql, _ in client.calls)
    assert res["_approx"] is False


def test_security_window_budget_memoized_across_stride_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:window_budget */" in sql:
            return [{"total_requests": 3_000_000}]
        if "/* hs_security:overview_5in1 */" in sql:
            return [{"bucket_ts": 1_790_000_000, "total_rows": 10, "tls_populated": 10}]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-6h-budget-memo")
    req = SimpleNamespace(filters={}, bucket_seconds=300)

    first = hs_security.security_aggregates(
        svc,
        req,
        "2026-09-21T11:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"conn_reuse_dist", "req_size_dist"},
    ).model_dump(by_alias=True)
    second = hs_security.security_aggregates(
        svc,
        req,
        "2026-09-21T11:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"bot_efficiency"},
    ).model_dump(by_alias=True)

    budget_calls = [sql for sql, _ in client.calls if "/* hs_security:window_budget */" in sql]
    assert len(budget_calls) == 1
    assert first["_approx"] is True
    assert second["_approx"] is True

    third_client = _FakeRealCHClient(_handler)
    third_svc = _service(third_client, "svc-ch-6h-budget-memo")
    hs_security.security_aggregates(
        third_svc,
        req,
        "2026-09-21T11:00:00Z",
        "2026-09-21T17:00:00Z",
        sections={"bot_efficiency"},
    )
    assert sum("/* hs_security:window_budget */" in sql for sql, _ in third_client.calls) == 1


def test_security_overview_row_count_sampling_exact_21m_and_cache_miss(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.repositories.utils.response_cache import client_cache_token

    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()

    t0 = 1_790_002_800
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_24h = end - timedelta(hours=24)
    start_30d = end - timedelta(days=30)

    def _seed(client: Any, sid: str, *, total_rows: int, earliest: datetime, latest: datetime) -> None:
        hs_dashboard._header_metrics_cache.set(
            (sid, client_cache_token(client)),
            {
                "request": {
                    "total_rows": total_rows,
                    "earliest_log_at": earliest.isoformat(),
                    "latest_log_at": latest.isoformat(),
                }
            },
        )

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:window_budget */" in sql:
            return [{"total_requests": 3_000_000}]
        if "/* hs_security:security_agg_rollup */" in sql:
            return [
                {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 100, "cnt2": 0},
                {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": 80, "cnt2": 0},
                {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 200, "cnt2": 0},
                {"dimension": "is_ipv6", "bucket_ts": t0, "key": "", "cnt": 25, "cnt2": 50},
            ]
        if "/* hs_security:overview_5in1 */" in sql:
            return [
                {
                    "bucket_ts": t0,
                    "h_b_0": 100,
                    "c_b_0": 100,
                }
            ]
        return []

    req = SimpleNamespace(filters={}, bucket_seconds=300)
    sections = {"fingerprint_coverage", "req_size_dist", "ipv6_adoption", "proxy_dist", "conn_reuse_dist"}

    try:
        # (a) <= 1.5M est rows in 1h stays exact (stride=1) and skips window_budget
        exact_client = _FakeRealCHClient(_handler)
        _seed(exact_client, "svc-sec-row-exact-1h", total_rows=28_800_000, earliest=start_24h, latest=end)
        exact_res = hs_security.security_aggregates(
            _service(exact_client, "svc-sec-row-exact-1h"),
            req,
            start_1h.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        exact_sql = next(sql for sql, _ in exact_client.calls if "/* hs_security:overview_5in1 */" in sql)
        assert "line_ordinal %" not in exact_sql
        assert not any("/* hs_security:window_budget */" in sql for sql, _ in exact_client.calls)
        assert exact_res["_approx"] is False
        assert exact_res["req_size_dist"] == [{"bucket": "0-256B", "count": 100}]
        assert exact_res["fingerprint_coverage"] == {"tls_ciphers_sha": 0.8}

        # (b) 21M est rows in 1h escalates to stride=20, scales counts, preserves ratios and approx flags
        dense_client = _FakeRealCHClient(
            lambda sql, p: (
                [
                    {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 21_000_000, "cnt2": 0},
                    {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": 16_800_000, "cnt2": 0},
                    {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 200, "cnt2": 0},
                    {"dimension": "is_ipv6", "bucket_ts": t0, "key": "", "cnt": 25, "cnt2": 50},
                ]
                if "/* hs_security:security_agg_rollup */" in sql
                else _handler(sql, p)
            )
        )
        _seed(dense_client, "svc-sec-row-21m-1h", total_rows=504_000_000, earliest=start_24h, latest=end)
        dense_res = hs_security.security_aggregates(
            _service(dense_client, "svc-sec-row-21m-1h"),
            req,
            start_1h.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        dense_sql = next(sql for sql, _ in dense_client.calls if "/* hs_security:overview_5in1 */" in sql)
        assert "line_ordinal %" not in dense_sql
        assert 1 <= len(_RANGE_RE.findall(dense_sql)) <= 16
        assert dense_res["_approx"] is True
        assert dense_res["_approx_note"] == "Security counts are sampled at 1/20 and scaled."
        assert dense_res["req_size_dist"] == [{"bucket": "0-256B", "count": 2000}]
        assert dense_res["conn_reuse_dist"] == [{"bucket": "1 (New)", "count": 2000}]
        assert dense_res["proxy_dist"] == [{"type": "hosting", "count": 200}]
        assert dense_res["fingerprint_coverage"] == {"tls_ciphers_sha": 0.8}
        assert dense_res["ipv6_adoption"] == [{"time": "2026-09-21T15:00:00Z", "pct": 50.0}]

        # (c) 21M est rows in 30d keeps max(span_stride=200, row_stride=20) = 200
        wide_client = _FakeRealCHClient(_handler)
        _seed(wide_client, "svc-sec-row-30d", total_rows=21_000_000, earliest=start_30d, latest=end)
        wide_res = hs_security.security_aggregates(
            _service(wide_client, "svc-sec-row-30d"),
            req,
            start_30d.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        wide_sql = next(sql for sql, _ in wide_client.calls if "/* hs_security:overview_5in1 */" in sql)
        assert "line_ordinal %" not in wide_sql
        assert 1 <= len(_RANGE_RE.findall(wide_sql)) <= 16
        assert wide_res["_approx_note"] == "Security counts are sampled at 1/200 and scaled."

        # (c2) 504M est rows in 30d escalates max(span_stride=200, row_stride=500) = 500
        huge_client = _FakeRealCHClient(
            lambda sql, p: (
                [
                    {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 504_000_000, "cnt2": 0},
                    {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": 403_200_000, "cnt2": 0},
                    {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 200, "cnt2": 0},
                    {"dimension": "is_ipv6", "bucket_ts": t0, "key": "", "cnt": 25, "cnt2": 50},
                ]
                if "/* hs_security:security_agg_rollup */" in sql
                else _handler(sql, p)
            )
        )
        _seed(huge_client, "svc-sec-row-30d-504m", total_rows=504_000_000, earliest=start_30d, latest=end)
        huge_res = hs_security.security_aggregates(
            _service(huge_client, "svc-sec-row-30d-504m"),
            req,
            start_30d.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        huge_sql = next(sql for sql, _ in huge_client.calls if "/* hs_security:overview_5in1 */" in sql)
        assert "line_ordinal %" not in huge_sql
        assert 1 <= len(_RANGE_RE.findall(huge_sql)) <= 16
        assert huge_res["_approx_note"] == "Security counts are sampled at 1/500 and scaled."

        # (d) Cache miss falls back cleanly to window_budget (stride=4) outside pytest guard
        monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
        miss_client = _FakeRealCHClient(
            lambda sql, p: (
                [{"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 200, "cnt2": 0}]
                if "/* hs_security:security_agg_rollup */" in sql
                else _handler(sql, p)
            )
        )
        miss_res = hs_security.security_aggregates(
            _service(miss_client, "svc-sec-row-miss-1h"),
            req,
            start_1h.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        assert any("/* hs_security:window_budget */" in sql for sql, _ in miss_client.calls)
        miss_sql = next(sql for sql, _ in miss_client.calls if "/* hs_security:overview_5in1 */" in sql)
        assert "line_ordinal %" not in miss_sql
        assert 1 <= len(_RANGE_RE.findall(miss_sql)) <= 16
        assert miss_res["_approx"] is True
        assert miss_res["_approx_note"] == "Security counts are sampled at 1/4 and scaled."
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_security._security_memo.cache.clear()
        hs_security._security_memo._telemetry_cache.clear()


def test_security_wellknown_bots_moves_client_ip_to_where_and_samples_large_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "backend.utils.bot_sources.build_well_known_bots_matcher",
        lambda: (
            lambda ua: [{"id": "googlebot", "name": "Googlebot", "category": "search"}] if "Googlebot" in ua else []
        ),
    )
    monkeypatch.setattr("backend.utils.bot_sources.get_bot_regex_pattern", lambda _n: "(?i)googlebot")
    monkeypatch.setattr("backend.utils.bot_sources.get_hostnames", lambda _ips: {})
    monkeypatch.setattr("backend.utils.bot_sources.enqueue", lambda *_a, **_kw: None)
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    end = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    def _rollup_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:wellknown_bots_uas */" in sql:
            return [{"ua": "Googlebot/2.1"}]
        if "/* hs_security:wellknown_bots */" in sql:
            return [{"ua": "Googlebot/2.1", "ip": "66.249.66.1", "cnt": 3}]
        return []

    client = _FakeRealCHClient(_rollup_handler)
    res = hs_security.security_aggregates(
        _service(client, "svc-wkb-30d"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
        sections={"wellknown_bots"},
    ).model_dump(by_alias=True)

    assert not any("/* hs_security:window_budget */" in sql for sql, _ in client.calls)
    wkb_sql = next(sql for sql, _ in client.calls if "/* hs_security:wellknown_bots */" in sql)
    prewhere_part, where_part = wkb_sql.rsplit(" WHERE ", 1)
    assert "toDateTime(" in prewhere_part
    assert "custom_fields['ua'] IN ({wkb_ua_0:String})" in prewhere_part
    assert "client_ip != ''" not in prewhere_part
    assert "client_ip != ''" in where_part
    assert res["_approx"] is True
    assert res["wellknown_bots"][0]["request_count"] == 600

    # Sampled empty result retries unsampled without scaling.
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    def _retry_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:wellknown_bots_uas */" in sql:
            return [{"ua": "Googlebot/2.1"}]
        if "/* hs_security:wellknown_bots */" in sql and "toDateTime(" not in sql:
            return [{"ua": "Googlebot/2.1", "ip": "66.249.66.1", "cnt": 7}]
        return []

    retry_client = _FakeRealCHClient(_retry_handler)
    res_retry = hs_security.security_aggregates(
        _service(retry_client, "svc-wkb-30d-retry"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
        sections={"wellknown_bots"},
    ).model_dump(by_alias=True)
    wkb_calls = [sql for sql, _ in retry_client.calls if "/* hs_security:wellknown_bots */" in sql]
    assert len(wkb_calls) == 2
    assert "toDateTime(" in wkb_calls[0]
    assert "toDateTime(" not in wkb_calls[1]
    assert res_retry["wellknown_bots"][0]["request_count"] == 7

    # Regex fallback branch also puts client_ip != '' in WHERE, not PREWHERE.
    fb_client = _FakeRealCHClient(lambda _sql, _params: [])
    hs_security._wellknown_bots(
        _service(fb_client, "svc-wkb-fb"),
        hs_security._scope(
            _service(fb_client, "svc-wkb-fb"),
            SimpleNamespace(filters={"country": ["US"]}),
            start_30d.isoformat(),
            end.isoformat(),
        ),
        stride=20,
    )
    fb_sql = next(sql for sql, _ in fb_client.calls if "/* hs_security:wellknown_bots */" in sql)
    fb_prewhere, fb_where = fb_sql.rsplit(" WHERE ", 1)
    assert "toDateTime(" in fb_prewhere
    assert "client_ip != ''" not in fb_prewhere
    assert "client_ip != ''" in fb_where


def test_security_tls_ciphers_samples_large_windows_without_budget_query() -> None:
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    end = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    client = _FakeRealCHClient(
        lambda sql, _params: (
            [{"cipher": "TLS_AES_128_GCM_SHA256", "ip_count": 11, "request_count": 5}]
            if "/* hs_security:tls_ciphers */" in sql
            else []
        )
    )
    res = hs_security.security_aggregates(
        _service(client, "svc-ciphers-30d"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
        sections={"tls_ciphers"},
    ).model_dump(by_alias=True)

    assert not any("/* hs_security:window_budget */" in sql for sql, _ in client.calls)
    cipher_sql = next(sql for sql, _ in client.calls if "/* hs_security:tls_ciphers */" in sql)
    assert "PREWHERE " in cipher_sql and "toDateTime(" in cipher_sql
    assert res["_approx"] is True
    assert res["tls_ciphers"] == [
        {"cipher": "TLS_AES_128_GCM_SHA256", "ip_count": 11, "request_count": 1000, "share_pct": 100.0}
    ]

    # Empty sampled result falls back to unsampled exact query.
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    retry_client = _FakeRealCHClient(
        lambda sql, _params: (
            [{"cipher": "TLS_CHACHA20_POLY1305_SHA256", "ip_count": 4, "request_count": 9}]
            if "/* hs_security:tls_ciphers */" in sql and "toDateTime(" not in sql
            else []
        )
    )
    res_retry = hs_security.security_aggregates(
        _service(retry_client, "svc-ciphers-30d-retry"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
        sections={"tls_ciphers"},
    ).model_dump(by_alias=True)
    cipher_calls = [sql for sql, _ in retry_client.calls if "/* hs_security:tls_ciphers */" in sql]
    assert len(cipher_calls) == 2
    assert "toDateTime(" in cipher_calls[0]
    assert "toDateTime(" not in cipher_calls[1]
    assert res_retry["tls_ciphers"] == [
        {"cipher": "TLS_CHACHA20_POLY1305_SHA256", "ip_count": 4, "request_count": 9, "share_pct": 100.0}
    ]


def test_security_overview_skips_unenriched_vb_when_ngwaf_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    client = _FakeRealCHClient(
        lambda sql, _params: (
            [{"bucket_ts": 1_790_002_800, "total_rows": 10, "tls_populated": 5}]
            if "/* hs_security:overview_5in1 */" in sql
            else []
        )
    )
    hs_security.security_aggregates(
        _service(client, "svc-sec-no-ngwaf"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        "2026-09-21T15:00:00Z",
        "2026-09-21T16:00:00Z",
        sections={"conn_reuse_dist", "req_size_dist"},
    )
    overview_sql = next(sql for sql, _ in client.calls if "/* hs_security:overview_5in1 */" in sql)
    assert "toUInt64(0) AS unenriched_vb" in overview_sql
    assert "custom_fields['ngwaf_bot']" not in overview_sql
    assert "custom_fields['waf_sig']" not in overview_sql


def test_security_queries_aggregates_for_window_rows_and_skips_budget_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import network as hs_network

    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    hs_network._window_rows_cache.clear()

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 7_000_000}]
        if "/* hs_security:window_budget */" in sql:
            raise AssertionError("window_budget fallback must not run when window_rows succeeds")
        if "/* hs_security:overview_5in1 */" in sql:
            return [{"bucket_ts": 1_790_002_800, "h_b_0": 10, "c_b_0": 10}]
        return []

    try:
        client = _FakeRealCHClient(_handler)
        res = hs_security.security_aggregates(
            _service(client, "svc-sec-win-rows-agg"),
            SimpleNamespace(filters={}, bucket_seconds=300),
            "2026-09-21T16:00:00Z",
            "2026-09-21T17:00:00Z",
            sections={"conn_reuse_dist", "req_size_dist"},
        ).model_dump(by_alias=True)
        assert any("/* hs_network:window_rows */" in sql for sql, _ in client.calls)
        assert not any("/* hs_security:window_budget */" in sql for sql, _ in client.calls)
        assert res["_approx"] is True
        assert res["_approx_note"] == "Security counts are sampled at 1/5 and scaled."
        assert res["req_size_dist"] == [{"bucket": "0-256B", "count": 50}]
    finally:
        hs_network._window_rows_cache.clear()
        hs_security._security_memo.cache.clear()
        hs_security._security_memo._telemetry_cache.clear()
