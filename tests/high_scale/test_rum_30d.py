from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any
from unittest.mock import patch

import pytest

from backend.high_scale import rum as hs_rum
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import RumAnalyticsResponse

pytestmark = pytest.mark.no_postgres


class _FakeRealTransport:
    pass


class _FakeRealHttp:
    _transport = _FakeRealTransport()


class _FakeRealCHClient:
    def __init__(self, handler: Any) -> None:
        self._http = _FakeRealHttp()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler

    def execute(self, sql: str, params: dict[str, Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        p = params or {}
        self.calls.append((sql, p))
        return self._handler(sql, p)


def _service(client: Any, service_id: str = "svc-ch-rum") -> HighScaleService:
    wm = ServingWatermark(service_id, "request", 0, None, None, None, None, None, True)
    return HighScaleService(service_id, client, b"test-secret", wm)


_MONTH = range(
    int(datetime(2026, 10, 28, tzinfo=UTC).timestamp()), int(datetime(2026, 11, 27, tzinfo=UTC).timestamp()), 86_400
)


def _probe(vitals: tuple[int, int], errors: tuple[int, int] = (0, 0)) -> list[dict[str, Any]]:
    """The sample probe's answer when every day of the month has the same ``(total, in_sample)`` rows."""
    return [
        {"kind": kind, "day": day, "total": total, "in_sample": sampled}
        for kind, (total, sampled) in (("vitals", vitals), ("errors", errors))
        for day in _MONTH
        if total
    ]


def test_rum_sample_adds_up_to_each_days_rows_however_bursty() -> None:
    day = 86_400
    windows = [(d * day + d * 600, d * day + d * 600 + 5_400) for d in range(6)]
    # Day 0's window caught a burst, day 1's almost nothing, day 2's nothing; day 3 is quiet, day 4
    # empty, and day 5's burst missed its window and is too large to read whole.
    days = {
        0: (400_000, 390_000),
        day: (400_000, 1_000),
        2 * day: (90_000, 0),
        3 * day: (2_000, 125),
        5 * day: (600_000, 0),
    }
    read = hs_rum._rum_sample(windows, days, whole_day_rows=250_000)

    def rows_read(window: tuple[int, int]) -> int:
        total, sampled = days[window[0] - window[0] % day]
        return total if window[1] - window[0] == day else sampled

    weighted = {w[0] - w[0] % day: rows_read(w) * read.day_weights[w[0] - w[0] % day] for w in read.windows}
    assert sum(weighted.values()) == pytest.approx(sum(total for total, _ in days.values()))
    missed = sum(total for total, _ in days.values()) / sum(days[d][0] for d in weighted)
    assert weighted == pytest.approx({d: days[d][0] * missed for d in (0, day, 2 * day, 3 * day)})
    assert (2 * day, 3 * day) in read.windows and (3 * day, 4 * day) in read.windows
    assert windows[0] in read.windows and windows[1] in read.windows

    # A fixed 1-in-16 weight would have counted day 0's burst sixteen times over.
    assert sum(sampled for _, sampled in days.values()) * 16 > 4 * sum(total for total, _ in days.values())

    without_whole_days = hs_rum._rum_sample(windows, days)
    assert without_whole_days.windows == [windows[0], windows[1], windows[3]]


def test_rum_sample_stride_tiers() -> None:
    assert hs_rum._rum_sample_stride(2 * 3600) == 1
    assert hs_rum._rum_sample_stride(86_400) == 1
    assert hs_rum._rum_sample_stride(6 * 86_400) == 1
    assert hs_rum._rum_sample_stride(7 * 86_400) == 4
    assert hs_rum._rum_sample_stride(14 * 86_400) == 8
    assert hs_rum._rum_sample_stride(30 * 86_400) == 16


def test_rum_pk_sample_clauses_30d_covers_every_utc_day_and_bounds_request_facts() -> None:
    start = datetime(2026, 10, 28, 0, 0, tzinfo=UTC)
    end = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    rum_clause, req_clause = hs_rum._rum_pk_sample_clauses(16, start=start, end=end)
    assert rum_clause != "1" and req_clause != "1"

    rum_wins = [
        (int(a), int(b))
        for a, b in re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            rum_clause,
        )
    ]
    req_wins = [
        (int(a), int(b))
        for a, b in re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            req_clause,
        )
    ]
    assert len(rum_wins) == 30
    assert len(req_wins) == 30
    offsets_from_midnight = {ws % 86_400 for ws, _ in rum_wins}
    assert len(offsets_from_midnight) >= 15
    for i, ((ws, we), (rs, re_)) in enumerate(zip(rum_wins, req_wins, strict=True)):
        assert we - ws == 5400
        assert rs == ws - 600 and re_ == we + 600
        if i > 0:
            assert ws > rum_wins[i - 1][1]
            assert rs > req_wins[i - 1][1]

    rum_covered_s = sum(we - ws for ws, we in rum_wins)
    req_covered_s = sum(re_ - rs for rs, re_ in req_wins)
    span_s = (end - start).total_seconds()
    assert rum_covered_s / span_s < 0.07
    assert req_covered_s / span_s < 0.10


def errors_select(sql: str) -> str:
    return sql.split("UNION ALL", 1)[1].split("FROM rum_error_facts", 1)[0]


def test_rum_analytics_30d_weights_each_day_to_its_real_rows_and_counts_errors_exactly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_sample_probe */" in sql:
            return _probe(vitals=(400_000, 50_000), errors=(1_000, 0))
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [
                {
                    "kind": "count",
                    "bucket": "1970-01-01 00:00:00",
                    "path": "",
                    "beacons": 160,
                    "views": 128,
                    "pageviews": 96,
                    "interactions": 32,
                    "errors": 32,
                    "sampled": 1,
                    "avg_load": 900.0,
                    "lcp": 2100.0,
                    "cls": 0.05,
                    "fcp": 1000.0,
                    "ttfb": 300.0,
                    "error_rate": 20.0,
                    "page_rn": 1,
                },
                {
                    "kind": "vital",
                    "bucket": "1970-01-01 00:00:00",
                    "path": "lcp",
                    "v_p75": 2100.0,
                    "v_total": 128,
                    "v_good": 96,
                    "v_ni": 32,
                    "v_poor": 0,
                },
            ]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        res = hs_rum.rum_analytics(svc, "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")

    assert len(client.calls) == 4
    data_calls = [c for c in client.calls if "/* rum_analytics_sample_probe */" not in c[0]]
    assert len(data_calls) == 3
    assert not any("/* rum_analytics_vitals */" in sql for sql, _ in data_calls)
    assert not any("/* rum_analytics_environments */" in sql for sql, _ in data_calls)
    assert not any("/* rum_analytics_slowest_rids */" in sql for sql, _ in data_calls)
    for sql, _ in data_calls:
        errors_read = (
            sql.rsplit("FROM rum_error_facts PREWHERE", 1)[-1].split("/* rum_analytics_counts_trends_pages */", 1)[0]
            if "rum_error_facts" in sql
            else ""
        )
        # Errors are few enough to count exactly even though every window missed them.
        assert "event_timestamp >= toDateTime(" not in errors_read
        if "rum_analytics_exceptions" in sql:
            assert "transform(" not in sql
            continue
        assert "event_timestamp >= toDateTime(" in sql
        if "rum_analytics_counts_trends_pages" in sql:
            # Every error counts once as an error, but as a beacon only where page views were read.
            assert errors_select(sql).count("AS w, if((") == 1
            assert "uniqCombined64If(" in sql and "maxMapIf(" not in sql
            assert "uniqCombined64If(beacon_h, beacon_w > 0) * 8.000000" in sql
            assert "quantileTDigestWeighted" in sql
            assert "quantileExactInclusive" not in sql
        if "rum_analytics_slowest" in sql:
            assert "quantilesTDigestWeighted" in sql
            assert "quantilesExactInclusive" not in sql
        if "rum_analytics_slowest" not in sql:
            assert f"[{', '.join(['8.000000'] * 30)}], 1.0)" in sql

    slowest_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_slowest */" in sql)
    assert "FROM request_facts PREWHERE" not in slowest_sql
    assert "sample_rate" not in slowest_sql
    assert "transform(" not in slowest_sql
    assert "1.0 AS w" in slowest_sql

    model = RumAnalyticsResponse.model_validate(res)
    assert model.estimated is True
    assert model.beacon_count == 160

    short_client = _FakeRealCHClient(_handler)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(_service(short_client, "svc-ch-24h"), "2026-11-26T00:00:00Z", "2026-11-27T00:00:00Z")
    ctp_short = next(sql for sql, _ in short_client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
    assert "event_timestamp >= toDateTime(" not in ctp_short
    assert "quantileExactInclusive" in ctp_short


def test_rum_analytics_30d_empty_sample_falls_back_to_unsampled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    calls: list[str] = []

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        calls.append(sql)
        if "/* rum_analytics_sample_probe */" in sql:
            return _probe(vitals=(400_000, 0))
        sampled = "event_timestamp >= toDateTime(" in sql
        if "/* rum_analytics_counts_trends_pages */" in sql:
            if sampled:
                return [
                    {
                        "kind": "count",
                        "bucket": "1970-01-01 00:00:00",
                        "path": "",
                        "beacons": 0,
                        "views": 0,
                        "pageviews": 0,
                        "interactions": 0,
                        "errors": 0,
                        "sampled": 0,
                    }
                ]
            return [
                {
                    "kind": "count",
                    "bucket": "1970-01-01 00:00:00",
                    "path": "",
                    "beacons": 7,
                    "views": 7,
                    "pageviews": 7,
                    "interactions": 0,
                    "errors": 0,
                    "sampled": 0,
                }
            ]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-fallback")
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        res = hs_rum.rum_analytics(svc, "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")

    assert len(client.calls) == 7
    assert any("event_timestamp >= toDateTime(" in sql for sql in calls[1:4])
    assert all("event_timestamp >= toDateTime(" not in sql for sql in calls[4:])
    assert res["beacon_count"] == 7
    assert res["estimated"] is False


def test_rum_analytics_30d_small_dataset_runs_exact_without_sampling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_sample_probe */" in sql:
            return _probe(vitals=(30_000, 1_900), errors=(12, 0))
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [
                {
                    "kind": "count",
                    "bucket": "1970-01-01 00:00:00",
                    "path": "",
                    "beacons": 1200,
                    "views": 1000,
                    "pageviews": 800,
                    "interactions": 200,
                    "errors": 200,
                    "sampled": 0,
                }
            ]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-small-30d")
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        res = hs_rum.rum_analytics(svc, "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")

    assert any("/* rum_analytics_sample_probe */" in sql for sql, _ in client.calls)
    data_calls = [sql for sql, _ in client.calls if "/* rum_analytics_sample_probe */" not in sql]
    assert len(data_calls) == 3
    assert not any("/* rum_analytics_slowest_rids */" in sql for sql in data_calls)
    slow_small = next(sql for sql in data_calls if "/* rum_analytics_slowest */" in sql)
    assert "ttlb_rows AS MATERIALIZED" in slow_small
    assert slow_small.count("FROM rum_vitals_facts") == 1
    assert all("event_timestamp >= toDateTime(" not in sql for sql in data_calls)
    assert all("transform(" not in sql for sql in data_calls)
    assert res["beacon_count"] == 1200
    assert res["estimated"] is False


def test_rum_analytics_unit_weight_fast_path_and_subsampled_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_rum._rum_probe_memo.cache.clear()

    def _run_with_sampled(sampled_kinds: list[dict[str, Any]]) -> list[str]:
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* rum_analytics_sample_rate_probe */" in sql:
                return sampled_kinds
            if "/* rum_analytics_any_data */" in sql:
                return [{"has_data": 1}]
            return []

        client = _FakeRealCHClient(_handler)
        svc = _service(client, f"svc-ch-rate-{len(sampled_kinds)}")
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            hs_rum.rum_analytics(svc, "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
        return [sql for sql, _ in client.calls]

    unit_calls = _run_with_sampled([])
    unit_probe = next(sql for sql in unit_calls if "rum_analytics_sample_rate_probe" in sql)
    assert unit_probe.count("FROM rum_vitals_facts") == 1
    assert "if(metric_name = 'ttlb', 'ttlb', 'vitals') AS kind" in unit_probe
    unit_ctp = next(sql for sql in unit_calls if "rum_analytics_counts_trends_pages" in sql)
    assert "uniqCombined64(" in unit_ctp and "uniqCombined64StateIf(" in unit_ctp and "maxMapIf(" not in unit_ctp
    assert "sample_rate" not in unit_ctp
    assert not any("rum_analytics_environments" in sql for sql in unit_calls)
    assert not any("rum_analytics_vitals" in sql for sql in unit_calls)

    sampled_calls = _run_with_sampled([{"kind": "vitals"}])
    sampled_ctps = [sql for sql in sampled_calls if "rum_analytics_counts_trends_pages" in sql]
    assert len(sampled_ctps) == 2
    sampled_ctp = next(sql for sql in sampled_ctps if "maxMapIf(" in sql)
    assert "maxMapIf(" in sampled_ctp
    assert not any("rum_analytics_environments" in sql for sql in sampled_calls)


def test_rum_analytics_30d_varying_day_weights_uses_day_path_uniq_combined(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    month = list(_MONTH)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_sample_probe */" in sql:
            return [
                {
                    "kind": "vitals",
                    "day": day,
                    "total": 400_000,
                    "in_sample": 25_000 if idx % 2 == 0 else 50_000,
                    "sub_sampled": 0,
                }
                for idx, day in enumerate(month)
            ] + [{"kind": "errors", "day": day, "total": 1_000, "in_sample": 0, "sub_sampled": 0} for day in month]
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [{"kind": "count", "beacons": 100, "pageviews": 80, "interactions": 10, "errors": 10, "sampled": 1}]
        return []

    client = _FakeRealCHClient(_handler)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(_service(client, "svc-ch-vary-30d"), "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")

    ctp_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
    assert ", day_path AS (" in ctp_sql
    assert "uniqCombined64If(beacon_h, beacon_w > 0)" in ctp_sql
    assert "anyIf(beacon_w, beacon_w > 0)" in ctp_sql
    assert "quantileTDigestWeightedOrNullStateIf(0.75)" in ctp_sql
    assert "quantileTDigestWeightedOrNullMerge(0.75)" in ctp_sql
    assert "maxMapIf(" not in ctp_sql


def test_rum_analytics_30d_subsampled_keeps_max_map_if(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_sample_probe */" in sql:
            rows = _probe(vitals=(400_000, 50_000), errors=(1_000, 0))
            rows[0]["sub_sampled"] = 1
            return rows
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [{"kind": "count", "beacons": 100, "pageviews": 80, "interactions": 10, "errors": 10, "sampled": 1}]
        return []

    client = _FakeRealCHClient(_handler)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(_service(client, "svc-ch-sub-30d"), "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")

    ctp_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
    assert "maxMapIf(" in ctp_sql
    assert "uniqCombined64If(" not in ctp_sql


def test_rum_analytics_beacon_hash_lazy_multi_if_preserves_rounding() -> None:
    expr = hs_rum._BEACON_HASH
    assert expr.startswith("multiIf(req_id != '', cityHash64(toUInt8(1), req_id), ")
    assert "isNotNull(request_event_id), cityHash64(toUInt8(2), assumeNotNull(request_event_id)), " in expr
    assert "toInt64(round(toUnixTimestamp64Milli(event_timestamp) / 1000.0))" in expr
    assert "concat(" not in expr
    assert "toString(" not in expr


def test_rum_analytics_handles_callable_request_watermark_without_invoking(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _fail_if_called() -> ServingWatermark:
        raise AssertionError("request_watermark callable must not be resolved in _rum_probe_memo key")

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_sample_probe */" in sql:
            return _probe(vitals=(100, 100), errors=(10, 10))
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [{"kind": "count", "beacons": 100, "pageviews": 80, "interactions": 10, "errors": 10, "sampled": 1}]
        return []

    client = _FakeRealCHClient(_handler)
    service = HighScaleService("svc-callable-wm", client, b"test-secret", _fail_if_called)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(service, "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")
    assert any("/* rum_analytics_sample_probe */" in sql for sql, _ in client.calls)


def test_rum_slowest_30d_prunes_req_pk_and_weights_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    month = list(_MONTH)
    active_days = {month[2], month[5]}

    def _run(
        *,
        ttlb_sub_sampled: int,
        in_sample_fn: Any,
        rid_rows: list[dict[str, Any]],
        svc_id: str,
    ) -> tuple[str, dict[str, Any]]:
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* rum_analytics_sample_probe */" in sql:
                return [
                    {"kind": "vitals", "day": day, "total": 400_000, "in_sample": 50_000, "sub_sampled": 0}
                    for day in month
                ] + [
                    {
                        "kind": "ttlb",
                        "day": day,
                        "total": 1_000,
                        "in_sample": in_sample_fn(day) if day in active_days else 0,
                        "sub_sampled": ttlb_sub_sampled if day == month[2] else 0,
                        "sample_rids": [r["req_id"] for r in rid_rows] if day == month[2] else [],
                        "min_ttlb_ts": "2026-10-30 12:00:00.000" if day == month[2] and rid_rows else None,
                        "max_ttlb_ts": "2026-10-30 12:04:00.000" if day == month[2] and rid_rows else None,
                    }
                    for day in month
                ]
            if "/* rum_analytics_slowest_rids */" in sql:
                raise AssertionError("unfiltered sampled run must reuse sample_rids from probe_sql")
            if "/* rum_analytics_counts_trends_pages */" in sql:
                return [
                    {"kind": "count", "beacons": 100, "pageviews": 80, "interactions": 10, "errors": 10, "sampled": 1}
                ]
            return []

        client = _FakeRealCHClient(_handler)
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            hs_rum.rum_analytics(_service(client, svc_id), "2026-10-28T00:00:00Z", "2026-11-27T00:00:00Z")
        return next((sql, p) for sql, p in client.calls if "/* rum_analytics_slowest */" in sql)

    # Active 2 days with identical weight (1000 / 250 = 4, missed share 30 / 2 = 15 -> 60.0), no sub-sampling.
    sql_scalar, params_scalar = _run(
        ttlb_sub_sampled=0,
        in_sample_fn=lambda _day: 250,
        rid_rows=[{"req_id": "r-1"}, {"req_id": "r-2"}],
        svc_id="svc-slowest-scalar",
    )
    assert "sample_rate" not in sql_scalar
    assert "transform(" not in sql_scalar
    assert "60.000000 AS w" in sql_scalar
    req_section = sql_scalar.split("FROM request_facts PREWHERE", 1)[1].split("GROUP BY _cf_rid", 1)[0]
    req_wins = re.findall(
        r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
        req_section,
    )
    assert len(req_wins) == 2
    assert "AND _cf_rid IN ({rid_0:String}, {rid_1:String})" in req_section
    assert "AND event_timestamp >= {req_edge_start:DateTime64(3, 'UTC')}" in req_section
    assert "AND event_timestamp < {req_edge_end:DateTime64(3, 'UTC')}" in req_section
    assert "INTERVAL 10 MINUTE" not in req_section
    assert params_scalar["req_edge_start"] == datetime(2026, 10, 30, 11, 55, tzinfo=UTC)
    assert params_scalar["req_edge_end"] == datetime(2026, 10, 30, 12, 6, tzinfo=UTC)
    assert "IN (SELECT req_id FROM rum_vitals_facts" not in req_section
    assert params_scalar["rid_0"] == "r-1" and params_scalar["rid_1"] == "r-2"

    # Sub-sampled ttlb keeps _ROW_WEIGHT with scalar day weight; >cap rids falls back to IN (SELECT ...).
    many_rids = [{"req_id": f"r-{i}"} for i in range(hs_rum._SLOWEST_RID_PROBE_CAP + 1)]
    sql_cap, params_cap = _run(
        ttlb_sub_sampled=1,
        in_sample_fn=lambda _day: 250,
        rid_rows=many_rids,
        svc_id="svc-slowest-cap",
    )
    assert "sample_rate" in sql_cap
    assert "transform(" not in sql_cap
    assert "* 60.000000) AS w" in sql_cap
    assert "rid_0" not in params_cap
    assert "ttlb_rows AS MATERIALIZED" in sql_cap
    assert sql_cap.count("FROM rum_vitals_facts") == 1
    assert "AND _cf_rid IN (SELECT req_id FROM ttlb_rows WHERE req_id != '')" in sql_cap
    assert "SETTINGS enable_materialized_cte = 1" in sql_cap

    # Varying day weights without sub-sampling keep transform(...) but omit sample_rate.
    sql_vary, _ = _run(
        ttlb_sub_sampled=0,
        in_sample_fn=lambda day: 250 if day == month[2] else 500,
        rid_rows=[],
        svc_id="svc-slowest-vary",
    )
    assert "sample_rate" not in sql_vary
    assert "transform(" in sql_vary
    assert "FROM request_facts PREWHERE" not in sql_vary
    assert "CAST(NULL AS Nullable(Float64)) AS edge_avg_ms" in sql_vary


def test_rum_slowest_unsampled_subsampled_and_literal_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _run(
        *, sampled_kinds: list[dict[str, Any]], rid_rows: list[dict[str, Any]], svc_id: str
    ) -> tuple[str, dict[str, Any]]:
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* rum_analytics_sample_rate_probe */" in sql:
                return sampled_kinds
            if "/* rum_analytics_slowest_rids */" in sql:
                raise AssertionError("live path must not issue rum_analytics_slowest_rids")
            if "/* rum_analytics_any_data */" in sql:
                return [{"has_data": 1}]
            return []

        client = _FakeRealCHClient(_handler)
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            hs_rum.rum_analytics(_service(client, svc_id), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
        matches = [(sql, p) for sql, p in client.calls if "/* rum_analytics_slowest */" in sql]
        if sampled_kinds:
            return next((sql, p) for sql, p in matches if "sample_rate" in sql)
        assert len(matches) == 1
        return matches[0]

    sql_unit, params_unit = _run(
        sampled_kinds=[],
        rid_rows=[],
        svc_id="svc-slowest-unit-2h",
    )
    assert "sample_rate" not in sql_unit
    assert "toUInt64(sum(req_w)) AS requests" in sql_unit
    assert "toUInt64(sum(edge_cnt)) AS matched_requests" in sql_unit
    assert "quantilesExactInclusiveState(0.5, 0.95, 0.99)" in sql_unit
    assert "ARRAY JOIN [('url'," in sql_unit
    assert "ttlb_rows AS MATERIALIZED" in sql_unit
    assert sql_unit.count("FROM rum_vitals_facts") == 1
    assert "AND _cf_rid IN (SELECT req_id FROM ttlb_rows WHERE req_id != '')" in sql_unit
    assert "req_edge_min_bound:DateTime64(3, 'UTC')" in sql_unit
    assert "req_edge_max_bound:DateTime64(3, 'UTC')" in sql_unit
    assert "INTERVAL 10 MINUTE" not in sql_unit
    assert params_unit["req_edge_min_bound"] == datetime(2026, 11, 25, 9, 50, tzinfo=UTC)
    assert params_unit["req_edge_max_bound"] == datetime(2026, 11, 25, 12, 10, tzinfo=UTC)
    assert "SETTINGS enable_materialized_cte = 1" in sql_unit

    sql_sub, _ = _run(sampled_kinds=[{"kind": "ttlb"}], rid_rows=[], svc_id="svc-slowest-sub-2h")
    assert "sample_rate" in sql_sub
    assert "toUInt64(round(sum(req_w))) AS requests" in sql_sub
    assert "ttlb_rows AS MATERIALIZED" in sql_sub
    assert sql_sub.count("FROM rum_vitals_facts") == 1
    assert "AND _cf_rid IN (SELECT req_id FROM ttlb_rows WHERE req_id != '')" in sql_sub
    assert "SETTINGS enable_materialized_cte = 1" in sql_sub


def test_rum_analytics_counts_trends_pages_splits_vital_and_env_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_any_data */" in sql:
            return [{"has_data": 1}]
        return []

    client = _FakeRealCHClient(_handler)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(_service(client, "svc-rum-split-branches"), "2026-11-25T10:00:00Z", "2026-11-25T10:20:00Z")
    ctp_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
    assert ctp_sql.count("FROM rum_vitals_facts") == 1
    assert ctp_sql.count("FROM rum_error_facts") == 1
    assert "vitals_base AS MATERIALIZED" in ctp_sql
    assert "SETTINGS enable_materialized_cte = 1" in ctp_sql
    assert "FROM events GROUP BY GROUPING SETS ((bucket_col), (pathname), ())" not in ctp_sql
    assert "GROUP BY bucket_col, metric_name_l" in ctp_sql
    assert "GROUP BY GROUPING SETS ((browser), (os), (device))" in ctp_sql
    assert "sample_rate" not in ctp_sql
    assert "countIf(w > 1)" not in ctp_sql
    assert "quantileExactInclusiveOrNullIf(0.75)(metric_value, src = 'vitals')" not in ctp_sql
    err_agg = ctp_sql.split("err_agg AS MATERIALIZED (", 1)[1].split("/* rum_analytics_counts_trends_pages */", 1)[0]
    assert "quantileExactInclusive" not in err_agg
    env_branch = ctp_sql.split("GROUP BY GROUPING SETS ((browser), (os), (device))", 1)[0].rsplit("UNION ALL", 1)[1]
    assert "quantileExactInclusive" not in env_branch
    beacons_branch = ctp_sql.split("SELECT 'beacons' AS kind", 1)[1].split("UNION ALL", 1)[0]
    assert "quantileExactInclusive" not in beacons_branch


def test_rum_analytics_unit_weight_materialized_single_scan_and_partial_subsampling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_rum._rum_probe_memo.cache.clear()

    def _run(sampled_kinds: list[dict[str, Any]], svc_id: str) -> str:
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* rum_analytics_sample_rate_probe */" in sql:
                return sampled_kinds
            if "/* rum_analytics_any_data */" in sql:
                return [{"has_data": 1}]
            return []

        client = _FakeRealCHClient(_handler)
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            hs_rum.rum_analytics(_service(client, svc_id), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
        matches = [sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql]
        if sampled_kinds:
            assert len(matches) == 2
            return next(sql for sql in matches if "maxMapIf(" in sql)
        assert len(matches) == 1
        return matches[0]

    unit_sql = _run([], "svc-rum-unit-mcte")
    assert "sample_rate" not in unit_sql
    assert "countIf(w > 1)" not in unit_sql
    assert "toUInt8(0) AS sampled" in unit_sql
    assert "AS MATERIALIZED" in unit_sql
    assert "SETTINGS enable_materialized_cte = 1" in unit_sql
    assert unit_sql.count("FROM rum_vitals_facts") == 1
    assert unit_sql.count("FROM rum_error_facts") == 1
    assert "FROM events GROUP BY GROUPING SETS ((bucket_col), (pathname), ())" not in unit_sql
    assert "quantileExactInclusiveOrNullState(0.75)(metric_value)" in unit_sql
    assert "metric_value > 4000, 3, 0)" in unit_sql

    err_only_sql = _run([{"kind": "errors"}], "svc-rum-err-sub")
    assert "countIf(w > 1) > 0" in err_only_sql
    vit_sub_err_only = err_only_sql.split("UNION ALL", 1)[0]
    assert "sample_rate" not in vit_sub_err_only
    _, rest = err_only_sql.split("FROM rum_error_facts", 1)
    err_subquery = err_only_sql.split("UNION ALL", 1)[1].split("FROM rum_error_facts", 1)[0]
    assert "sample_rate" in err_subquery
    vital_branch = rest.split("SELECT 'vital' AS kind", 1)[1].split("UNION ALL", 1)[0]
    assert "sample_rate" not in vital_branch
    assert "toFloat64(count()) AS v_total" in vital_branch
    env_branch = rest.split("GROUP BY GROUPING SETS ((browser), (os), (device))", 1)[0].rsplit("UNION ALL", 1)[1]
    assert "sample_rate" not in env_branch
    assert "maxMapIf(" in err_only_sql
    assert "uniqCombined64If(" in err_only_sql

    vit_only_sql = _run([{"kind": "vitals"}], "svc-rum-vit-sub")
    assert "countIf(w > 1) > 0" in vit_only_sql
    vit_subquery = vit_only_sql.split("WITH events AS (", 1)[1].split("FROM rum_vitals_facts", 1)[0]
    err_subquery_2 = vit_only_sql.split("UNION ALL", 1)[1].split("FROM rum_error_facts", 1)[0]
    assert "sample_rate" in vit_subquery
    assert "sample_rate" not in err_subquery_2
    assert "toFloat64(1) AS w" in err_subquery_2
    assert "maxMapIf(" in vit_only_sql


def test_rum_analytics_folds_decomposed_ctp_rows_with_error_only_bucket_and_null_load_sort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_rum._rum_probe_memo.cache.clear()

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [
                {"kind": "beacons", "beacons": 15},
                {"kind": "count_v", "views": 10, "pageviews": 7, "interactions": 3},
                {"kind": "count_e", "errors": 5},
                {"kind": "trend_v", "bucket": "2026-11-25 10:00:00", "views": 10, "pageviews": 7, "interactions": 3},
                {"kind": "trend_q", "bucket": "2026-11-25 10:00:00", "path": "lcp", "v_p75": 2400.0},
                {"kind": "trend_q", "bucket": "2026-11-25 10:00:00", "path": "cls", "v_p75": 0.08},
                {"kind": "trend_q", "bucket": "2026-11-25 10:00:00", "path": "fcp", "v_p75": 1100.0},
                {"kind": "trend_q", "bucket": "2026-11-25 10:00:00", "path": "ttfb", "v_p75": 350.0},
                {"kind": "trend_e", "bucket": "2026-11-25 10:00:00", "errors": 2},
                {"kind": "trend_e", "bucket": "2026-11-25 11:00:00", "errors": 3},
                {"kind": "page_v", "path": "/zero-views", "views": 0, "avg_load": 5000.0, "lcp": 4000.0, "cls": 0.5},
                {"kind": "page_v", "path": "/b-null", "views": 2, "avg_load": None, "lcp": 1500.0, "cls": 0.04},
                {"kind": "page_v", "path": "/a-null", "views": 2, "avg_load": None, "lcp": 1400.0, "cls": 0.03},
                {"kind": "page_v", "path": "/loaded", "views": 2, "avg_load": 800.0, "lcp": 1600.0, "cls": 0.05},
                {"kind": "page_e", "path": "/b-null", "errors": 2},
                {"kind": "page_e", "path": "/a-null", "errors": 2},
                {"kind": "page_e", "path": "/loaded", "errors": 2},
                {"kind": "page_e", "path": "/err-only", "errors": 1},
                {"kind": "vital", "path": "lcp", "v_p75": 2400.0, "v_total": 10, "v_good": 8, "v_ni": 2, "v_poor": 0},
                {"kind": "env_browser", "path": "Chrome", "views": 10},
            ]
        return []

    client = _FakeRealCHClient(_handler)
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        res = hs_rum.rum_analytics(
            _service(client, "svc-rum-fold-decomposed"), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z"
        )

    assert res["estimated"] is False
    assert res["beacon_count"] == 15
    assert res["pageview_count"] == 7
    assert res["interaction_count"] == 3
    assert res["error_count"] == 5
    assert res["trends"]["lcp"] == [2.4, None]
    assert res["trends"]["cls"] == [0.08, None]
    assert res["trends"]["fcp"] == [1.1, None]
    assert res["trends"]["ttfb"] == [0.35, None]
    assert res["trends"]["errors"] == [2, 3]
    assert res["trends"]["error_rate"] == [16.67, 100.0]
    assert [p["path"] for p in res["worst_pages"]] == ["/loaded", "/a-null", "/b-null"]
    assert res["environments"]["browsers"] == {"Chrome": 10}


def test_rum_analytics_speculative_parallel_overlap_and_weighted_rerun(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_rum._rum_memo.cache.clear()
    hs_rum._rum_probe_memo.cache.clear()

    def _run_case(
        sampled_kinds: list[dict[str, Any]], svc_id: str, *, fail_rate: bool = False
    ) -> tuple[dict[str, Any], list[str], int]:
        lock = threading.Lock()
        calls: list[str] = []
        rate_release = threading.Event()
        ctp_entered = threading.Event()
        slowest_entered = threading.Event()
        exc_entered = threading.Event()
        active = 0
        max_active = 0
        ctp_seq = 0
        slow_seq = 0

        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            nonlocal active, max_active, ctp_seq, slow_seq
            with lock:
                calls.append(sql)
                active += 1
                max_active = max(max_active, active)
            try:
                if "/* rum_analytics_sample_rate_probe */" in sql:
                    # Wait until speculative ctp, slowest, and exceptions have all entered concurrently.
                    assert ctp_entered.wait(timeout=2.0), "ctp_fut did not overlap with rate_fut"
                    assert slowest_entered.wait(timeout=2.0), "slowest_fut did not overlap with rate_fut"
                    assert exc_entered.wait(timeout=2.0), "exc_fut did not overlap with rate_fut"
                    rate_release.set()
                    if fail_rate:
                        raise RuntimeError("rate probe boom")
                    return sampled_kinds
                if "/* rum_analytics_counts_trends_pages */" in sql:
                    with lock:
                        ctp_seq += 1
                        is_weighted = "maxMapIf(" in sql
                    if not is_weighted:
                        ctp_entered.set()
                        assert rate_release.wait(timeout=2.0)
                    return [
                        {
                            "kind": "count",
                            "beacons": 200 if is_weighted else 10,
                            "views": 200 if is_weighted else 10,
                            "pageviews": 200 if is_weighted else 10,
                            "interactions": 0,
                            "errors": 0,
                            "sampled": 1 if is_weighted else 0,
                        }
                    ]
                if "/* rum_analytics_slowest */" in sql:
                    is_weighted = "sample_rate" in sql
                    with lock:
                        slow_seq += 1
                    if not is_weighted:
                        slowest_entered.set()
                        assert rate_release.wait(timeout=2.0)
                    return [
                        {
                            "kind": "url",
                            "k": "/weighted" if is_weighted else "/unit",
                            "requests": 20 if is_weighted else 2,
                            "avg_ms": 100.0,
                            "p50_ms": 100.0,
                            "p95_ms": 100.0,
                            "p99_ms": 100.0,
                            "matched_requests": 0,
                        }
                    ]
                if "/* rum_analytics_exceptions */" in sql:
                    exc_entered.set()
                    assert rate_release.wait(timeout=2.0)
                    return []
                return []
            finally:
                with lock:
                    active -= 1

        client = _FakeRealCHClient(_handler)
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            res = hs_rum.rum_analytics(_service(client, svc_id), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
        assert active == 0
        return res, calls, max_active

    # Unsampled: all 4 queries overlap concurrently and neither ctp nor slowest reruns.
    res_unit, calls_unit, max_active_unit = _run_case([], "svc-spec-unit")
    assert max_active_unit == 4
    assert len(calls_unit) == 4
    assert res_unit["beacon_count"] == 10
    assert res_unit["slowest_urls"][0]["url"] == "/unit"

    # Sampled vitals: ctp reruns with maxMapIf and wins; slowest reuses its speculative unit-weight result.
    res_vit, calls_vit, _ = _run_case([{"kind": "vitals"}], "svc-spec-vit")
    assert sum("/* rum_analytics_counts_trends_pages */" in s for s in calls_vit) == 2
    assert sum("/* rum_analytics_slowest */" in s for s in calls_vit) == 1
    assert res_vit["beacon_count"] == 200
    assert res_vit["estimated"] is True
    assert res_vit["slowest_urls"][0]["url"] == "/unit"

    # Sampled ttlb: slowest reruns with sample_rate and wins; ctp reuses its speculative unit-weight result.
    res_ttlb, calls_ttlb, _ = _run_case([{"kind": "ttlb"}], "svc-spec-ttlb")
    assert sum("/* rum_analytics_counts_trends_pages */" in s for s in calls_ttlb) == 1
    assert sum("/* rum_analytics_slowest */" in s for s in calls_ttlb) == 2
    assert res_ttlb["beacon_count"] == 10
    assert res_ttlb["slowest_urls"][0]["url"] == "/weighted"
    assert res_ttlb["slowest_urls"][0]["requests"] == 20

    # Warm probe-memo hit for sampled vitals skips both rate_probe and speculative unit-weight ctp.
    warm_calls: list[str] = []

    def _warm_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        warm_calls.append(sql)
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [{"kind": "count", "beacons": 200, "pageviews": 200, "interactions": 0, "errors": 0, "sampled": 1}]
        return []

    warm_client = _FakeRealCHClient(_warm_handler)
    # Seed the exact probe memo entry by calling with the same client cache token via a second memo-cleared run.
    hs_rum._rum_probe_memo.cache.clear()
    first_calls: list[str] = []

    def _seed_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        first_calls.append(sql)
        if "/* rum_analytics_sample_rate_probe */" in sql:
            return [{"kind": "vitals"}]
        if "/* rum_analytics_counts_trends_pages */" in sql:
            return [{"kind": "count", "beacons": 200, "pageviews": 200, "interactions": 0, "errors": 0, "sampled": 1}]
        return []

    warm_client._handler = _seed_handler
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(_service(warm_client, "svc-spec-warm"), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
        hs_rum._rum_memo.cache.clear()
        warm_client._handler = _warm_handler
        hs_rum.rum_analytics(_service(warm_client, "svc-spec-warm"), "2026-11-25T10:00:00Z", "2026-11-25T12:00:00Z")
    assert not any("/* rum_analytics_sample_rate_probe */" in s for s in warm_calls)
    warm_ctps = [s for s in warm_calls if "/* rum_analytics_counts_trends_pages */" in s]
    assert len(warm_ctps) == 1 and "maxMapIf(" in warm_ctps[0]

    # Rate probe failure propagates cleanly and waits for overlapped workers to finish.
    with pytest.raises(RuntimeError, match="rate probe boom"):
        _run_case([], "svc-spec-fail", fail_rate=True)
