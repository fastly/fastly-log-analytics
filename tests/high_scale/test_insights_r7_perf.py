from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from backend.high_scale.insights import batches
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres


def _assert_batch_fence_in_where_only(sql: str) -> None:
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "high_scale_batch_publications" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


@pytest.mark.parametrize("v2_flag", ["false", "true"])
def test_network_asn_phase2_splits_batch_fence_into_where(monkeypatch: pytest.MonkeyPatch, v2_flag: str) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=24)
    win_rows = [
        {"kind": "nah_asn", "k": "7922", "w_total": 100, "w_ploss": 0.05, "w_jitter": 0.0, "w_retrans": 0.0},
        {"kind": "amp", "k": "7922", "k2": "12060", "w_total": 50, "amp_w_med": 80.0},
        {"kind": "mdd_metro", "k": "12060", "w_total": 80, "mdd_w_med": 500.0},
    ]
    specs, overflow = batches._build_network_asn_phase2_specs(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        win_rows,
        filter_clause="",
        baseline_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert overflow == set()
    assert set(specs) == {"combined"}
    for sql, _ in specs.values():
        _assert_batch_fence_in_where_only(sql)
    for det_id, kind in (
        ("network_asn_health", "nah_asn"),
        ("asn_metro_performance", "amp"),
        ("metro_delivery_degradation", "mdd_metro"),
    ):
        single_specs, single_overflow = batches._build_network_asn_phase2_specs(
            {det_id},
            [r for r in win_rows if r["kind"] == kind],
            filter_clause="",
            baseline_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
        )
        assert single_overflow == set()
        assert set(single_specs) == {det_id}
        _assert_batch_fence_in_where_only(single_specs[det_id][0])


@pytest.mark.parametrize("v2_flag", ["false", "true"])
def test_url_perf_and_origin_perf_split_batch_fence_into_where(monkeypatch: pytest.MonkeyPatch, v2_flag: str) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(days=7)

    url_sql, url_src = batches._build_url_perf(
        {"latency_regression"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={"url": ["/api/v1/auth/login"]},
        candidate_params={},
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert url_src == "fact"
    _assert_batch_fence_in_where_only(url_sql)

    origin_sql, origin_src = batches._build_origin_perf(
        {"origin_spike"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert origin_src == "fact"
    _assert_batch_fence_in_where_only(origin_sql)
