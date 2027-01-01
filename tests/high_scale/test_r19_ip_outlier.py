from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale import network as hs_network
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import batches, evaluator
from backend.high_scale.insights.sql_queries import (
    INSIGHTS_BASELINE_MAX_ROWS,
    build_baseline_sample_plan,
    rewrite_materialized_cf,
)
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
)


def _parse_windows(sql: str) -> list[tuple[int, int]]:
    return [(int(a), int(b)) for a, b in _RANGE_RE.findall(sql)]


def _est_rows(hour_counts: dict[int, int], windows: list[tuple[int, int]]) -> float:
    total = 0.0
    for lo, hi in windows:
        first_h = (lo // 3600) * 3600
        last_h = ((hi - 1) // 3600) * 3600
        for h in range(first_h, last_h + 1, 3600):
            ov = min(hi, h + 3600) - max(lo, h)
            if ov > 0:
                total += hour_counts[h] * (ov / 3600.0)
    return total


def _run_chdb(db: Any, sql: str, params: dict[str, Any], *, analyzer: int) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    return list(json.loads(raw)["data"])


def _bursty_24h_counts(w_start: datetime, now: datetime) -> dict[int, int]:
    """245M-row day where 4 burst hours hold 160M rows (40M/h) and 20 hours hold 85M rows (4.25M/h)."""
    first_h = (int(w_start.timestamp()) // 3600) * 3600
    last_full_h_end = (int(now.timestamp()) // 3600) * 3600
    counts: dict[int, int] = {}
    for idx, h in enumerate(range(first_h, last_full_h_end, 3600)):
        counts[h] = 40_000_000 if idx in (2, 3, 14, 15) else 4_250_000
    return counts


def _eval_with_fake_ch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    service_id: str,
    window_hours: float,
    baseline_hours: float,
    now: datetime,
    est_window_rows: float,
    row_sample_stride: int,
    hour_counts: dict[int, int],
    use_v2: bool = True,
) -> dict[str, str]:
    w_start = now - timedelta(hours=window_hours)
    b_start = w_start - timedelta(hours=baseline_hours)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, now))
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(hs_network, "_hs_estimated_window_rows", lambda *_a, **_kw: est_window_rows)
    monkeypatch.setattr(hs_network, "_network_row_count_stride", lambda _rows: row_sample_stride)
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    recorded: dict[str, str] = {}

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            if not marker:
                return []
            name = marker.group(1)
            recorded[name] = sql
            if name == "hour_requests":
                return [{"hour": h, "requests": cnt} for h, cnt in hour_counts.items()]
            if name == "history":
                return [
                    {
                        "earliest": b_start - timedelta(hours=2),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                        "hours": list(hour_counts),
                        "hour_rows": [10] * len(hour_counts),
                        "hour_checksums": [str(h * 7) for h in hour_counts],
                    }
                ]
            return []

    service = SimpleNamespace(service_id=service_id, client=_FakeCH())
    evaluator._evaluate(
        service,  # type: ignore[arg-type]
        window_hours,
        baseline_hours,
        None,
        None,
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
    )
    return recorded


@pytest.mark.parametrize(
    "now",
    [
        datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC),
        datetime(2026, 12, 29, 2, 42, 36, tzinfo=UTC),
    ],
    ids=["hour_aligned", "mid_hour"],
)
def test_evaluator_24h_high_volume_uses_bounded_window_plan(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    window_hours = 24.0
    baseline_hours = 168.0
    w_start = now - timedelta(hours=window_hours)
    b_start = w_start - timedelta(hours=baseline_hours)
    first_req_h = (int(b_start.timestamp()) // 3600) * 3600
    last_full_h_end = (int(now.timestamp()) // 3600) * 3600

    hour_counts = {h: 1_000_000 for h in range(first_req_h, last_full_h_end, 3600)}
    burst_counts = _bursty_24h_counts(w_start, now)
    hour_counts.update(burst_counts)

    recorded = _eval_with_fake_ch(
        monkeypatch,
        service_id=f"svc-r19-hi-{now.minute}",
        window_hours=window_hours,
        baseline_hours=baseline_hours,
        now=now,
        est_window_rows=245_000_000.0,
        row_sample_stride=500,
        hour_counts=hour_counts,
        use_v2=True,
    )
    assert "group_candidates" in recorded
    sql = recorded["group_candidates"]
    assert "cityHash64(assumeNotNull(client_ip)) % 500 = 0" in sql
    assert "cityHash64(replaceRegexpOne(" not in sql
    cand_branch = re.search(
        r"SELECT if\(_tag = 1, 'batch_ip_outlier_candidates', 'batch_ip_abuse_candidates'\) AS _q, "
        r".*?WHERE _rn <= if\(_tag = 1, \d+, \d+\)",
        sql,
        re.DOTALL,
    )
    assert cand_branch is not None
    cand_sql = cand_branch.group(0)
    assert "countIf(_in_io AND `_cf_req_header_bytes` > 0) AS rs_w_total" in cand_sql
    assert "countIf(_in_io AND `_cf_conn_requests` > 0) AS ca_w_total" in cand_sql
    assert " * 500 AS rs_w_total" not in cand_sql and " * 4 AS rs_w_total" not in cand_sql
    assert " * 500 AS ca_w_total" not in cand_sql and " * 4 AS ca_w_total" not in cand_sql

    io_mask = re.search(r"AS _ip_raw, \((.+?)\) AS _in_io,", cand_sql)
    assert io_mask is not None
    assert f"({io_mask.group(1)} AND (isNotNull(`_cf_req_header_bytes`) OR isNotNull(`_cf_conn_requests`)))" in cand_sql
    w_ts = int(w_start.timestamp())
    e_ts = int(now.timestamp())
    w_windows = _parse_windows(io_mask.group(1))
    assert 1 <= len(w_windows) <= 16
    assert all(w_ts <= lo < hi <= e_ts for lo, hi in w_windows)
    assert all(w_windows[i][1] <= w_windows[i + 1][0] for i in range(len(w_windows) - 1))

    est_eval_counts = dict(hour_counts)
    if last_full_h_end < e_ts:
        first_w_h = (w_ts // 3600) * 3600
        comp_vals = [hour_counts[h] for h in range(first_w_h, last_full_h_end, 3600)]
        est_eval_counts[last_full_h_end] = max(
            hour_counts[last_full_h_end - 3600], int(sum(comp_vals) / len(comp_vals))
        )
    expected_w_plan = build_baseline_sample_plan(
        w_start, now, 4, hour_counts=est_eval_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    assert w_windows == list(expected_w_plan[0])
    # 40M/h burst hours hit _INSIGHTS_MIN_SLICE_S=60 (667k rows/slice), keeping total est rows bounded near 8M-10M.
    from backend.high_scale.insights.sql_queries import _pk_range_windows

    old_w_est = _est_rows(est_eval_counts, _pk_range_windows(w_ts, e_ts, 4))
    new_w_est = _est_rows(est_eval_counts, w_windows)
    assert new_w_est <= INSIGHTS_BASELINE_MAX_ROWS * 1.25
    assert new_w_est < old_w_est * 0.25


def test_evaluator_low_volume_and_1h_and_empty_rollup_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 2, 42, 36, tzinfo=UTC)

    # Low-volume 24h (row_sample_stride = 10 < 50): still runs candidates path with w_stride=4.
    w_24 = now - timedelta(hours=24)
    b_24 = w_24 - timedelta(hours=168)
    hc_24 = {
        h: 500_000 for h in range((int(b_24.timestamp()) // 3600) * 3600, (int(now.timestamp()) // 3600) * 3600, 3600)
    }
    low_rec = _eval_with_fake_ch(
        monkeypatch,
        service_id="svc-r19-low-24h",
        window_hours=24.0,
        baseline_hours=168.0,
        now=now,
        est_window_rows=10_000_000.0,
        row_sample_stride=10,
        hour_counts=hc_24,
    )
    assert "group_candidates" in low_rec
    assert " * 4 AS rs_w_total" in low_rec["group_candidates"]

    # High-volume 1h (window_hours = 1.0 < 24.0): still runs candidates path without window_sample_plan.
    w_1 = now - timedelta(hours=1)
    b_1 = w_1 - timedelta(hours=24)
    hc_1 = {
        h: 10_000_000 for h in range((int(b_1.timestamp()) // 3600) * 3600, (int(now.timestamp()) // 3600) * 3600, 3600)
    }
    hi_1h = _eval_with_fake_ch(
        monkeypatch,
        service_id="svc-r19-hi-1h",
        window_hours=1.0,
        baseline_hours=24.0,
        now=now,
        est_window_rows=245_000_000.0,
        row_sample_stride=500,
        hour_counts=hc_1,
    )
    assert "group_candidates" in hi_1h
    assert "cityHash64(assumeNotNull(client_ip)) % 500 = 0" in hi_1h["group_candidates"]
    assert "cityHash64(replaceRegexpOne(" not in hi_1h["group_candidates"]
    assert " * 4 AS rs_w_total" not in hi_1h["group_candidates"]

    # High-volume 24h with all-zero completed rollup hours: runs candidates path with w_stride=4 (no window_sample_plan).
    empty_hc = {h: 0 for h in hc_24}
    empty_rec = _eval_with_fake_ch(
        monkeypatch,
        service_id="svc-r19-empty-rollup",
        window_hours=24.0,
        baseline_hours=168.0,
        now=now,
        est_window_rows=245_000_000.0,
        row_sample_stride=500,
        hour_counts=empty_hc,
    )
    assert "group_candidates" in empty_rec
    assert " * 4 AS rs_w_total" in empty_rec["group_candidates"]

    # Unsampled v2 1h (row_sample_stride=1, window_sample_stride=1): fuses ip_outlier and ip_abuse into one scan.
    unsampled_rec = _eval_with_fake_ch(
        monkeypatch,
        service_id="svc-r19-unsampled-1h",
        window_hours=1.0,
        baseline_hours=24.0,
        now=now,
        est_window_rows=500_000.0,
        row_sample_stride=1,
        hour_counts={h: 500_000 for h in hc_1},
        use_v2=True,
    )
    assert "group_candidates" in unsampled_rec
    unsampled_sql = unsampled_rec["group_candidates"]
    assert "if(_tag = 1, 'batch_ip_outlier_candidates', 'batch_ip_abuse_candidates') AS _q" in unsampled_sql
    assert "SELECT 'batch_ip_outlier_candidates' AS _q" not in unsampled_sql
    assert "SELECT 'batch_ip_abuse_candidates' AS _q" not in unsampled_sql
    assert "cityHash64(assumeNotNull(client_ip))" not in unsampled_sql
    assert "cityHash64(client_ip)" not in unsampled_sql
    assert " * 4 AS rs_w_total" not in unsampled_sql


def test_build_ip_outlier_window_sample_plan_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    w_ts = int(w_start.timestamp())
    w_plan = (((w_ts + 3600, w_ts + 3780), (w_ts + 43200, w_ts + 43380)), 25.0)
    b_plan = (((int(b_start.timestamp()) + 3600, int(b_start.timestamp()) + 3780),), 40.0)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    # Default (no window_sample_plan) keeps existing 24h w_stride=4 behavior unchanged.
    default_sql, _ = batches._build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=500,
        baseline_sample_plan=b_plan,
    )
    assert "countIf(rs_val > 0) * 4 AS rs_w_total" in default_sql
    assert "countIf(ca_val > 0) * 4 AS ca_w_total" in default_sql

    # stride=1 keeps win CTE on window_sample_plan slices and baseline scan on baseline_sample_plan slices.
    s1_sql, _ = batches._build_ip_outlier(
        {"request_size_anomaly"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=1,
        baseline_sample_plan=b_plan,
        window_sample_plan=w_plan,
    )
    win_part, base_part = s1_sql.split(") SELECT ", 1)
    assert _parse_windows(win_part) == list(w_plan[0])
    assert "HAVING rs_w_total >= 3" in win_part
    assert _parse_windows(base_part) == list(b_plan[0])
    assert "countIf(rs_val > 0) AS rs_w_total" in s1_sql

    # baseline_start=None fallback keeps baseline modulo sampling in the baseline scan and window_sample_plan in win.
    no_b_bounds_sql, _ = batches._build_ip_outlier(
        {"request_size_anomaly"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=None,
        window_start=w_start,
        window_end=now,
        row_sample_stride=500,
        window_sample_plan=w_plan,
    )
    assert "event_timestamp < {window_start:DateTime64(3)}" in no_b_bounds_sql
    nb_win, nb_base = no_b_bounds_sql.split(") SELECT ", 1)
    assert _parse_windows(nb_win) == list(w_plan[0])
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0" in nb_base
    assert " % 500 = 0" in nb_win
    assert " % 500 = 0" in nb_base
    assert "countIf(rs_val > 0) AS rs_w_total" in no_b_bounds_sql

    # Non-None candidates branch also stays unscaled under window_sample_plan.
    cand_params: dict[str, Any] = {}
    cand_sql, _ = batches._build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={"ip": ["198.51.100.1"]},
        candidate_params=cand_params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=500,
        baseline_sample_plan=b_plan,
        window_sample_plan=w_plan,
    )
    assert "countIf(is_w AND req_header_bytes > 0) AS rs_w_total" in cand_sql
    assert "countIf(is_w AND conn_requests > 0) AS ca_w_total" in cand_sql
    assert _parse_windows(cand_sql) == list(b_plan[0]) + list(w_plan[0])


def _find_matching_ips(db: Any, *, stride: int, count: int) -> tuple[list[str], str]:
    candidates = [f"198.51.{b}.{c}" for b in range(1, 40) for c in range(1, 255)]
    values = ", ".join(f"'{ip}'" for ip in candidates)
    q = f"SELECT ip, cityHash64(ip) % {stride} AS h FROM (SELECT arrayJoin([{values}]) AS ip) WHERE h = 0"
    rows = list(json.loads(str(db.query(q, "JSON")))["data"])
    hits = [str(r["ip"]) for r in rows[:count]]
    miss_q = f"SELECT ip FROM (SELECT arrayJoin([{values}]) AS ip) WHERE cityHash64(ip) % {stride} != 0 LIMIT 1"
    miss = str(json.loads(str(db.query(miss_q, "JSON")))["data"][0]["ip"])
    assert len(hits) == count
    return hits, miss


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_ip_outlier_window_sample_plan_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    w_ts = int(w_start.timestamp())
    b_ts = int(b_start.timestamp())
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    b_slice = (b_ts + 3600, b_ts + 3780)
    w_slice_1 = (w_ts + 7200, w_ts + 7380)
    w_slice_2 = (w_ts + 50400, w_ts + 50580)
    b_plan = ((b_slice,), 40.0)
    w_plan = ((w_slice_1, w_slice_2), 30.625)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"

    with chdb_session.Session(path=str(tmp_path / f"chdb_r19_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1', 'request', 1, '{b_vis}', 'visible', 1), "
            f"('svc1', 'request', 1, '{b_pend}', 'pending', 1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), "
                "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32)"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )

        (ip_rs_ok, ip_rs_low, ip_ca_ok, ip_ca_low, ip_outside, ip_pend), ip_hash_miss = _find_matching_ips(
            db, stride=500, count=6
        )

        values: list[str] = []

        def _add(ts_epoch: int, bid: str, state: str, ip: str, rs: int | None, ca: int | None) -> None:
            ts = datetime.fromtimestamp(ts_epoch, UTC).strftime("%Y-%m-%d %H:%M:%S.000")
            cf_parts = []
            if rs is not None:
                cf_parts.append(f"'req_header_bytes', '{rs}'")
            if ca is not None:
                cf_parts.append(f"'conn_requests', '{ca}'")
            cf_sql = f"map({', '.join(cf_parts)})"
            if use_v2:
                rs_sql = "NULL" if rs is None else str(rs)
                ca_sql = "NULL" if ca is None else str(ca)
                values.append(
                    f"('svc1', '{ts}', '{bid}', '{state}', toIPv6('::ffff:{ip}'), {cf_sql}, {rs_sql}, {ca_sql})"
                )
            else:
                values.append(f"('svc1', '{ts}', '{bid}', '{state}', '{ip}', {cf_sql})")

        for ip in (ip_rs_ok, ip_rs_low, ip_ca_ok, ip_ca_low, ip_outside, ip_pend, ip_hash_miss):
            for i in range(5):
                _add(b_slice[0] + i, b_vis, "visible", ip, 100, 5)
            # Baseline rows outside baseline_sample_plan must be ignored.
            for i in range(5):
                _add(b_ts + 20000 + i, b_vis, "visible", ip, 100000, 1000)

        # ip_rs_ok: 3 visible rows across sampled window slices -> exact rs_w_total == 3.
        _add(w_slice_1[0] + 1, b_vis, "visible", ip_rs_ok, 1000, None)
        _add(w_slice_1[0] + 2, b_vis, "visible", ip_rs_ok, 2000, None)
        _add(w_slice_2[0] + 1, b_vis, "visible", ip_rs_ok, 3000, None)
        # ip_rs_low: only 2 visible rows -> must NOT pass rs_w_total >= 3.
        _add(w_slice_1[0] + 3, b_vis, "visible", ip_rs_low, 5000, None)
        _add(w_slice_2[0] + 2, b_vis, "visible", ip_rs_low, 5000, None)
        # ip_ca_ok: 5 visible rows with conn_requests >= 50 -> exact ca_w_total == 5.
        for i in range(3):
            _add(w_slice_1[0] + 10 + i, b_vis, "visible", ip_ca_ok, None, 100)
        for i in range(2):
            _add(w_slice_2[0] + 10 + i, b_vis, "visible", ip_ca_ok, None, 200)
        # ip_ca_low: 4 visible rows -> must NOT pass ca_w_total >= 5.
        for i in range(4):
            _add(w_slice_1[0] + 20 + i, b_vis, "visible", ip_ca_low, None, 200)
        # ip_outside: 10 visible rows outside sampled window slices -> must NOT appear.
        for i in range(10):
            _add(w_ts + 20000 + i, b_vis, "visible", ip_outside, 9000, 500)
        # ip_pend: 2 visible + 3 pending rows inside sampled slice -> must NOT appear.
        for i in range(2):
            _add(w_slice_1[0] + 30 + i, b_vis, "visible", ip_pend, 9000, None)
        for i in range(3):
            _add(w_slice_1[0] + 35 + i, b_pend, "pending", ip_pend, 9000, None)
        # ip_hash_miss: 10 visible rows inside sampled slice, fails cityHash64 % 500 == 0 -> must NOT appear.
        for i in range(10):
            _add(w_slice_1[0] + 40 + i, b_vis, "visible", ip_hash_miss, 9000, 500)

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(values))

        sql, src = batches._build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=500,
            baseline_sample_plan=b_plan,
            window_sample_plan=w_plan,
        )
        assert src == "fact"
        params: dict[str, Any] = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }
        rewritten = rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table)
        rows = _run_chdb(db, rewritten, params, analyzer=analyzer)
        by_ip = {str(r["ip"]): r for r in rows}
        assert set(by_ip) == {ip_rs_ok, ip_ca_ok}

        rs_row = by_ip[ip_rs_ok]
        assert int(rs_row["rs_w_total"]) == 3
        assert float(rs_row["max_bytes"]) == 3000.0
        assert float(rs_row["avg_bytes"]) == pytest.approx(2000.0)
        assert float(rs_row["rs_b_p95"]) == pytest.approx(100.0)
        assert int(rs_row["ca_w_total"]) == 0

        ca_row = by_ip[ip_ca_ok]
        assert int(ca_row["ca_w_total"]) == 5
        assert float(ca_row["max_reqs"]) == 200.0
        assert float(ca_row["avg_reqs"]) == pytest.approx(140.0)
        assert float(ca_row["ca_b_p95"]) == pytest.approx(5.0)
        assert int(ca_row["rs_w_total"]) == 0
