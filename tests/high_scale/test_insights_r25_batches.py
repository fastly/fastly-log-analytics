"""Focused tests and chDB parity checks for R25 High-Scale batch-insight fixes."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r25"
_BID = "11111111-1111-1111-1111-111111111111"
_BPEND = "22222222-2222-2222-2222-222222222222"


def _run_chdb(
    db: Any, sql: str, params: dict[str, Any], *, analyzer: int, join_use_nulls: int = 0
) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(
        db.query(
            f"{sql} SETTINGS enable_analyzer={analyzer}, join_use_nulls={join_use_nulls}",
            "JSON",
            params=bound,
        )
    )
    return list(json.loads(raw)["data"])


def _seed_pubs(db: Any) -> None:
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{_SVC}', 'request', 1, '{_BID}', 'visible', 1), "
        f"('{_SVC}', 'request', 1, '{_BPEND}', 'pending', 1)"
    )


def _clear_eval_caches() -> None:
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def _assert_fence_in_where(sql: str) -> None:
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


def test_latency_dim_baseline_floors_and_empty_skip() -> None:
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}

    below_floor = [
        {"g_pop": 0, "g_reg": 1, "g_city": 1, "pop": "IAD", "w_total": 50, "w_p95": 99.9},
        {"g_pop": 1, "g_reg": 0, "g_city": 1, "server_region": "us-east", "w_total": 50, "w_p95": 99.9},
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": "Ashburn",
            "region": "VA",
            "country": "US",
            "w_total": 50,
            "w_p95": 499.9,
        },
        {"g_pop": 0, "g_reg": 1, "g_city": 1, "pop": "SJC", "w_total": 50, "w_p95": None},
    ]
    spec, ov = batches._build_latency_dim_baseline(
        active, below_floor, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert spec is None and ov == set()

    at_floor = [
        {"g_pop": 0, "g_reg": 1, "g_city": 1, "pop": "IAD", "w_total": 20, "w_p95": 100.0},
        {"g_pop": 1, "g_reg": 0, "g_city": 1, "server_region": "us-east", "w_total": 20, "w_p95": 100.0},
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": "Ashburn",
            "region": "VA",
            "country": "US",
            "w_total": 10,
            "w_p95": 500.0,
        },
    ]
    spec2, ov2 = batches._build_latency_dim_baseline(
        active, at_floor, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert spec2 is not None and not ov2
    sql, _ = spec2
    assert "arrayFilter(_d -> " in sql
    assert "ARRAY JOIN _dims AS d" in sql
    assert "GROUP BY GROUPING SETS" not in sql
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "AS in_pop" in pre and "AS in_reg" in pre and "AS in_city" in pre
    assert "elapsed" not in pre and "elapsed" in where
    _assert_fence_in_where(sql)


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_latency_dim_baseline_grouping_sets_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}

    with chdb_session.Session(path=str(tmp_path / f"r25_lat_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_pop` LowCardinality(String), "
                "`_cf_server_region` LowCardinality(String), `_cf_city` LowCardinality(String), "
                "`_cf_region` LowCardinality(String), `_cf_elapsed` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(ts: str, ctry: str, pop: str, sreg: str, city: str, reg: str, el: int, bid: str = _BID) -> None:
            st = "visible" if bid == _BID else "pending"
            cf = f"map('pop', '{pop}', 'server_region', '{sreg}', 'city', '{city}', 'region', '{reg}', 'elapsed', '{el}')"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{bid}', '{st}', '{ctry}', {cf}, '{pop}', '{sreg}', '{city}', '{reg}', {el})"
                )
            else:
                vals.append(f"('{_SVC}', '{ts}', '{bid}', '{st}', '{ctry}', {cf})")

        for _ in range(55):
            # Overlap row matching pop + region + city.
            _add("2026-12-29 10:15:00.000", "US", "IAD", "us-east", "Ashburn", "VA", 100_000)
            # Row matching only region (different pop/city).
            _add("2026-12-29 10:16:00.000", "US", "EWR", "us-east", "Newark", "NJ", 90_000)
            # Pending row must be excluded.
            _add("2026-12-29 10:17:00.000", "US", "IAD", "us-east", "Ashburn", "VA", 9_000_000, bid=_BPEND)
            # Low-latency pop/city that must be dropped by floor filter.
            _add("2026-12-29 10:18:00.000", "US", "FAST", "eu-fast", "FastCity", "CA", 10_000)
        for _ in range(25):
            _add("2026-12-29 11:15:00.000", "US", "IAD", "us-east", "Ashburn", "VA", 850_000)
            _add("2026-12-29 11:16:00.000", "US", "FAST", "eu-fast", "FastCity", "CA", 50_000)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        base_params = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, "window_end": now}
        old_sql, _ = batches._build_latency_dim(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        old_out = batches._extract_latency_dim(
            _run_chdb(
                db,
                rewrite_materialized_cf(old_sql, base_params, use_cf=use_v2, table=table),
                base_params,
                analyzer=analyzer,
            ),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )

        win_sql, _ = batches._build_latency_dim_window(
            active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        win_rows = _run_chdb(
            db,
            rewrite_materialized_cf(win_sql, base_params, use_cf=use_v2, table=table),
            base_params,
            analyzer=analyzer,
        )
        spec, ov = batches._build_latency_dim_baseline(
            active, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert spec is not None and not ov
        b_sql, b_params = spec
        if use_v2:
            assert "elapsed IS NOT NULL" not in b_sql
        assert "FAST" not in b_params.get("lat_b_pop_0", "")
        assert "FastCity" not in json.dumps(b_params)
        assert "FastCity" not in b_sql
        merged_p = {**base_params, **b_params}
        b_rows = _run_chdb(
            db, rewrite_materialized_cf(b_sql, merged_p, use_cf=use_v2, table=table), merged_p, analyzer=analyzer
        )
        new_out = batches._extract_latency_dim(
            batches._merge_latency_dim_phase2(win_rows, b_rows), active, window_hours=1.0, baseline_hours=2.0
        )
        assert new_out == old_out
        assert len(new_out["pop_latency_regression"]) == 1
        assert len(new_out["region_latency"]) == 1
        assert len(new_out["city_latency_regressions"]) == 1


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_network_asn_tail_count_phase2_and_nah_gating_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int, join_use_nulls: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    active = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}

    with chdb_session.Session(path=str(tmp_path / f"r25_nasn_{int(use_v2)}_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), "
                "`_cf_ploss` Nullable(Float64), `_cf_rtt_var` Nullable(Int64), `_cf_retrans` Nullable(Int64), "
                "`_cf_tcp_rtt` Nullable(Int64), `_cf_delivery_rate` Nullable(Int64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _nv(v: Any) -> str:
            return "NULL" if v is None else str(v)

        def _add(
            ts: str,
            asn: int | None,
            metro: int | None,
            ploss: float | None = None,
            rtt_var: int | None = None,
            retrans: int | None = None,
            tcp_rtt: int | None = None,
            drate: int | None = None,
        ) -> None:
            cf_items = []
            for k, v in (
                ("asn", asn),
                ("metro", metro),
                ("ploss", ploss),
                ("rtt_var", rtt_var),
                ("retrans", retrans),
                ("tcp_rtt", tcp_rtt),
                ("delivery_rate", drate),
            ):
                if v is not None:
                    cf_items.append(f"'{k}', '{v}'")
            cf = f"map({', '.join(cf_items)})"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', 'US', {cf}, "
                    f"{_nv(asn)}, {_nv(metro)}, {_nv(ploss)}, {_nv(rtt_var)}, {_nv(retrans)}, {_nv(tcp_rtt)}, {_nv(drate)})"
                )
            else:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', 'US', {cf})")

        # NAH: ASN 15169 triggers ploss only; ASN 64500 triggers retrans only; ASN 64501 triggers jitter only.
        for _ in range(100):
            _add("2026-12-29 10:10:00.000", 15169, None, ploss=0.0, rtt_var=100, retrans=0)
            _add("2026-12-29 10:10:00.000", 64500, None, ploss=0.0, rtt_var=100, retrans=0)
            _add("2026-12-29 10:10:00.000", 64501, None, ploss=0.0, rtt_var=1000, retrans=0)
        for _ in range(55):
            _add("2026-12-29 11:10:00.000", 15169, None, ploss=0.05, rtt_var=100, retrans=0)
            _add("2026-12-29 11:10:00.000", 64500, None, ploss=0.0, rtt_var=100, retrans=2)
            _add("2026-12-29 11:10:00.000", 64501, None, ploss=0.0, rtt_var=30000, retrans=0)
        # AMP: (7922, 501) regresses (b_med=30ms vs w_med=80ms); (7922, 502) does NOT regress (b_med=75ms vs w_med=80ms).
        for _ in range(55):
            _add("2026-12-29 10:20:00.000", 7922, 501, tcp_rtt=30000)
            _add("2026-12-29 10:20:00.000", 7922, 502, tcp_rtt=75000)
        for _ in range(25):
            _add("2026-12-29 11:20:00.000", 7922, 501, tcp_rtt=80000)
            _add("2026-12-29 11:20:00.000", 7922, 502, tcp_rtt=80000)
        # MDD: metro 503 regresses (with NULL asn); metro 504 does NOT regress.
        for _ in range(55):
            _add("2026-12-29 10:30:00.000", None, 503, drate=100000)
            _add("2026-12-29 10:30:00.000", None, 504, drate=25000)
        for _ in range(25):
            _add("2026-12-29 11:30:00.000", None, 503, drate=20000)
            _add("2026-12-29 11:30:00.000", None, 504, drate=20000)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        base_params = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, "window_end": now}
        old_sql, _ = batches._build_network_asn(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        old_out = batches._extract_network_asn(
            _run_chdb(
                db,
                rewrite_materialized_cf(old_sql, base_params, use_cf=use_v2, table=table),
                base_params,
                analyzer=analyzer,
                join_use_nulls=join_use_nulls,
            ),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )

        cand_sql = batches._build_network_asn_candidates(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
        )
        win_rows = _run_chdb(
            db,
            rewrite_materialized_cf(cand_sql, base_params, use_cf=use_v2, table=table),
            base_params,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        specs, ov = batches._build_network_asn_phase2_specs(
            active, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert not ov and set(specs) == {"combined"}
        b_sql, b_params = specs["combined"]
        assert "quantileIf(0.50)" not in b_sql
        assert "amp_b_le" in b_sql and "mdd_b_ge" in b_sql
        assert "nah_b_ploss_asn_0" in b_sql
        assert "nah_b_jitter_asn_0" in b_sql
        assert "nah_b_retrans_asn_0" in b_sql
        assert json.loads(b_params["nah_b_ploss_asn_0"]) == ([15169] if use_v2 else ["15169"])
        assert json.loads(b_params["nah_b_jitter_asn_0"]) == ([64501] if use_v2 else ["64501"])
        assert json.loads(b_params["nah_b_retrans_asn_0"]) == ([64500] if use_v2 else ["64500"])
        _assert_fence_in_where(b_sql)

        b_merged = {**base_params, **b_params}
        b_rows = _run_chdb(
            db,
            rewrite_materialized_cf(b_sql, b_merged, use_cf=use_v2, table=table),
            b_merged,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        amp_fin, mdd_fin = batches._network_asn_finalists({"combined": b_rows})
        assert amp_fin == [("7922", "501")]
        assert mdd_fin == ["503"]

        fin_spec = batches._build_network_asn_finalists(
            amp_fin, mdd_fin, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert fin_spec is not None
        fin_sql, fin_params = fin_spec
        assert fin_sql.startswith("/* insight:batch_network_asn_finalists */")
        _assert_fence_in_where(fin_sql)
        f_merged = {**base_params, **fin_params}
        fin_rows = _run_chdb(
            db,
            rewrite_materialized_cf(fin_sql, f_merged, use_cf=use_v2, table=table),
            f_merged,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        merged = batches._merge_network_asn_phase2(
            win_rows,
            {
                "network_asn_health": [r for r in b_rows if int(r.get("d") or 0) == 0],
                "combined": fin_rows,
            },
        )
        new_out = batches._extract_network_asn(merged, active, window_hours=1.0, baseline_hours=2.0)
        assert new_out["asn_metro_performance"] == old_out["asn_metro_performance"]
        assert new_out["metro_delivery_degradation"] == old_out["metro_delivery_degradation"]
        new_nah = {r[0]: r for r in new_out["network_asn_health"]}
        old_nah = {r[0]: r for r in old_out["network_asn_health"]}
        assert set(new_nah) == set(old_nah) == {15169, 64500, 64501}
        # Only the triggering metric baseline is computed per ASN; non-triggering baselines are gated out (None).
        assert new_nah[15169][2] == old_nah[15169][2] and new_nah[15169][4] is None and new_nah[15169][6] is None
        assert new_nah[64501][4] == old_nah[64501][4] and new_nah[64501][2] is None and new_nah[64501][6] is None
        assert new_nah[64500][6] == old_nah[64500][6] and new_nah[64500][2] is None and new_nah[64500][4] is None
        assert len(new_out["asn_metro_performance"]) == 1
        assert len(new_out["metro_delivery_degradation"]) == 1


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_ip_outlier_high_cap_skips_prewhere_ip_in_and_uses_finalists_marker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)

    assert batches._IP_OUTLIER_CANDIDATE_LIMIT == 20000
    many_win = [
        {
            "k": f"10.{(i // 65536) % 256}.{(i // 256) % 256}.{i % 256}",
            "rs_w_total": 5,
            "max_bytes": 1000.0,
            "avg_bytes": 500.0,
        }
        for i in range(2500)
    ]
    parsed = batches._parse_ip_outlier_candidates({"request_size_anomaly"}, many_win)
    assert parsed is not None and isinstance(parsed["ip"], list) and len(parsed["ip"]) == 2500

    base_spec = batches._build_ip_outlier_baseline(
        {"request_size_anomaly"},
        many_win[:505],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert base_spec is not None
    b_sql, b_params = base_spec
    assert "io_b_ip" not in b_sql
    assert "INNER JOIN" in b_sql
    pre, where = b_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "client_ip IN" in pre
    assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where

    fin_spec = batches._build_ip_outlier_finalists(
        ["10.0.0.1"], [], filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert fin_spec is not None and fin_spec[0].startswith("/* insight:batch_ip_outlier_finalists */")

    with chdb_session.Session(path=str(tmp_path / f"r25_io_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_req_header_bytes` Nullable(Int64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals = []
        for _ in range(20):
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', toIPv6('::ffff:10.0.0.1'), map(), 100)"
                )
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '10.0.0.1', map('req_header_bytes', '100'))"
                )
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))
        merged_p = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, **b_params}
        rows = _run_chdb(
            db, rewrite_materialized_cf(b_sql, merged_p, use_cf=use_v2, table=table), merged_p, analyzer=analyzer
        )
        assert rows == [{"ip": "10.0.0.1", "rs_b_total": "20", "rs_b_hi": "0"}] or rows == [
            {"ip": "10.0.0.1", "rs_b_total": 20, "rs_b_hi": 0}
        ]


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_crawler_disparity_referrals_distinct_cte_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int, join_use_nulls: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    ref_sql = sql_queries.crawler_disparity_referrals_sql(
        cand_bots_arr="['google', 'gpt', 'bing']",
        cand_cons_arr="['ggl', 'gpt', 'bng']",
        cand_doms_arr="['google', 'openai', 'bing']",
        cand_doms_non_empty_arr="['google', 'openai', 'bing']",
        cand_cons_ge3_arr="['ggl', 'gpt', 'bng']",
        cand_bots_ge3_arr="['google', 'gpt', 'bing']",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        table=table,
        use_cf=use_v2,
        phase="both",
    )
    assert "ref_vals" not in ref_sql
    assert "ua_vals" not in ref_sql
    assert "INNER JOIN" not in ref_sql
    assert "LEFT JOIN" not in ref_sql
    assert ref_sql.count(f"FROM {table} ") == 1
    _assert_fence_in_where(ref_sql)

    with chdb_session.Session(path=str(tmp_path / f"r25_cd_{int(use_v2)}_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_ua` String, `_cf_referer` String"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        cases = [
            # Non-matching -User UA stem MUST drop even when referer matches google!
            ("2026-12-29 11:01:00.000", "1.1.1.1", "Foo-User/1.0", "https://www.google.com/"),
            # Bot UA MUST drop even when referer matches google!
            ("2026-12-29 11:02:00.000", "1.1.1.2", "Googlebot/2.1", "https://www.google.com/"),
            # Matching -User UA stem MUST take precedence over matching referer!
            ("2026-12-29 11:03:00.000", "1.1.1.3", "ChatGPT-User/1.0", "https://www.google.com/"),
            # Non-regex '-user' substring falls back to matching referer!
            ("2026-12-29 11:04:00.000", "1.1.1.4", "Mozilla/5.0 -user", "https://www.bing.com/"),
            # Consonant skeleton match ('gogl' -> 'ggl' matches 'google') in baseline!
            ("2026-12-29 10:01:00.000", "2.2.2.1", "Mozilla/5.0", "https://gogl.example/"),
            # Reverse-substring match ('go' < 3 skipped; 'openai' matches dom 'openai' -> 'gpt')!
            ("2026-12-29 10:02:00.000", "2.2.2.2", "Mozilla/5.0", "https://www.openai.com/"),
            # Matching -ExternalFetcher with empty referer in baseline!
            ("2026-12-29 10:03:00.000", "2.2.2.3", "ChatGPT-ExternalFetcher/1.0", ""),
        ]
        vals = []
        for ts, ip, ua, ref in cases:
            if use_v2:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), map(), '{ua}', '{ref}')")
            else:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', map('ua', '{ua}', 'referer', '{ref}'))")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, "window_end": now}
        got = {
            r["bot_stem"]: (int(r["w_referrals"]), int(r["b_referrals"]))
            for r in _run_chdb(db, ref_sql, params, analyzer=analyzer, join_use_nulls=join_use_nulls)
        }
        assert got == {"gpt": (1, 2), "bing": (1, 0), "google": (0, 1)}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_url_perf_baseline_only_prewhere_and_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    active = {"latency_regression"}

    cand_sql = batches._build_url_perf_candidates(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
    )
    assert "AS l_w_p95" in cand_sql and "AS l_w_total" in cand_sql

    b_spec = batches._build_url_perf_baseline(
        active,
        {"url": ["/slow"]},
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert b_spec is not None
    b_sql, b_params = b_spec
    assert b_sql.startswith("/* insight:batch_url_perf_baseline */")
    assert "window_end" not in b_sql
    pre = b_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    assert pre.index("url IN ") < pre.index("elapsed")
    _assert_fence_in_where(b_sql)

    with chdb_session.Session(path=str(tmp_path / f"r25_url_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
                "custom_fields Map(String, String), `_cf_elapsed` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals = []
        for _ in range(25):
            if use_v2:
                vals.append(f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/slow', map(), 100000)")
                vals.append(f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/ok', map(), 100000)")
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/slow', map('elapsed', '100000'))"
                )
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/ok', map('elapsed', '100000'))"
                )
        for _ in range(10):
            if use_v2:
                vals.append(f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/slow', map(), 800000)")
                vals.append(f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/ok', map(), 120000)")
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/slow', map('elapsed', '800000'))"
                )
                vals.append(
                    f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/ok', map('elapsed', '120000'))"
                )
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))
        params = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, "window_end": now}
        old_sql, _ = batches._build_url_perf(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        old_out = batches._extract_url_perf(
            _run_chdb(
                db, rewrite_materialized_cf(old_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
            ),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )
        win_rows = _run_chdb(
            db, rewrite_materialized_cf(cand_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
        )
        b_merged = {**params, **b_params}
        b_rows = _run_chdb(
            db, rewrite_materialized_cf(b_sql, b_merged, use_cf=use_v2, table=table), b_merged, analyzer=analyzer
        )
        new_out = batches._extract_url_perf(
            batches._merge_url_perf_phase2(win_rows, b_rows), active, window_hours=1.0, baseline_hours=2.0
        )
        assert new_out == old_out and len(new_out["latency_regression"]) == 1


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_origin_perf_split_and_stale_browser_window_prefilter_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    orig_sql, _ = batches._build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "UNION ALL" not in orig_sql
    assert "url AS url" not in orig_sql and "AS url," not in orig_sql
    assert "custom_fields['url']" not in orig_sql
    _assert_fence_in_where(orig_sql)

    orig_urls_sql, _ = batches._build_origin_perf_urls(
        filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
    )
    assert orig_urls_sql.startswith("/* insight:batch_origin_perf_urls */")
    assert "baseline_start" not in orig_urls_sql
    assert "oconnect_ms" not in orig_urls_sql
    _assert_fence_in_where(orig_urls_sql)

    stale_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        table=table,
        use_cf=use_v2,
    )
    assert "by_ua AS (" not in stale_sql
    assert "_chrome_ver IN (SELECT extract(" not in stale_sql
    assert "GROUP BY cv HAVING" in stale_sql
    assert ">= 500)" in stale_sql

    with chdb_session.Session(path=str(tmp_path / f"r25_orig_stale_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_ottfb` Nullable(Float64), "
                "`_cf_oconnect_ms` Nullable(Float64), `_cf_ua` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals = []
        for _ in range(110):
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/old', toIPv6('::ffff:1.1.1.1'), map(), 50000, 10, 'Mozilla/5.0 Chrome/110.0', 1.0)"
                )
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/old', '1.1.1.1', map('ottfb', '50000', 'oconnect_ms', '10', 'ua', 'Mozilla/5.0 Chrome/110.0', 'sample_prob', '1'))"
                )
        for _ in range(510):
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/slow', toIPv6('::ffff:1.1.1.2'), map(), 400000, 80, 'Mozilla/5.0 Chrome/110.0', 1.0)"
                )
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 11:00:00.000', '{_BID}', 'visible', '/slow', '1.1.1.2', map('ottfb', '400000', 'oconnect_ms', '80', 'ua', 'Mozilla/5.0 Chrome/110.0', 'sample_prob', '1'))"
                )
        # Baseline-heavy Chrome 105 with < 500 hits in window must be dropped.
        for _ in range(50):
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/old', toIPv6('::ffff:1.1.1.3'), map(), 50000, 10, 'Mozilla/5.0 Chrome/105.0', 1.0)"
                )
            else:
                vals.append(
                    f"('{_SVC}', '2026-12-29 10:00:00.000', '{_BID}', 'visible', '/old', '1.1.1.3', map('ottfb', '50000', 'oconnect_ms', '10', 'ua', 'Mozilla/5.0 Chrome/105.0', 'sample_prob', '1'))"
                )
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        overall = _run_chdb(
            db, rewrite_materialized_cf(orig_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
        )
        urls = _run_chdb(
            db, rewrite_materialized_cf(orig_urls_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
        )
        extracted = batches._extract_origin_perf(
            overall + urls, {"origin_latency_spike", "timeout_split"}, window_hours=1.0, baseline_hours=2.0
        )
        assert len(extracted["origin_latency_spike"]) == 1
        assert extracted["origin_latency_spike"][0][0] == "/slow"
        assert len(extracted["timeout_split"]) == 1

        stale_rows = _run_chdb(db, stale_sql, params, analyzer=analyzer)
        assert [r["label"] for r in stale_rows] == ["Chrome 110"]


def test_evaluator_dispatches_url_perf_baseline_origin_perf_urls_and_skips_empty_lat_baseline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, now))

    def _run(*, spike: bool) -> dict[str, str]:
        _clear_eval_caches()
        seen: dict[str, str] = {}

        class _CH:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                del params
                m = re.search(r"/\* insight:(\w+) \*/", sql)
                if not m:
                    return []
                tag = m.group(1)
                seen[tag] = sql
                if tag == "history":
                    return [
                        {
                            "earliest": b_start - timedelta(hours=1),
                            "window_total": 5000,
                            "min_sample_prob": 1.0,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": ALL_CAPTURED,
                            "window_captured": ALL_CAPTURED,
                            "insight_mask": insight_capture_mask(ALL_FIELDS),
                            "window_mask": insight_capture_mask(ALL_FIELDS),
                        }
                    ]
                if tag == "group_candidates":
                    return [
                        {
                            "_q": "batch_url_perf_candidates",
                            "_r": json.dumps({"k": "/slow", "l_w_p95": 800.0, "l_w_total": 10}),
                        },
                        {"_q": "batch_origin_perf_candidates", "_r": json.dumps({"ok": 1})},
                        {
                            "_q": "batch_latency_dim_window",
                            "_r": json.dumps(
                                {"g_pop": 0, "g_reg": 1, "g_city": 1, "pop": "IAD", "w_total": 50, "w_p95": 50.0}
                            ),
                        },
                    ]
                if tag == "batch_url_perf_baseline":
                    return [{"url": "/slow", "l_b_p95": 100.0, "l_b_total": 30}]
                if tag == "batch_origin_perf":
                    return [
                        {
                            "g_url": 1,
                            "w_url": "",
                            "w_p95": 500.0 if spike else 150.0,
                            "b_p95": 100.0,
                            "w_reqs": 100,
                            "url_p95_ms": 500.0 if spike else 150.0,
                        }
                    ]
                return []

        evaluator._evaluate(
            SimpleNamespace(service_id=f"svc-r25-ev-{spike}", client=_CH()),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
        )
        return seen

    seen_healthy = _run(spike=False)
    assert "batch_url_perf_baseline" in seen_healthy
    assert "batch_url_perf" not in seen_healthy
    assert "batch_latency_dim_baseline" not in seen_healthy
    assert "batch_origin_perf" in seen_healthy
    assert "batch_origin_perf_urls" not in seen_healthy

    seen_spike = _run(spike=True)
    assert "batch_origin_perf_urls" in seen_spike


def test_fingerprint_spread_baseline_inner_group_and_large_fallback() -> None:
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    spec = batches._build_fingerprint_spread_baseline(
        {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"},
        [],
        {"fp": ["fp1"], "cipher": ["c1"], "res_fp": ["fp1"]},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec is not None
    sql, _ = spec
    assert "GROUP BY fp_k, c_k, _is_res" in sql
    assert "uniqCombinedState(ip_h) AS ip_st" in sql
    assert "uniqCombinedState(_res_asn) AS asn_st" in sql
    assert "uniqCombinedMergeIf(ip_st, _is_res)" in sql
    assert "uniqCombinedMergeIf(asn_st, _is_res)" in sql
    assert "GROUP BY GROUPING SETS ((fp_k), (c_k))" in sql

    no_res_spec = batches._build_fingerprint_spread_baseline(
        {"botnet_grouping", "cipher_spread"},
        [],
        {"fp": ["fp1"], "cipher": ["c1"], "res_fp": []},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert no_res_spec is not None
    assert "GROUP BY fp_k, c_k)" in no_res_spec[0]
    assert "uniqCombinedState(ip_h) AS ip_st" in no_res_spec[0]
    assert "uniqCombinedMerge(ip_st) AS b_ips" in no_res_spec[0]

    large_spec = batches._build_fingerprint_spread_baseline(
        {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"},
        [],
        {"fp": [f"fp{i}" for i in range(9)], "cipher": [f"c{i}" for i in range(8)], "res_fp": ["fp0"]},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert large_spec is not None
    assert "GROUP BY fp_k, c_k" not in large_spec[0]
    assert "uniqCombinedState" not in large_spec[0]
    assert "GROUP BY GROUPING SETS ((fp_k), (c_k))" in large_spec[0]
