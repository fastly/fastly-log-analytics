from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale.insights import batches
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres


def _run_chdb(db: Any, sql: str, params: dict[str, Any], *, analyzer: int) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    return list(json.loads(raw)["data"])


def _assert_batch_fence_in_where_only(sql: str) -> None:
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "high_scale_batch_publications" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


def test_base_cte_mixed_rollup_splits_batch_fence_chdb_parity(tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=3)
    r_start = b_start
    r_end = b_start + timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    cte, src = batches._base_cte(
        "geo_mix",
        [("country", "country")],
        rollup_shape="geo",
        rollup_span=(r_start, r_end),
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        table="request_facts",
    )
    assert src == "mixed"
    raw_part = cte.split("UNION ALL", 1)[0]
    pre, raw_where = raw_part.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "high_scale_batch_publications" not in pre
    assert "service_id={service_id:String}" in pre
    assert "event_timestamp < {rollup_start:DateTime64(3)}" in pre
    assert "batch_id IN (SELECT batch_id FROM high_scale_batch_publications" in raw_where
    assert "AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY" in cte

    with chdb_session.Session(path=str(tmp_path / "chdb_mix")) as db:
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
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_insight_hourly_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime64(3, 'UTC'), shape LowCardinality(String), "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "request_count Float64, row_count UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, shape, bucket_start, batch_id)"
        )
        db.query(
            "CREATE TABLE request_insight_hourly_v2_repair ("
            "service_id LowCardinality(String), bucket_start DateTime64(3, 'UTC'), shape LowCardinality(String), "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "request_count Float64, row_count UInt64, repair_generation UInt64, source_checksum String"
            ") ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, shape, bucket_start, batch_id)"
        )
        db.query(
            "CREATE TABLE request_insight_hourly_v2_repair_marker ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), batch_id UUID, "
            "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0"
            ") ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, bucket_start, batch_id)"
        )
        db.query(
            f"INSERT INTO request_facts VALUES "
            f"('svc1', '2026-12-28 10:30:00.000', '{b_vis}', 'visible', 'US', map()), "
            f"('svc1', '2026-12-28 10:31:00.000', '{b_pend}', 'pending', 'US', map()), "
            f"('svc1', '2026-12-28 11:30:00.000', '{b_vis}', 'visible', 'US', map()), "
            f"('svc1', '2026-12-28 11:31:00.000', '{b_pend}', 'pending', 'US', map())"
        )
        db.query(
            f"INSERT INTO request_insight_hourly_v2 VALUES "
            f"('svc1', '2026-12-28 08:00:00.000', 'geo', '{b_vis}', 'visible', 'US', 10, 10), "
            f"('svc1', '2026-12-28 09:00:00.000', 'geo', '{b_pend}', 'pending', 'US', 99, 99)"
        )
        params = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "rollup_start": r_start,
            "rollup_end": r_end,
            "window_start": w_start,
            "window_end": now,
        }
        sql = f"{cte} SELECT country, sumIf(n, is_b) AS b_cnt, sumIf(n, is_w) AS w_cnt FROM base GROUP BY country"
        for analyzer in (0, 1):
            rows = _run_chdb(db, sql, params, analyzer=analyzer)
            assert len(rows) == 1
            assert float(rows[0]["b_cnt"]) == 11.0
            assert float(rows[0]["w_cnt"]) == 1.0


def test_network_asn_baseline_combined_chdb_parity(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    with chdb_session.Session(path=str(tmp_path / "chdb_nasn")) as db:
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
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String), "
            "`_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), `_cf_ploss` Nullable(Float64), "
            "`_cf_rtt_var` Nullable(Float64), `_cf_retrans` Nullable(Float64), "
            "`_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )

        v1_rows: list[str] = []
        v2_rows: list[str] = []

        def _add(
            ts: str,
            bid: str,
            state: str,
            ctry: str,
            asn: int | None,
            metro: int | None,
            ploss: float | None,
            rtt_var: int | None,
            retrans: float | None,
            tcp_rtt: int | str | None,
            drate: int | str | None,
        ) -> None:
            cf = {}
            if asn is not None:
                cf["asn"] = str(asn)
            if metro is not None:
                cf["metro"] = str(metro)
            if ploss is not None:
                cf["ploss"] = str(ploss)
            if rtt_var is not None:
                cf["rtt_var"] = str(rtt_var)
            if retrans is not None:
                cf["retrans"] = str(retrans)
            if tcp_rtt is not None:
                cf["tcp_rtt"] = str(tcp_rtt)
            if drate is not None:
                cf["delivery_rate"] = str(drate)
            cf_sql = "map(" + ", ".join(f"'{k}', '{v}'" for k, v in cf.items()) + ")"
            v1_rows.append(f"('svc1', '{ts}', '{bid}', '{state}', '{ctry}', {cf_sql})")

            def _nv(x: Any) -> str:
                return "NULL" if x is None or isinstance(x, str) else str(x)

            v2_rows.append(
                f"('svc1', '{ts}', '{bid}', '{state}', '{ctry}', {cf_sql}, "
                f"{_nv(asn)}, {_nv(metro)}, {_nv(ploss)}, {_nv(rtt_var)}, {_nv(retrans)}, {_nv(tcp_rtt)}, {_nv(drate)})"
            )

        b_ts = "2026-12-28 10:00:00.000"
        # ASN 15169: 50 overlap rows (nah + amp + mdd) + 50 nah-only rows = 100 visible nah rows.
        for _ in range(50):
            _add(b_ts, b_vis, "visible", "US", 15169, 502, 0.0, 1000, 0.0, 20000, 80000)
        for _ in range(50):
            _add(b_ts, b_vis, "visible", "US", 15169, None, 0.01, 2000, 1.0, None, None)
        # Pending rows must be ignored.
        for _ in range(20):
            _add(b_ts, b_pend, "pending", "US", 15169, 502, 0.9, 99999, 9.0, 999999, 100)
        # ASN 64500: only 99 visible rows (dropped by HAVING nah_b_total >= 100).
        for _ in range(99):
            _add(b_ts, b_vis, "visible", "US", 64500, None, 0.0, 500, 0.0, None, None)
        # AMP (7922, 501): 50 valid US rows + invalid zero/bad/CA rows that must be ignored.
        for _ in range(50):
            _add(b_ts, b_vis, "visible", "US", 7922, 501, None, None, None, 30000, None)
        _add(b_ts, b_vis, "visible", "US", 7922, 501, None, None, None, 0, None)
        _add(b_ts, b_vis, "visible", "US", 7922, 501, None, None, None, "bad", None)
        _add(b_ts, b_vis, "visible", "CA", 7922, 501, None, None, None, 900000, None)
        # MDD metro 503: 50 valid rows (with NULL asn to verify no assumeNotNull crash) + invalid zero/bad rows.
        for _ in range(50):
            _add(b_ts, b_vis, "visible", "US", None, 503, None, None, None, None, 100000)
        _add(b_ts, b_vis, "visible", "US", None, 503, None, None, None, None, 0)
        _add(b_ts, b_vis, "visible", "US", None, 503, None, None, None, None, "bad")

        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))

        base_params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start}
        win_rows_all_metrics = [
            {
                "kind": "nah_asn",
                "k": "15169",
                "k2": "",
                "w_total": 60,
                "w_ploss": 0.05,
                "w_jitter": 25000.0,
                "w_retrans": 2.0,
            },
            {
                "kind": "nah_asn",
                "k": "64500",
                "k2": "",
                "w_total": 60,
                "w_ploss": 0.05,
                "w_jitter": 25000.0,
                "w_retrans": 2.0,
            },
            {"kind": "amp", "k": "15169", "k2": "502", "w_total": 30, "amp_w_med": 60.0},
            {"kind": "amp", "k": "7922", "k2": "501", "w_total": 30, "amp_w_med": 80.0},
            {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 20000.0},
            {"kind": "mdd_metro", "k": "503", "w_total": 30, "mdd_w_med": 20000.0},
        ]
        win_rows_ploss_only = [
            {**r, "w_jitter": 100.0, "w_retrans": 0.1} if r["kind"] == "nah_asn" else r for r in win_rows_all_metrics
        ]
        det_ids = ("network_asn_health", "asn_metro_performance", "metro_delivery_degradation")
        subsets = [
            set(det_ids),
            {"network_asn_health", "asn_metro_performance"},
            {"network_asn_health", "metro_delivery_degradation"},
            {"asn_metro_performance", "metro_delivery_degradation"},
        ]

        def _run_nasn_phase2(
            sql_map: dict[str, tuple[str, dict[str, Any]]],
            *,
            analyzer: int,
        ) -> dict[str, list[dict[str, Any]]]:
            out: dict[str, list[dict[str, Any]]] = {}
            for k, (q_sql, q_params) in sql_map.items():
                _assert_batch_fence_in_where_only(q_sql)
                out[k] = _run_chdb(db, q_sql, {**base_params, **q_params}, analyzer=analyzer)
            amp_fin, mdd_fin = batches._network_asn_finalists(out)
            if amp_fin or mdd_fin:
                fin_spec = batches._build_network_asn_finalists(
                    amp_fin,
                    mdd_fin,
                    filter_clause="",
                    baseline_hours=2.0,
                    baseline_start=b_start,
                    window_start=w_start,
                )
                assert fin_spec is not None
                f_sql, f_params = fin_spec
                _assert_batch_fence_in_where_only(f_sql)
                fin_rows = _run_chdb(db, f_sql, {**base_params, **f_params}, analyzer=analyzer)
                out = {
                    "network_asn_health": (
                        [r for r in out.get("combined", []) if int(r.get("d") or 0) == 0]
                        + out.get("network_asn_health", [])
                    ),
                    "combined": fin_rows,
                }
            return out

        for v2_flag in ("false", "true"):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
            for wr in (win_rows_all_metrics, win_rows_ploss_only):
                single_res: dict[str, list[dict[str, Any]]] = {}
                for det_id in det_ids:
                    s_specs, s_ov = batches._build_network_asn_phase2_specs(
                        {det_id},
                        wr,
                        filter_clause="",
                        baseline_hours=2.0,
                        baseline_start=b_start,
                        window_start=w_start,
                    )
                    assert not s_ov and set(s_specs) == {det_id}
                    single_out = _run_nasn_phase2(s_specs, analyzer=1)
                    if det_id == "network_asn_health":
                        single_res[det_id] = single_out[det_id]
                    else:
                        single_res[det_id] = single_out["combined"]

                for active_set in subsets:
                    c_specs, c_ov = batches._build_network_asn_phase2_specs(
                        active_set,
                        wr,
                        filter_clause="",
                        baseline_hours=2.0,
                        baseline_start=b_start,
                        window_start=w_start,
                    )
                    assert not c_ov and set(c_specs) == {"combined"}
                    c_sql, _ = c_specs["combined"]
                    _assert_batch_fence_in_where_only(c_sql)
                    if wr is win_rows_ploss_only:
                        assert "custom_fields['rtt_var']" not in c_sql and "`_cf_rtt_var`" not in c_sql
                        assert "custom_fields['retrans']" not in c_sql and "`_cf_retrans`" not in c_sql
                    expected_by_det: dict[str, list[dict[str, Any]]] = {}
                    if "network_asn_health" in active_set:
                        expected_by_det["network_asn_health"] = single_res["network_asn_health"]
                    expected_by_det["combined"] = [
                        r
                        for d_id in ("asn_metro_performance", "metro_delivery_degradation")
                        if d_id in active_set
                        for r in single_res[d_id]
                    ]
                    expected_merged = batches._merge_network_asn_phase2(wr, expected_by_det)
                    for analyzer in (0, 1):
                        got_out = _run_nasn_phase2(c_specs, analyzer=analyzer)
                        got_merged = batches._merge_network_asn_phase2(wr, got_out)
                        assert got_merged == expected_merged
                        if active_set == set(det_ids):
                            assert len(got_merged) == 5

        empty_specs, empty_ov = batches._build_network_asn_phase2_specs(
            set(det_ids), [], filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert empty_specs == {} and empty_ov == set()


def test_fingerprint_spread_array_join_and_asn_guard_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    bid = "11111111-1111-1111-1111-111111111111"

    with chdb_session.Session(path=str(tmp_path / "chdb_fp")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
            "custom_fields Map(String, String), `_cf_asn` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )

        v1_rows: list[str] = []
        v2_rows: list[str] = []
        w_ts = "2026-12-28 11:30:00.000"

        def _add(ip: str, ja4: str, cipher: str, asn: int, p_type: str) -> None:
            cf = f"map('ja4', '{ja4}', 'tls_ciphers_sha', '{cipher}', 'asn', '{asn}', 'p_type', '{p_type}')"
            v1_rows.append(f"('svc1', '{w_ts}', '{bid}', 'visible', '{ip}', {cf})")
            v2_rows.append(f"('svc1', '{w_ts}', '{bid}', 'visible', toIPv6('::ffff:{ip}'), {cf}, {asn})")

        # Residential fp_keep across 30 IPs and 5 residential ASNs (plus 10 hosting rows on separate ASN).
        for i in range(30):
            _add(f"198.51.100.{i + 1}", "fp_keep", "cipher_other", 1000 + (i % 5), "residential")
        for i in range(10):
            _add(f"198.51.101.{i + 1}", "fp_keep", "cipher_keep", 9999, "hosting")
        # Cipher-only rows with non-candidate fp_noncand (must NOT appear as a g_fp = 0 group).
        for i in range(6):
            _add(f"203.0.113.{i + 1}", "fp_noncand", "cipher_keep", 2000 + i, "residential")

        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))

        base_params = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        active = {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"}
        for v2_flag in ("false", "true"):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
            c_params: dict[str, Any] = {}
            sql, _ = batches._build_fingerprint_spread(
                active,
                present=set(ALL_FIELDS),
                rollup_span=None,
                filter_clause="",
                baseline_hours=2.0,
                window_hours=1.0,
                candidates={"fp": ["fp_keep"], "cipher": ["cipher_keep"]},
                candidate_params=c_params,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            assert "GROUPING SETS" not in sql
            assert "uniqCombinedIf(ip_h, d = 0 AND is_w AND p_type != 'hosting') AS res_w_ips" in sql
            assert "uniqCombinedIf(asn, d = 0 AND is_w AND p_type != 'hosting') AS res_w_asns" in sql
            assert "uniqCombinedIf(ip_h, d = 0 AND is_b AND p_type != 'hosting') AS res_b_ips" in sql
            assert "uniqCombinedIf(asn, d = 0 AND is_b AND p_type != 'hosting') AS res_b_asns" in sql
            assert "if(custom_fields['p_type'] != 'hosting', " in sql
            pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "IN JSONExtract({cand_fp_0:String}, 'Array(String)')" in pre
            assert "IN JSONExtract({cand_cipher_0:String}, 'Array(String)')" in pre
            assert "service_id={service_id:String}" in where

            for analyzer in (0, 1):
                rows = _run_chdb(db, sql, {**base_params, **c_params}, analyzer=analyzer)
                by_key = {(int(r["g_fp"]), int(r["g_cipher"]), r["fp_val"], r["tls_ciphers_sha"]): r for r in rows}
                assert set(by_key) == {
                    (0, 1, "fp_keep", ""),
                    (1, 0, "", "cipher_keep"),
                }
                fp_row = by_key[(0, 1, "fp_keep", "")]
                assert int(fp_row["w_ips"]) == 40
                assert int(fp_row["res_w_ips"]) == 30
                assert int(fp_row["res_w_asns"]) == 5
                assert int(fp_row["res_w_reqs"]) == 30
                cipher_row = by_key[(1, 0, "", "cipher_keep")]
                assert int(cipher_row["w_ips"]) == 16
                assert int(cipher_row["res_w_ips"]) == 0
                assert cipher_row["res_w_asns"] is None
                assert int(cipher_row["res_w_reqs"]) == 0
                assert int(cipher_row["res_b_ips"]) == 0
                assert cipher_row["res_b_asns"] is None


def test_url_perf_moves_cand_url_to_where_chdb_parity(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    bid = "11111111-1111-1111-1111-111111111111"

    with chdb_session.Session(path=str(tmp_path / "chdb_url")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
            "custom_fields Map(String, String), `_cf_elapsed` Nullable(Float64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        v1_rows: list[str] = []
        v2_rows: list[str] = []
        for url in ("/keep", "/skip"):
            for _ in range(20):
                v1_rows.append(
                    f"('svc1', '2026-12-28 10:00:00.000', '{bid}', 'visible', '{url}', map('elapsed', '100000'))"
                )
                v2_rows.append(
                    f"('svc1', '2026-12-28 10:00:00.000', '{bid}', 'visible', '{url}', map('elapsed', '100000'), 100000)"
                )
            for _ in range(5):
                v1_rows.append(
                    f"('svc1', '2026-12-28 11:30:00.000', '{bid}', 'visible', '{url}', map('elapsed', '500000'))"
                )
                v2_rows.append(
                    f"('svc1', '2026-12-28 11:30:00.000', '{bid}', 'visible', '{url}', map('elapsed', '500000'), 500000)"
                )
        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))

        base_params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, "window_end": now}
        for v2_flag, el_guard in (("false", "custom_fields['elapsed'] != ''"), ("true", "isNotNull(`_cf_elapsed`)")):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
            c_params: dict[str, Any] = {}
            sql, _ = batches._build_url_perf(
                {"latency_regression"},
                present=set(ALL_FIELDS),
                rollup_span=None,
                filter_clause="",
                baseline_hours=2.0,
                window_hours=1.0,
                candidates={"url": ["/keep"]},
                candidate_params=c_params,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert el_guard in pre
            assert "cand_url" not in pre
            assert "url IN JSONExtract({cand_url_0:String}, 'Array(String)')" in where
            rows = _run_chdb(db, sql, {**base_params, **c_params}, analyzer=1)
            assert [r["url"] for r in rows] == ["/keep"]
            assert int(rows[0]["l_w_total"]) == 5
            assert int(rows[0]["l_b_total"]) == 20
