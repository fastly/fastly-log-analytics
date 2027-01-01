from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale.insights import batches, sql_queries
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r39"
_BID = "00000000-0000-0000-0000-000000000901"
_BPEND = "00000000-0000-0000-0000-000000000902"


def _run_chdb(
    db: Any, sql: str, params: dict[str, Any], *, analyzer: int = 1, join_use_nulls: int = 0
) -> list[dict[str, Any]]:
    encoded = {k: _parameter(v) for k, v in params.items()}
    raw = str(
        db.query(
            f"{sql} SETTINGS enable_analyzer={analyzer}, join_use_nulls={join_use_nulls}",
            "JSON",
            params=encoded,
        )
    )
    return json.loads(raw)["data"] if raw.strip() else []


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
        f"('{_SVC}', 'request', 1, '{_BPEND}', 'pending', 2)"
    )


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_r39_fused_lat_url_candidates_and_window_url_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, join_use_nulls: int
) -> None:
    chs = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    lat_active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}
    url_active = {"latency_regression"}
    win_url_active = {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"}

    with chs.Session(path=str(tmp_path / f"r39_lu_{int(use_v2)}_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_pop` LowCardinality(String), "
                "`_cf_server_region` LowCardinality(String), `_cf_city` LowCardinality(String), "
                "`_cf_region` LowCardinality(String), `_cf_elapsed` Nullable(Float64), "
                "`_cf_status` Nullable(UInt16), `_cf_ttl` Nullable(Float64), `_cf_hits` Nullable(UInt32), "
                "`_cf_age` Nullable(Float64), `_cf_resp_bytes` Nullable(UInt64), `_cf_oretries` Nullable(UInt8), "
                "`_cf_ua` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(
            bid: str,
            url: str,
            pop: str,
            sreg: str,
            city: str,
            reg: str,
            ctry: str,
            elapsed: int | None,
            status: int = 200,
            ttl: int | None = None,
            hits: int | None = None,
            age: int | None = None,
            rb: int = 1024,
            oret: int = 0,
            ua: str = "Mozilla/5.0",
        ) -> None:
            st = "visible" if bid == _BID else "pending"
            cf_pairs = [
                f"'pop', '{pop}'",
                f"'server_region', '{sreg}'",
                f"'city', '{city}'",
                f"'region', '{reg}'",
                f"'status', '{status}'",
                f"'resp_bytes', '{rb}'",
                f"'oretries', '{oret}'",
                f"'ua', '{ua}'",
            ]
            if elapsed is not None:
                cf_pairs.append(f"'elapsed', '{elapsed}'")
            if ttl is not None:
                cf_pairs.append(f"'ttl', '{ttl}'")
            if hits is not None:
                cf_pairs.append(f"'hits', '{hits}'")
            if age is not None:
                cf_pairs.append(f"'age', '{age}'")
            cf = f"map({', '.join(cf_pairs)})"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-30 11:30:00.000', '{bid}', '{st}', '{url}', '{ctry}', {cf}, "
                    f"'{pop}', '{sreg}', '{city}', '{reg}', {'NULL' if elapsed is None else elapsed}, "
                    f"{status}, {'NULL' if ttl is None else ttl}, {'NULL' if hits is None else hits}, "
                    f"{'NULL' if age is None else age}, {rb}, {oret}, '{ua}', NULL)"
                )
            else:
                vals.append(f"('{_SVC}', '2026-12-30 11:30:00.000', '{bid}', '{st}', '{url}', '{ctry}', {cf})")

        for i in range(25):
            _add(_BID, "/slow", "IAD", "us-east", "Ashburn", "VA", "US", 500_000 + i * 1000)
            _add(_BPEND, "/slow", "IAD", "us-east", "Ashburn", "VA", "US", 9_000_000)
        for _ in range(12):
            _add(_BID, "/fast.jpg", "SJC", "us-west", "San Jose", "CA", "US", 50_000, rb=100_000, ua="Mobile")
            _add(_BID, "/ttl", "SJC", "us-west", "San Jose", "CA", "US", None, ttl=300, hits=0, age=10)
            _add(_BID, "/retry", "SJC", "us-west", "San Jose", "CA", "US", None, oret=2)
            _add(_BID, "/noise", "SJC", "us-west", "San Jose", "CA", "US", None, rb=50, oret=0)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {"service_id": _SVC, "window_start": w_start, "window_end": now}
        lat_sql, _ = batches._build_latency_dim_window(
            lat_active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        url_sql = batches._build_url_perf_candidates(
            url_active,
            present={"url", "elapsed"},
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
        )
        fused_sql = batches._build_latency_and_url_perf_candidates_fused(
            lat_active, url_active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        lat_exp = sorted(
            _run_chdb(
                db,
                rewrite_materialized_cf(lat_sql, params, use_cf=use_v2, table=table),
                params,
                analyzer=analyzer,
                join_use_nulls=join_use_nulls,
            ),
            key=lambda r: (
                int(r["g_pop"]),
                int(r["g_reg"]),
                int(r["g_city"]),
                str(r["pop"]),
                str(r["server_region"]),
                str(r["city"]),
            ),
        )
        url_exp = sorted(
            _run_chdb(
                db,
                rewrite_materialized_cf(url_sql, params, use_cf=use_v2, table=table),
                params,
                analyzer=analyzer,
                join_use_nulls=join_use_nulls,
            ),
            key=lambda r: str(r["k"]),
        )
        fused_rows = _run_chdb(
            db,
            rewrite_materialized_cf(fused_sql, params, use_cf=use_v2, table=table),
            params,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        fused_lat = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_latency_dim_window"),
            key=lambda r: (
                int(r["g_pop"]),
                int(r["g_reg"]),
                int(r["g_city"]),
                str(r["pop"]),
                str(r["server_region"]),
                str(r["city"]),
            ),
        )
        fused_url = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_url_perf_candidates"),
            key=lambda r: str(r["k"]),
        )
        assert len(fused_lat) == len(lat_exp) and len(lat_exp) >= 3
        for gr, er in zip(fused_lat, lat_exp, strict=True):
            assert gr == pytest.approx(er, rel=1e-9, abs=1e-9)
        assert len(fused_url) == len(url_exp) and len(url_exp) == 1
        assert fused_url[0] == pytest.approx(url_exp[0], rel=1e-9, abs=1e-9)

        wu_sql, _ = batches._build_window_url(
            win_url_active,
            present={"url", "elapsed", "ttl", "hits", "age", "status", "resp_bytes", "ua", "oretries"},
            rollup_span=None,
            filter_clause="",
            window_start=w_start,
            window_end=now,
        )
        assert "multiSearchAnyCaseInsensitive(url," in wu_sql.split("GROUP BY url HAVING (", 1)[1]
        assert "UNION ALL" in wu_sql
        assert "tl_urls AS (" in wu_sql and "url != ''" in wu_sql.split("tl_urls AS (", 1)[1].split(") SELECT ", 1)[0]
        wu_rows = _run_chdb(
            db,
            rewrite_materialized_cf(wu_sql, params, use_cf=use_v2, table=table),
            params,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        by_url = {str(r["url"]): r for r in wu_rows}
        assert "/noise" not in by_url
        assert {"/fast.jpg", "/ttl", "/retry"} <= set(by_url)


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_r39_sbv_shield_and_impossible_distance_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, join_use_nulls: int
) -> None:
    chs = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    with chs.Session(path=str(tmp_path / f"r39_sbv_{int(use_v2)}_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "client_ip Nullable(IPv6), custom_fields Map(String, String), `_cf_ua` String, "
                "`_cf_pop` LowCardinality(String), `_cf_edge` Nullable(UInt8), `_cf_ottfb` Nullable(UInt64), "
                "`_cf_rid` String, "
                "`_cf_lat` Nullable(Float64), `_cf_lon` Nullable(Float64), `_cf_tcp_rtt` Nullable(UInt32), "
                "`_cf_city` LowCardinality(String), `_cf_ja4` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "client_ip String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        rows: list[str] = []

        def _add(ts: str, ua: str, pop: str, ottfb: int, lat: float, lon: float, rtt: int, ja4: str) -> None:
            cf = (
                f"map('ua', '{ua}', 'pop', '{pop}', 'edge', '1', 'rid', 'r1', "
                f"'ottfb', '{ottfb}', 'lat', '{lat}', 'lon', '{lon}', 'tcp_rtt', '{rtt}', 'city', 'LA', 'ja4', '{ja4}')"
            )
            if use_v2:
                rows.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', '/', 'US', toIPv6('192.0.2.1'), {cf}, "
                    f"'{ua}', '{pop}', 1, {ottfb}, 'r1', {lat}, {lon}, {rtt}, 'LA', '{ja4}', NULL)"
                )
            else:
                rows.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', '/', 'US', '192.0.2.1', {cf})")

        for _ in range(510):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/120.0", "SJC", 500_000, 34.0, -118.0, 5000, "ja4_a")
        for _ in range(10):
            _add("2026-12-30 10:30:00.000", "Mozilla/5.0 Chrome/120.0", "SJC", 100_000, 34.0, -118.0, 5000, "ja4_a")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "IAD", 500_000, 51.5, -0.1, 1000, "ja4_b")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "IAD", 100_000, 51.5, -0.1, 1000, "ja4_b")
            _add("2026-12-30 11:30:00.000", "Chrome/120.0 Googlebot/2.1", "UNK", 100_000, 51.5, -0.1, 1000, "ja4_c")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))

        params = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        sbv_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["stale_browser_version"],
            "stale_browser_version",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            table=table,
            include_ips=False,
        )
        sbv_rows = _run_chdb(
            db,
            rewrite_materialized_cf(sbv_sql, params, use_cf=use_v2, table=table),
            params,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        assert len(sbv_rows) == 1 and sbv_rows[0]["label"] == "Chrome 120" and int(sbv_rows[0]["w_reqs"]) == 510

        fused_sql = sql_queries.fused_sbv_and_shield_edge_only_sql(
            use_cf=use_v2,
            params=params,
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            table=table,
        )
        assert "{is_sp_expr}" not in fused_sql
        prewhere_sql = fused_sql[fused_sql.index("PREWHERE ") :]
        assert prewhere_sql.index("event_timestamp >=") < prewhere_sql.index("position(")
        fused_rows = _run_chdb(db, fused_sql, params, analyzer=analyzer, join_use_nulls=join_use_nulls)
        by_q: dict[str, list[dict[str, Any]]] = {}
        for r in fused_rows:
            by_q.setdefault(str(r["_q"]), []).append(json.loads(r["_r"]))
        assert len(by_q.get("stale_browser_version", [])) == 1
        assert by_q["stale_browser_version"][0]["label"] == "Chrome 120"
        assert {r["edge_pop"] for r in by_q.get("shield_path_degradation", [])} == {"SJC", "IAD"}

        imp_det = sql_queries.impossible_distance({"SJC": (37.36, -121.93), "IAD": (38.94, -77.46)}, "ja4", False)
        imp_sql = sql_queries._base_sql(
            imp_det,
            "impossible_distance",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            table=table,
        )
        assert imp_sql.count("transform(pop,") == 2
        imp_rows = _run_chdb(
            db,
            rewrite_materialized_cf(imp_sql, params, use_cf=use_v2, table=table),
            params,
            analyzer=analyzer,
            join_use_nulls=join_use_nulls,
        )
        assert {r["fp"] for r in imp_rows} == {"ja4_b"}


@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_r39_batch_url_cache_and_geo_city_only_sql_and_chdb_parity(
    tmp_path: Path, analyzer: int, join_use_nulls: int
) -> None:
    chs = pytest.importorskip("chdb.session")
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    b_span = (b_start, w_start)
    b_settled = ((int(b_start.timestamp()), 100),)
    b_unsettled = ((int(datetime(2026, 12, 20, 9, 0, tzinfo=UTC).timestamp()), int(w_start.timestamp())),)

    uc_sql, uc_src = batches._build_url_cache(
        {"cache_collapse", "cacheability_regression"},
        present={"url", "cache"},
        rollup_span=b_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert uc_src == "mixed"
    assert "GROUP BY url, cache" not in uc_sql
    assert "win_urls AS (" in uc_sql
    assert uc_sql.count("high_scale_batch_publications") == 3
    assert uc_sql.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1

    geo_city_sql, geo_src = batches._build_geo(
        {"new_city_traffic", "city_surges"},
        present={"country", "city", "region"},
        rollup_span=b_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert geo_src == "mixed"
    assert "(country, cf_city, cf_region) IN (SELECT country, _wc, _wr FROM win_geo)" in geo_city_sql
    assert geo_city_sql.count("high_scale_batch_publications") == 3
    assert geo_city_sql.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1

    from tests.high_scale.conftest import clickhouse_single_node_ddl

    with chs.Session(path=str(tmp_path / f"r39_geo_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        for stmt in clickhouse_single_node_ddl():
            db.query(stmt)
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
            f"('{_BID}','{_SVC}','request',1,'d',1,1,1,'visible',1)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_settled_v1 "
            "(service_id, bucket_start, shape, country, cf_city, cf_region, generation, request_count, row_count) VALUES "
            f"('{_SVC}','2026-12-20 08:00:00','geo','US','Austin','TX',100,10.0,10),"
            f"('{_SVC}','2026-12-20 08:00:00','geo','FR','Paris','IDF',100,100.0,100)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2 "
            "(service_id, bucket_start, shape, batch_id, publication_state, country, cf_city, cf_region, request_count, row_count) VALUES "
            f"('{_SVC}','2026-12-20 09:00:00','geo','{_BID}','visible','US','Austin','TX',10.0,10)"
        )
        raw_vals = [
            f"('{_SVC}','{_BID}','visible','40000000-0000-0000-0000-{i:012d}','2026-12-20 13:00:00','/p','CA',{{'city':'Toronto','region':'ON'}})"
            for i in range(6)
        ] + [
            f"('{_SVC}','{_BID}','visible','50000000-0000-0000-0000-{i:012d}','2026-12-20 13:00:00','/p','US',{{'city':'Austin','region':'TX'}})"
            for i in range(6)
        ]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, batch_id, publication_state, event_id, event_timestamp, url, country, custom_fields) VALUES "
            + ",".join(raw_vals)
        )
        params = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "rollup_start": b_start,
            "rollup_end": w_start,
            "baseline_hours": 4.0,
            "window_hours": 2.0,
        }
        rows = _run_chdb(db, geo_city_sql, params, analyzer=analyzer, join_use_nulls=join_use_nulls)
        assert {(str(r["country"]), str(r["city"]), int(float(r["w_cnt"]))) for r in rows} == {("CA", "Toronto", 6)}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("weighted", [False, True], ids=["unweighted", "weighted"])
def test_r61_window_url_img_guard_and_tail_latency_prefilter_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, weighted: bool
) -> None:
    chs = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    # Place rows in the first sampled 5-min PK window when weighted so stride=20 retains all rows.
    hit_ts = (
        batches._pk_range_windows(batches.to_utc_epoch_s(w_start), batches.to_utc_epoch_s(now), 20)[0][0] + 10
        if weighted
        else batches.to_utc_epoch_s(w_start) + 900
    )
    ts_str = datetime.fromtimestamp(hit_ts, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.000")
    active = {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"}

    with chs.Session(path=str(tmp_path / f"r61_wu_{int(use_v2)}_{analyzer}_{int(weighted)}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "url String, custom_fields Map(String, String), `_cf_elapsed` Nullable(UInt64), "
                "`_cf_status` Nullable(UInt16), `_cf_ttl` Nullable(Float64), `_cf_hits` Nullable(UInt32), "
                "`_cf_age` Nullable(Float64), `_cf_resp_bytes` Nullable(UInt64), `_cf_oretries` Nullable(UInt8), "
                "`_cf_ua` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(
            url: str,
            elapsed: str | None = None,
            *,
            status: int = 200,
            ttl: float | None = None,
            hits: int | None = None,
            age: float | None = None,
            rb: int = 0,
            oret: int = 0,
            ua: str = "Desktop",
        ) -> None:
            cf_items = [f"'status', '{status}'", f"'resp_bytes', '{rb}'", f"'oretries', '{oret}'", f"'ua', '{ua}'"]
            if elapsed is not None:
                cf_items.append(f"'elapsed', '{elapsed}'")
            if ttl is not None:
                cf_items.append(f"'ttl', '{ttl}'")
            if hits is not None:
                cf_items.append(f"'hits', '{hits}'")
            if age is not None:
                cf_items.append(f"'age', '{age}'")
            cf = f"map({', '.join(cf_items)})"
            if use_v2:
                el_v2 = elapsed if elapsed is not None and elapsed.isdigit() else "NULL"
                vals.append(
                    f"('{_SVC}', '{ts_str}', '{_BID}', '{url}', {cf}, {el_v2}, {status}, "
                    f"{'NULL' if ttl is None else ttl}, {'NULL' if hits is None else hits}, "
                    f"{'NULL' if age is None else age}, {rb}, {oret}, '{ua}', NULL)"
                )
            else:
                vals.append(f"('{_SVC}', '{ts_str}', '{_BID}', 'visible', '{url}', {cf})")

        # 19 valid elapsed hits with extreme ratio: dropped unweighted, kept when weighted (19*20 >= 20).
        for i in range(19):
            _add("/tl_19", "1000" if i < 17 else "50000")
        # 20 valid elapsed hits with extreme ratio: kept in both modes.
        for i in range(20):
            _add("/tl_20", "1000" if i < 18 else "50000")
        # 19 valid elapsed hits + 12 malformed (v1) or NULL (v2) + 12 ttl rows: TTL kept, tail_latency dropped unweighted.
        for i in range(19):
            _add("/tl_19_plus_ttl", "1000" if i < 17 else "50000")
        for _ in range(12):
            _add("/tl_19_plus_ttl", "abc", ttl=300.0, hits=0, age=10.0)
        # Image guard: raw jpg kept; auto=webp excluded; non-image excluded.
        for _ in range(6):
            _add("/hero.jpg", rb=150_000, ua="iPhone")
            _add("/hero.jpg?auto=webp", rb=150_000, ua="iPhone")
            _add("/page", rb=150_000, ua="iPhone")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {"service_id": _SVC, "window_start": w_start, "window_end": now}
        sql, _ = batches._build_window_url(
            active,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_start=w_start,
            window_end=now,
            row_sample_stride=20 if weighted else 1,
        )
        assert (
            "if(multiSearchAnyCaseInsensitive(url, ['.jpg', '.jpeg', '.png', '.gif']), NOT multiSearchAnyCaseInsensitive("
            in sql
        )
        assert "tl_urls AS (" in sql
        assert "url != ''" in sql.split("tl_urls AS (", 1)[1].split(") SELECT ", 1)[0]
        assert "quantilesTDigest(0.50, 0.99)(elapsed)" in sql
        assert "UNION ALL" in sql
        rows = _run_chdb(
            db, rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
        )
        by_url = {str(r["url"]): r for r in rows}
        assert "/hero.jpg" in by_url
        assert "/hero.jpg?auto=webp" not in by_url
        assert "/page" not in by_url
        assert "/tl_20" in by_url
        assert "/tl_19_plus_ttl" in by_url
        if weighted:
            assert "/tl_19" in by_url
            assert float(by_url["/tl_19"]["tl_total"]) == 380.0
            assert float(by_url["/tl_19_plus_ttl"]["tl_total"]) == 380.0
        else:
            assert "/tl_19" not in by_url
            assert float(by_url["/tl_19_plus_ttl"]["tl_total"]) == 0.0
            assert float(by_url["/tl_19_plus_ttl"]["ttl_cnt"]) == 12.0
        extracted = batches._extract_window_url(rows, active, window_hours=1.0, baseline_hours=1.0)
        tl_urls_out = {row[0] for row in extracted["tail_latency"]}
        if weighted:
            assert tl_urls_out == {"/tl_19", "/tl_20", "/tl_19_plus_ttl"}
        else:
            assert tl_urls_out == {"/tl_20"}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize(
    "lat_dims",
    [
        ("pop_latency_regression",),
        ("pop_latency_regression", "region_latency", "city_latency_regressions"),
    ],
    ids=["single_dim", "multi_dim"],
)
def test_r61_fused_lat_url_no_array_join_and_url_prefilter_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, lat_dims: tuple[str, ...]
) -> None:
    chs = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    lat_active = set(lat_dims)
    url_active = {"latency_regression"}

    with chs.Session(path=str(tmp_path / f"r61_lu_{int(use_v2)}_{analyzer}_{len(lat_dims)}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "url String, country LowCardinality(String), custom_fields Map(String, String), "
                "`_cf_pop` LowCardinality(String), `_cf_server_region` LowCardinality(String), "
                "`_cf_city` LowCardinality(String), `_cf_region` LowCardinality(String), "
                "`_cf_elapsed` Nullable(UInt64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(url: str, elapsed: int, pop: str = "IAD", sreg: str = "us-east", city: str = "Ashburn") -> None:
            cf = f"map('pop', '{pop}', 'server_region', '{sreg}', 'city', '{city}', 'region', 'VA', 'elapsed', '{elapsed}')"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '2026-12-30 11:30:00.000', '{_BID}', '{url}', 'US', {cf}, "
                    f"'{pop}', '{sreg}', '{city}', 'VA', {elapsed})"
                )
            else:
                vals.append(f"('{_SVC}', '2026-12-30 11:30:00.000', '{_BID}', 'visible', '{url}', 'US', {cf})")

        for _ in range(4):
            _add("/url_4_slow", 500_000)
        for _ in range(20):
            _add("/url_20_fast", 199_999)
        for _ in range(19):
            _add("/url_20_spike", 1_000)
        _add("/url_20_spike", 1_000_000)
        for _ in range(4):
            _add("/url_5_slow", 100)
        _add("/url_5_slow", 210_000)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {"service_id": _SVC, "window_start": w_start, "window_end": now}
        fused_sql = batches._build_latency_and_url_perf_candidates_fused(
            lat_active, url_active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        assert "ARRAY JOIN" not in fused_sql
        assert ">= 200000" in fused_sql
        url_branch = fused_sql.split("SELECT toUInt8(3) AS dim", 1)[1]
        assert url_branch.count("AS url, ") == 1
        assert url_branch.count("GROUP BY url") == 1
        assert "HAVING count() >= 5" in url_branch
        assert "max(assumeNotNull(elapsed)) >= 200000" not in url_branch
        assert "WHERE cityHash64(url) IN (SELECT cityHash64(" in url_branch
        assert "WHERE url IN (" not in url_branch
        assert " >= 200000" in url_branch
        if use_v2:
            slow_part = url_branch.split("WHERE cityHash64(url) IN (", 1)[1].split("GROUP BY url", 1)[0]
            assert "toFloat64(`_cf_elapsed`)" not in slow_part
        assert "SELECT if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q," in fused_sql

        lat_sql, _ = batches._build_latency_dim_window(
            lat_active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        url_sql = batches._build_url_perf_candidates(
            url_active,
            present={"url", "elapsed"},
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
        )
        lat_exp = sorted(
            _run_chdb(
                db, rewrite_materialized_cf(lat_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
            ),
            key=lambda r: (
                int(r["g_pop"]),
                int(r["g_reg"]),
                int(r["g_city"]),
                str(r["pop"]),
                str(r["server_region"]),
                str(r["city"]),
            ),
        )
        url_exp = sorted(
            _run_chdb(
                db, rewrite_materialized_cf(url_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
            ),
            key=lambda r: str(r["k"]),
        )
        fused_rows = _run_chdb(
            db, rewrite_materialized_cf(fused_sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
        )
        fused_lat = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_latency_dim_window"),
            key=lambda r: (
                int(r["g_pop"]),
                int(r["g_reg"]),
                int(r["g_city"]),
                str(r["pop"]),
                str(r["server_region"]),
                str(r["city"]),
            ),
        )
        fused_url = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_url_perf_candidates"),
            key=lambda r: str(r["k"]),
        )
        assert [r["k"] for r in fused_url] == ["/url_5_slow"]
        assert [r["k"] for r in url_exp] == ["/url_5_slow"]
        assert fused_url[0] == pytest.approx(url_exp[0], rel=1e-9, abs=1e-9)
        assert len(fused_lat) == len(lat_exp)
        for gr, er in zip(fused_lat, lat_exp, strict=True):
            assert gr == pytest.approx(er, rel=1e-9, abs=1e-9)


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_use_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_r71_fused_sbv_shield_oip_prewhere_and_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, join_use_nulls: int
) -> None:
    chs = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    with chs.Session(path=str(tmp_path / f"r71_oip_{int(use_v2)}_{analyzer}_{join_use_nulls}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "client_ip Nullable(IPv6), custom_fields Map(String, String), `_cf_ua` String, "
                "`_cf_pop` LowCardinality(String), `_cf_edge` Nullable(UInt8), `_cf_ottfb` Nullable(UInt64), "
                "`_cf_rid` String, `_cf_oip` LowCardinality(String), `_cf_ost` Nullable(UInt16), "
                "`_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
                "client_ip String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        rows: list[str] = []

        def _add(
            ts: str,
            ua: str,
            pop: str,
            *,
            edge: int | None = None,
            ottfb: int | None = None,
            rid: str = "",
            oip: str = "",
            ost: int | None = None,
            country: str = "US",
            bid: str = _BID,
        ) -> None:
            edge_str = "" if edge is None else str(edge)
            ottfb_str = "" if ottfb is None else str(ottfb)
            ost_str = "" if ost is None else str(ost)
            cf = (
                f"map('ua', '{ua}', 'pop', '{pop}', 'edge', '{edge_str}', 'rid', '{rid}', "
                f"'ottfb', '{ottfb_str}', 'oip', '{oip}', 'ost', '{ost_str}')"
            )
            if use_v2:
                edge_sql = "NULL" if edge is None else str(edge)
                ottfb_sql = "NULL" if ottfb is None else str(ottfb)
                ost_sql = "NULL" if ost is None else str(ost)
                rows.append(
                    f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', '{country}', toIPv6('192.0.2.1'), {cf}, "
                    f"'{ua}', '{pop}', {edge_sql}, {ottfb_sql}, '{rid}', '{oip}', {ost_sql}, NULL)"
                )
            else:
                rows.append(f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', '{country}', '192.0.2.1', {cf})")

        # Branch 1 only: Chrome UA rows with NULL edge/ottfb/ost and empty oip
        for _ in range(510):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/120.0", "SJC")
        for _ in range(10):
            _add("2026-12-30 10:30:00.000", "Mozilla/5.0 Chrome/120.0", "SJC")
            _add("2026-12-30 11:30:00.000", "Chrome/120.0 Googlebot/2.1", "UNK")

        # Branch 2 only: non-Chrome shield path rows with empty oip/ost
        for _ in range(10):
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "SJC", edge=1, ottfb=500_000, rid="r1")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "SJC", edge=1, ottfb=100_000, rid="r1")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "IAD", edge=1, ottfb=600_000, rid="r2")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "IAD", edge=1, ottfb=100_000, rid="r2")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "DEN", edge=None, ottfb=500_000, rid="r3")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "DEN", edge=0, ottfb=100_000, rid="r3")

        # Branch 3 only: non-Chrome window oip rows (5xx + non-5xx) with NULL edge/ottfb
        for _ in range(8):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.1", ost=503)
        for _ in range(2):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.1", ost=200)
        for oip_ok in ("198.51.100.2", "198.51.100.3"):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip=oip_ok, ost=502)
            for _ in range(9):
                _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip=oip_ok, ost=200)

        # Excluded rows: baseline oip failures, invalid ost, non-matching filter country, noise, pending batch
        for _ in range(20):
            _add("2026-12-30 10:30:00.000", "curl/8.0", "LAX", oip="198.51.100.4", ost=503)
            _add("2026-12-30 10:30:00.000", "curl/8.0", "LAX", oip="198.51.100.2", ost=503)
        for _ in range(10):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.3", ost=None)
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.5", ost=503, country="GB")
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.9", ost=503, bid=_BPEND)
        for _ in range(50):
            _add("2026-12-30 10:30:00.000", "Firefox/128.0", "ORD")
            _add("2026-12-30 11:30:00.000", "Firefox/128.0", "ORD")

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))

        params = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        fused_sql = sql_queries.fused_sbv_and_shield_edge_only_sql(
            use_cf=use_v2,
            params=params,
            filter_clause="country = 'US'",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            table=table,
            include_oip=True,
        )
        assert "{{" not in fused_sql and "}}" not in fused_sql
        assert "{is_sp_expr}" not in fused_sql and "{oip_ok_expr}" not in fused_sql

        prewhere_sql = fused_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert "event_timestamp < {window_end:DateTime64(3)}" in prewhere_sql
        pos_end = prewhere_sql.index("event_timestamp < {window_end:DateTime64(3)}")
        pos_or = prewhere_sql.index("AND (position(")
        pos_win = prewhere_sql.index("event_timestamp >= {window_start:DateTime64(3)}")
        pos_flt = prewhere_sql.index("AND (country = 'US')")
        assert pos_end < pos_or < pos_win < pos_flt
        if use_v2:
            assert "`_cf_ua`" in prewhere_sql[pos_or:pos_win]
            assert "isNotNull(`_cf_ottfb`) AND `_cf_edge` = 1 AND `_cf_rid` != ''" in prewhere_sql[pos_or:pos_win]
            assert "`_cf_oip` != '' AND isNotNull(`_cf_ost`)" in prewhere_sql[pos_win:pos_flt]
        else:
            assert (
                "custom_fields['oip'] != '' AND toInt32OrNull(custom_fields['ost']) IS NOT NULL"
                in prewhere_sql[pos_win:pos_flt]
            )

        filter_pred = prewhere_sql[pos_or:pos_flt].strip()
        assert filter_pred.startswith("AND (") and filter_pred.endswith(")")
        unfiltered_sql = fused_sql.replace(f" {filter_pred}", "", 1)
        assert unfiltered_sql != fused_sql

        fused_rows = _run_chdb(db, fused_sql, params, analyzer=analyzer, join_use_nulls=join_use_nulls)
        unfiltered_rows = _run_chdb(db, unfiltered_sql, params, analyzer=analyzer, join_use_nulls=join_use_nulls)
        assert fused_rows == unfiltered_rows

        by_q: dict[str, list[dict[str, Any]]] = {}
        for r in fused_rows:
            by_q.setdefault(str(r["_q"]), []).append(json.loads(r["_r"]))
        assert len(by_q.get("stale_browser_version", [])) == 1
        assert by_q["stale_browser_version"][0]["label"] == "Chrome 120"
        assert int(by_q["stale_browser_version"][0]["w_reqs"]) == 510
        assert {r["edge_pop"] for r in by_q.get("shield_path_degradation", [])} == {"SJC", "IAD"}
        assert len(by_q.get("origin_ip_failure", [])) == 1
        oip_row = by_q["origin_ip_failure"][0]
        assert oip_row["oip"] == "198.51.100.1"
        assert int(oip_row["requests"]) == 10
        assert float(oip_row["error_pct"]) == 80.0
        assert float(oip_row["median_rate"]) == 10.0
