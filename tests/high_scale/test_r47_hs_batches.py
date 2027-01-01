from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale.insights import batches, rollup, sql_queries
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r47"
_B_VIS = "11111111-1111-1111-1111-111111111111"
_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
_W_START_24H = _NOW - timedelta(hours=24)
_W_START_1H = _NOW - timedelta(hours=1)
_B_START = _W_START_1H - timedelta(hours=2)
_AUTH_REGEX = r"(?i)(^|/)(login|signin|auth|token|oauth|session|password|reset)(/|$|\?)"


def _run(db: Any, sql: str, params: dict[str, Any], *, analyzer: int) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    return list(json.loads(raw)["data"])


def _seed_pubs(db: Any) -> None:
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(f"INSERT INTO high_scale_batch_publications VALUES ('{_SVC}', 'request', 1, '{_B_VIS}', 'visible', 1)")


def _create_pair(db: Any) -> None:
    _seed_pubs(db)
    db.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "country LowCardinality(String), client_ip Nullable(IPv6), url String, url_is_probe UInt8 DEFAULT 0, "
        "custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0, "
        "`_cf_status` Nullable(UInt16), `_cf_edge_sid` String, `_cf_referer` LowCardinality(String) DEFAULT '', "
        "`_cf_elapsed` Nullable(UInt64), `_cf_ttl` Nullable(Float64), `_cf_hits` Nullable(UInt32), "
        "`_cf_age` Nullable(Float64), `_cf_oretries` Nullable(UInt8), `_cf_resp_bytes` Nullable(UInt64), "
        "`_cf_ua` LowCardinality(String) DEFAULT '', `_cf_sample_prob` Nullable(Float64), "
        "`_cf_ja4` LowCardinality(String) DEFAULT '', `_cf_tls_ciphers_sha` LowCardinality(String) DEFAULT '', "
        "`_cf_p_type` LowCardinality(String) DEFAULT '', `_cf_asn` Nullable(UInt32), "
        "`_cf_oip` LowCardinality(String) DEFAULT '', `_cf_ost` Nullable(UInt16)"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    db.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), "
        "country LowCardinality(String), client_ip String, url String, "
        "custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )


def _norm_dict_rows(rows: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in sorted(rows, key=lambda x: str(x.get(key) or "")):
        norm: dict[str, Any] = {}
        for k, v in r.items():
            if isinstance(v, float):
                norm[k] = round(v, 6)
            elif isinstance(v, str) and v.isdigit():
                norm[k] = int(v)
            else:
                norm[k] = v
        out.append(norm)
    return out


@pytest.mark.parametrize("analyzer", [0, 1])
def test_r47_ip_abuse_v2_native_ip_status_and_active_probe_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    all_dets = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
    ts_w = (_W_START_1H + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    ts_b = (_B_START + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    ip_v4 = "198.51.100.10"
    ip_cd = "198.51.100.11"
    ip_v6 = "2001:db8::42"

    v2_rows: list[str] = []
    v1_rows: list[str] = []

    def _add(
        ts: str,
        v2_ip: str | None,
        v1_ip: str,
        url: str,
        status: int | None,
        edge_sid: str = "",
        referer: str = "",
        cap: int = 32768,
    ) -> None:
        st_v2 = "NULL" if status is None else str(status)
        st_map = "" if status is None else f"'status', '{status}', "
        ip_v2 = "NULL" if v2_ip is None else f"toIPv6('{v2_ip}')"
        cf = f"map({st_map}'edge_sid', '{edge_sid}', 'referer', '{referer}')"
        v2_rows.append(
            f"('{_SVC}', '{ts}', '{_B_VIS}', 'US', {ip_v2}, '{url}', 0, {cf}, {cap}, "
            f"{st_v2}, '{edge_sid}', '{referer}', NULL, NULL, NULL, NULL, NULL, NULL, '', NULL, '', '', '', NULL, '', NULL)"
        )
        v1_rows.append(f"('{_SVC}', '{ts}', '{_B_VIS}', 'visible', 'US', '{v1_ip}', '{url}', {cf}, {cap})")

    # ip_cd qualifies for content_discovery (25/25 = 100% 404s).
    for i in range(25):
        _add(ts_w, f"::ffff:{ip_cd}", ip_cd, f"/cd-missing/{i}", 404)
    # ip_v4 triggers credential_enumeration, session_harvesting, and orphaned_deep_crawl.
    for i in range(22):
        _add(ts_w, f"::ffff:{ip_v4}", ip_v4, f"/login/{i}", 401 if i % 2 == 0 else 403)
    for i in range(24):
        _add(ts_w, f"::ffff:{ip_v4}", ip_v4, "/s", 200, edge_sid=f"sid-{i}")
    for i in range(55):
        _add(ts_w, f"::ffff:{ip_v4}", ip_v4, f"/a/b/c/{i}", 200, referer="-")
    # NULL client_ip & NULL status edge cases.
    _add(ts_w, None, "", "/null-ip", 404)
    _add(ts_w, f"::ffff:{ip_v4}", ip_v4, "/null-status", None)
    # Pure IPv6 qualifies for session_harvesting ONLY (15 404s -> probe must report c_cd=0, c_ce=0).
    for i in range(22):
        _add(ts_w, ip_v6, ip_v6, f"/v6/{i}", 404 if i < 15 else 200, edge_sid=f"v6-sid-{i}")
    # Baseline rows.
    for i in range(5):
        _add(ts_b, f"::ffff:{ip_cd}", ip_cd, f"/old404/{i}", 404)
        _add(ts_b, f"::ffff:{ip_v4}", ip_v4, f"/login/old/{i}", 403)
        _add(ts_b, f"::ffff:{ip_v4}", ip_v4, "/old-s", 200, edge_sid=f"old-sid-{i}")
        _add(ts_b, f"::ffff:{ip_v4}", ip_v4, f"/a/b/old/{i}", 200, referer="-")

    with chdb_session.Session(path=str(tmp_path / f"r47_ia_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pair(db)
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))
        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))

        base_params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": _B_START,
            "window_start": _W_START_1H,
            "window_end": _NOW,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
            "auth_regex": _AUTH_REGEX,
        }

        cands = {"ip": [ip_v4, ip_cd, ip_v6], "active": sorted(all_dets)}
        p_v2: dict[str, Any] = {}
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        sql_v2, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            baseline_hours=2.0,
            candidates=cands,
            candidate_params=p_v2,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        assert "replaceRegexpOne" not in sql_v2.split("FROM (", 1)[1]
        assert "ifNull(toString(`_cf_status`), '')" not in sql_v2
        assert "assumeNotNull(client_ip) AS _ip_raw" in sql_v2
        assert "isNotNull(client_ip)" in sql_v2
        assert "status = 404" in sql_v2 and "status IN (401, 403)" in sql_v2
        rows_v2 = _run(db, sql_v2, {**base_params, **p_v2}, analyzer=analyzer)

        p_v1: dict[str, Any] = {}
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        sql_v1, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            baseline_hours=2.0,
            candidates=cands,
            candidate_params=p_v1,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        rows_v1 = _run(db, sql_v1, {**base_params, **p_v1}, analyzer=analyzer)
        assert _norm_dict_rows(rows_v2, "ip") == _norm_dict_rows(rows_v1, "ip")
        assert {r["ip"] for r in rows_v2} == {ip_v4, ip_cd, ip_v6}

        # Baseline enrichment parity (v2 native vs v1).
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        b_v2_spec = batches._build_ip_abuse_baseline(
            all_dets, rows_v2, filter_clause="", baseline_hours=2.0, baseline_start=_B_START, window_start=_W_START_1H
        )
        assert b_v2_spec is not None
        assert "ifNull(toString(`_cf_status`), '')" not in b_v2_spec[0]
        assert "assumeNotNull(client_ip) AS _ip_raw" in b_v2_spec[0]
        b_v2_rows = _run(db, b_v2_spec[0], {**base_params, **b_v2_spec[1]}, analyzer=analyzer)

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        b_v1_spec = batches._build_ip_abuse_baseline(
            all_dets, rows_v1, filter_clause="", baseline_hours=2.0, baseline_start=_B_START, window_start=_W_START_1H
        )
        assert b_v1_spec is not None
        b_v1_rows = _run(db, b_v1_spec[0], {**base_params, **b_v1_spec[1]}, analyzer=analyzer)
        assert _norm_dict_rows(b_v2_rows, "ip") == _norm_dict_rows(b_v1_rows, "ip")
        by_b_ip = {r["ip"]: r for r in b_v2_rows}
        assert int(by_b_ip[ip_cd]["cd_b_404"]) == 5
        assert int(by_b_ip[ip_v4]["ce_b_denied"]) == 5

        # Active status probe on sampled 24h window: ip_v6 has 15 404s (<20) -> c_cd=0, c_ce=0;
        # including ip_v4 (25 404s, 22 denied) -> c_cd=1, c_ce=1.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        probe_miss = batches._build_ip_abuse_active_probe(
            {"content_discovery", "credential_enumeration"}, [ip_v6], filter_clause=""
        )
        assert probe_miss is not None
        miss_rows = _run(db, probe_miss[0], {**base_params, **probe_miss[1]}, analyzer=analyzer)
        assert len(miss_rows) == 1 and int(miss_rows[0]["c_cd"]) == 0 and int(miss_rows[0]["c_ce"]) == 0
        assert miss_rows[0]["cd_ips"] == [] and miss_rows[0]["ce_ips"] == []

        probe_hit = batches._build_ip_abuse_active_probe(
            {"content_discovery", "credential_enumeration"}, [ip_v4, ip_cd, ip_v6], filter_clause=""
        )
        assert probe_hit is not None
        hit_rows = _run(db, probe_hit[0], {**base_params, **probe_hit[1]}, analyzer=analyzer)
        assert len(hit_rows) == 1 and int(hit_rows[0]["c_cd"]) == 1 and int(hit_rows[0]["c_ce"]) == 1
        assert set(hit_rows[0]["cd_ips"]) == {ip_cd}
        assert set(hit_rows[0]["ce_ips"]) == {ip_v4}

        # Sampled 24h window with verified_det_ips narrows cd/ce to exact probe subsets while keeping sh/od open.
        p_vdet: dict[str, Any] = {}
        sql_vdet, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            baseline_hours=2.0,
            candidates={"ip": [ip_v4, ip_cd, ip_v6], "active": ["session_harvesting"]},
            candidate_params=p_vdet,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            verified_active={"content_discovery", "credential_enumeration", "session_harvesting"},
            verified_det_ips={
                "content_discovery": list(hit_rows[0]["cd_ips"]),
                "credential_enumeration": list(hit_rows[0]["ce_ips"]),
            },
        )
        assert "_in_c_cd" in sql_vdet and "_in_c_ce" in sql_vdet
        assert "if(" in sql_vdet and "multiSearchAnyCaseInsensitive(url, [" in sql_vdet
        vdet_rows = _run(db, sql_vdet, {**base_params, **p_vdet}, analyzer=analyzer)
        p_novdet: dict[str, Any] = {}
        sql_novdet, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            baseline_hours=2.0,
            candidates={"ip": [ip_v4, ip_cd, ip_v6], "active": ["session_harvesting"]},
            candidate_params=p_novdet,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            verified_active={"content_discovery", "credential_enumeration", "session_harvesting"},
        )
        novdet_rows = _run(db, sql_novdet, {**base_params, **p_novdet}, analyzer=analyzer)
        assert batches._extract_ip_abuse(vdet_rows, all_dets, window_hours=24.0, baseline_hours=2.0) == (
            batches._extract_ip_abuse(novdet_rows, all_dets, window_hours=24.0, baseline_hours=2.0)
        )
        vdet_by_ip = {r["ip"]: r for r in vdet_rows}
        novdet_by_ip = {r["ip"]: r for r in novdet_rows}
        assert set(vdet_by_ip) == set(novdet_by_ip)
        for ip_k in vdet_by_ip:
            if ip_k in hit_rows[0]["cd_ips"]:
                assert int(vdet_by_ip[ip_k]["cd_w_404"]) == int(novdet_by_ip[ip_k]["cd_w_404"])
            else:
                assert int(vdet_by_ip[ip_k]["cd_w_404"]) == 0
            if ip_k in hit_rows[0]["ce_ips"]:
                for col in ("ce_w_denied", "ce_w_attempts", "ce_w_paths"):
                    assert int(vdet_by_ip[ip_k][col]) == int(novdet_by_ip[ip_k][col])
            else:
                assert int(vdet_by_ip[ip_k]["ce_w_denied"]) == 0
            for col in ("sh_w_sessions", "sh_w_reqs"):
                assert int(vdet_by_ip[ip_k][col]) == int(novdet_by_ip[ip_k][col])
        assert int(vdet_by_ip[ip_v4]["cd_w_total"]) == 0 and int(novdet_by_ip[ip_v4]["cd_w_total"]) > 0

        # Verified narrowed active set on 24h window activates lowcard PREWHERE + row filter.
        p_narrow: dict[str, Any] = {}
        sql_narrow, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            baseline_hours=2.0,
            candidates={"ip": [ip_v6], "active": ["session_harvesting"]},
            candidate_params=p_narrow,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            verified_active={"session_harvesting"},
        )
        pre_part = sql_narrow.split(" PREWHERE ", 1)[1].split(") SELECT ", 1)[0]
        assert "`_cf_edge_sid` != ''" in pre_part
        assert "status = 404" not in sql_narrow
        narrow_rows = _run(db, sql_narrow, {**base_params, **p_narrow}, analyzer=analyzer)
        assert {r["ip"] for r in narrow_rows} == {ip_v6}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("weighted", [False, True], ids=["unweighted", "weighted"])
@pytest.mark.parametrize("analyzer", [0, 1])
def test_r47_window_url_prewhere_and_is_mob_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, weighted: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    w_slice = (
        batches._pk_range_windows(batches.to_utc_epoch_s(_W_START_1H), batches.to_utc_epoch_s(_NOW), 2)[0][0] + 10
        if weighted
        else batches.to_utc_epoch_s(_W_START_1H) + 900
    )
    ts = datetime.fromtimestamp(w_slice, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.000")
    active = {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"}
    v2_rows: list[str] = []
    v1_rows: list[str] = []

    def _add(
        url: str,
        status: int | None,
        elapsed: int | None,
        ttl: float | None,
        hits: int | None,
        age: float | None,
        oretries: int | None,
        resp_bytes: int | None,
        ua: str,
    ) -> None:
        m_items = [f"'ua', '{ua}'"]
        if status is not None:
            m_items.append(f"'status', '{status}'")
        if elapsed is not None:
            m_items.append(f"'elapsed', '{elapsed}'")
        if ttl is not None:
            m_items.append(f"'ttl', '{ttl}'")
        if hits is not None:
            m_items.append(f"'hits', '{hits}'")
        if age is not None:
            m_items.append(f"'age', '{age}'")
        if oretries is not None:
            m_items.append(f"'oretries', '{oretries}'")
        if resp_bytes is not None:
            m_items.append(f"'resp_bytes', '{resp_bytes}'")
        cf = f"map({', '.join(m_items)})"
        v2_rows.append(
            f"('{_SVC}', '{ts}', '{_B_VIS}', 'US', NULL, '{url}', 0, {cf}, 0, "
            f"{'NULL' if status is None else status}, '', '', "
            f"{'NULL' if elapsed is None else elapsed}, {'NULL' if ttl is None else ttl}, "
            f"{'NULL' if hits is None else hits}, {'NULL' if age is None else age}, "
            f"{'NULL' if oretries is None else oretries}, {'NULL' if resp_bytes is None else resp_bytes}, "
            f"'{ua}', NULL, '', '', '', NULL, '', NULL)"
        )
        v1_rows.append(f"('{_SVC}', '{ts}', '{_B_VIS}', 'visible', 'US', '198.51.100.1', '{url}', {cf}, 0)")

    # Qualifying image URL: mixed mobile and desktop UAs.
    for i in range(6):
        _add("/hero.jpg", 200, None, None, None, None, None, 200_000, "Mozilla/5.0 iPhone" if i < 2 else "Desktop")
    # Non-image URL with mobile UA (must NOT hit image detector or inflate counts).
    for _ in range(5):
        _add("/page", 200, None, None, None, None, None, 500_000, "Android Mobile")
    # NULL-only dead row.
    _add("/dead", None, None, None, None, None, None, None, "iPhone")
    # TTL mismatch.
    for _ in range(10):
        _add("/ttl", 404, None, 3600.0, 0, 120.0, None, None, "Desktop")
    # Origin retries.
    for _ in range(5):
        _add("/ret", 502, None, None, None, None, 2, None, "Desktop")
    # Tail latency.
    for i in range(20):
        _add("/lat", 500, 1000 if i < 18 else 20_000, None, None, None, None, None, "Desktop")

    with chdb_session.Session(path=str(tmp_path / f"r47_wu_{int(use_v2)}_{int(weighted)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pair(db)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(v2_rows if use_v2 else v1_rows))
        sql, _ = batches._build_window_url(
            active,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_start=_W_START_1H,
            window_end=_NOW,
            row_sample_stride=2 if weighted else 1,
        )
        assert "is_mob" in sql
        assert "if(_is_img," not in sql
        assert "GROUP BY url HAVING (if(multiSearchAnyCaseInsensitive(url," in sql
        assert ("sum(n) AS img_cnt" if weighted else "count() AS img_cnt") in sql
        pres = [part.split(" WHERE ", 1)[0] for part in sql.split(" PREWHERE ")[1:]]
        if use_v2:
            assert any("isNotNull(`_cf_elapsed`)" in p for p in pres)
            assert any("`_cf_status` = 200" in p for p in pres)
        else:
            assert any("custom_fields['elapsed'] != ''" in p for p in pres)
            assert any("toInt32OrNull(custom_fields['status']) = 200" in p for p in pres)
        params = {"service_id": _SVC, "window_start": _W_START_1H, "window_end": _NOW}
        rows = _run(db, rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer)
        by_url = {r["url"]: r for r in rows}
        assert set(by_url) == {"/hero.jpg", "/ttl", "/ret", "/lat"}
        assert float(by_url["/hero.jpg"]["img_mob"]) == pytest.approx(2 / 6, rel=1e-6)


def test_r47_error_spikes_prewhere_new_probe_urls_and_fp_spread_24h(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    det = sql_queries.DETECTIONS["error_spikes"]
    raw_sql = sql_queries._base_sql(
        det,
        "error_spikes",
        baseline_hours=24.0,
        window_hours=1.0,
        baseline_start=_B_START,
        window_start=_W_START_1H,
        window_end=_NOW,
        table="request_facts_v2",
    )
    _, batch_fence = sql_queries.split_visible_fact_clauses("request", table="request_facts_v2")
    raw_pre, raw_where = raw_sql.split("base AS (", 1)[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in raw_pre and "high_scale_batch_publications" not in raw_pre
    assert batch_fence in raw_where

    small = sql_queries.apply_error_spikes_urls(raw_sql, "('/a', '/b')", 2)
    assert "err_w_urls" not in small
    assert f"event_timestamp < {{window_end:DateTime64(3)}} AND url IN ('/a', '/b') WHERE {batch_fence})" in small
    assert "WHERE url IN ('/a', '/b')" not in small

    with_rf = sql_queries.apply_error_spikes_urls(
        raw_sql.replace(
            " AND url IN (SELECT url FROM err_w_urls)",
            " AND (country = 'US') AND url IN (SELECT url FROM err_w_urls)",
        ),
        "('/a', '/b')",
        2,
    )
    assert f"AND url IN ('/a', '/b') WHERE {batch_fence} AND (country = 'US'))" in with_rf

    large = sql_queries.apply_error_spikes_urls(raw_sql, "JSONExtract({err_spike_url_0:String}, 'Array(String)')", 201)
    assert f"AND url IN JSONExtract({{err_spike_url_0:String}}, 'Array(String)') WHERE {batch_fence})" in large

    probe_det = sql_queries.DETECTIONS["new_probe_urls"]
    probe_sql = sql_queries._base_sql(
        probe_det,
        "new_probe_urls",
        baseline_hours=24.0,
        window_hours=1.0,
        baseline_start=_B_START,
        window_start=_W_START_1H,
        window_end=_NOW,
        table="request_facts_v2",
        has_url_is_probe=True,
    )
    assert (
        "PREWHERE service_id={service_id:String} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        "AND event_timestamp < {window_end:DateTime64(3)} "
        "AND url_is_probe = 1 AND url IN (SELECT url FROM probe_w_urls)" in probe_sql
    )

    probe_mixed = rollup.rollup_base_sql(
        probe_det,
        "new_probe_urls",
        "url_status",
        window_start=_W_START_1H,
        window_end=_NOW,
        table="request_facts_v2",
        has_url_is_probe=True,
    )
    assert "PREWHERE url_is_probe = 1 AND url IN (SELECT url FROM probe_w_urls)" in probe_mixed

    fp_24h = batches._build_fingerprint_spread_candidates(
        {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"},
        present={"ip", "ja4", "asn", "p_type", "tls_ciphers_sha"},
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
        row_sample_stride=100,
    )
    assert "ARRAY JOIN" not in fp_24h
    assert "GROUP BY GROUPING SETS ((_fp), (_cipher))" in fp_24h
    assert "* 4 AS fp_w_reqs" in fp_24h and "* 4 AS c_w_reqs" in fp_24h
    assert "toDateTime(" in fp_24h


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_r62_ip_abuse_per_detector_candidates_and_legacy_gate_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    all_dets = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
    ts_w = (_W_START_1H + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    ip_cd = "198.51.100.21"
    ip_ce = "198.51.100.22"
    ip_sh = "198.51.100.23"
    ip_od = "198.51.100.24"
    ip_od_leg = "198.51.100.25"

    v2_rows: list[str] = []
    v1_rows: list[str] = []

    def _add(ip: str, url: str, status: int, *, edge_sid: str = "", referer: str = "", cap: int = 32768) -> None:
        cf = f"map('status', '{status}', 'edge_sid', '{edge_sid}', 'referer', '{referer}')"
        v2_rows.append(
            f"('{_SVC}', '{ts_w}', '{_B_VIS}', 'US', toIPv6('::ffff:{ip}'), '{url}', 0, {cf}, {cap}, "
            f"{status}, '{edge_sid}', '{referer}', NULL, NULL, NULL, NULL, NULL, NULL, '', NULL, '', '', '', NULL, '', NULL)"
        )
        v1_rows.append(f"('{_SVC}', '{ts_w}', '{_B_VIS}', 'visible', 'US', '{ip}', '{url}', {cf}, {cap})")

    # ip_cd: only content_discovery (plus non-qualifying edge_sid/auth noise that per-det gating skips).
    for i in range(24):
        _add(ip_cd, f"/missing/{i}", 404, edge_sid="noise-sid")
    _add(ip_cd, "/login/noise", 200, edge_sid="noise-sid")
    # ip_ce: only credential_enumeration.
    for i in range(22):
        _add(ip_ce, f"/login/{i}", 401 if i % 2 == 0 else 403)
    for _ in range(5):
        _add(ip_ce, "/login/ok", 200)
    # ip_sh: only session_harvesting (plus empty-edge_sid noise that PREWHERE skips).
    for i in range(23):
        _add(ip_sh, f"/s/{i}", 200, edge_sid=f"sid-{i}")
    for _ in range(10):
        _add(ip_sh, "/static/noise", 200, edge_sid="")
    # ip_od: only orphaned_deep_crawl with modern capture_v1 != 0 (no legacy rows).
    for i in range(55):
        _add(ip_od, f"/a/b/c/{i % 12}", 200, referer="-", cap=32768)
    # ip_od_leg: 6 proven (/0..5) + 6 overlapping legacy (/4..9) -> union=10 passes candidates,
    # od_w_distinct=6 (<10), od_w_possible_distinct=6+6=12 (>=10) passes HAVING for legacy follow-up.
    for i in range(6):
        for _ in range(5):
            _add(ip_od_leg, f"/d/e/f/{i}", 200, referer="-", cap=32768)
    for i in range(4, 10):
        for _ in range(5):
            _add(ip_od_leg, f"/d/e/f/{i}", 200, referer="", cap=0)

    with chdb_session.Session(path=str(tmp_path / f"r62_ia_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pair(db)
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))
        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))

        base_params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": _B_START,
            "window_start": _W_START_1H,
            "window_end": _NOW,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
            "auth_regex": _AUTH_REGEX,
        }
        cand_sql = batches._build_ip_abuse_candidates(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        cand_rows = _run(db, cand_sql, base_params, analyzer=analyzer)
        parsed = batches._parse_ip_abuse_candidates(all_dets, cand_rows)
        assert parsed is not None
        assert set(parsed["c_cd"] or []) == {ip_cd}
        assert set(parsed["c_ce"] or []) == {ip_ce}
        assert set(parsed["c_sh"] or []) == {ip_sh}
        assert set(parsed["c_od"] or []) == {ip_od, ip_od_leg}

        p_gated: dict[str, Any] = {}
        sql_gated, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            baseline_hours=2.0,
            candidates=parsed,
            candidate_params=p_gated,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        # Per-detector PREWHERE preserves sh/od lowcard check and gates auth regex on ce_ips.
        pre_marker = " WHERE (if(" if use_v2 else " WHERE (client_ip != ''"
        pre_gated = sql_gated.split(" PREWHERE ", 1)[1].split(pre_marker, 1)[0]
        assert ("`_cf_edge_sid` != ''" if use_v2 else "custom_fields['edge_sid'] != ''") in pre_gated
        assert ("`_cf_referer` IN ('', '-')" if use_v2 else "custom_fields['referer'] IN ('', '-')") in pre_gated
        assert "if(" in sql_gated and "multiSearchAnyCaseInsensitive(url, [" in sql_gated
        assert "match(url, {auth_regex:String})" not in sql_gated
        assert "if(od_w_legacy_rows > 0," in sql_gated
        rows_gated = _run(db, sql_gated, {**base_params, **p_gated}, analyzer=analyzer)

        # Compare against un-gated collapsed candidate list (no per-detector keys).
        p_full: dict[str, Any] = {}
        sql_full, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            baseline_hours=2.0,
            candidates={"ip": list(parsed["ip"] or []), "active": list(parsed["active"] or [])},
            candidate_params=p_full,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        rows_full = _run(db, sql_full, {**base_params, **p_full}, analyzer=analyzer)

        ext_gated = batches._extract_ip_abuse(rows_gated, all_dets, window_hours=1.0, baseline_hours=2.0)
        ext_full = batches._extract_ip_abuse(rows_full, all_dets, window_hours=1.0, baseline_hours=2.0)
        assert ext_gated == ext_full
        assert [x[0] for x in ext_gated["content_discovery"]] == [ip_cd]
        assert [x[0] for x in ext_gated["credential_enumeration"]] == [ip_ce]
        assert [x[0] for x in ext_gated["session_harvesting"]] == [ip_sh]
        assert [x[0] for x in ext_gated["orphaned_deep_crawl"]] == [ip_od]
        # Modern ip_od has exact od_w_possible_distinct == od_w_distinct == 12.
        by_ip_gated = {r["ip"]: r for r in rows_gated}
        assert int(by_ip_gated[ip_od]["od_w_legacy_rows"]) == 0
        assert int(by_ip_gated[ip_od]["od_w_possible_distinct"]) == int(by_ip_gated[ip_od]["od_w_distinct"]) == 12
        # Overlapping legacy ip_od_leg passes HAVING with upper bound 12 (6 + 6), so legacy follow-up can resolve it.
        assert ip_od_leg in by_ip_gated
        assert int(by_ip_gated[ip_od_leg]["od_w_distinct"]) == 6
        assert int(by_ip_gated[ip_od_leg]["od_w_legacy_rows"]) == 30
        assert int(by_ip_gated[ip_od_leg]["od_w_possible_distinct"]) == 12

        # Sampled window (w_stride > 1) must NOT narrow detectors to per-detector subsets.
        p_samp: dict[str, Any] = {}
        sql_samp, _ = batches._build_ip_abuse(
            all_dets,
            present=set(),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            baseline_hours=2.0,
            candidates=parsed,
            candidate_params=p_samp,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
        )
        assert "_in_c_cd" not in sql_samp and "_in_c_ce" not in sql_samp


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1])
def test_r67_split_batch_fence_error_spikes_and_low_and_slow_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    b_hidden = "22222222-2222-2222-2222-222222222222"
    w_ts = (_W_START_1H + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    b_ts = (_B_START + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    params: dict[str, Any] = {
        "service_id": _SVC,
        "baseline_start": _B_START,
        "window_start": _W_START_1H,
        "window_end": _NOW,
    }

    def _row(ts: str, batch_id: str, pub: str, url: str, status: int, ip: str) -> str:
        cf = f"map('status', '{status}')"
        if use_v2:
            return (
                f"('{_SVC}', '{ts}', '{batch_id}', 'US', toIPv6('{ip}'), '{url}', 1, {cf}, 0, "
                f"{status}, '', '', NULL, NULL, NULL, NULL, NULL, NULL, '', NULL, '', '', '', NULL, '', NULL)"
            )
        return f"('{_SVC}', '{ts}', '{batch_id}', '{pub}', 'US', '{ip}', '{url}', {cf}, 0)"

    rows = [
        *(_row(b_ts, _B_VIS, "visible", "/api/err", 200, "198.51.100.1") for _ in range(10)),
        *(_row(w_ts, _B_VIS, "visible", "/api/err", 500, "198.51.100.1") for _ in range(4)),
        *(_row(w_ts, b_hidden, "visible", "/api/hidden", 500, "198.51.100.2") for _ in range(10)),
        *(_row(w_ts, _B_VIS, "visible", "/api/ok", 200, "198.51.100.3") for _ in range(5)),
    ]
    for i in range(6):
        ls_ts = (_W_START_1H + timedelta(minutes=i * 5)).strftime("%Y-%m-%d %H:%M:%S.000")
        rows.append(_row(ls_ts, _B_VIS, "visible", f"/admin/p{i}", 404, "198.51.100.10"))
        rows.append(_row(ls_ts, b_hidden, "visible", f"/admin/h{i}", 404, "198.51.100.20"))

    with chdb_session.Session(path=str(tmp_path / f"r67_es_ls_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pair(db)
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{_SVC}', 'request', 1, '{b_hidden}', 'pending', 1)"
        )
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))

        es_raw = sql_queries._base_sql(
            sql_queries.DETECTIONS["error_spikes"],
            "error_spikes",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            table=table,
        )
        es_base_pre, es_base_where = es_raw.split("base AS (", 1)[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in es_base_pre and "high_scale_batch_publications" not in es_base_pre
        assert "batch_id" in es_base_where

        es_win_sql = sql_queries.error_spikes_window_sql(table=table)
        es_win_rows = _run(db, es_win_sql, params, analyzer=analyzer)
        assert [r["url"] for r in es_win_rows] == ["/api/err"]

        es_small = sql_queries.apply_error_spikes_urls(es_raw, "('/api/err')", 1)
        es_large = sql_queries.apply_error_spikes_urls(es_raw, "('/api/err')", 201)
        es_ref_rows = _run(db, es_raw, params, analyzer=analyzer)
        assert es_ref_rows == _run(db, es_small, params, analyzer=analyzer)
        assert es_ref_rows == _run(db, es_large, params, analyzer=analyzer)
        assert [r["url"] for r in es_ref_rows] == ["/api/err"]

        ls_cand = sql_queries.low_and_slow_candidates_sql(table=table, has_url_is_probe=use_v2)
        ls_p2 = sql_queries.low_and_slow_sql(
            "client_ip IN (toIPv6('198.51.100.10'))" if use_v2 else "client_ip IN ('198.51.100.10')",
            table=table,
            has_url_is_probe=use_v2,
        )
        ls_fb = sql_queries._base_sql(
            sql_queries.DETECTIONS["low_and_slow"],
            "low_and_slow",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            table=table,
            has_url_is_probe=use_v2,
        )
        for q in (ls_cand, ls_p2, ls_fb):
            pre, where = q.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
            assert "batch_id" in where
        ls_cand_rows = _run(db, ls_cand, params, analyzer=analyzer)
        assert "198.51.100.10" in {r["ip"] for r in ls_cand_rows}
        assert "198.51.100.20" not in {r["ip"] for r in ls_cand_rows}
        assert _run(db, ls_p2, params, analyzer=analyzer) == _run(db, ls_fb, params, analyzer=analyzer)
        assert {r["ip"] for r in _run(db, ls_p2, params, analyzer=analyzer)} == {"198.51.100.10"}

        rfd_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["residential_fingerprint_dispersion"],
            "residential_fingerprint_dispersion",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=_B_START,
            window_start=_W_START_1H,
            window_end=_NOW,
            table=table,
        )
        rfd_pre, rfd_where = rfd_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in rfd_pre and "high_scale_batch_publications" not in rfd_pre
        assert "batch_id" in rfd_where
        assert _run(db, rfd_sql, params, analyzer=analyzer) == []
