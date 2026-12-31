from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from chdb import session as chdb_session

from backend.high_scale.insights import batches, evaluator
from backend.high_scale.insights.sql_queries import rewrite_materialized_cf
from backend.repositories.insights.shaping import AUTH_REGEX

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r45-gc"
_B_VIS = "11111111-1111-1111-1111-111111111111"
_B_PEND = "22222222-2222-2222-2222-222222222222"
_NOW = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
_W_START_1H = _NOW - timedelta(hours=1)
_W_START_24H = _NOW - timedelta(hours=24)
_PARAM_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*):[^}]+\}")


def _bind(params: dict[str, Any]) -> dict[str, str]:
    return {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}


def _run(
    db: Any,
    sql: str,
    params: dict[str, Any],
    *,
    analyzer: int,
    table: str,
    use_v2: bool,
) -> list[dict[str, Any]]:
    bound = _bind(params)
    rewritten = rewrite_materialized_cf(sql, bound, use_cf=use_v2, table=table)
    return json.loads(str(db.query(f"{rewritten} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]


def _seed(db: Any) -> None:
    db.query("SET session_timezone = 'UTC'")
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id LowCardinality(String), domain LowCardinality(String), generation UInt64, "
        "batch_id UUID, publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(
        f"INSERT INTO high_scale_batch_publications VALUES "
        f"('{_SVC}', 'request', 1, '{_B_VIS}', 'visible', 1), "
        f"('{_SVC}', 'request', 1, '{_B_PEND}', 'pending', 1)"
    )
    db.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "country LowCardinality(String), client_ip Nullable(IPv6), url String, "
        "custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0, "
        "`_cf_ja4` LowCardinality(String) DEFAULT '', `_cf_tls_ciphers_sha` LowCardinality(String) DEFAULT '', "
        "`_cf_p_type` LowCardinality(String) DEFAULT '', `_cf_asn` Nullable(UInt32), "
        "`_cf_metro` Nullable(UInt32), `_cf_status` Nullable(UInt16), "
        "`_cf_referer` LowCardinality(String) DEFAULT '', `_cf_edge_sid` String DEFAULT '', "
        "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32), "
        "`_cf_ploss` Nullable(Float64), `_cf_rtt_var` Nullable(UInt32), "
        "`_cf_retrans` Nullable(UInt64), `_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt64)"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    db.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
        "client_ip String, url String, custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )


def _insert_pair(
    db: Any,
    v2_rows: list[str],
    v1_rows: list[str],
) -> None:
    db.query(
        "INSERT INTO request_facts_v2 (service_id, event_timestamp, batch_id, country, client_ip, url, "
        "custom_fields, capture_v1, `_cf_ja4`, `_cf_tls_ciphers_sha`, `_cf_p_type`, `_cf_asn`, `_cf_metro`, "
        "`_cf_status`, `_cf_referer`, `_cf_edge_sid`, `_cf_req_header_bytes`, `_cf_conn_requests`, "
        "`_cf_ploss`, `_cf_rtt_var`, `_cf_retrans`, `_cf_tcp_rtt`, `_cf_delivery_rate`) VALUES " + ", ".join(v2_rows)
    )
    db.query(
        "INSERT INTO request_facts (service_id, event_timestamp, batch_id, publication_state, country, "
        "client_ip, url, custom_fields, capture_v1) VALUES " + ", ".join(v1_rows)
    )


def _base_params(w_start: datetime) -> dict[str, Any]:
    return {
        "service_id": _SVC,
        "window_start": w_start,
        "window_end": _NOW,
        "auth_regex": AUTH_REGEX,
    }


def _row_str(
    *,
    ts: datetime,
    bid: str,
    country: str,
    v2_ip: str | None,
    v1_ip: str,
    url: str,
    ja4: str = "",
    cipher: str = "",
    p_type: str = "",
    asn: int | None = None,
    metro: int | None = None,
    status: int | None = None,
    referer: str = "",
    edge_sid: str = "",
    req_hb: int | None = None,
    conn_reqs: int | None = None,
    ploss: float | None = None,
    rtt_var: int | None = None,
    retrans: int | None = None,
    tcp_rtt: int | None = None,
    delivery_rate: int | None = None,
) -> tuple[str, str]:
    ts_s = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    ip_v2_sql = "NULL" if v2_ip is None else f"toIPv6('{v2_ip}')"
    pub = "visible" if bid == _B_VIS else "pending"
    cf_items: dict[str, str] = {}
    for k, v in (
        ("ja4", ja4),
        ("tls_ciphers_sha", cipher),
        ("p_type", p_type),
        ("asn", "" if asn is None else str(asn)),
        ("metro", "" if metro is None else str(metro)),
        ("status", "" if status is None else str(status)),
        ("referer", referer),
        ("edge_sid", edge_sid),
        ("req_header_bytes", "" if req_hb is None else str(req_hb)),
        ("conn_requests", "" if conn_reqs is None else str(conn_reqs)),
        ("ploss", "" if ploss is None else str(ploss)),
        ("rtt_var", "" if rtt_var is None else str(rtt_var)),
        ("retrans", "" if retrans is None else str(retrans)),
        ("tcp_rtt", "" if tcp_rtt is None else str(tcp_rtt)),
        ("delivery_rate", "" if delivery_rate is None else str(delivery_rate)),
    ):
        if v != "":
            cf_items[k] = v

    def _lit(val: str) -> str:
        return "'" + val.replace("\\", "\\\\").replace("'", "\\'") + "'"

    cf_sql = "map(" + ", ".join(f"{_lit(k)}, {_lit(v)}" for k, v in cf_items.items()) + ")"

    def _opt(val: int | float | None) -> str:
        return "NULL" if val is None else str(val)

    v2 = (
        f"('{_SVC}', '{ts_s}', '{bid}', {_lit(country)}, {ip_v2_sql}, {_lit(url)}, map(), 0, "
        f"{_lit(ja4)}, {_lit(cipher)}, {_lit(p_type)}, {_opt(asn)}, {_opt(metro)}, {_opt(status)}, "
        f"{_lit(referer)}, {_lit(edge_sid)}, {_opt(req_hb)}, {_opt(conn_reqs)}, "
        f"{_opt(ploss)}, {_opt(rtt_var)}, {_opt(retrans)}, {_opt(tcp_rtt)}, {_opt(delivery_rate)})"
    )
    v1 = f"('{_SVC}', '{ts_s}', '{bid}', '{pub}', {_lit(country)}, {_lit(v1_ip)}, {_lit(url)}, {cf_sql}, 0)"
    return v2, v1


def test_ip_abuse_v2_helpers_use_direct_cf_columns() -> None:
    active = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
    low_v2 = batches._ip_abuse_lowcard_prewhere(active, is_v2=True)
    pre_v2 = batches._ip_abuse_materialized_prefilter(active, is_v2=True)
    assert "`_cf_edge_sid` != ''" in low_v2
    assert "`_cf_referer` IN ('', '-')" in low_v2
    assert "custom_fields[" not in low_v2
    assert "`_cf_edge_sid` != ''" in pre_v2
    assert "`_cf_referer` IN ('', '-')" in pre_v2
    assert "custom_fields[" not in pre_v2

    low_v1 = batches._ip_abuse_lowcard_prewhere(active, is_v2=False)
    pre_v1 = batches._ip_abuse_materialized_prefilter(active, is_v2=False)
    assert "custom_fields['edge_sid'] != ''" in low_v1
    assert "custom_fields['referer'] IN ('', '-')" in low_v1
    assert "custom_fields['edge_sid'] != ''" in pre_v1
    assert "custom_fields['referer'] IN ('', '-')" in pre_v1


def test_v2_candidate_sql_avoids_per_row_ip_and_int_formatting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    present = {"ip", "ja4", "asn", "p_type", "tls_ciphers_sha", "metro"}

    fp_sql = batches._build_fingerprint_spread_candidates(
        {"botnet_grouping", "residential_fingerprint_dispersion", "cipher_spread"},
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
        row_sample_stride=1,
    )
    assert "replaceRegexpOne" not in fp_sql
    assert "IPv6NumToString" not in fp_sql
    assert "assumeNotNull(client_ip)" in fp_sql
    assert "toInt64(`_cf_asn`)" not in fp_sql
    assert "GROUP BY GROUPING SETS ((_fp), (_cipher))" in fp_sql
    fp_pre = fp_sql.split("PREWHERE ", 1)[1].split(" WHERE (isNotNull(client_ip))", 1)[0]
    assert "custom_fields['ja4'] != '' OR custom_fields['tls_ciphers_sha'] != ''" in fp_pre

    fp_single = batches._build_fingerprint_spread_candidates(
        {"cipher_spread"},
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
        row_sample_stride=1,
    )
    assert (
        "custom_fields['tls_ciphers_sha'] != ''"
        in fp_single.split("PREWHERE ", 1)[1].split(" WHERE (isNotNull(client_ip))", 1)[0]
    )
    assert "assumeNotNull(client_ip)" in fp_single

    io_sql = batches._build_ip_outlier_candidates(
        {"request_size_anomaly", "connection_abuse"},
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
        row_sample_stride=20,
    )
    io_pre, io_rest = io_sql.split("PREWHERE ", 1)[1].split(") GROUP BY _ip_raw", 1)
    assert "isNotNull(`_cf_req_header_bytes`) OR isNotNull(`_cf_conn_requests`)" in io_pre
    assert "cityHash64(assumeNotNull(client_ip)) % 20 = 0" in io_pre
    assert "replaceRegexpOne" not in io_pre
    assert "toInt64(" not in io_sql
    assert "replaceRegexpOne(IPv6NumToString(_ip_raw)" in io_sql.split("FROM (", 1)[0]
    assert "GROUP BY _ip_raw" in io_sql and io_rest

    ia_sql = batches._build_ip_abuse_candidates(
        {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"},
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
        row_sample_stride=20,
    )
    assert "custom_fields[" not in ia_sql
    assert "`_cf_edge_sid` != ''" in ia_sql
    assert "`_cf_referer` IN ('', '-')" in ia_sql
    assert "cityHash64(assumeNotNull(client_ip)) % 20 = 0" in ia_sql
    assert "replaceRegexpOne(IPv6NumToString(_ip_raw)" in ia_sql.split("FROM (", 1)[0]

    nasn_sql = batches._build_network_asn_candidates(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=_W_START_24H,
        window_end=_NOW,
    )
    nasn_outer, nasn_inner = nasn_sql.split("FROM (", 1)
    assert "toString(" not in nasn_inner
    assert "toFloat64(" not in nasn_inner
    assert "ifNull(toString(asn), '')" in nasn_outer
    assert "ifNull(toString(metro), '')" in nasn_outer


@pytest.mark.parametrize("analyzer", [0, 1])
def test_v2_vs_v1_candidate_parity_across_all_changed_builders(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    v2_rows: list[str] = []
    v1_rows: list[str] = []
    ts = _W_START_1H + timedelta(minutes=15)

    # fingerprint_spread: 5 unique IPs (mix of IPv4-mapped, 0.0.0.0, ::, IPv6, plus duplicate ::ffff: / plain IPv4).
    fp_ips = [
        ("::ffff:198.51.100.1", "198.51.100.1", 1001, "residential"),
        ("198.51.100.1", "198.51.100.1", 1002, "residential"),
        ("0.0.0.0", "0.0.0.0", 1003, "residential"),
        ("::", "::", 1004, "residential"),
        ("2001:db8::1", "2001:db8::1", 1005, "hosting"),
        ("198.51.100.2", "198.51.100.2", 1006, "residential"),
    ]
    for v2_ip, v1_ip, asn, ptype in fp_ips:
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip=v2_ip,
            v1_ip=v1_ip,
            url="/fp",
            ja4="ja4-hit",
            cipher="ci-hit",
            p_type=ptype,
            asn=asn,
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    # fp-only and cipher-only rows (tests GROUPING SETS excludes empty-string bucket)
    for i in range(5):
        ip = f"192.0.2.{i + 1}"
        v2, v1 = _row_str(
            ts=ts, bid=_B_VIS, country="US", v2_ip=f"::ffff:{ip}", v1_ip=ip, url="/fp2", ja4="ja4-only", cipher=""
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
        v2, v1 = _row_str(
            ts=ts, bid=_B_VIS, country="US", v2_ip=f"::ffff:{ip}", v1_ip=ip, url="/ci2", ja4="", cipher="ci-only"
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    # NULL IP and pending batch must be excluded
    v2, v1 = _row_str(ts=ts, bid=_B_VIS, country="US", v2_ip=None, v1_ip="", url="/null", ja4="ja4-null", cipher="c-n")
    v2_rows.append(v2)
    v1_rows.append(v1)
    for i in range(6):
        ip = f"203.0.113.{i + 1}"
        v2, v1 = _row_str(ts=ts, bid=_B_PEND, country="US", v2_ip=ip, v1_ip=ip, url="/pend", ja4="ja4-p", cipher="ci-p")
        v2_rows.append(v2)
        v1_rows.append(v1)

    # ip_outlier: 198.51.100.10 coalesces ::ffff: and plain IPv4; 0.0.0.0, ::, 2001:db8::9 hit rs/ca; NULL/0 ignored.
    for v2_ip, v1_ip, req_hb, conn_r in [
        ("::ffff:198.51.100.10", "198.51.100.10", 500, 60),
        ("198.51.100.10", "198.51.100.10", 700, 20),
        ("198.51.100.10", "198.51.100.10", 900, 30),
        ("198.51.100.10", "198.51.100.10", None, 40),
        ("198.51.100.10", "198.51.100.10", 0, 50),
        ("0.0.0.0", "0.0.0.0", 300, None),
        ("0.0.0.0", "0.0.0.0", 400, None),
        ("0.0.0.0", "0.0.0.0", 500, None),
        ("::", "::", None, 55),
        ("::", "::", None, 65),
        ("::", "::", None, 75),
        ("::", "::", None, 85),
        ("::", "::", None, 95),
        ("2001:db8::9", "2001:db8::9", 100, 0),
        ("2001:db8::9", "2001:db8::9", 200, 0),
        ("2001:db8::9", "2001:db8::9", 300, 0),
    ]:
        v2, v1 = _row_str(
            ts=ts, bid=_B_VIS, country="US", v2_ip=v2_ip, v1_ip=v1_ip, url="/io", req_hb=req_hb, conn_reqs=conn_r
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    for _ in range(5):
        v2, v1 = _row_str(
            ts=ts, bid=_B_PEND, country="US", v2_ip="198.51.100.99", v1_ip="198.51.100.99", url="/p", req_hb=9999
        )
        v2_rows.append(v2)
        v1_rows.append(v1)

    # ip_abuse: content_discovery (20x 404 across 15+ urls), credential_enumeration, session_harvesting, orphaned_deep_crawl
    for i in range(20):
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip="::ffff:198.51.100.20" if i % 2 == 0 else "198.51.100.20",
            v1_ip="198.51.100.20",
            url=f"/missing/{i}",
            status=404,
            edge_sid=f"sid-{i}",
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    for i in range(20):
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip="2001:db8::21",
            v1_ip="2001:db8::21",
            url=f"/login/{i}",
            status=401,
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    for i in range(50):
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip="0.0.0.0",
            v1_ip="0.0.0.0",
            url=f"/a/b/c/{i % 12}",
            referer="-" if i % 2 == 0 else "",
        )
        v2_rows.append(v2)
        v1_rows.append(v1)

    # network_asn: include asn=0, metro=0, NULL asn/metro, high ploss/rtt/delivery_rate
    for i in range(55):
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip=f"10.0.0.{i + 1}",
            v1_ip=f"10.0.0.{i + 1}",
            url="/n1",
            asn=0,
            metro=0,
            ploss=0.05,
            rtt_var=25000,
            retrans=1,
            tcp_rtt=30000,
            delivery_rate=123456,
        )
        v2_rows.append(v2)
        v1_rows.append(v1)
    for i in range(25):
        v2, v1 = _row_str(
            ts=ts,
            bid=_B_VIS,
            country="US",
            v2_ip=f"10.0.1.{i + 1}",
            v1_ip=f"10.0.1.{i + 1}",
            url="/n2",
            asn=None,
            metro=501,
            delivery_rate=500000,
        )
        v2_rows.append(v2)
        v1_rows.append(v1)

    present = {"ip", "ja4", "asn", "p_type", "tls_ciphers_sha", "metro", "country", "tcp_rtt", "delivery_rate"}
    params = _base_params(_W_START_1H)

    with chdb_session.Session(path=str(tmp_path / f"gc_parity_{analyzer}")) as db:
        _seed(db)
        _insert_pair(db, v2_rows, v1_rows)

        # 1. fingerprint_spread dual + single branches
        for active in (
            {"botnet_grouping", "residential_fingerprint_dispersion", "cipher_spread"},
            {"botnet_grouping", "residential_fingerprint_dispersion"},
            {"cipher_spread"},
        ):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
            v2_sql = batches._build_fingerprint_spread_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
            v1_sql = batches._build_fingerprint_spread_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )
            got_v2 = {
                (r["kind"], r["k"]): (
                    int(r["w_ips"]),
                    int(r["w_reqs"]),
                    int(r.get("res_w_ips") or 0),
                    int(r.get("res_w_asns") or 0),
                    int(r.get("res_w_reqs") or 0),
                )
                for r in _run(db, v2_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True)
            }
            got_v1 = {
                (r["kind"], r["k"]): (
                    int(r["w_ips"]),
                    int(r["w_reqs"]),
                    int(r.get("res_w_ips") or 0),
                    int(r.get("res_w_asns") or 0),
                    int(r.get("res_w_reqs") or 0),
                )
                for r in _run(db, v1_sql, params, analyzer=analyzer, table="request_facts", use_v2=False)
            }
            assert got_v2 == got_v1 and got_v2

        # 2. ip_outlier dual + single branches
        for active in (
            {"request_size_anomaly", "connection_abuse"},
            {"request_size_anomaly"},
            {"connection_abuse"},
        ):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
            v2_sql = batches._build_ip_outlier_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
            v1_sql = batches._build_ip_outlier_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )

            def _norm_io(rows: list[dict[str, Any]]) -> dict[str, tuple[Any, ...]]:
                return {
                    str(r["k"]): (
                        int(r["rs_w_total"]) if "rs_w_total" in r else None,
                        float(r["max_bytes"]) if int(r.get("rs_w_total") or 0) > 0 else None,
                        round(float(r["avg_bytes"]), 6) if int(r.get("rs_w_total") or 0) > 0 else None,
                        int(r["ca_w_total"]) if "ca_w_total" in r else None,
                        float(r["max_reqs"]) if int(r.get("ca_w_total") or 0) > 0 else None,
                        round(float(r["avg_reqs"]), 6) if int(r.get("ca_w_total") or 0) > 0 else None,
                    )
                    for r in rows
                }

            io_v2 = _norm_io(_run(db, v2_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True))
            io_v1 = _norm_io(_run(db, v1_sql, params, analyzer=analyzer, table="request_facts", use_v2=False))
            assert io_v2 == io_v1 and io_v2

        # 3. ip_abuse all 4 detectors
        ia_active = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        ia_v2_sql = batches._build_ip_abuse_candidates(
            ia_active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        ia_v1_sql = batches._build_ip_abuse_candidates(
            ia_active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
        )
        ia_v2 = {
            r["k"]: (int(r["c_cd"]), int(r["c_ce"]), int(r["c_sh"]), int(r["c_od"]))
            for r in _run(db, ia_v2_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True)
        }
        ia_v1 = {
            r["k"]: (int(r["c_cd"]), int(r["c_ce"]), int(r["c_sh"]), int(r["c_od"]))
            for r in _run(db, ia_v1_sql, params, analyzer=analyzer, table="request_facts", use_v2=False)
        }
        assert (
            ia_v2
            == ia_v1
            == {
                "198.51.100.20": (1, 0, 1, 0),
                "2001:db8::21": (0, 1, 0, 0),
                "0.0.0.0": (0, 0, 0, 1),
            }
        )

        # 4. network_asn multi-branch + each single branch (verifies asn=0, metro=0, NULL handling)
        for active in (
            {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
            {"network_asn_health"},
            {"asn_metro_performance"},
            {"metro_delivery_degradation"},
        ):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
            n_v2_sql = batches._build_network_asn_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
            n_v1_sql = batches._build_network_asn_candidates(
                active, present=present, rollup_span=None, filter_clause="", window_hours=1.0
            )

            def _norm_nasn(rows: list[dict[str, Any]]) -> dict[tuple[str, str, str], tuple[Any, ...]]:
                return {
                    (str(r["kind"]), str(r["k"]), str(r["k2"])): (
                        int(r["w_total"]),
                        round(float(r["w_ploss"]), 6) if r.get("w_ploss") is not None else None,
                        round(float(r["w_jitter"]), 6) if r.get("w_jitter") is not None else None,
                        round(float(r["w_retrans"]), 6) if r.get("w_retrans") is not None else None,
                        round(float(r["amp_w_med"]), 6) if r.get("amp_w_med") is not None else None,
                        round(float(r["mdd_w_med"]), 6) if r.get("mdd_w_med") is not None else None,
                    )
                    for r in rows
                }

            nasn_v2 = _norm_nasn(_run(db, n_v2_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True))
            nasn_v1 = _norm_nasn(_run(db, n_v1_sql, params, analyzer=analyzer, table="request_facts", use_v2=False))
            assert nasn_v2 == nasn_v1 and nasn_v2


@pytest.mark.parametrize("analyzer", [0, 1])
def test_fused_ip_outlier_and_abuse_candidates_chdb_parity_and_evaluator_gate(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    w_start = _W_START_24H
    ts = _NOW - timedelta(minutes=10)
    # Pick an IP whose native IPv6 cityHash64 % 5 == 0 and one whose hash % 5 != 0.
    with chdb_session.Session(path=str(tmp_path / f"gc_fused_{analyzer}")) as db:
        _seed(db)

        def _pick_ip(want_zero: bool, start: int = 1) -> str:
            for i in range(start, 500):
                ip = f"198.51.100.{i}"
                h = int(str(db.query(f"SELECT cityHash64(assumeNotNull(toIPv6('{ip}'))) % 5", "TSV")).strip())
                if (h == 0) == want_zero:
                    return ip
            raise AssertionError("no matching IP")

        ip_both = _pick_ip(True, 1)
        ip_io_only = _pick_ip(True, int(ip_both.rsplit(".", 1)[1]) + 1)
        ip_ia_only = _pick_ip(True, int(ip_io_only.rsplit(".", 1)[1]) + 1)
        ip_drop = _pick_ip(False, 1)

        v2_rows: list[str] = []
        v1_rows: list[str] = []
        # Ensure timestamps fall inside a w_stride=4 5-min PK block.
        hit_ts = ts
        for cand_min in range(0, 60, 5):
            probe_ts = (_NOW - timedelta(minutes=cand_min + 5)).replace(second=0, microsecond=0)
            epoch = int(probe_ts.timestamp())
            if (epoch // 300) % 4 == 0:
                hit_ts = probe_ts + timedelta(seconds=10)
                break

        for i in range(20):
            v2, _ = _row_str(
                ts=hit_ts,
                bid=_B_VIS,
                country="US",
                v2_ip=ip_both,
                v1_ip=ip_both,
                url=f"/err/{i}",
                status=404,
                req_hb=400 + i,
                conn_reqs=60,
            )
            v2_rows.append(v2)
            v2, _ = _row_str(
                ts=hit_ts,
                bid=_B_VIS,
                country="US",
                v2_ip=ip_io_only,
                v1_ip=ip_io_only,
                url="/ok",
                status=200,
                req_hb=500,
                conn_reqs=70,
            )
            v2_rows.append(v2)
            v2, _ = _row_str(
                ts=hit_ts,
                bid=_B_VIS,
                country="US",
                v2_ip=ip_ia_only,
                v1_ip=ip_ia_only,
                url=f"/auth/login/{i}",
                status=401,
            )
            v2_rows.append(v2)
            v2, _ = _row_str(
                ts=hit_ts,
                bid=_B_VIS,
                country="US",
                v2_ip=ip_drop,
                v1_ip=ip_drop,
                url=f"/drop/{i}",
                status=404,
                req_hb=999,
                conn_reqs=99,
            )
            v2_rows.append(v2)
        v1_rows.append(_row_str(ts=hit_ts, bid=_B_VIS, country="US", v2_ip=ip_both, v1_ip=ip_both, url="/x")[1])
        _insert_pair(db, v2_rows, v1_rows)

        params = _base_params(w_start)
        io_active = {"request_size_anomaly", "connection_abuse"}
        ia_active = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
        sep_io = _run(
            db,
            batches._build_ip_outlier_candidates(
                io_active,
                present=set(),
                rollup_span=None,
                filter_clause="",
                window_hours=24.0,
                window_start=w_start,
                window_end=_NOW,
                row_sample_stride=5,
            ),
            params,
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        sep_ia = _run(
            db,
            batches._build_ip_abuse_candidates(
                ia_active,
                present=set(),
                rollup_span=None,
                filter_clause="",
                window_hours=24.0,
                window_start=w_start,
                window_end=_NOW,
                row_sample_stride=5,
            ),
            params,
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        fused_sql = batches._build_ip_outlier_and_abuse_candidates_fused(
            io_active,
            ia_active,
            filter_clause="",
            window_hours=24.0,
            window_start=w_start,
            window_end=_NOW,
            row_sample_stride=5,
        )
        fused_rows = _run(db, fused_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True)
        fused_io = [json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_ip_outlier_candidates"]
        fused_ia = [json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_ip_abuse_candidates"]

        assert {r["k"] for r in sep_io} == {ip_both, ip_io_only}
        assert {r["k"] for r in sep_ia} == {ip_both, ip_ia_only}
        assert sorted(fused_io, key=lambda r: r["k"]) == sorted(sep_io, key=lambda r: r["k"])
        assert sorted(fused_ia, key=lambda r: r["k"]) == sorted(sep_ia, key=lambda r: r["k"])


def test_evaluator_fuses_io_ia_only_when_v2_sampled_and_unstratified(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
    from tests.high_scale._ch_test_helpers import ALL_FIELDS

    b_start = _W_START_24H - timedelta(hours=168)
    first_req_h = (int(b_start.timestamp()) // 3600) * 3600
    last_full_h_end = (int(_NOW.timestamp()) // 3600) * 3600
    hour_counts = {h: 4_250_000 for h in range(first_req_h, last_full_h_end, 3600)}

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, _W_START_24H, _NOW))
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)

    class _FakeClient:
        def __init__(self, *, has_hour_counts: bool) -> None:
            self.has_hour_counts = has_hour_counts
            self.seen_sql: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            self.seen_sql.append(sql)
            if "/* insight:hour_requests */" in sql:
                return [{"hour": h, "requests": cnt} for h, cnt in hour_counts.items()] if self.has_hour_counts else []
            if "/* insight:history */" in sql:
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
                        "hours": list(hour_counts) if self.has_hour_counts else [],
                        "hour_rows": [10] * len(hour_counts) if self.has_hour_counts else [],
                        "hour_checksums": [str(h * 7) for h in hour_counts] if self.has_hour_counts else [],
                    }
                ]
            return []

    def _run_eval(est_rows: float, stride: int, *, has_hour_counts: bool) -> list[str]:
        client = _FakeClient(has_hour_counts=has_hour_counts)
        svc = type("Svc", (), {"service_id": _SVC, "client": client})()
        monkeypatch.setattr("backend.high_scale.network._hs_estimated_window_rows", lambda *a, **kw: est_rows)
        monkeypatch.setattr("backend.high_scale.network._network_row_count_stride", lambda _rows: stride)
        evaluator._INSIGHTS_CACHE.clear()
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
        evaluator._evaluate(svc, 24.0, 168.0, None, None, False, "", {}, frozenset(ALL_FIELDS))
        return [s for s in client.seen_sql if "/* insight:group_candidates */" in s]

    # Case 1: v2, row_sample_stride=5 (7.5M rows), w_stride=4 (24h), no hour counts -> unstratified -> FUSED
    gc_fused = _run_eval(7_500_000.0, 5, has_hour_counts=False)
    assert len(gc_fused) == 1
    assert "row_number() OVER (PARTITION BY _tag)" in gc_fused[0]
    assert "batch_ip_outlier_candidates" in gc_fused[0] and "batch_ip_abuse_candidates" in gc_fused[0]
    assert "GROUP BY _ip_raw HAVING _is_io OR _is_ia" in gc_fused[0]

    # Case 2: v2, row_sample_stride=1 (500k rows), 24h -> also FUSED (single window scan since R62)
    gc_exact = _run_eval(500_000.0, 1, has_hour_counts=False)
    assert len(gc_exact) == 1
    assert "row_number() OVER (PARTITION BY _tag)" in gc_exact[0]
    assert "batch_ip_outlier_candidates" in gc_exact[0] and "batch_ip_abuse_candidates" in gc_exact[0]

    # Case 3: v2, row_sample_stride=100 (125M rows), 24h WITH hour counts -> FUSED with per-branch masks
    gc_strat = _run_eval(125_000_000.0, 100, has_hour_counts=True)
    assert len(gc_strat) == 1
    assert "row_number() OVER (PARTITION BY _tag)" in gc_strat[0]
    assert "_in_io" in gc_strat[0] and "_in_ia" in gc_strat[0]
    assert "batch_ip_outlier_candidates" in gc_strat[0] and "batch_ip_abuse_candidates" in gc_strat[0]
    assert "GROUP BY _ip_raw HAVING _is_io OR _is_ia" in gc_strat[0]


@pytest.mark.parametrize("analyzer", [0, 1])
def test_fused_io_ia_with_window_sample_plan_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    w_start = (_NOW - timedelta(hours=24)).replace(minute=0, second=0, microsecond=0)
    w_end = _NOW.replace(minute=0, second=0, microsecond=0)
    # Pick one slice inside w_stride=4 blocks (ia_only) and one disjoint slice (io_only) plus one overlap.
    ia_windows = batches._pk_range_windows(
        batches.to_utc_epoch_s(w_start), batches.to_utc_epoch_s(w_end), batches._window_sample_stride(24.0)
    )
    ia_lo, ia_hi = ia_windows[0]
    io_disjoint_lo = ia_hi + 300
    io_disjoint_hi = io_disjoint_lo + 300
    io_overlap_lo = ia_lo
    io_overlap_hi = ia_lo + 300
    w_plan = (((io_overlap_lo, io_overlap_hi), (io_disjoint_lo, io_disjoint_hi)), 12.0)

    with chdb_session.Session(path=str(tmp_path / f"fused_io_ia_plan_{analyzer}")) as db:
        _seed(db)

        def _pick_ip(want_zero: bool, start: int = 1) -> str:
            for i in range(start, 500):
                ip = f"198.51.100.{i}"
                h = int(str(db.query(f"SELECT cityHash64(assumeNotNull(toIPv6('{ip}'))) % 5", "TSV")).strip())
                if (h == 0) == want_zero:
                    return ip
            raise AssertionError("no matching IP")

        ip_both = _pick_ip(True, 1)
        ip_io_only = _pick_ip(True, int(ip_both.rsplit(".", 1)[1]) + 1)
        ip_ia_only = _pick_ip(True, int(ip_io_only.rsplit(".", 1)[1]) + 1)
        ts_overlap = datetime.fromtimestamp(io_overlap_lo + 10, tz=UTC)
        ts_io_disjoint = datetime.fromtimestamp(io_disjoint_lo + 10, tz=UTC)
        ts_ia_only = datetime.fromtimestamp(ia_hi - 30, tz=UTC)

        v2_rows: list[str] = []
        for i in range(20):
            # In overlap slice: qualifies for both IO and IA.
            v2_rows.append(
                _row_str(
                    ts=ts_overlap,
                    bid=_B_VIS,
                    country="US",
                    v2_ip=ip_both,
                    v1_ip=ip_both,
                    url=f"/err/{i}",
                    status=404,
                    req_hb=400 + i,
                    conn_reqs=60,
                )[0]
            )
            # In disjoint IO slice: qualifies for IO ONLY (must NOT leak into IA).
            v2_rows.append(
                _row_str(
                    ts=ts_io_disjoint,
                    bid=_B_VIS,
                    country="US",
                    v2_ip=ip_io_only,
                    v1_ip=ip_io_only,
                    url=f"/io-err/{i}",
                    status=404,
                    req_hb=500 + i,
                    conn_reqs=70,
                )[0]
            )
            # In IA-only slice: qualifies for IA ONLY (must NOT leak into IO).
            v2_rows.append(
                _row_str(
                    ts=ts_ia_only,
                    bid=_B_VIS,
                    country="US",
                    v2_ip=ip_ia_only,
                    v1_ip=ip_ia_only,
                    url=f"/auth/login/{i}",
                    status=401,
                    req_hb=999,
                    conn_reqs=99,
                )[0]
            )
        # NULL client_ip & NULL status row must be ignored cleanly.
        v2_null, v1_dummy = _row_str(
            ts=ts_overlap,
            bid=_B_VIS,
            country="US",
            v2_ip=None,
            v1_ip="",
            url="/null",
            status=None,
        )
        v2_rows.append(v2_null)
        _insert_pair(db, v2_rows, [v1_dummy])

        params = _base_params(w_start)
        params["window_end"] = w_end
        io_active = {"request_size_anomaly", "connection_abuse"}
        ia_active = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}
        sep_io = _run(
            db,
            batches._build_ip_outlier_candidates(
                io_active,
                present=set(),
                rollup_span=None,
                filter_clause="",
                window_hours=24.0,
                window_start=w_start,
                window_end=w_end,
                row_sample_stride=5,
                window_sample_plan=w_plan,
            ),
            params,
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        sep_ia = _run(
            db,
            batches._build_ip_abuse_candidates(
                ia_active,
                present=set(),
                rollup_span=None,
                filter_clause="",
                window_hours=24.0,
                window_start=w_start,
                window_end=w_end,
                row_sample_stride=5,
            ),
            params,
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        fused_sql = batches._build_ip_outlier_and_abuse_candidates_fused(
            io_active,
            ia_active,
            filter_clause="",
            window_hours=24.0,
            window_start=w_start,
            window_end=w_end,
            row_sample_stride=5,
            window_sample_plan=w_plan,
        )
        assert "_in_io" in fused_sql and "_in_ia" in fused_sql
        fused_rows = _run(db, fused_sql, params, analyzer=analyzer, table="request_facts_v2", use_v2=True)
        fused_io = [json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_ip_outlier_candidates"]
        fused_ia = [json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_ip_abuse_candidates"]

        assert {r["k"] for r in sep_io} == {ip_both, ip_io_only}
        assert {r["k"] for r in sep_ia} == {ip_both, ip_ia_only}
        assert sorted(fused_io, key=lambda r: r["k"]) == sorted(sep_io, key=lambda r: r["k"])
        assert sorted(fused_ia, key=lambda r: r["k"]) == sorted(sep_ia, key=lambda r: r["k"])
