"""R76 High-Scale sql_queries exact-parity tests (enable_analyzer=0 and 1, v1 and v2)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import evaluator, rollup, sql_queries

_SVC = "svc-r76"
_BVIS = "11111111-1111-4111-8111-111111111111"
_BPEND = "22222222-2222-4222-8222-222222222222"

pytestmark = pytest.mark.no_postgres


def _run_chdb(
    db: Any,
    sql: str,
    params: dict[str, Any] | None = None,
    *,
    analyzer: int,
) -> list[dict[str, Any]]:
    formatted = {
        k: (v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else v)
        for k, v in (params or {}).items()
    }
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSONEachRow", params=formatted)).strip()
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def _create_pubs(db: Any) -> None:
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id LowCardinality(String), domain LowCardinality(String), "
        "generation UInt64, batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id, manifest_version)"
    )
    db.query(
        f"INSERT INTO high_scale_batch_publications VALUES "
        f"('{_SVC}', 'request', 1, '{_BVIS}', 'visible', 1), "
        f"('{_SVC}', 'request', 1, '{_BPEND}', 'pending', 1)"
    )


def _create_facts_table(db: Any, *, use_v2: bool) -> str:
    if use_v2:
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
            "client_ip Nullable(IPv6), url_is_probe UInt8 DEFAULT 0, custom_fields Map(String, String), "
            "`_cf_ua` LowCardinality(String), `_cf_referer` String, `_cf_pop` LowCardinality(String), "
            "`_cf_edge` Nullable(UInt8), `_cf_ottfb` Nullable(Float64), `_cf_rid` String, "
            "`_cf_oip` String, `_cf_ost` Nullable(Int32), `_cf_status` Nullable(Int32), "
            "`_cf_resp_bytes` Nullable(Int64), `_cf_sample_prob` Nullable(Float64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        return "request_facts_v2"
    db.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), url String, country LowCardinality(String), "
        "client_ip String, custom_fields Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
    )
    return "request_facts"


def _norm_q_rows(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    by_q: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        q = str(row["_q"])
        decoded = json.loads(row["_r"]) if isinstance(row["_r"], str) else row["_r"]
        by_q.setdefault(q, []).append(decoded)
    return by_q


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("include_oip", [False, True], ids=["no_oip", "with_oip"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_fused_sbv_shield_two_phase_exact_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    use_v2: bool,
    include_oip: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    b_start = datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 30, 11, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)

    with chdb_session.Session(path=str(tmp_path / f"r76_sbv_{int(use_v2)}_{int(include_oip)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pubs(db)
        table = _create_facts_table(db, use_v2=use_v2)
        rows: list[str] = []

        def _add(
            ts: str,
            ua: str,
            pop: str = "SJC",
            *,
            edge: int | None = None,
            ottfb: int | None = None,
            rid: str = "",
            oip: str = "",
            ost: int | None = None,
            country: str = "US",
            bid: str = _BVIS,
        ) -> None:
            cf = (
                f"map('ua', '{ua}', 'pop', '{pop}', 'edge', '{'' if edge is None else edge}', "
                f"'rid', '{rid}', 'ottfb', '{'' if ottfb is None else ottfb}', "
                f"'oip', '{oip}', 'ost', '{'' if ost is None else ost}')"
            )
            if use_v2:
                rows.append(
                    f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', '{country}', toIPv6('192.0.2.1'), 0, {cf}, "
                    f"'{ua}', '', '{pop}', {'NULL' if edge is None else edge}, "
                    f"{'NULL' if ottfb is None else ottfb}, '{rid}', '{oip}', "
                    f"{'NULL' if ost is None else ost}, 200, 100, NULL)"
                )
            else:
                rows.append(f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', '{country}', '192.0.2.1', {cf})")

        # Chrome < 131 qualifying and surging (510 window vs 10 baseline)
        for _ in range(510):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/120.0.0.0")
        for _ in range(10):
            _add("2026-12-30 10:30:00.000", "Mozilla/5.0 Chrome/120.0.0.0")
        # Chrome < 131 with zero baseline (still surges!)
        for _ in range(505):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/118.0.0.0")
        # Chrome < 131 qualifying in window but NOT surging (baseline too high: 500 vs 2000/2*1*2.5 = 2500)
        for _ in range(500):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/115.0.0.0")
        for _ in range(2000):
            _add("2026-12-30 10:30:00.000", "Mozilla/5.0 Chrome/115.0.0.0")
        # Chrome < 131 below floor (499 window)
        for _ in range(499):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/110.0.0.0")
        # Chrome >= 131 excluded
        for _ in range(600):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/131.0.0.0")
        # Bot UA containing Chrome/120. excluded
        for _ in range(600):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/120.0.0.0 Googlebot/2.1")
            _add("2026-12-30 11:30:00.000", "Chrome/119.0 Spider/1.0")
        # Pending batch Chrome/112. excluded
        for _ in range(600):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/112.0.0.0", bid=_BPEND)
        # Filter-excluded Chrome/113.
        for _ in range(600):
            _add("2026-12-30 11:30:00.000", "Mozilla/5.0 Chrome/113.0.0.0", country="GB")
        # Double-Chrome UA where first match is non-qualifying 119, second is qualifying 120 (tests exact extract!)
        for _ in range(100):
            _add("2026-12-30 10:30:00.000", "Mozilla/5.0 Chrome/119.0 Chrome/120.0")

        # shield_path_degradation: SJC degrades, IAD healthy, DEN has no baseline, SEA < 5, ORD missing rid
        for _ in range(10):
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "SJC", edge=1, ottfb=500_000, rid="r1")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "SJC", edge=1, ottfb=100_000, rid="r1")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "IAD", edge=1, ottfb=120_000, rid="r2")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "IAD", edge=1, ottfb=100_000, rid="r2")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "DEN", edge=1, ottfb=500_000, rid="r3")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "ORD", edge=1, ottfb=500_000, rid="")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "ORD", edge=1, ottfb=100_000, rid="")
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "MIA", edge=0, ottfb=500_000, rid="r4")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "MIA", edge=0, ottfb=100_000, rid="r4")
        for _ in range(4):
            _add("2026-12-30 11:30:00.000", "Safari/605.1", "SEA", edge=1, ottfb=500_000, rid="r5")
            _add("2026-12-30 10:30:00.000", "Safari/605.1", "SEA", edge=1, ottfb=100_000, rid="r5")

        # origin_ip_failure: 198.51.100.1 fails 80%, .2/.3 fail 10%, .4 baseline-only, .5 pending
        for _ in range(8):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.1", ost=503)
        for _ in range(2):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.1", ost=200)
        for ok_oip in ("198.51.100.2", "198.51.100.3"):
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip=ok_oip, ost=502)
            for _ in range(9):
                _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip=ok_oip, ost=200)
        for _ in range(15):
            _add("2026-12-30 10:30:00.000", "curl/8.0", "LAX", oip="198.51.100.4", ost=503)
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.5", ost=503, bid=_BPEND)
            _add("2026-12-30 11:30:00.000", "curl/8.0", "LAX", oip="198.51.100.6", ost=None)

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))
        params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        legacy_sql = sql_queries.fused_sbv_and_shield_edge_only_sql(
            use_cf=use_v2,
            params=params,
            filter_clause="country = 'US'",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            table=table,
            include_oip=include_oip,
        )
        legacy_by_q = _norm_q_rows(_run_chdb(db, legacy_sql, params, analyzer=analyzer))

        p1_sql = sql_queries.fused_sbv_and_shield_edge_only_window_sql(
            use_cf=use_v2,
            params=params,
            filter_clause="country = 'US'",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            table=table,
            include_oip=include_oip,
        )
        assert "GROUPING SETS" not in p1_sql
        assert "quantileIf(" not in p1_sql
        p1_by_q = _norm_q_rows(_run_chdb(db, p1_sql, params, analyzer=analyzer))
        sbv_w = p1_by_q.get("_sbv_w", [])
        sp_w = p1_by_q.get("_sp_w", [])
        qual_cvs = sorted({str(r["cv"]) for r in sbv_w})
        qual_pops = sorted({str(r["pop"]) for r in sp_w})
        assert qual_cvs == ["115", "118", "120"]
        assert qual_pops == ["DEN", "IAD", "SJC"]

        b_params = dict(params)
        p2_sql = sql_queries.fused_sbv_and_shield_edge_only_baseline_sql(
            qual_cvs,
            qual_pops,
            use_cf=use_v2,
            params=b_params,
            filter_clause="country = 'US'",
            baseline_hours=2.0,
            baseline_start=b_start,
            window_start=w_start,
            table=table,
        )
        assert p2_sql is not None
        assert "GROUPING SETS" not in p2_sql
        assert "quantileIf(" not in p2_sql
        assert "oip" not in p2_sql and "ost" not in p2_sql
        assert "multiSearchAny(" in p2_sql
        assert "extract(" in p2_sql
        if use_v2:
            assert p2_sql.index("`_cf_edge` = 1 AND isNotNull(`_cf_ottfb`)") < p2_sql.index("`_cf_rid` != ''")
        p2_by_q = _norm_q_rows(_run_chdb(db, p2_sql, b_params, analyzer=analyzer))

        sbv_merged, sp_merged = evaluator._merge_sbv_sp_phases(
            sbv_w,
            sp_w,
            p2_by_q.get("_sbv_b", []),
            p2_by_q.get("_sp_b", []),
            baseline_hours=2.0,
            window_hours=1.0,
        )
        assert sbv_merged == legacy_by_q.get("stale_browser_version", [])
        assert sp_merged == legacy_by_q.get("shield_path_degradation", [])
        assert p1_by_q.get("origin_ip_failure", []) == legacy_by_q.get("origin_ip_failure", [])
        assert {r["label"] for r in sbv_merged} == {"Chrome 118", "Chrome 120"}
        assert {r["edge_pop"] for r in sp_merged} == {"SJC"}

        # Phase 2 branch pruning: skip ua when no CV qualifies; skip rid/pop when no POP qualifies; None when neither.
        ua_needle = "`_cf_ua`" if use_v2 else "custom_fields['ua']"
        rid_needle = "`_cf_rid`" if use_v2 else "custom_fields['rid']"
        oip_needle = "`_cf_oip`" if use_v2 else "custom_fields['oip']"
        ost_needle = "`_cf_ost`" if use_v2 else "custom_fields['ost']"
        sbv_only = sql_queries.fused_sbv_and_shield_edge_only_baseline_sql(
            ["120"], [], use_cf=use_v2, params=dict(params), baseline_hours=2.0, table=table
        )
        assert (
            sbv_only is not None
            and rid_needle not in sbv_only
            and "ottfb" not in sbv_only
            and oip_needle not in sbv_only
            and ost_needle not in sbv_only
        )
        sp_only = sql_queries.fused_sbv_and_shield_edge_only_baseline_sql(
            [], ["SJC"], use_cf=use_v2, params=dict(params), baseline_hours=2.0, table=table
        )
        assert (
            sp_only is not None and ua_needle not in sp_only and oip_needle not in sp_only and ost_needle not in sp_only
        )
        assert (
            sql_queries.fused_sbv_and_shield_edge_only_baseline_sql(
                [], [], use_cf=use_v2, params=dict(params), baseline_hours=2.0, table=table
            )
            is None
        )


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("phase", ["both", "window", "baseline"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_crawler_disparity_referrals_prequery_exact_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    use_v2: bool,
    phase: Literal["both", "window", "baseline"],
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    b_start = datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 30, 11, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)

    with chdb_session.Session(path=str(tmp_path / f"r76_cd_{int(use_v2)}_{phase}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pubs(db)
        table = _create_facts_table(db, use_v2=use_v2)

        def _row(ts: str, ip: str, ua: str, ref: str, *, bid: str = _BVIS) -> str:
            cf = f"map('ua', '{ua}', 'referer', '{ref}')"
            if use_v2:
                return (
                    f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', 'US', toIPv6('{ip}'), 0, {cf}, "
                    f"'{ua}', '{ref}', 'SJC', NULL, NULL, '', '', NULL, 200, 100, NULL)"
                )
            return f"('{_SVC}', '{ts}', '{bid}', 'visible', '/', 'US', '{ip}', {cf})"

        rows = [
            # Exact referer match in window and baseline
            _row("2026-12-30 11:10:00.000", "192.0.2.1", "Mozilla/5.0", "https://www.google.com/search?q=1"),
            _row("2026-12-30 10:10:00.000", "192.0.2.2", "Mozilla/5.0", "https://www.google.com/"),
            # -user override MATCHES google even though referer is non-matching
            _row("2026-12-30 11:15:00.000", "192.0.2.3", "Google-User/1.0", "https://unrelated.example/"),
            # -externalfetcher override MATCHES openai even with empty referer
            _row("2026-12-30 11:20:00.000", "192.0.2.4", "OpenAI-ExternalFetcher/1.0", ""),
            # -user override SUPPRESSES matching google.com referer!
            _row("2026-12-30 11:25:00.000", "192.0.2.5", "NotABot-User/1.0", "https://www.google.com/"),
            # -externalfetcher with empty extract prefix falls back to _ref_dom!
            _row("2026-12-30 11:30:00.000", "192.0.2.6", "-externalfetcher/1.0", "https://www.google.com/"),
            # Crawler UA excluded even with -user
            _row("2026-12-30 11:35:00.000", "192.0.2.7", "Google-User Googlebot/2.1", "https://www.google.com/"),
            # Pending batch excluded
            _row("2026-12-30 11:40:00.000", "192.0.2.8", "Mozilla/5.0", "https://www.google.com/", bid=_BPEND),
            # Noise row
            _row("2026-12-30 11:45:00.000", "192.0.2.9", "Mozilla/5.0", "https://other.example/"),
        ]
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))
        params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "cb": json.dumps(["google", "openai"]),
            "cc": json.dumps(["ggl", "pn"]),
            "cd": json.dumps(["", ""]),
            "cdne": json.dumps([]),
            "cb3": json.dumps(["google", "openai"]),
            "cc3": json.dumps(["ggl"]),
        }
        kw: dict[str, Any] = {
            "cand_bots_arr": "JSONExtract({cb:String}, 'Array(String)')",
            "cand_cons_arr": "JSONExtract({cc:String}, 'Array(String)')",
            "cand_doms_arr": "JSONExtract({cd:String}, 'Array(String)')",
            "cand_cons_ge3_arr": "JSONExtract({cc3:String}, 'Array(String)')",
            "cand_bots_ge3_arr": "JSONExtract({cb3:String}, 'Array(String)')",
            "use_cf": use_v2,
            "params": params,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "table": table,
            "phase": phase,
        }
        legacy_sql = sql_queries.crawler_disparity_referrals_sql(**kw)
        matches_sql = sql_queries.crawler_disparity_referral_matches_sql(**kw)
        assert "client_ip" not in matches_sql
        for arm in matches_sql.split(" UNION ALL "):
            arm_pre, arm_where = arm.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in arm_pre and "high_scale_batch_publications" not in arm_pre
            assert "batch_id" in arm_where

        match_rows = _run_chdb(db, matches_sql, params, analyzer=analyzer)
        match_refs = sorted({str(r["val"]) for r in match_rows if r.get("_k") == "ref"})
        match_uas = sorted({str(r["val"]) for r in match_rows if r.get("_k") == "ua"})
        assert "https://www.google.com/search?q=1" in match_refs or "https://www.google.com/" in match_refs
        if phase != "baseline":
            assert "Google-User/1.0" in match_uas
            assert "OpenAI-ExternalFetcher/1.0" in match_uas
            assert "NotABot-User/1.0" not in match_uas

        mref_sql = f"({', '.join(repr(x) for x in match_refs)})" if match_refs else None
        mua_sql = f"({', '.join(repr(x) for x in match_uas)})" if match_uas else None
        scoped_sql = sql_queries.crawler_disparity_referrals_sql(**kw, match_refs_sql=mref_sql, match_uas_sql=mua_sql)
        scoped_pre, scoped_where = scoped_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "client_ip" not in scoped_pre
        assert "batch_id" not in scoped_pre and "high_scale_batch_publications" not in scoped_pre
        assert "batch_id" in scoped_where

        legacy_rows = _run_chdb(db, legacy_sql, params, analyzer=analyzer)
        scoped_rows = _run_chdb(db, scoped_sql, params, analyzer=analyzer)
        assert scoped_rows == legacy_rows
        if phase != "baseline":
            by_bot = {r["bot_stem"]: (int(r["w_referrals"]), int(r["b_referrals"])) for r in scoped_rows}
            # google window: 192.0.2.1 (ref), 192.0.2.3 (Google-User), 192.0.2.6 (-externalfetcher fallback).
            # 192.0.2.5 suppressed by NotABot-User; .7 bot; .8 pending.
            assert by_bot["google"][0] == 3
            assert by_bot["openai"][0] == 1


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_error_spikes_phase1b_and_prewhere_exact_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    b_start = datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 30, 11, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)

    with chdb_session.Session(path=str(tmp_path / f"r76_es_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _create_pubs(db)
        table = _create_facts_table(db, use_v2=use_v2)

        def _row(ts: str, url: str, status: int, *, bid: str = _BVIS) -> str:
            cf = f"map('status', '{status}')"
            if use_v2:
                return (
                    f"('{_SVC}', '{ts}', '{bid}', 'visible', '{url}', 'US', toIPv6('192.0.2.1'), 0, {cf}, "
                    f"'', '', 'SJC', NULL, NULL, '', '', NULL, {status}, 100, NULL)"
                )
            return f"('{_SVC}', '{ts}', '{bid}', 'visible', '{url}', 'US', '192.0.2.1', {cf})"

        rows: list[str] = []
        # Healthy high-traffic URL: 100 reqs with 1 transient 502 (1% < 5%) -> dropped in Phase 1b
        for _ in range(99):
            rows.append(_row("2026-12-30 11:10:00.000", "/healthy", 200))
        rows.append(_row("2026-12-30 11:10:00.000", "/healthy", 502))
        # Borderline 3 reqs / 1 500 (33.3% >= 5%) -> KEPT
        rows.append(_row("2026-12-30 11:10:00.000", "/borderline", 500))
        rows.append(_row("2026-12-30 11:10:00.000", "/borderline", 200))
        rows.append(_row("2026-12-30 11:10:00.000", "/borderline", 200))
        # Exact 5%: 20 reqs / 1 500 -> KEPT
        for _ in range(19):
            rows.append(_row("2026-12-30 11:10:00.000", "/exact5", 200))
        rows.append(_row("2026-12-30 11:10:00.000", "/exact5", 500))
        # Below min_w (2 reqs / 2 500s) -> dropped
        rows.append(_row("2026-12-30 11:10:00.000", "/too_few", 500))
        rows.append(_row("2026-12-30 11:10:00.000", "/too_few", 500))
        # Empty URL with 3 reqs / 1 500 -> KEPT
        rows.append(_row("2026-12-30 11:10:00.000", "", 500))
        rows.append(_row("2026-12-30 11:10:00.000", "", 200))
        rows.append(_row("2026-12-30 11:10:00.000", "", 200))
        # Pending batch 500s excluded
        for _ in range(5):
            rows.append(_row("2026-12-30 11:10:00.000", "/pending_only", 500, bid=_BPEND))

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))
        params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        win_sql = sql_queries.error_spikes_window_sql(table=table, use_cf=use_v2, params=params)
        w_pre, w_where = win_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in w_pre and "high_scale_batch_publications" not in w_pre
        assert "batch_id" in w_where
        assert w_pre.index("service_id={service_id:String}") < w_pre.index("event_timestamp >=") < w_pre.index(">= 500")

        err_urls = sorted(str(r["url"]) for r in _run_chdb(db, win_sql, params, analyzer=analyzer))
        assert err_urls == ["", "/borderline", "/exact5", "/healthy", "/too_few"]

        err_in_sql = f"({', '.join(repr(u) for u in err_urls)})"
        qual_sql = sql_queries.error_spikes_window_qual_sql(err_in_sql, table=table, use_cf=use_v2, params=params)
        q_pre, q_where = qual_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in q_pre and "batch_id" in q_where
        assert f"url IN {err_in_sql}" in q_pre

        qual_urls = sorted(str(r["url"]) for r in _run_chdb(db, qual_sql, params, analyzer=analyzer))
        assert qual_urls == ["", "/borderline", "/exact5"]

        legacy_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["error_spikes"],
            "error_spikes",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            table=table,
        )
        qual_in_sql = f"({', '.join(repr(u) for u in qual_urls)})"
        p2_sql = sql_queries.apply_error_spikes_urls(legacy_sql, qual_in_sql, 500)
        p2_pre, p2_where = p2_sql.split("base AS (", 1)[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert f"url IN {qual_in_sql}" in p2_pre and "url IN" not in p2_where
        assert "batch_id" not in p2_pre and "batch_id" in p2_where

        assert _run_chdb(db, p2_sql, params, analyzer=analyzer) == _run_chdb(db, legacy_sql, params, analyzer=analyzer)

        # Verify large JSONExtract param chunks stay <= 60 KiB per field and remain in PREWHERE.
        big_urls = [f"/api/endpoint/{i:04d}/{'x' * 80}" for i in range(900)]
        big_params: dict[str, Any] = {}
        big_in = sql_queries._str_in_sql(big_urls, "es_big", big_params)
        assert len(big_params) >= 2
        for k, v in big_params.items():
            assert len(_parameter(v).encode("utf-8")) <= 61_440, f"{k} exceeded 60 KiB wire limit"
        big_sql = sql_queries.apply_error_spikes_urls(legacy_sql, big_in, len(big_urls))
        big_pre = big_sql.split("base AS (", 1)[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert f"url IN {big_in}" in big_pre
        assert _run_chdb(db, big_sql, {**params, **big_params}, analyzer=analyzer) == []

        # Verify rollup.py pushes url IN ... into PREWHERE of settled, base, and repair.
        rm_sql = rollup.rollup_base_sql(
            sql_queries.DETECTIONS["error_spikes"],
            "error_spikes",
            "url_status",
            table=table,
            rollup_span=(b_start, w_start),
            window_rollup_span=(w_start, w_end),
            settled_hours=((int(b_start.timestamp()), 1),),
            unsettled_spans=((int((b_start + timedelta(hours=1)).timestamp()), int(w_start.timestamp())),),
            window_start=w_start,
            window_end=w_end,
            url_in_sql=qual_in_sql,
        )
        assert "err_w_urls" not in rm_sql
        for tbl in (rollup.SETTLED_ROLLUP_TABLE, rollup.ROLLUP_BASE_TABLE, rollup.ROLLUP_REPAIR_TABLE):
            seg = rm_sql.split(f"FROM {tbl}", 1)[1].split(" PREWHERE ", 1)[1]
            seg_pre = seg.split(" WHERE ", 1)[0] if " WHERE " in seg else seg
            assert f"AND url IN {qual_in_sql}" in seg_pre


def test_r76_prewhere_ordering_and_batch_fence_audit() -> None:
    w_start = datetime(2026, 12, 30, 11, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    b_start = datetime(2026, 12, 30, 9, 0, tzinfo=UTC)

    for table in ("request_facts", "request_facts_v2"):
        use_v2 = table == "request_facts_v2"
        probe_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["new_probe_urls"],
            "new_probe_urls",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            table=table,
            has_url_is_probe=use_v2,
        )
        base_pre, base_where = probe_sql.split("base AS (", 1)[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in base_pre and "batch_id" in base_where
        assert (
            base_pre.index("service_id={service_id:String}")
            < base_pre.index("event_timestamp >= {baseline_start:DateTime64(3)}")
            < base_pre.index("event_timestamp < {window_end:DateTime64(3)}")
            < base_pre.index("url IN (SELECT url FROM probe_w_urls)")
        )
        if use_v2:
            assert base_pre.index("event_timestamp < {window_end:DateTime64(3)}") < base_pre.index("url_is_probe = 1")

        for q in (
            sql_queries.new_probe_urls_window_sql(
                window_start=w_start, window_end=w_end, table=table, has_url_is_probe=use_v2
            ),
            sql_queries.new_probe_urls_prior_sql("('/.env')", table=table, has_url_is_probe=use_v2),
            sql_queries.crawler_disparity_candidates_sql(
                window_hours=1.0, window_start=w_start, window_end=w_end, table=table
            ),
            sql_queries.crawler_disparity_site_total_sql(
                window_hours=1.0, window_start=w_start, window_end=w_end, table=table
            ),
            sql_queries.orphaned_deep_crawl_window_sql(
                sql_queries.DETECTIONS["orphaned_deep_crawl"], window_start=w_start, window_end=w_end, table=table
            ),
            sql_queries.orphaned_deep_crawl_baseline_sql(
                sql_queries.DETECTIONS["orphaned_deep_crawl"],
                "client_ip IN ('192.0.2.1')",
                baseline_hours=2.0,
                baseline_start=b_start,
                window_start=w_start,
                table=table,
            ),
            sql_queries.ddos_detection_events_buckets_sql(table=table),
        ):
            pre, where = q.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
            assert "batch_id" in where or "high_scale_batch_publications" in where


def test_r76_evaluator_skips_baseline_when_sbv_sp_empty_and_short_circuits_error_spikes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    b_start = now - timedelta(hours=3)
    fields = frozenset({"timestamp", "url", "status", "ua", "pop", "edge", "ottfb", "rid", "oip", "ost"})
    mask = insight_capture_mask(fields)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    seen: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            seen.append(sql)
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start,
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": mask,
                        "window_mask": mask,
                    }
                ]
            if "/* insight:shield_has_rows */" in sql:
                return [{"has_shield": 0}]
            if "/* insight:error_spikes_window */" in sql:
                return [{"url": "/healthy"}]
            if "/* insight:error_spikes_window_qual */" in sql:
                return []
            return []

    svc = SimpleNamespace(service_id=_SVC, client=_Client())
    evaluator._evaluate(svc, 1.0, 2.0, None, now.isoformat(), False, "", {}, fields, bypass_history_cache=True)  # type: ignore[arg-type]
    assert any("/* insight:error_spikes_window_qual */" in q for q in seen)
    assert not any("/* insight:error_spikes */" in q for q in seen)
    assert not any("'_sbv_b'" in q or "'_sp_b'" in q for q in seen)
