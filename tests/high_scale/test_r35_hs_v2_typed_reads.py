"""R35 HS v2 typed reads and group_fact_baseline single-pass fusion parity tests."""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import (
    PROMOTED_CF_KEYS,
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_STRING_CF_KEYS,
    REQUEST_FACTS_V2_TABLE,
)
from backend.core.clickhouse.params import _date_value
from backend.high_scale import query_service
from backend.high_scale import sessions as hs_sessions
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.insights import sql_queries

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_B_VIS = "11111111-1111-4111-8111-111111111111"
_B_PEND = "22222222-2222-4222-8222-222222222222"
_ALL_FIELDS = frozenset(
    {
        "oip",
        "ost",
        "rid",
        "prid",
        "pop",
        "ottfb",
        "edge",
        "ip",
        "ua",
        "chrome_version",
        "fastly_error",
        "url",
        "sec",
        "ja4",
        "asn",
        "p_type",
        "timestamp",
    }
)


def _ch_exec(db, sql: str, params: dict | None = None, *, analyzer: int | None = None) -> list[dict]:
    if analyzer is not None:
        db.query(f"SET enable_analyzer={analyzer}")
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
    raw = str(db.query(sql, "JSON", params=bound)).strip()
    return json.loads(raw)["data"] if raw else []


def _ch_read_count(db, sql: str, params: dict | None = None, *, analyzer: int) -> int:
    db.query(f"SET enable_analyzer={analyzer}")
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
    plan = str(db.query(f"EXPLAIN PLAN {sql}", "TabSeparated", params=bound))
    return plan.count("ReadFromMergeTree")


def _parse_mux_rows(rows: list[dict]) -> dict[str, list[dict]]:
    by_key: dict[str, list[dict]] = {}
    for row in rows:
        tag = str(row.get("_q") or "")
        decoded = json.loads(row["_r"]) if isinstance(row.get("_r"), str) else row["_r"]
        by_key.setdefault(tag, []).append(decoded)
    return by_key


def _norm_rows(rows: list[dict]) -> list[tuple]:
    out = []
    for r in rows:
        items = []
        for k, v in sorted(r.items()):
            if isinstance(v, float):
                items.append((k, round(v, 6)))
            elif isinstance(v, int) and not isinstance(v, bool):
                items.append((k, float(v)))
            else:
                items.append((k, v))
        out.append(tuple(items))
    return sorted(out)


@contextmanager
def _dual_schema_chdb(service_id: str = "svc-r35"):
    chdb_session = pytest.importorskip("chdb.session")
    # Stay inside the 30-day ClickHouse table TTL regardless of the calendar date.
    w_end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    w_start = w_end - timedelta(hours=1)
    b_start = w_start - timedelta(days=1)
    b_ts = (b_start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
    w_ts = (w_start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")

    rows: list[dict] = []
    eid = 0

    def _add(**kw):
        nonlocal eid
        eid += 1
        rows.append(
            {
                "event_id": str(uuid4()),
                "ts": kw.get("ts", w_ts),
                "batch_id": kw.get("batch_id", _B_VIS),
                "country": kw.get("country", "US"),
                "client_ip": kw.get("client_ip", f"198.51.100.{(eid % 200) + 1}"),
                "url": kw.get("url", "/index.html"),
                "cf": kw.get("cf", {}),
            }
        )

    # fastly_error_spike: err_spike surges (8w vs 0b), err_flat does not (6w vs 100b), err_low < 5 (3w)
    for i in range(8):
        _add(ts=w_ts, cf={"fastly_error": "H2_ERR", "sample_prob": "0.5" if i % 2 == 0 else ""})
    for _ in range(6):
        _add(ts=w_ts, cf={"fastly_error": "FLAT_ERR"})
    for _ in range(100):
        _add(ts=b_ts, cf={"fastly_error": "FLAT_ERR"})
    for _ in range(3):
        _add(ts=w_ts, cf={"fastly_error": "LOW_ERR"})
    # Overlap row: BOTH fastly_error and residential ja4
    for i in range(35):
        asn = str(1000 + (i % 7))
        _add(
            ts=w_ts,
            client_ip=f"203.0.113.{i + 1}",
            country="US" if i < 32 else "DE",
            cf={
                "ja4": "ja4_disp_a",
                "p_type": "residential",
                "asn": asn,
                "fastly_error": "OVERLAP_ERR" if i < 6 else "",
                "sample_prob": "0.25" if i % 5 == 0 else ("-1" if i == 1 else "1.0"),
            },
        )
    # Baseline rows for ja4_disp_a (2 ASNs -> expansion ratio 7/2 = 3.5)
    for i in range(4):
        _add(
            ts=b_ts,
            client_ip=f"192.0.2.{i + 1}",
            cf={"ja4": "ja4_disp_a", "p_type": "residential", "asn": str(1000 + (i % 2))},
        )
    # Second qualifying ja4 with different expansion ratio (6 ASNs / 1 = 6.0)
    for i in range(32):
        _add(
            ts=w_ts,
            client_ip=f"198.18.0.{i + 1}",
            cf={"ja4": "ja4_disp_b", "p_type": "proxy", "asn": str(2000 + (i % 6))},
        )
    # Hosting ja4 must be excluded
    for i in range(35):
        _add(
            ts=w_ts,
            client_ip=f"198.19.0.{i + 1}",
            cf={"ja4": "ja4_hosting", "p_type": "hosting", "asn": str(3000 + (i % 8))},
        )

    # stale_browser_version: Chrome/120 surges (520w vs 1b), Chrome/131 ignored, bot ignored
    for i in range(520):
        _add(
            ts=w_ts,
            country="US" if i < 510 else "CA",
            cf={
                "ua": "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36",
                "status": "200" if i < 10 else "404",
                "sample_prob": "0.5" if i % 10 == 0 else "",
            },
        )
    _add(ts=b_ts, cf={"ua": "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36"})
    for _ in range(520):
        _add(ts=w_ts, cf={"ua": "Mozilla/5.0 Chrome/131.0.0.0 Safari/537.36"})
        _add(ts=w_ts, cf={"ua": "Googlebot Chrome/110.0.0.0"})

    # shield_path_degradation (edge_only): SJC degrades (100ms w vs 20ms b), empty pop degrades (80ms vs 10ms),
    # IAD has b_p50=0 (NULL ratio in ORDER BY), FRA flat (20ms vs 20ms)
    for i in range(8):
        _add(
            ts=w_ts,
            cf={
                "edge": "1",
                "rid": f"r-sjc-w-{i}",
                "pop": "SJC",
                "ottfb": "100000",
                "oip": "10.0.0.1",
                "ost": "502",
                "status": "502",
            },
        )
        _add(
            ts=b_ts,
            cf={"edge": "1", "rid": f"r-sjc-b-{i}", "pop": "SJC", "ottfb": "20000"},
        )
        _add(
            ts=w_ts,
            cf={"edge": "1", "rid": f"r-emp-w-{i}", "pop": "", "ottfb": "80000"},
        )
        _add(
            ts=b_ts,
            cf={"edge": "1", "rid": f"r-emp-b-{i}", "pop": "", "ottfb": "10000"},
        )
        _add(
            ts=w_ts,
            cf={"edge": "1", "rid": f"r-iad-w-{i}", "pop": "IAD", "ottfb": "50000"},
        )
        _add(
            ts=b_ts,
            cf={"edge": "1", "rid": f"r-iad-b-{i}", "pop": "IAD", "ottfb": "0"},
        )
        _add(
            ts=w_ts,
            cf={"edge": "1", "rid": f"r-fra-w-{i}", "pop": "FRA", "ottfb": "20000"},
        )
        _add(
            ts=b_ts,
            cf={"edge": "1", "rid": f"r-fra-b-{i}", "pop": "FRA", "ottfb": "20000"},
        )
    # origin_ip_failure: 10.0.0.2 has 100% 5xx vs 10.0.0.1 8/12 (plus healthy 10.0.0.3)
    for i in range(12):
        _add(ts=w_ts, cf={"oip": "10.0.0.2", "ost": "503", "status": "503"})
        _add(ts=w_ts, cf={"oip": "10.0.0.3", "ost": "200", "status": "200"})
        _add(ts=w_ts, cf={"oip": "10.0.0.4", "ost": "200", "status": "200"})
    # Status=0 row and NULL status row for query_service filter test
    _add(ts=w_ts, url="/status-zero", cf={"status": "0"})
    _add(ts=w_ts, url="/status-null", cf={})
    # Pending batch row must be excluded by publication fence
    _add(
        ts=w_ts,
        batch_id=_B_PEND,
        cf={"fastly_error": "PEND_ERR", "status": "200", "oip": "10.9.9.9", "ost": "500"},
    )

    def _sql_str(s: str) -> str:
        return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

    def _typed_int(cf: dict, key: str) -> str:
        v = cf.get(key, "")
        return v if v.isdigit() else "NULL"

    def _typed_flt(cf: dict, key: str) -> str:
        v = cf.get(key, "")
        if not v:
            return "NULL"
        try:
            float(v)
            return v
        except ValueError:
            return "NULL"

    def _typed_bool(cf: dict, key: str) -> str:
        v = str(cf.get(key, "")).lower()
        if v in ("1", "true"):
            return "1"
        if v in ("0", "false"):
            return "0"
        return "NULL"

    db_name = f"r35_{uuid4().hex[:10]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        db.query("SET session_timezone='UTC'")
        try:
            for filename, table_name in (
                ("request_schema.sql", REQUEST_FACTS_TABLE),
                ("request_facts_v2_schema.sql", REQUEST_FACTS_V2_TABLE),
                ("publication_schema.sql", "high_scale_batch_publications"),
            ):
                ddl = prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False)
                for stmt in ddl.split(";"):
                    cleaned = "\n".join(ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")).strip()
                    if cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {table_name}"):
                        db.query(cleaned)
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                f"('{_B_VIS}', '{service_id}', 'request', 'g1', 'd1', {len(rows)}, {len(rows)}, 1, 'visible', 1, toDateTime64('{w_ts}', 3, 'UTC')), "
                f"('{_B_PEND}', '{service_id}', 'request', 'g1', 'd2', 1, 0, 0, 'pending', 1, toDateTime64('{w_ts}', 3, 'UTC'))"
            )
            v1_vals = []
            v2_vals = []
            for r in rows:
                cf = r["cf"]
                map_pairs = ", ".join(f"{_sql_str(k)}, {_sql_str(v)}" for k, v in cf.items() if v != "")
                pub = "visible" if r["batch_id"] == _B_VIS else "pending"
                v1_vals.append(
                    f"('{service_id}', '{r['event_id']}', toDateTime64('{r['ts']}', 3, 'UTC'), "
                    f"toDateTime64('{r['ts']}', 3, 'UTC'), '{r['batch_id']}', '{pub}', "
                    f"{_sql_str(r['country'])}, {_sql_str(r['client_ip'])}, {_sql_str(r['url'])}, map({map_pairs}))"
                )
                # Populate ONLY typed _cf_* columns and string _cf_* columns; leave custom_fields empty
                # so any accidental custom_fields fallback on v2 fails immediately!
                v2_vals.append(
                    f"('{service_id}', '{r['event_id']}', toDateTime64('{r['ts']}', 3, 'UTC'), "
                    f"toDateTime64('{r['ts']}', 3, 'UTC'), '{r['batch_id']}', "
                    f"{_sql_str(r['country'])}, toIPv6('{r['client_ip']}'), {_sql_str(r['url'])}, map(), "
                    f"{_typed_int(cf, 'status')}, {_typed_int(cf, 'ost')}, {_typed_int(cf, 'asn')}, "
                    f"{_typed_bool(cf, 'edge')}, {_typed_int(cf, 'ottfb')}, {_typed_flt(cf, 'sample_prob')}, "
                    f"{_sql_str(cf.get('fastly_error', ''))}, {_sql_str(cf.get('ja4', ''))}, "
                    f"{_sql_str(cf.get('p_type', ''))}, {_sql_str(cf.get('ua', ''))}, "
                    f"{_sql_str(cf.get('pop', ''))}, {_sql_str(cf.get('rid', ''))}, "
                    f"{_sql_str(cf.get('oip', ''))})"
                )
            db.query(
                "INSERT INTO request_facts (service_id, event_id, event_timestamp, ingest_timestamp, "
                "batch_id, publication_state, country, client_ip, url, custom_fields) VALUES " + ", ".join(v1_vals)
            )
            db.query(
                "INSERT INTO request_facts_v2 (service_id, event_id, event_timestamp, ingest_timestamp, "
                "batch_id, country, client_ip, url, custom_fields, "
                "`_cf_status`, `_cf_ost`, `_cf_asn`, `_cf_edge`, `_cf_ottfb`, `_cf_sample_prob`, "
                "`_cf_fastly_error`, `_cf_ja4`, `_cf_p_type`, `_cf_ua`, `_cf_pop`, `_cf_rid`, `_cf_oip`) VALUES "
                + ", ".join(v2_vals)
            )
            yield db, service_id, b_start, w_start, w_end
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_all_ctes_rewrite_typed_cf_keys_on_v2() -> None:
    typed_keys = set(PROMOTED_CF_KEYS) - set(REQUEST_FACTS_V2_STRING_CF_KEYS)
    pat = re.compile(r"custom_fields\['([^']+)'\]")
    for name in ("_SESSIONS_SLIM_INDEX_FAST_CTE", "_SESSIONS_INDEX_FAST_CTE", "_SESSIONS_FAST_CTE", "_SESSIONS_CTE"):
        rw = hs_sessions._rewrite_sessions_sql_for_table(getattr(hs_sessions, name), REQUEST_FACTS_V2_TABLE)
        leftover = sorted({m.group(1) for m in pat.finditer(rw) if m.group(1) in typed_keys})
        assert leftover == [], f"{name} retained typed custom_fields keys: {leftover}"
        assert "FROM request_facts " not in rw


def test_query_service_status_filter_uses_typed_cf_status_on_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    with _dual_schema_chdb() as (db, service_id, _b_start, w_start, w_end):
        seen_sql: list[str] = []

        class _Client:
            def execute(self, sql: str, params: dict | None = None, *, settings=None):
                del settings
                seen_sql.append(sql)
                return _ch_exec(db, sql, params)

        wm = ServingWatermark(
            service_id=service_id,
            domain="request",
            owner_epoch=1,
            coverage_start=w_start,
            coverage_end=w_end,
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )
        page_200 = query_service.query_request_facts(
            _Client(),
            service_id=service_id,
            start=w_start,
            end=w_end,
            cursor_secret=b"test-secret",
            watermark=wm,
            status="200",
        )
        assert len(page_200.rows) == 34
        assert "custom_fields['status']" not in seen_sql[-1]
        assert "`_cf_status` = {filter_status:UInt16}" in seen_sql[-1]

        page_404 = query_service.query_request_facts(
            _Client(),
            service_id=service_id,
            start=w_start,
            end=w_end,
            cursor_secret=b"test-secret",
            watermark=wm,
            status=" 404 ",
        )
        assert len(page_404.rows) == 500
        assert page_404.next_cursor is not None
        page_404_p2 = query_service.query_request_facts(
            _Client(),
            service_id=service_id,
            start=w_start,
            end=w_end,
            cursor_secret=b"test-secret",
            watermark=wm,
            status=" 404 ",
            cursor=page_404.next_cursor,
        )
        assert len(page_404_p2.rows) == 10
        assert page_404_p2.next_cursor is None

        page_zero = query_service.query_request_facts(
            _Client(),
            service_id=service_id,
            start=w_start,
            end=w_end,
            cursor_secret=b"test-secret",
            watermark=wm,
            status=0,
        )
        assert [r["url"] for r in page_zero.rows] == ["/status-zero"]

        for bad_status in ("0200", "abc", "-1", "70000"):
            page_bad = query_service.query_request_facts(
                _Client(),
                service_id=service_id,
                start=w_start,
                end=w_end,
                cursor_secret=b"test-secret",
                watermark=wm,
                status=bad_status,
            )
            assert page_bad.rows == ()
            assert "custom_fields['status']" not in seen_sql[-1]
            assert "AND 0 = 1" in seen_sql[-1]

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        seen_sql.clear()
        page_v1 = query_service.query_request_facts(
            _Client(),
            service_id=service_id,
            start=w_start,
            end=w_end,
            cursor_secret=b"test-secret",
            watermark=wm,
            status="200",
        )
        assert len(page_v1.rows) == 34
        assert "custom_fields['status'] = {filter_status:String}" in seen_sql[-1]


@pytest.mark.parametrize("table", [REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE])
@pytest.mark.parametrize("analyzer", [0, 1])
@pytest.mark.parametrize("weighted", [False, True])
@pytest.mark.parametrize("filter_clause", ["", "country = 'US'"])
def test_group_fact_baseline_fused_pairs_chdb_parity(
    table: str, analyzer: int, weighted: bool, filter_clause: str
) -> None:
    with _dual_schema_chdb() as (db, service_id, b_start, w_start, w_end):
        params = {
            "service_id": service_id,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "baseline_hours": 24.0,
            "window_hours": 1.0,
        }
        use_cf = table == REQUEST_FACTS_V2_TABLE
        constant_sw = not weighted

        def _apply_flt(raw: str) -> str:
            if not filter_clause:
                return raw
            return raw.replace(
                "AND event_timestamp < {window_end:DateTime64(3)}",
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND ({filter_clause})",
            )

        # Pair A: fastly_error_spike + residential_fingerprint_dispersion
        fe_sql = _apply_flt(
            sql_queries._base_sql(
                sql_queries._detection_for("fastly_error_spike", _ALL_FIELDS),
                "fastly_error_spike",
                use_cf=use_cf,
                params=params,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                weight_counts=weighted,
                constant_sample_weight=constant_sw,
                table=table,
            )
        )
        rfd_sql = _apply_flt(
            sql_queries._base_sql(
                sql_queries._detection_for("residential_fingerprint_dispersion", _ALL_FIELDS),
                "residential_fingerprint_dispersion",
                use_cf=use_cf,
                params=params,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                weight_counts=weighted,
                constant_sample_weight=constant_sw,
                table=table,
            )
        )
        fused_a = sql_queries.fused_fastly_error_and_rfd_sql(
            use_cf=use_cf,
            params=params,
            filter_clause=filter_clause,
            weight_counts=weighted,
            constant_sample_weight=constant_sw,
            table=table,
        )
        fused_a_pre, fused_a_where = fused_a.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in fused_a_pre and "high_scale_batch_publications" not in fused_a_pre
        assert "batch_id" in fused_a_where
        assert "uniqExactIf(" in fused_a
        assert "uniqCombinedIf(" not in fused_a
        assert _ch_read_count(db, fused_a, params, analyzer=analyzer) == 1
        fe_ref = _ch_exec(db, fe_sql, params, analyzer=analyzer)
        rfd_ref = _ch_exec(db, rfd_sql, params, analyzer=analyzer)
        fused_a_rows = _parse_mux_rows(_ch_exec(db, fused_a, params, analyzer=analyzer))
        assert fe_ref and rfd_ref
        assert _norm_rows(fused_a_rows.get("fastly_error_spike", [])) == _norm_rows(fe_ref)
        assert _norm_rows(fused_a_rows.get("residential_fingerprint_dispersion", [])) == _norm_rows(rfd_ref)

        # Pair B: stale_browser_version (include_ips=False) + shield_path_degradation (edge_only=True)
        sbv_sql = _apply_flt(
            sql_queries._base_sql(
                sql_queries._detection_for("stale_browser_version", _ALL_FIELDS),
                "stale_browser_version",
                use_cf=use_cf,
                params=params,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                weight_counts=weighted,
                constant_sample_weight=constant_sw,
                table=table,
                include_ips=False,
            )
        )
        sp_sql = _apply_flt(
            sql_queries._base_sql(
                sql_queries._detection_for("shield_path_degradation", _ALL_FIELDS),
                "shield_path_degradation",
                use_cf=use_cf,
                params=params,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                weight_counts=weighted,
                constant_sample_weight=constant_sw,
                table=table,
                edge_only=True,
            )
        )
        fused_b = sql_queries.fused_sbv_and_shield_edge_only_sql(
            use_cf=use_cf,
            params=params,
            filter_clause=filter_clause,
            baseline_hours=24.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            weight_counts=weighted,
            constant_sample_weight=constant_sw,
            table=table,
        )
        assert _ch_read_count(db, fused_b, params, analyzer=analyzer) == 1
        assert "by_ua AS (" in fused_b
        assert "groupArrayIf" not in fused_b
        sbv_ref = _ch_exec(db, sbv_sql, params, analyzer=analyzer)
        sp_ref = _ch_exec(db, sp_sql, params, analyzer=analyzer)
        fused_b_rows = _parse_mux_rows(_ch_exec(db, fused_b, params, analyzer=analyzer))
        assert sbv_ref and sp_ref
        assert _norm_rows(fused_b_rows.get("stale_browser_version", [])) == _norm_rows(sbv_ref)
        assert _norm_rows(fused_b_rows.get("shield_path_degradation", [])) == _norm_rows(sp_ref)

        # 3-way fusion: stale_browser_version + edge-only shield_path_degradation + origin_ip_failure == 1 scan
        oip_sql = _apply_flt(
            sql_queries._base_sql(
                sql_queries._detection_for("origin_ip_failure", _ALL_FIELDS),
                "origin_ip_failure",
                use_cf=use_cf,
                params=params,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                weight_counts=weighted,
                constant_sample_weight=constant_sw,
                table=table,
            )
        )
        oip_ref = _ch_exec(db, oip_sql, params, analyzer=analyzer)
        assert oip_ref
        fused_b3 = sql_queries.fused_sbv_and_shield_edge_only_sql(
            use_cf=use_cf,
            params=params,
            filter_clause=filter_clause,
            baseline_hours=24.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            weight_counts=weighted,
            constant_sample_weight=constant_sw,
            table=table,
            include_oip=True,
        )
        assert _ch_read_count(db, fused_b3, params, analyzer=analyzer) == 1
        assert "position(_raw_ua, 'Chrome/') > 0" in fused_b3
        assert "GROUPING SETS ((_ua), (_pop), (_oip))" in fused_b3
        if use_cf and table == "request_facts_v2":
            assert "`_cf_oip` != '' AND isNotNull(`_cf_ost`)" in oip_sql

        # Combined group_fact_baseline UNION ALL: Pair A + 3-way Pair B == 2 scans total
        combined = (
            "/* insight:group_fact_baseline */ "
            f"SELECT _q, _r FROM ({fused_a}) "
            f"UNION ALL SELECT _q, _r FROM ({fused_b3})"
        )
        assert _ch_read_count(db, combined, params, analyzer=analyzer) == 2
        combined_rows = _parse_mux_rows(_ch_exec(db, combined, params, analyzer=analyzer))
        assert _norm_rows(combined_rows.get("origin_ip_failure", [])) == _norm_rows(oip_ref)
        assert _norm_rows(combined_rows.get("fastly_error_spike", [])) == _norm_rows(fe_ref)
        assert _norm_rows(combined_rows.get("residential_fingerprint_dispersion", [])) == _norm_rows(rfd_ref)
        assert _norm_rows(combined_rows.get("stale_browser_version", [])) == _norm_rows(sbv_ref)
        assert _norm_rows(combined_rows.get("shield_path_degradation", [])) == _norm_rows(sp_ref)


def test_evaluator_emits_fused_group_fact_baseline_on_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale.capture import insight_capture_mask
    from backend.high_scale.insights import evaluator

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(evaluator, "_has_url_is_probe", lambda *_a, **_kw: True)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(_ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    with _dual_schema_chdb() as (db, service_id, b_start, w_start, w_end):
        monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, w_end))
        all_cap = (1 << 32) - 1
        gfb_sqls: list[tuple[str, int]] = []

        class _RealChdb:
            def _has_materialized_cf_columns(self) -> bool:
                return True

            def execute(self, sql: str, params: dict | None = None, *, settings=None):
                del settings
                if "/* insight:history */" in sql:
                    return [
                        {
                            "earliest": b_start - timedelta(hours=2),
                            "window_total": 1000,
                            "min_sample_prob": 1.0,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": all_cap,
                            "window_captured": all_cap,
                            "insight_mask": insight_capture_mask(_ALL_FIELDS),
                            "window_mask": insight_capture_mask(_ALL_FIELDS),
                            "hours": [],
                            "hour_rows": [],
                            "hour_checksums": [],
                        }
                    ]
                if "/* insight:fields */" in sql:
                    return [{"fields": sorted(_ALL_FIELDS)}]
                if "/* insight:shield_has_rows */" in sql:
                    return [{"has_shield": 0}]
                if "/* insight:low_and_slow_candidates */" in sql:
                    return []
                if "/* insight:stale_browser_version_ips */" in sql:
                    return [{"cv": "120", "w_ips": 77}]
                if "/* insight:group_fact_baseline */" in sql:
                    gfb_sqls.append((sql, _ch_read_count(db, sql, params, analyzer=1)))
                    return _ch_exec(db, sql, params, analyzer=1)
                if "/* insight:fused_sbv_and_shield_baseline */" in sql:
                    return _ch_exec(db, sql, params, analyzer=1)
                return []

        payload, _ = evaluator._evaluate(
            SimpleNamespace(service_id=service_id, client=_RealChdb()),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            w_end.isoformat(),
            False,
            "",
            {},
            _ALL_FIELDS,
            bypass_history_cache=True,
        )
        assert len(gfb_sqls) == 1
        gfb_sql, read_count = gfb_sqls[0]
        assert read_count == 4, f"expected 4 ReadFromMergeTree scans, got {read_count}: {gfb_sql}"
        assert "GROUPING SETS" not in gfb_sql
        assert "'_sbv_w'" in gfb_sql and "'_sp_w'" in gfb_sql and "'origin_ip_failure'" in gfb_sql
        cards = {c["id"]: c for c in payload["insights"]}
        assert cards["fastly_error_spike"]["items"]
        assert cards["stale_browser_version"]["items"]
        assert cards["stale_browser_version"]["items"][0]["baseline_val"] == 77
        assert cards["shield_path_degradation"]["items"]
        assert cards["origin_ip_failure"]["items"]

        # When residential_fingerprint_dispersion is standalone (not batched), Pair A also fuses (still 3 scans).
        gfb_sqls.clear()
        monkeypatch.setattr(evaluator, "plan_execution", lambda eligible, _present: ([], eligible))
        payload_standalone, _ = evaluator._evaluate(
            SimpleNamespace(service_id=service_id, client=_RealChdb()),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            w_end.isoformat(),
            False,
            "",
            {},
            _ALL_FIELDS,
            bypass_history_cache=True,
        )
        assert len(gfb_sqls) == 1
        gfb_sql_s, read_count_s = gfb_sqls[0]
        assert read_count_s == 4, f"expected 4 ReadFromMergeTree scans, got {read_count_s}: {gfb_sql_s}"
        assert "GROUPING SETS ((_fe_k), (_rfd_k))" in gfb_sql_s
        assert "'_sbv_w'" in gfb_sql_s and "'_sp_w'" in gfb_sql_s and "'origin_ip_failure'" in gfb_sql_s
        cards_s = {c["id"]: c for c in payload_standalone["insights"]}
        assert cards_s["fastly_error_spike"]["items"]
        assert cards_s["residential_fingerprint_dispersion"]["items"]
        assert cards_s["stale_browser_version"]["items"]
        assert cards_s["stale_browser_version"]["items"][0]["baseline_val"] == 77
        assert cards_s["shield_path_degradation"]["items"]
        assert cards_s["origin_ip_failure"]["items"]
