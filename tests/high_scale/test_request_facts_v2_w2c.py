"""SQL-invariant and end-to-end chDB parity tests for ``request_facts_v2`` Wave 2c (Insights)."""

from __future__ import annotations

import inspect
import json
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend import config as svcconfig
from backend.core.clickhouse.constants import REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE
from backend.core.clickhouse.params import _date_value
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale._common import _V2_TYPED_CF_KEYS, visible_fact_clauses
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.insights import batches as bt
from backend.high_scale.insights import evaluator as ev
from backend.high_scale.insights import rollup as rp
from backend.high_scale.insights import rollup_backfill as rb
from backend.high_scale.insights import sql_queries as sq
from backend.repositories.insights.shaping import AUTH_REGEX, BOT_UA_REGEX, COMPRESSIBLE_REGEX, PROBE_REGEX

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-w2c"
_B_BASE = "11111111-1111-4111-8111-111111111111"
_B_WIN = "22222222-2222-4222-8222-222222222222"
_B_HIDDEN = "33333333-3333-4333-8333-333333333333"
_B_PRIOR = "44444444-4444-4444-8444-444444444444"
_ALL_PRESENT = frozenset(
    {
        "ja4",
        "ja3",
        "status",
        "ost",
        "asn",
        "metro",
        "elapsed",
        "ottfb",
        "oconnect_ms",
        "oretries",
        "ttl",
        "hits",
        "age",
        "resp_bytes",
        "req_header_bytes",
        "conn_requests",
        "ploss",
        "rtt_var",
        "retrans",
        "tcp_rtt",
        "delivery_rate",
        "edge",
        "edge_sid",
        "referer",
        "ua",
        "pop",
        "server_region",
        "city",
        "region",
        "country",
        "url",
        "cache",
        "transport",
        "p_type",
        "method",
        "c_type",
        "c_speed",
        "tls_ciphers_sha",
        "waf_sig",
        "oip",
        "rid",
        "prid",
        "resp_header_content_encoding",
        "resp_vary",
        "ddos_detected",
        "fastly_error",
        "lat",
        "lon",
    }
)
_PUB_SUBQUERY_RE = re.compile(r"batch_id IN \(SELECT batch_id FROM high_scale_batch_publications[^)]+\)")
_CF_LOOKUP_RE = re.compile(r"custom_fields\['([^']+)'\]")


class _ChdbClient:
    """Minimal ClickHouse client backed by an isolated in-process chDB session."""

    def __init__(self, db: Any, *, materialized_cf: bool = False) -> None:
        self.db = db
        self.lock = threading.Lock()
        self.executed: list[str] = []
        self._enable_cf_rewrite_in_tests = materialized_cf

    def _has_materialized_cf_columns(self) -> bool:
        return self._enable_cf_rewrite_in_tests

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.executed.append(sql)
        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
        with self.lock:
            raw = str(self.db.query(sql, "JSON", params=bound)).strip()
        if not raw:
            return []
        return json.loads(raw)["data"]


def _sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _sql_map(mapping: dict[str, str]) -> str:
    if not mapping:
        return "map()"
    return "map(" + ", ".join(f"{_sql_str(k)}, {_sql_str(v)}" for k, v in mapping.items()) + ")"


def _parse_create_table_columns(sql_text: str, table_name: str) -> list[str]:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {re.escape(table_name)}\s*\((.*?)\n\)\nENGINE", sql_text, re.DOTALL)
    assert match is not None, f"CREATE TABLE block for {table_name} not found"
    cols: list[str] = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip().rstrip(",")
        if not line or line.startswith("--") or line.startswith("INDEX "):
            continue
        cols.append(line.split()[0].strip("`"))
    return cols


def _exec_ddl(db: Any, filename: str) -> None:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    for stmt in ddl.split(";"):
        lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
        cleaned = "\n".join(lines).strip()
        if cleaned:
            db.query(cleaned)


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"rf_v2_w2c_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _exec_ddl(db, "publication_schema.sql")
            _exec_ddl(db, "request_schema.sql")
            _exec_ddl(db, "request_facts_v2_schema.sql")
            yield db
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _assert_v2_sql_invariants(label: str, sql: str) -> None:
    assert not re.search(r"\brequest_facts\b", sql), f"{label} still references v1 request_facts:\n{sql}"
    stripped = _PUB_SUBQUERY_RE.sub("", sql)
    if rp.ROLLUP_BASE_TABLE not in stripped:
        assert "publication_state='visible'" not in stripped, f"{label} has row-level publication_state:\n{sql}"
        assert "publication_state = 'visible'" not in stripped, f"{label} has row-level publication_state:\n{sql}"
    typed_refs = sorted(set(_CF_LOOKUP_RE.findall(sql)) & _V2_TYPED_CF_KEYS)
    assert not typed_refs, f"{label} reads typed keys from custom_fields: {typed_refs}\n{sql}"
    assert not re.search(r"client_ip\s*(!=|=)\s*''", sql), f"{label} compares Nullable(IPv6) client_ip to '':\n{sql}"


def _all_detections() -> dict[str, sq.Detection]:
    dets = dict(sq.DETECTIONS)
    dets["botnet_grouping"] = sq.botnet_grouping("ja4")
    dets["repeated_patterns_fp"] = sq.repeated_patterns_fp("ja4")
    dets["impossible_distance"] = sq.impossible_distance({"SJC": (37.36, -121.92), "IAD": (38.95, -77.46)}, "ja4", True)
    return dets


def _insert_v1_rows(db: Any, rows: list[dict[str, Any]]) -> None:
    v1_cols = _parse_create_table_columns((SQL_ROOT / "request_schema.sql").read_text("utf-8"), mig.SOURCE_TABLE)
    tuples: list[str] = []
    for row in rows:
        values: list[str] = []
        cf = row.get("custom_fields", {})
        for col in v1_cols:
            if col == "event_id":
                values.append(f"toUUID({_sql_str(row['event_id'])})")
            elif col == "batch_id":
                values.append(f"toUUID({_sql_str(row['batch_id'])})")
            elif col in {"event_timestamp", "ingest_timestamp"}:
                ts = row.get(col, row["event_timestamp"])
                values.append(f"toDateTime64({_sql_str(ts)}, 3, 'UTC')")
            elif col == "line_ordinal":
                values.append(str(int(row.get("line_ordinal", 1))))
            elif col == "capture_v1":
                values.append(str(int(row.get("capture_v1", 0))))
            elif col in {"custom_fields", "cmcd"}:
                values.append(_sql_map(row.get(col, {})))
            elif col.startswith("_cf_") and col[4:] in cf:
                values.append(_sql_str(str(cf[col[4:]])))
            else:
                default = "visible" if col == "publication_state" else ""
                values.append(_sql_str(str(row.get(col, default))))
        tuples.append(f"({', '.join(values)})")
    cols_sql = ", ".join(f"`{c}`" if c.startswith("_cf_") else c for c in v1_cols)
    db.query(f"INSERT INTO {mig.SOURCE_TABLE} ({cols_sql}) VALUES {', '.join(tuples)}")


def _insert_publications(db: Any) -> None:
    updated_at = "toDateTime64('2026-12-25 14:00:00.000', 3, 'UTC')"
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"(toUUID('{_B_BASE}'), '{_SVC}', 'request', 1, 'd1', 1, 1, 1, 'visible', 1, {updated_at}), "
        f"(toUUID('{_B_WIN}'), '{_SVC}', 'request', 1, 'd2', 1, 1, 1, 'visible', 1, {updated_at}), "
        f"(toUUID('{_B_PRIOR}'), '{_SVC}', 'request', 1, 'd4', 1, 1, 1, 'visible', 1, {updated_at}), "
        f"(toUUID('{_B_HIDDEN}'), '{_SVC}', 'request', 1, 'd3', 1, 1, 1, 'pending', 1, {updated_at})"
    )
    pub_count = int(
        json.loads(str(db.query("SELECT count() AS n FROM high_scale_batch_publications", "JSON")))["data"][0]["n"]
    )
    assert pub_count == 4


def _strip_typed_keys_from_v2_custom_fields(db: Any) -> None:
    typed_list = ", ".join(_sql_str(k) for k in sorted(_V2_TYPED_CF_KEYS | {"ts_ms"}))
    db.query(
        f"ALTER TABLE {mig.TARGET_TABLE} UPDATE "
        f"custom_fields = mapFilter((k, v) -> NOT has([{typed_list}], k), custom_fields) "
        "WHERE 1 SETTINGS mutations_sync = 1"
    )
    remaining = json.loads(
        str(
            db.query(
                f"SELECT count() AS n FROM {mig.TARGET_TABLE} "
                f"WHERE arrayExists(k -> has([{typed_list}], k), mapKeys(custom_fields))",
                "JSON",
            )
        )
    )["data"][0]["n"]
    assert int(remaining) == 0


def _seed_dataset(db: Any, client: _ChdbClient) -> tuple[datetime, datetime, datetime, datetime, datetime]:
    now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=4)
    rollup_start = baseline_start + timedelta(hours=1)
    rollup_end = window_start - timedelta(hours=1)

    seq = 0
    rows: list[dict[str, Any]] = []

    def add(
        ts: datetime,
        batch_id: str,
        *,
        ip: str = "1.2.3.4",
        url: str = "/index.html",
        country: str = "US",
        pub: str = "visible",
        cap: int = 0xFFFFFFFF,
        cf: dict[str, str],
    ) -> None:
        nonlocal seq
        seq += 1
        rows.append(
            {
                "service_id": _SVC,
                "event_id": f"cccccccc-cccc-4ccc-8ccc-{seq:012d}",
                "event_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S.000"),
                "ingest_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S.000"),
                "batch_id": batch_id,
                "publication_state": pub,
                "country": country,
                "client_ip": ip,
                "url": url,
                "capture_v1": cap,
                "custom_fields": cf,
            }
        )

    def base_cf(**overrides: str) -> dict[str, str]:
        out = {
            "status": "200",
            "ost": "200",
            "cache": "HIT",
            "elapsed": "50000",
            "ottfb": "20000",
            "oconnect_ms": "10",
            "oretries": "0",
            "oip": "10.0.0.1",
            "ua": "Mozilla/5.0 Chrome/120.0",
            "referer": "https://ref.example/page",
            "method": "GET",
            "p_type": "residential",
            "c_type": "broadband",
            "c_speed": "fast",
            "transport": "quic",
            "pop": "SJC",
            "server_region": "US-West",
            "ja4": "t13d1516h2_abc_def",
            "ja3": "ja3_hash_1",
            "tls_ciphers_sha": "cipher_1",
            "edge_sid": "sid_0",
            "resp_header_content_encoding": "gzip",
            "asn": "15169",
            "metro": "807",
            "city": "San Jose",
            "region": "CA",
            "delivery_rate": "500000",
            "resp_bytes": "2048",
            "req_header_bytes": "512",
            "conn_requests": "5",
            "rid": "req-0",
            "prid": "",
            "edge": "true",
            "ploss": "0.001",
            "rtt_var": "5000",
            "retrans": "0",
            "ttl": "3600",
            "hits": "10",
            "age": "120",
            "lat": "37.36",
            "lon": "-121.92",
            "tcp_rtt": "10000",
            "waf_sig": "",
            "resp_vary": "",
            "ddos_detected": "false",
            "fastly_error": "",
            "_fla_encoding_captured_v1": "1",
            "_fla_insight_capture_v1": "65535",
        }
        out.update(overrides)
        return out

    add(baseline_start - timedelta(minutes=30), _B_PRIOR, cf=base_cf())

    for h_idx in range(3):
        ts_h = baseline_start + timedelta(hours=h_idx, minutes=10)
        for i in range(60):
            ip = "1.2.3.4" if i % 3 == 0 else ("2001:db8::1" if i % 3 == 1 else "5.6.7.8")
            add(
                ts_h + timedelta(seconds=i * 15),
                _B_BASE,
                ip=ip,
                url="/api/items" if i % 2 == 0 else "/assets/photo.jpg",
                country="US",
                cf=base_cf(
                    cache="HIT",
                    status="200",
                    elapsed="40000",
                    ottfb="15000",
                    oconnect_ms="5",
                    transport="quic",
                    asn="15169",
                    metro="807",
                    delivery_rate="800000",
                    tcp_rtt="15000",
                    ploss="0.001",
                    rtt_var="4000",
                    retrans="0",
                    req_header_bytes="500",
                    conn_requests="5",
                    rid=f"br-{h_idx}-{i}",
                    sample_prob="0.5" if i % 10 == 0 else "",
                ),
            )
    add(baseline_start + timedelta(minutes=25), _B_BASE, ip="", cf=base_cf(status="200"))
    # Absent typed keys row
    add(
        baseline_start + timedelta(minutes=27),
        _B_BASE,
        ip="9.9.9.9",
        cf={"cache": "MISS", "ua": "curl/8.0", "pop": "IAD", "referer": "-"},
    )
    # Legacy capture_v1=0 row with referer key present for orphaned_deep_crawl
    add(
        baseline_start + timedelta(minutes=28),
        _B_BASE,
        ip="203.0.113.9",
        url="/a/b/c/legacy",
        cap=0,
        cf=base_cf(referer="", status="200"),
    )
    # Hidden batch row that must be excluded by batch publication fence even without row-level publication_state
    add(
        window_start + timedelta(minutes=5),
        _B_HIDDEN,
        ip="198.51.100.77",
        url="/hidden-secret",
        country="ZZ",
        pub="pending",
        cf=base_cf(status="503", waf_sig="HIDDEN-SIG"),
    )

    for i in range(60):
        ts_w = window_start + timedelta(seconds=i * 30)
        add(
            ts_w,
            _B_WIN,
            ip="1.2.3.4" if i % 2 == 0 else "2001:db8::2",
            url="/api/items" if i % 2 == 0 else "/assets/photo.jpg",
            country="US" if i < 50 else "DE",
            cf=base_cf(
                status="500" if i < 15 else "200",
                ost="502" if i < 15 else "200",
                cache="MISS" if i % 2 == 0 else "PASS",
                elapsed="500000",
                ottfb="250000",
                oconnect_ms="120",
                oretries="2" if i < 10 else "0",
                transport="h2",
                resp_header_content_encoding="" if i % 2 == 1 else "gzip",
                resp_bytes="60000",
                asn="13335",
                metro="807",
                city="Berlin" if i >= 50 else "San Jose",
                region="BE" if i >= 50 else "CA",
                p_type="hosting",
                ploss="0.08",
                rtt_var="40000",
                retrans="2",
                tcp_rtt="80000",
                delivery_rate="100000",
                ttl="3600",
                hits="0",
                age="10",
                req_header_bytes="5000",
                conn_requests="80",
                edge_sid=f"sid-{i}",
                rid=f"wr-{i}",
                waf_sig="SQLI,XSS" if i < 10 else "",
                ddos_detected="true" if i < 5 else "false",
                fastly_error="ERR_CONN" if i < 10 else "",
                resp_vary="Cookie" if i < 25 else "",
                lat="51.5",
                lon="-0.12",
                sample_prob="0.5" if i % 10 == 0 else "",
            ),
        )
    # Matching shield log rows for shield_path_degradation
    for i in range(10):
        add(
            window_start + timedelta(seconds=i * 30 + 1),
            _B_WIN,
            ip="10.1.0.1",
            url="/api/items",
            cf=base_cf(edge="false", rid=f"sr-{i}", prid=f"wr-{i}", pop="IAD", ottfb="50000"),
        )
    # Beaconing rows (15 events every 10s) and new probe / deep crawl rows
    for i in range(15):
        add(
            window_start + timedelta(seconds=i * 10),
            _B_WIN,
            ip="192.0.2.55",
            url=f"/.env.{i}" if i < 5 else f"/x/y/z/{i}",
            cf=base_cf(status="404", ua="CustomBeacon/1.0", ja4="t13_beacon", referer=""),
        )
    # Crawler disparity + orphaned deep crawl + content discovery + credential enumeration rows
    for i in range(55):
        add(
            window_start + timedelta(seconds=i * 20),
            _B_WIN,
            ip="203.0.113.9",
            url=f"/login/step/{i}" if i % 2 == 0 else f"/a/b/c/{i}",
            cap=0 if i == 0 else 0xFFFFFFFF,
            cf=base_cf(
                status="401" if i % 2 == 0 else "404",
                ua="ExampleBot/1.0 (+https://examplebot.test)" if i < 52 else "Mozilla/5.0",
                referer="",
                resp_bytes="4096",
            ),
        )
    # Fingerprint spread rows across 6 distinct IPs
    for i in range(6):
        add(
            window_start + timedelta(minutes=10 + i),
            _B_WIN,
            ip=f"198.51.100.{i + 1}",
            cf=base_cf(ja4="t13_spread_fp", tls_ciphers_sha="spread_sha", p_type="residential"),
        )

    _insert_publications(db)
    _insert_v1_rows(db, rows)
    report = mig.backfill_request_facts_v2(
        client, start=baseline_start - timedelta(hours=1), end=now, now=now, apply=True
    )
    assert report.ok is True
    _strip_typed_keys_from_v2_custom_fields(db)

    # Populate request_insight_hourly_v2 from v1 for mixed rollup tests.
    db.query(
        f"INSERT INTO {rp.ROLLUP_BASE_TABLE} ({rp.ROLLUP_INSERT_COLUMNS}) "
        f"{rp.rollup_select_sql(table=REQUEST_FACTS_TABLE)}"
    )
    return baseline_start, window_start, now, rollup_start, rollup_end


def _norm_rows(rows: list[dict[str, Any]]) -> list[tuple[tuple[str, Any], ...]]:
    def _norm_val(v: Any) -> Any:
        if isinstance(v, float):
            return round(v, 5)
        if isinstance(v, list):
            return tuple(_norm_val(x) for x in v)
        if isinstance(v, dict):
            return tuple(sorted((str(k), _norm_val(val)) for k, val in v.items()))
        return v

    return sorted((tuple(sorted((str(k), _norm_val(v)) for k, v in r.items())) for r in rows), key=repr)


def _clear_evaluator_caches() -> None:
    for cache in (
        ev._INSIGHTS_CACHE,
        ev._INSIGHTS_TELEMETRY_CACHE,
        ev._INSIGHTS_PARTIAL_CACHE,
        ev._INSIGHTS_HISTORY_CACHE,
        ev._INSIGHTS_HOUR_HISTORY_CACHE,
        ev._INSIGHTS_COVERAGE_CACHE,
        ev._INSIGHTS_HOUR_COVERAGE_CACHE,
        ev._INSIGHTS_LAST_RESULT,
        ev._INSIGHTS_REFRESH_FAILURES,
    ):
        cache.clear()


def test_wave2c_flag_off_keeps_v1_sql_and_flag_on_satisfies_invariants(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    ws = now - timedelta(hours=1)
    bs = ws - timedelta(hours=24)
    rs, re_ = bs + timedelta(hours=1), ws - timedelta(hours=1)
    dets = _all_detections()

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    v1_base = sq._base_sql(
        dets["error_spikes"],
        "error_spikes",
        baseline_hours=24,
        window_hours=1,
        baseline_start=bs,
        window_start=ws,
        window_end=now,
    )
    assert "FROM request_facts " in v1_base
    assert "publication_state='visible'" in v1_base
    assert "request_facts_v2" not in v1_base
    assert ev._hour_history_key(_SVC, 1, 0, 100, REQUEST_FACTS_TABLE) == (_SVC, 1, 0, 100)
    assert ev._hour_coverage_key(_SVC, 1, 0, 100, 5, "9", REQUEST_FACTS_TABLE) == (_SVC, 1, 0, 100, 5, "9")
    assert ev._with_read_table_key((_SVC, 1), REQUEST_FACTS_TABLE) == (_SVC, 1)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    assert ev._hour_history_key(_SVC, 1, 0, 100, REQUEST_FACTS_V2_TABLE) == (
        _SVC,
        1,
        0,
        100,
        ("rt", REQUEST_FACTS_V2_TABLE),
    )
    assert ev._hour_coverage_key(_SVC, 1, 0, 100, 5, "9", REQUEST_FACTS_V2_TABLE) == (
        _SVC,
        1,
        0,
        100,
        5,
        "9",
        ("rt", REQUEST_FACTS_V2_TABLE),
    )
    assert ev._with_read_table_key((_SVC, 1), REQUEST_FACTS_V2_TABLE) == (_SVC, 1, ("rt", REQUEST_FACTS_V2_TABLE))

    for name, det in dets.items():
        for use_cf in (False, True):
            for weight_counts in (False, True):
                sql = sq._base_sql(
                    det,
                    name,
                    use_cf=use_cf,
                    baseline_hours=24,
                    window_hours=1,
                    baseline_start=bs,
                    window_start=ws,
                    window_end=now,
                    weight_counts=weight_counts,
                )
                _assert_v2_sql_invariants(f"_base_sql({name}, cf={use_cf}, w={weight_counts})", sql)

    v2_scope = " AND ".join(visible_fact_clauses("request", table=REQUEST_FACTS_V2_TABLE))
    _assert_v2_sql_invariants("compression_snapshot_sql", sq.compression_snapshot_sql(v2_scope))
    _assert_v2_sql_invariants(
        "crawler_disparity_site_total_sql",
        sq.crawler_disparity_site_total_sql(window_hours=1, window_start=ws, window_end=now),
    )
    _assert_v2_sql_invariants("rollup_select_sql", rp.rollup_select_sql())
    for name, shape in rp.ROLLUP_DETECTIONS.items():
        _assert_v2_sql_invariants(
            f"rollup_base_sql({name})",
            rp.rollup_base_sql(dets[name], name, shape, window_start=ws, window_end=now),
        )
    # Rollup coverage tables retain publication_state even when request reads move to v2.
    assert "publication_state='visible'" in rp.coverage_sql()
    assert "publication_state='visible'" in rp.coverage_sql_for_spans([(1, 2)])
    _assert_v2_sql_invariants("_source_checksum_sql", rb._source_checksum_sql())

    kw_pool: dict[str, Any] = {
        "present": set(_ALL_PRESENT),
        "rollup_span": None,
        "filter_clause": "",
        "baseline_hours": 24,
        "window_hours": 1,
        "baseline_start": bs,
        "window_start": ws,
        "window_end": now,
        "row_sample_stride": 2,
    }
    for batch in bt.DETECTION_BATCHES:
        active = set(batch.member_ids)
        sig = inspect.signature(batch.build_sql).parameters
        kw = {k: v for k, v in kw_pool.items() if k in sig}
        _assert_v2_sql_invariants(f"batch({batch.name}, stride=2)", batch.build_sql(active, **kw)[0])
        kw_s1 = {**kw, **({"row_sample_stride": 1} if "row_sample_stride" in sig else {})}
        _assert_v2_sql_invariants(f"batch({batch.name}, stride=1)", batch.build_sql(active, **kw_s1)[0])
        if batch.rollup_shape:
            rollup_sql = batch.build_sql(active, **{**kw, "rollup_span": (rs, re_)})[0]
            _assert_v2_sql_invariants(f"batch({batch.name}, rollup)", rollup_sql)
            assert "publication_state='visible'" in rollup_sql
        if batch.build_candidates_sql:
            csig = inspect.signature(batch.build_candidates_sql).parameters
            ckw = {k: v for k, v in kw_pool.items() if k in csig}
            _assert_v2_sql_invariants(f"batch_cand({batch.name})", batch.build_candidates_sql(active, **ckw))
            if batch.name == "network_asn":
                cands: dict[str, list[str] | None] = {
                    "asn": ["15169"],
                    "metro": ["807"],
                    "nah_asn": ["15169"],
                    "amp_asn": ["15169"],
                    "amp_metro": ["807"],
                    "mdd_metro": ["807"],
                }
            elif batch.name == "fingerprint_spread":
                cands = {"fp": ["t13_spread_fp"], "cipher": ["spread_sha"]}
            elif batch.name == "url_perf":
                cands = {"url": ["/api/items"]}
            elif batch.name == "ip_outlier":
                cands = {"ip": ["1.2.3.4", "2001:db8::2"]}
            elif batch.name == "ip_abuse":
                cands = {"ip": ["1.2.3.4"], "active": list(active)}
            else:
                cands = {}
            _assert_v2_sql_invariants(
                f"batch({batch.name}, cands)",
                batch.build_sql(active, **kw, candidates=cands, candidate_params={})[0],
            )
            if batch.name == "network_asn":
                for det_id in active:
                    _assert_v2_sql_invariants(
                        f"batch_cand(network_asn,{det_id})", batch.build_candidates_sql({det_id}, **ckw)
                    )
                    _assert_v2_sql_invariants(
                        f"batch(network_asn,{det_id},cands)",
                        batch.build_sql({det_id}, **kw, candidates=cands, candidate_params={})[0],
                    )
        if batch.build_baseline_sql:
            spec = batch.build_baseline_sql(
                active,
                [
                    {
                        "ip": "1.2.3.4",
                        "cd_w_404": 20,
                        "cd_w_total": 20,
                        "cd_w_distinct": 20,
                        "ce_w_denied": 20,
                        "ce_w_attempts": 20,
                        "sh_w_sessions": 20,
                        "od_w_reqs": 50,
                        "od_w_distinct": 10,
                    }
                ],
                filter_clause="",
                baseline_hours=24,
                baseline_start=bs,
                window_start=ws,
            )
            assert spec is not None
            _assert_v2_sql_invariants(f"batch_baseline({batch.name})", spec[0])

    leg_w = bt._build_ip_abuse_legacy_referer([{"ip": "203.0.113.9", "od_w_legacy_rows": 1}], filter_clause="")
    leg_b = bt._build_ip_abuse_baseline_legacy_referer(
        [{"ip": "203.0.113.9", "od_b_legacy_rows": 1}],
        filter_clause="",
        baseline_hours=24,
        baseline_start=bs,
        window_start=ws,
    )
    assert leg_w is not None and leg_b is not None
    _assert_v2_sql_invariants("_build_ip_abuse_legacy_referer", leg_w[0])
    _assert_v2_sql_invariants("_build_ip_abuse_baseline_legacy_referer", leg_b[0])


def test_wave2c_full_chdb_parity_v1_vs_v2_with_typed_keys_stripped(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_evaluator_caches()
    with _isolated_chdb() as db:
        client = _ChdbClient(db, materialized_cf=False)
        baseline_start, window_start, now, rollup_start, rollup_end = _seed_dataset(db, client)
        params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": baseline_start,
            "window_start": window_start,
            "window_end": now,
            "rollup_start": rollup_start,
            "rollup_end": rollup_end,
            "window_hours": 1.0,
            "baseline_hours": 4.0,
            "probe_regex": PROBE_REGEX,
            "compress_regex": COMPRESSIBLE_REGEX,
            "auth_regex": AUTH_REGEX,
            "bot_ua_regex": BOT_UA_REGEX,
        }
        dets = _all_detections()

        # 1. Rollup SELECT and backfill checksums parity.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        v1_rollup = _norm_rows(client.execute(rp.rollup_select_sql()))
        v1_plan = rb.plan_hour(client, _SVC, window_start)
        v1_plans = rb.plan_hours(client, _SVC, [baseline_start, window_start])
        v1_cs = rb.source_batch_checksum(client, _SVC, window_start, _B_WIN)
        v1_css = rb.source_batch_checksums(client, _SVC, baseline_start, [_B_BASE, _B_WIN])

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        v2_rollup_raw = client.execute(rp.rollup_select_sql())
        v2_rollup = _norm_rows(v2_rollup_raw)
        # v2 drops row-level publication_state, so visible batches match identically while pending batches
        # rely on the high_scale_batch_publications fence when reading request_insight_hourly_v2.
        assert [r for r in v2_rollup if dict(r)["batch_id"] != _B_HIDDEN] == [
            r for r in v1_rollup if dict(r)["batch_id"] != _B_HIDDEN
        ]
        assert any(dict(r)["batch_id"] == _B_HIDDEN and dict(r)["publication_state"] == "visible" for r in v2_rollup)
        # Even when v2 writes publication_state='visible' into request_insight_hourly_v2, the batch fence hides _B_HIDDEN.
        db.query(f"TRUNCATE TABLE {rp.ROLLUP_BASE_TABLE}")
        db.query(f"INSERT INTO {rp.ROLLUP_BASE_TABLE} ({rp.ROLLUP_INSERT_COLUMNS}) {rp.rollup_select_sql()}")
        visible_rollup = client.execute(
            f"SELECT DISTINCT toString(batch_id) AS bid FROM {rp.ROLLUP_BASE_TABLE} "
            f"WHERE {' AND '.join(visible_fact_clauses('request', table=rp.ROLLUP_TABLE))}",
            {"service_id": _SVC},
        )
        assert _B_HIDDEN not in {r["bid"] for r in visible_rollup}
        assert v2_rollup
        # Checksum parity across visible batches (_B_HIDDEN has publication_state='pending' only in v1).
        assert rb.source_batch_checksum(client, _SVC, window_start, _B_WIN) == v1_cs
        assert rb.source_batch_checksums(client, _SVC, baseline_start, [_B_BASE, _B_WIN]) == v1_css
        v2_plan = rb.plan_hour(client, _SVC, window_start)
        v2_plans = rb.plan_hours(client, _SVC, [baseline_start, window_start])
        assert v2_plan.source_checksums[_B_WIN] == v1_plan.source_checksums[_B_WIN]
        assert v2_plans[0].source_checksums[_B_BASE] == v1_plans[0].source_checksums[_B_BASE]

        # 2. Standalone _base_sql, compression_snapshot_sql, crawler_disparity_site_total_sql parity.
        for name, det in dets.items():
            for use_cf in (False, True):
                cf_client = _ChdbClient(db, materialized_cf=use_cf)
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                v1_sql = sq._base_sql(
                    det,
                    name,
                    use_cf=use_cf,
                    baseline_hours=4.0,
                    window_hours=1.0,
                    baseline_start=baseline_start,
                    window_start=window_start,
                    window_end=now,
                    row_sample_stride=2 if name == "low_and_slow" else 1,
                )
                v1_rows = _norm_rows(cf_client.execute(v1_sql, params))
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                v2_sql = sq._base_sql(
                    det,
                    name,
                    use_cf=use_cf,
                    baseline_hours=4.0,
                    window_hours=1.0,
                    baseline_start=baseline_start,
                    window_start=window_start,
                    window_end=now,
                    row_sample_stride=2 if name == "low_and_slow" else 1,
                )
                _assert_v2_sql_invariants(f"chdb:{name}:cf={use_cf}", v2_sql)
                v2_rows = _norm_rows(cf_client.execute(v2_sql, params))
                assert v2_rows == v1_rows, f"Parity mismatch for {name} (use_cf={use_cf})"

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        v1_comp = _norm_rows(
            client.execute(sq.compression_snapshot_sql(" AND ".join(visible_fact_clauses("request"))), params)
        )
        v1_site = _norm_rows(
            client.execute(
                sq.crawler_disparity_site_total_sql(window_hours=1.0, window_start=window_start, window_end=now),
                params,
            )
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        v2_comp = _norm_rows(
            client.execute(
                sq.compression_snapshot_sql(
                    " AND ".join(visible_fact_clauses("request", table=REQUEST_FACTS_V2_TABLE))
                ),
                params,
            )
        )
        v2_site = _norm_rows(
            client.execute(
                sq.crawler_disparity_site_total_sql(window_hours=1.0, window_start=window_start, window_end=now),
                params,
            )
        )
        assert v2_comp == v1_comp
        assert v2_site == v1_site and int(dict(v2_site[0])["site_resp_total"]) > 0

        # 3. Mixed rollup_base_sql parity.
        for name in (
            "error_spikes",
            "new_probe_urls",
            "cache_collapse",
            "city_error_spikes",
            "asn_concentration",
            "waf_signal_spikes",
        ):
            shape = rp.ROLLUP_DETECTIONS[name]
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
            v1_rrows = _norm_rows(
                client.execute(
                    rp.rollup_base_sql(dets[name], name, shape, window_start=window_start, window_end=now), params
                )
            )
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
            v2_rsql = rp.rollup_base_sql(dets[name], name, shape, window_start=window_start, window_end=now)
            _assert_v2_sql_invariants(f"chdb:rollup_base:{name}", v2_rsql)
            v2_rrows = _norm_rows(client.execute(v2_rsql, params))
            assert v2_rrows == v1_rrows, f"Mixed rollup mismatch for {name}"

        # 4. All 13 detection batches (plain, rollup span, candidates, baseline, legacy referer).
        kw_pool: dict[str, Any] = {
            "present": set(_ALL_PRESENT),
            "rollup_span": None,
            "filter_clause": "",
            "baseline_hours": 4.0,
            "window_hours": 1.0,
            "baseline_start": baseline_start,
            "window_start": window_start,
            "window_end": now,
            "row_sample_stride": 1,
        }
        for batch in bt.DETECTION_BATCHES:
            active = set(batch.member_ids)
            sig = inspect.signature(batch.build_sql).parameters
            kw = {k: v for k, v in kw_pool.items() if k in sig}
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
            v1_brows = _norm_rows(client.execute(batch.build_sql(active, **kw)[0], params))
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
            v2_bsql = batch.build_sql(active, **kw)[0]
            _assert_v2_sql_invariants(f"chdb:batch:{batch.name}", v2_bsql)
            v2_brows = _norm_rows(client.execute(v2_bsql, params))
            assert v2_brows == v1_brows, f"Batch parity mismatch for {batch.name}"

            if batch.rollup_shape:
                rkw = {**kw, "rollup_span": (rollup_start, rollup_end)}
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                v1_rb = _norm_rows(client.execute(batch.build_sql(active, **rkw)[0], params))
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                v2_rb = _norm_rows(client.execute(batch.build_sql(active, **rkw)[0], params))
                assert v2_rb == v1_rb, f"Rollup batch parity mismatch for {batch.name}"

            if batch.build_candidates_sql and batch.parse_candidates:
                csig = inspect.signature(batch.build_candidates_sql).parameters
                ckw = {k: v for k, v in kw_pool.items() if k in csig}
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                v1_crows = client.execute(batch.build_candidates_sql(active, **ckw), params)
                v1_parsed = batch.parse_candidates(active, v1_crows)
                monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                v2_csql = batch.build_candidates_sql(active, **ckw)
                _assert_v2_sql_invariants(f"chdb:batch_cand:{batch.name}", v2_csql)
                v2_crows = client.execute(v2_csql, params)
                v2_parsed = batch.parse_candidates(active, v2_crows)
                assert _norm_rows(v2_crows) == _norm_rows(v1_crows), f"Candidates mismatch for {batch.name}"
                if v1_parsed is not None and v2_parsed is not None:
                    v1_cp: dict[str, Any] = {}
                    v2_cp: dict[str, Any] = {}
                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                    v1_cb = _norm_rows(
                        client.execute(
                            batch.build_sql(active, **kw, candidates=v1_parsed, candidate_params=v1_cp)[0],
                            {**params, **v1_cp},
                        )
                    )
                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                    v2_cb_sql = batch.build_sql(active, **kw, candidates=v2_parsed, candidate_params=v2_cp)[0]
                    _assert_v2_sql_invariants(f"chdb:batch_with_cands:{batch.name}", v2_cb_sql)
                    v2_cb = _norm_rows(client.execute(v2_cb_sql, {**params, **v2_cp}))
                    assert v2_cb == v1_cb, f"Candidate-filtered batch mismatch for {batch.name}"
                    if batch.build_baseline_sql and v1_cb and v2_cb:
                        raw_v1 = client.execute(
                            batch.build_sql(active, **kw, candidates=v1_parsed, candidate_params=v1_cp)[0],
                            {**params, **v1_cp},
                        )
                        raw_v2 = client.execute(v2_cb_sql, {**params, **v2_cp})
                        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                        b1 = batch.build_baseline_sql(
                            active,
                            raw_v1,
                            filter_clause="",
                            baseline_hours=4.0,
                            baseline_start=baseline_start,
                            window_start=window_start,
                        )
                        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                        b2 = batch.build_baseline_sql(
                            active,
                            raw_v2,
                            filter_clause="",
                            baseline_hours=4.0,
                            baseline_start=baseline_start,
                            window_start=window_start,
                        )
                        if b1 and b2:
                            assert _norm_rows(client.execute(b2[0], {**params, **b2[1]})) == _norm_rows(
                                client.execute(b1[0], {**params, **b1[1]})
                            )
            if batch.name == "network_asn":
                for det_id in active:
                    csig = inspect.signature(batch.build_candidates_sql).parameters
                    ckw = {k: v for k, v in kw_pool.items() if k in csig}
                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
                    c1 = client.execute(batch.build_candidates_sql({det_id}, **ckw), params)
                    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
                    c2 = client.execute(batch.build_candidates_sql({det_id}, **ckw), params)
                    assert _norm_rows(c2) == _norm_rows(c1), f"Single-member network_asn mismatch for {det_id}"

        # Beaconing stride=2 parity (uses cityHash64 on client_ip expression).
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        b1_s2 = _norm_rows(
            client.execute(
                bt._build_beaconing(
                    {"repeated_patterns", "repeated_patterns_fp"},
                    present=set(_ALL_PRESENT),
                    rollup_span=None,
                    filter_clause="",
                    row_sample_stride=2,
                )[0],
                params,
            )
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        b2_s2 = _norm_rows(
            client.execute(
                bt._build_beaconing(
                    {"repeated_patterns", "repeated_patterns_fp"},
                    present=set(_ALL_PRESENT),
                    rollup_span=None,
                    filter_clause="",
                    row_sample_stride=2,
                )[0],
                params,
            )
        )
        assert b2_s2 == b1_s2

        # Legacy referer helpers parity (window + baseline).
        leg_rows = [{"ip": "203.0.113.9", "od_w_legacy_rows": 1, "od_b_legacy_rows": 1}]
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        lw1 = bt._build_ip_abuse_legacy_referer(leg_rows, filter_clause="")
        lb1 = bt._build_ip_abuse_baseline_legacy_referer(
            leg_rows, filter_clause="", baseline_hours=4.0, baseline_start=baseline_start, window_start=window_start
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        lw2 = bt._build_ip_abuse_legacy_referer(leg_rows, filter_clause="")
        lb2 = bt._build_ip_abuse_baseline_legacy_referer(
            leg_rows, filter_clause="", baseline_hours=4.0, baseline_start=baseline_start, window_start=window_start
        )
        assert lw1 and lw2 and lb1 and lb2
        assert _norm_rows(client.execute(lw2[0], {**params, **lw2[1]})) == _norm_rows(
            client.execute(lw1[0], {**params, **lw1[1]})
        )
        assert _norm_rows(client.execute(lb2[0], {**params, **lb2[1]})) == _norm_rows(
            client.execute(lb1[0], {**params, **lb1[1]})
        )

        # 5. Full evaluator._evaluate and cache_collapse_detail_endpoint parity + cache key isolation.
        monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"service_id": _SVC})
        monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda _cfg: sorted(_ALL_PRESENT))
        service = SimpleNamespace(service_id=_SVC, client=client)
        req = SimpleNamespace(
            window_size_hrs=1.0,
            baseline_hours=4.0,
            url="/api/items",
            filters=None,
            clamp_end=now.isoformat(),
        )
        _clear_evaluator_caches()
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        v1_res = ev.insights_endpoint(service, req, baseline_start.isoformat(), now.isoformat()).model_dump()
        v1_cc = ev.cache_collapse_detail_endpoint(
            service, req, baseline_start.isoformat(), now.isoformat()
        ).model_dump()
        v1_hist_keys = set(ev._INSIGHTS_HISTORY_CACHE.keys())

        client.executed.clear()
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        v2_res = ev.insights_endpoint(service, req, baseline_start.isoformat(), now.isoformat()).model_dump()
        v2_cc = ev.cache_collapse_detail_endpoint(
            service, req, baseline_start.isoformat(), now.isoformat()
        ).model_dump()
        v2_hist_keys = set(ev._INSIGHTS_HISTORY_CACHE.keys()) - v1_hist_keys

        assert v2_hist_keys and all(("rt", REQUEST_FACTS_V2_TABLE) in k for k in v2_hist_keys)
        for sql in client.executed:
            if "request_insight_hourly_v2" not in sql and "request_aggregates" not in sql:
                _assert_v2_sql_invariants("evaluator", sql)

        def _strip_meta(payload: dict[str, Any]) -> dict[str, Any]:
            return {
                k: v
                for k, v in payload.items()
                if k not in ("debug_queries", "debug_calls", "section_timings", "is_cached", "cache_age_seconds")
            }

        assert _strip_meta(v2_res) == _strip_meta(v1_res)
        assert _strip_meta(v2_cc) == _strip_meta(v1_cc)
        assert not any(c.get("severity") == "error" for c in v2_res["insights"])
        assert v2_cc["recent_misses"]
        assert any(m.get("ip") in ("1.2.3.4", "2001:db8::2") for m in v2_cc["recent_misses"])
        assert all(m.get("status") in (200, 500) for m in v2_cc["recent_misses"])

        # Filtered insights path verifies build_clickhouse_filters receives table=request_facts_v2.
        req_filtered = SimpleNamespace(
            window_size_hrs=1.0,
            baseline_hours=4.0,
            url="/api/items",
            filters={"status": ["500"], "client_ip": ["2001:db8::2"]},
            clamp_end=now.isoformat(),
        )
        client.executed.clear()
        v2_filtered = ev.insights_endpoint(
            service, req_filtered, baseline_start.isoformat(), now.isoformat()
        ).model_dump()
        assert client.executed
        for sql in client.executed:
            if "request_insight_hourly_v2" not in sql and "request_aggregates" not in sql:
                _assert_v2_sql_invariants("evaluator:filtered", sql)
        assert not any(c.get("severity") == "error" for c in v2_filtered["insights"])


def test_wave2c_hardcoded_from_sites_rewrite_for_v2() -> None:
    dets = _all_detections()
    shield_v1 = sq._detection_sql_for_table(
        "shield_path_degradation", dets["shield_path_degradation"].sql, REQUEST_FACTS_TABLE
    )
    assert shield_v1 == dets["shield_path_degradation"].sql
    assert "FROM request_facts " in shield_v1

    shield_v2 = sq._detection_sql_for_table(
        "shield_path_degradation", dets["shield_path_degradation"].sql, REQUEST_FACTS_V2_TABLE
    )
    _assert_v2_sql_invariants("detection_sql(shield_path_degradation)", shield_v2)
    assert "`_cf_edge` = 0" in shield_v2
    assert "isNotNull(`_cf_ottfb`)" in shield_v2
    assert "toFloat64(`_cf_ottfb`) AS ottfb" in shield_v2

    shield_rf_v2 = sq._row_filter_for_table(
        "shield_path_degradation", dets["shield_path_degradation"].row_filter, REQUEST_FACTS_V2_TABLE
    )
    _assert_v2_sql_invariants("row_filter(shield_path_degradation)", shield_rf_v2)

    chrome_rf_v2 = sq._row_filter_for_table(
        "stale_browser_version", dets["stale_browser_version"].row_filter, REQUEST_FACTS_V2_TABLE
    )
    _assert_v2_sql_invariants("row_filter(stale_browser_version)", chrome_rf_v2)
