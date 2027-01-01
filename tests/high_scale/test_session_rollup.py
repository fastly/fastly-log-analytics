"""Unit, RowBinary, ABI v9, and chDB parity tests for ``session_gap_buckets``."""

from __future__ import annotations

import ctypes
import hashlib
import ipaddress
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
import zstandard as zstd

from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_COLUMNS,
    CLICKHOUSE_HIGH_SCALE_TABLES,
    SESSION_GAP_BUCKETS_TABLE,
    session_rollup_read_enabled,
    session_rollup_write_enabled,
)
from backend.core.clickhouse.rowbinary import _parse_ch_ipv6_or_null, encode_rowbinary
from backend.high_scale import publication_reaper, sessions
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_EMIT_SESSION_ROLLUP,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive.clickhouse_batch import (
    HighScaleBatch,
    prepare_schema_sql,
    publication_batch_uuid,
)
from backend.high_scale.archive.manifests import ServingWatermark, build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS, AggregateBatchAdapter, HighScaleService
from backend.high_scale.postgres_control.control_plane import _PUBLICATION_PARENT_DOMAINS
from backend.models.analytics import SessionsRequest

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SERVICE_ID = "svc-session-rollup"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@contextmanager
def _isolated_chdb() -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r47_sess_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            yield db, db_name
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _statements(filename: str) -> list[str]:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def _query_json(db: Any, sql: str) -> list[dict[str, Any]]:
    return json.loads(str(db.query(sql, "JSON")))["data"]


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, datetime):
        dt = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return f"toDateTime64('{dt:%Y-%m-%d %H:%M:%S.%f}', 6, 'UTC')"
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def _render_sql(sql: str, params: dict[str, Any]) -> str:
    def _sub(match: re.Match[str]) -> str:
        name = match.group(1)
        return _sql_literal(params[name]) if name in params else match.group(0)

    return re.sub(r"\{([a-zA-Z0-9_]+):[^}]+\}", _sub, sql)


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self.calls: list[str] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        rewritten = rewrite_materialized_cf_sql(sql, params)
        rendered = _render_sql(rewritten, params or {})
        return _query_json(self._db, rendered)


def _setup_tables(db: Any) -> None:
    for filename in (
        "publication_schema.sql",
        "request_schema.sql",
        "request_facts_v2_schema.sql",
        "session_rollup_schema.sql",
    ):
        for stmt in _statements(filename):
            if "CREATE MATERIALIZED VIEW" in stmt or "request_insight_hourly" in stmt:
                continue
            db.query(stmt)
    for tbl in ("request_aggregates", "request_aggregates_v2", "request_aggregates_1h_v2"):
        db.query(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
    db.query("ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0")
    db.query(
        f"ALTER TABLE {SESSION_GAP_BUCKETS_TABLE} "
        "ADD COLUMN IF NOT EXISTS w_b_reqs SimpleAggregateFunction(sum, Float64) DEFAULT 0"
    )
    db.query("ALTER TABLE session_gap_buckets_settled_v1 ADD COLUMN IF NOT EXISTS w_b_reqs Float64 DEFAULT 0")
    db.query(
        "ALTER TABLE session_gap_buckets_settled_v1_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0"
    )


def _insert_receipt(db: Any, service_id: str, domain: str, batch_uuid: str, state: str = "visible") -> None:
    now_iso = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(service_id, domain, generation, batch_id, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{service_id}', '{domain}', '1', '{batch_uuid}', 'sha256:test', 1, 1, 1, '{state}', 1, "
        f"toDateTime64('{now_iso}', 3, 'UTC'))"
    )


def _seed_batch(
    db: Any,
    service_id: str,
    batch_name: str,
    events: list[dict[str, Any]],
    *,
    emit_session_rollup: bool = True,
    emit_agg: bool = True,
    sess_state: str = "visible",
    insert_sess_receipt: bool = True,
    drop_sess_rows: int = 0,
) -> dict[str, str]:
    bids = {
        dom: publication_batch_uuid(service_id, dom, "1", build_batch_id_from_manifest_id(f"{batch_name}:{dom}"))
        for dom in ("request", "request_aggregate", "session_gap_buckets")
    }
    _insert_receipt(db, service_id, "request", bids["request"], "visible")
    if emit_agg:
        _insert_receipt(db, service_id, "request_aggregate", bids["request_aggregate"], "visible")
    if emit_session_rollup and insert_sess_receipt:
        _insert_receipt(db, service_id, "session_gap_buckets", bids["session_gap_buckets"], sess_state)

    agg_counts: dict[tuple[datetime, str], int] = {}
    sess_buckets: dict[tuple[datetime, int, bytes, str], list[int]] = {}

    v1_rows: list[str] = []
    v2_rows: list[str] = []
    for idx, ev in enumerate(events):
        ts: datetime = ev["ts"].astimezone(UTC)
        ts_ms = int(round((ts - _EPOCH).total_seconds() * 1000))
        ip_raw = ev.get("client_ip", "")
        ja4 = str(ev.get("ja4", ""))
        status = int(ev.get("status", 200))
        country = str(ev.get("country", "US"))
        asn = int(ev.get("asn", 13335))
        url = str(ev.get("url", f"/p/{idx}"))
        resp_bytes = int(ev.get("resp_bytes", 100))
        ua = str(ev.get("ua", "test-ua"))
        tcp_rtt = ev.get("tcp_rtt")
        edge = ev.get("edge")
        edge_sid = str(ev.get("edge_sid", ""))
        cmcd_sid = str(ev.get("cmcd_sid", ""))
        eid = str(uuid4())
        cf = {
            "ja4": ja4,
            "status": str(status),
            "asn": str(asn),
            "resp_bytes": str(resp_bytes),
            "ua": ua,
        }
        if ev.get("whole_second"):
            cf["ts_ms"] = str(ts_ms)
        if tcp_rtt is not None:
            cf["tcp_rtt"] = str(tcp_rtt)
        if edge is not None:
            cf["edge"] = "true" if edge else "false"
        if edge_sid:
            cf["edge_sid"] = edge_sid
        cmcd = {"sid": cmcd_sid} if cmcd_sid else {}
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        v1_ts_str = ts_str if not ev.get("whole_second") else ts.strftime("%Y-%m-%d %H:%M:%S")

        v1_rows.append(
            json.dumps(
                {
                    "service_id": service_id,
                    "event_id": eid,
                    "event_timestamp": v1_ts_str,
                    "ingest_timestamp": ts_str,
                    "source_object_key": batch_name,
                    "source_object_version": "v1",
                    "line_ordinal": idx,
                    "transform_version": "1",
                    "batch_id": bids["request"],
                    "publication_state": "visible",
                    "capture_v1": 0,
                    "country": country,
                    "client_ip": ip_raw,
                    "url": url,
                    "custom_fields": cf,
                    "cmcd": cmcd,
                    **{f"_cf_{k}": v for k, v in cf.items()},
                }
            )
        )
        parsed_ip = _parse_ch_ipv6_or_null(ip_raw)
        v2_ip = str(ipaddress.IPv6Address(parsed_ip)) if parsed_ip is not None else None
        v2_rows.append(
            json.dumps(
                {
                    "service_id": service_id,
                    "event_id": eid,
                    "event_timestamp": ts_str,
                    "ingest_timestamp": ts_str,
                    "source_object_key": batch_name,
                    "source_object_version": "v1",
                    "line_ordinal": idx,
                    "transform_version": "1",
                    "batch_id": bids["request"],
                    "country": country,
                    "client_ip": v2_ip,
                    "url": url,
                    "custom_fields": {},
                    "cmcd": cmcd,
                    "capture_v1": 0,
                    "_cf_ja4": ja4,
                    "_cf_status": status,
                    "_cf_asn": asn,
                    "_cf_resp_bytes": resp_bytes,
                    "_cf_ua": ua,
                    "_cf_tcp_rtt": int(tcp_rtt) if tcp_rtt is not None else None,
                    "_cf_edge": (1 if edge else 0) if edge is not None else None,
                    "_cf_edge_sid": edge_sid,
                }
            )
        )
        minute_dt = ts.replace(second=0, microsecond=0)
        agg_key = (minute_dt, str(status))
        agg_counts[agg_key] = agg_counts.get(agg_key, 0) + 1

        gap_s = int(ts.timestamp()) - (int(ts.timestamp()) % 1800)
        gap_dt = datetime.fromtimestamp(gap_s, tz=UTC)
        has_ip = 1 if parsed_ip is not None else 0
        ip_bytes = parsed_ip if parsed_ip is not None else b"\x00" * 16
        skey = (gap_dt, has_ip, ip_bytes, ja4)
        cur = sess_buckets.get(skey)
        if cur is None:
            sess_buckets[skey] = [ts_ms, ts_ms, 1]
        else:
            cur[0] = min(cur[0], ts_ms)
            cur[1] = max(cur[1], ts_ms)
            cur[2] += 1

    if v1_rows:
        db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(v1_rows))
        db.query("INSERT INTO request_facts_v2 FORMAT JSONEachRow\n" + "\n".join(v2_rows))
    if emit_agg and agg_counts:
        agg_lines = [
            json.dumps(
                {
                    "service_id": service_id,
                    "bucket_start": bkt.strftime("%Y-%m-%d %H:%M:%S"),
                    "dimension": "status",
                    "value": val,
                    "request_count": cnt,
                    "batch_id": bids["request_aggregate"],
                    "publication_state": "visible",
                }
            )
            for (bkt, val), cnt in sorted(agg_counts.items())
        ]
        db.query("INSERT INTO request_aggregates FORMAT JSONEachRow\n" + "\n".join(agg_lines))
    if emit_session_rollup and sess_buckets:
        items = sorted(sess_buckets.items())
        if drop_sess_rows > 0:
            items = items[:-drop_sess_rows]
        if items:
            sess_lines = [
                json.dumps(
                    {
                        "service_id": service_id,
                        "gap_bucket": gap_dt.strftime("%Y-%m-%d %H:%M:%S"),
                        "has_ip": has_ip,
                        "client_ip": str(ipaddress.IPv6Address(ip_bytes)),
                        "ja4": ja4,
                        "b_min_ms": vals[0],
                        "b_max_ms": vals[1],
                        "b_reqs": vals[2],
                        "batch_id": bids["session_gap_buckets"],
                        "publication_state": sess_state,
                    }
                )
                for (gap_dt, has_ip, ip_bytes, ja4), vals in items
            ]
            db.query(f"INSERT INTO {SESSION_GAP_BUCKETS_TABLE} FORMAT JSONEachRow\n" + "\n".join(sess_lines))
    return bids


def _make_service(db: Any) -> tuple[HighScaleService, _ChdbClient]:
    client = _ChdbClient(db)
    wm = ServingWatermark(
        service_id=_SERVICE_ID,
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 21, 0, 0, tzinfo=UTC),
        last_accepted_cursor="c1",
        last_archived_event_id="e1",
        last_visible_event_id="e1",
        exact=True,
    )
    svc = HighScaleService(
        service_id=_SERVICE_ID,
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-secret",
        request_watermark=wm,
    )
    return svc, client


def _clear_caches() -> None:
    sessions._sessions_memo.cache.clear()
    sessions._session_rollup_visibility_cache.clear()
    sessions._session_rollup_coverage_cache.clear()


def test_defaults_and_registry_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_SESSION_ROLLUP_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_SESSION_ROLLUP_READ", raising=False)
    assert session_rollup_write_enabled() is False
    assert session_rollup_read_enabled() is False
    assert SESSION_GAP_BUCKETS_TABLE in CLICKHOUSE_HIGH_SCALE_TABLES
    assert {"gap_bucket", "has_ip", "b_min_ms", "b_max_ms", "b_reqs"} <= CLICKHOUSE_HIGH_SCALE_COLUMNS
    assert _PUBLICATION_PARENT_DOMAINS["session_gap_buckets"] == "request"
    assert publication_reaper._PUBLICATION_SOURCE_DOMAINS["session_gap_buckets"] == ("request",)
    assert publication_reaper._PUBLICATION_CLICKHOUSE_TABLES["session_gap_buckets"] == SESSION_GAP_BUCKETS_TABLE
    assert _ORIGIN_COLUMNS["session_gap_buckets"] == (
        SESSION_GAP_BUCKETS_TABLE,
        ("has_ip", "client_ip", "ja4", "b_min_ms", "b_max_ms", "b_reqs"),
    )


def test_split_30m_window_boundaries() -> None:
    def t(h: int, m: int, s: int = 0, us: int = 0) -> datetime:
        return datetime(2026, 12, 20, h, m, s, us, tzinfo=UTC)

    assert sessions._split_30m_window(t(19, 0), t(20, 0)) == (t(19, 0), t(20, 0), [])
    assert sessions._split_30m_window(t(19, 0, 0, 1), t(20, 0)) == (
        t(19, 30),
        t(20, 0),
        [(t(19, 0, 0, 1), t(19, 30))],
    )
    assert sessions._split_30m_window(t(19, 0), t(20, 0, 0, 500)) == (
        t(19, 0),
        t(20, 0),
        [(t(20, 0), t(20, 0, 0, 500))],
    )
    assert sessions._split_30m_window(t(19, 10), t(20, 45)) == (
        t(19, 30),
        t(20, 30),
        [(t(19, 10), t(19, 30)), (t(20, 30), t(20, 45))],
    )
    int_start, int_end, _ = sessions._split_30m_window(t(19, 10), t(19, 50))
    assert int_start >= int_end


def test_schema_and_rowbinary_adapter_roundtrip() -> None:
    fake_client = MagicMock()
    fake_client.insert_rowbinary.return_value = 2
    adapter = AggregateBatchAdapter(fake_client)
    batch = HighScaleBatch(
        batch_id=build_batch_id_from_manifest_id("m1:session_gap_buckets"),
        service_id=_SERVICE_ID,
        domain="session_gap_buckets",
        generation="1",
        rows=(
            {
                "gap_bucket": "2026-12-20T19:00:00+00:00",
                "has_ip": 1,
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "b_min_ms": 1797793201000,
                "b_max_ms": 1797793209000,
                "b_reqs": 3,
            },
            {
                "gap_bucket": "2026-12-20T19:00:00+00:00",
                "has_ip": 0,
                "client_ip": "::",
                "ja4": "",
                "b_min_ms": 1797793202000,
                "b_max_ms": 1797793205000,
                "b_reqs": 2,
            },
        ),
    )
    prep = adapter._prepare_batch_insert(batch, publication_batch_uuid(_SERVICE_ID, batch.domain, "1", batch.batch_id))
    assert prep.table == SESSION_GAP_BUCKETS_TABLE
    assert prep.columns == [
        "service_id",
        "gap_bucket",
        "has_ip",
        "client_ip",
        "ja4",
        "b_min_ms",
        "b_max_ms",
        "b_reqs",
        "batch_id",
        "publication_state",
    ]

    with _isolated_chdb() as (db, _name):
        for stmt in _statements("session_rollup_schema.sql"):
            db.query(stmt)
        tables = _query_json(
            db,
            f"SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = '{SESSION_GAP_BUCKETS_TABLE}'",
        )
        create_sql = tables[0]["create_table_query"]
        assert "AggregatingMergeTree" in create_sql
        assert "ttl_only_drop_parts = 1" in create_sql
        assert "idx_batch_id" in create_sql

        bid = publication_batch_uuid(_SERVICE_ID, "session_gap_buckets", "1", "b1")
        cols = [
            "service_id",
            "gap_bucket",
            "has_ip",
            "client_ip",
            "ja4",
            "b_min_ms",
            "b_max_ms",
            "b_reqs",
            "batch_id",
            "publication_state",
        ]
        bkt = datetime(2026, 12, 20, 19, 0, tzinfo=UTC)
        rows = [
            (_SERVICE_ID, bkt, 1, "198.51.100.1", "t13d", 1000, 2000, 2, bid, "visible"),
            (_SERVICE_ID, bkt, 1, "198.51.100.1", "t13d", 500, 4000, 3, bid, "visible"),
            (_SERVICE_ID, bkt, 0, "::", "j0", 100, 200, 1, bid, "visible"),
            (_SERVICE_ID, bkt, 1, "::", "j0", 300, 400, 1, bid, "visible"),
        ]
        rb = encode_rowbinary(SESSION_GAP_BUCKETS_TABLE, cols, rows)
        assert len(rb) > 0
        db.query(
            f"INSERT INTO {SESSION_GAP_BUCKETS_TABLE} ({', '.join(cols)}) FORMAT JSONEachRow\n"
            + "\n".join(
                json.dumps(
                    {
                        "service_id": r[0],
                        "gap_bucket": r[1].strftime("%Y-%m-%d %H:%M:%S"),
                        "has_ip": r[2],
                        "client_ip": str(ipaddress.IPv6Address(_parse_ch_ipv6_or_null(r[3]) or b"\x00" * 16)),
                        "ja4": r[4],
                        "b_min_ms": r[5],
                        "b_max_ms": r[6],
                        "b_reqs": r[7],
                        "batch_id": r[8],
                        "publication_state": r[9],
                    }
                )
                for r in rows
            )
        )
        db.query(f"OPTIMIZE TABLE {SESSION_GAP_BUCKETS_TABLE} FINAL")
        merged = _query_json(
            db,
            f"SELECT has_ip, IPv6NumToString(client_ip) AS ip, ja4, b_min_ms, b_max_ms, b_reqs "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} ORDER BY has_ip, ip, ja4",
        )
        assert merged == [
            {"has_ip": 0, "ip": "::", "ja4": "j0", "b_min_ms": 100, "b_max_ms": 200, "b_reqs": 1},
            {"has_ip": 1, "ip": "::", "ja4": "j0", "b_min_ms": 300, "b_max_ms": 400, "b_reqs": 1},
            {
                "has_ip": 1,
                "ip": "::ffff:198.51.100.1",
                "ja4": "t13d",
                "b_min_ms": 500,
                "b_max_ms": 4000,
                "b_reqs": 5,
            },
        ]


def test_native_v9_session_rollup_parity_and_v8_guard() -> None:
    if not native_available() or native_abi_version() < 9:
        pytest.skip("libhs_fast ABI v9 not built")

    base = datetime(2026, 12, 20, 19, 0, 5, tzinfo=UTC)
    records = [
        {"timestamp": base.isoformat(), "url": "/a", "client_ip": "198.51.100.1", "ja4": "t13d", "status": 200},
        {
            "timestamp": (base + timedelta(minutes=29)).isoformat(),
            "url": "/b",
            "client_ip": "198.51.100.1",
            "custom_fields": {"ja4": "t13d"},
            "status": 200,
        },
        {
            "timestamp": (base + timedelta(minutes=30)).isoformat(),
            "url": "/c",
            "client_ip": "198.51.100.1",
            "ja4": "t13d",
            "status": 200,
        },
        {"timestamp": base.isoformat(), "url": "/d", "client_ip": "2001:db8::1", "status": 200},
        {"timestamp": base.isoformat(), "url": "/e", "client_ip": "::", "ja4": "j-zero", "status": 200},
        {"timestamp": base.isoformat(), "url": "/f", "client_ip": "", "ja4": "j-zero", "status": 200},
        {"timestamp": base.isoformat(), "url": "/g", "client_ip": "not-an-ip", "ja4": "j-zero", "status": 200},
        {
            "timestamp": "2026-12-20T19:00:05Z",
            "ts_ms": str(int((base + timedelta(milliseconds=432)).timestamp() * 1000)),
            "url": "/h",
            "client_ip": "0.0.0.0",
            "ja4": "j-str-ts",
            "status": 200,
        },
    ]
    payload = ("\n".join(json.dumps(r) for r in records) + "\n").encode("utf-8")
    batch_uuid = publication_batch_uuid(_SERVICE_ID, "request", "1", "b-v9")
    sess_uuid = publication_batch_uuid(_SERVICE_ID, "session_gap_buckets", "1", "b-v9:session_gap_buckets")
    derived_uuids = {"session_gap_buckets": sess_uuid}

    prep = prepare_request_batch([("k1", "v1", payload)], service_id=_SERVICE_ID, transform_version="1")
    assert prep is not None
    with prep:
        fin_off = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_projections=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_session_rollup=False,
        )
        assert fin_off is not None
        assert "session_gap_buckets" not in fin_off.derived_rb

        fin_on = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_projections=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_session_rollup=True,
        )
        assert fin_on is not None
        pre = fin_on.derived_rb["session_gap_buckets"]
        assert pre.row_count == 6

        b0 = datetime(2026, 12, 20, 19, 0, tzinfo=UTC)
        b1 = datetime(2026, 12, 20, 19, 30, tzinfo=UTC)
        base_ms = int(base.timestamp() * 1000)
        expected = [
            (b0, 0, "::", "j-zero", base_ms, base_ms, 2),
            (b0, 1, "::", "j-zero", base_ms, base_ms, 1),
            (b0, 1, "::ffff:0.0.0.0", "j-str-ts", base_ms + 432, base_ms + 432, 1),
            (b0, 1, "::ffff:198.51.100.1", "t13d", base_ms, base_ms + 29 * 60_000, 2),
            (b0, 1, "2001:db8::1", "", base_ms, base_ms, 1),
            (b1, 1, "::ffff:198.51.100.1", "t13d", base_ms + 30 * 60_000, base_ms + 30 * 60_000, 1),
        ]
        cols = [
            "service_id",
            "gap_bucket",
            "has_ip",
            "client_ip",
            "ja4",
            "b_min_ms",
            "b_max_ms",
            "b_reqs",
            "batch_id",
            "publication_state",
        ]
        py_rb = encode_rowbinary(
            SESSION_GAP_BUCKETS_TABLE,
            cols,
            [(_SERVICE_ID, *r, sess_uuid, "visible") for r in expected],
        )
        rs_rb = zstd.ZstdDecompressor().decompress(pre.rb_zstd, max_output_size=pre.uncomp_bytes)
        assert rs_rb == py_rb

        canon_lines = [
            json.dumps(
                {
                    "b_max_ms": r[5],
                    "b_min_ms": r[4],
                    "b_reqs": r[6],
                    "client_ip": "" if r[1] == 0 else r[2],
                    "gap_bucket": r[0].isoformat(),
                    "has_ip": r[1],
                    "ja4": r[3],
                },
                separators=(",", ":"),
                sort_keys=True,
            )
            for r in expected
        ]
        expected_digest = "sha256:" + hashlib.sha256("\n".join(canon_lines).encode("utf-8")).hexdigest()
        assert pre.digest == expected_digest

        # ABI v8 C entrypoint must reject flag bit 7; v9 must reject bit 7 without emit_derived_rb.
        indices_arr = (ctypes.c_size_t * 1)(0)
        derived_json = json.dumps(derived_uuids).encode("utf-8")
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        assert (
            prep._lib.hs_fast_finalize_request_batch_v8(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_DERIVED_RB | FINALIZE_FLAG_EMIT_SESSION_ROLLUP,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v9(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_SESSION_ROLLUP,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        with pytest.raises(ValueError, match="derived_batch_uuids"):
            finalize_request_batch(
                prep,
                (0,),
                batch_uuid,
                emit_projections=True,
                emit_session_rollup=True,
            )

        # Wrapper must return None when prepared handle reports ABI v8.
        prev_abi = prep._abi_version
        prep._abi_version = 8
        try:
            assert (
                finalize_request_batch(
                    prep,
                    (0,),
                    batch_uuid,
                    emit_projections=True,
                    derived_batch_uuids=derived_uuids,
                    emit_session_rollup=True,
                )
                is None
            )
        finally:
            prep._abi_version = prev_abi


@pytest.mark.parametrize("use_v2", [False, True])
def test_sessions_rollup_chdb_parity_full_and_edges(monkeypatch: pytest.MonkeyPatch, use_v2: bool) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1" if use_v2 else "0")
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        # Batch 1 & 2 share the 19:00 bucket; IPv4 session bridges 19:25 -> 19:40 -> 20:35 across edge+interior.
        batch1 = [
            {
                "ts": datetime(2026, 12, 20, 19, 10, tzinfo=UTC),
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "status": 200,
                "resp_bytes": 500,
                "tcp_rtt": 20000.0,
                "edge": True,
                "edge_sid": "es-1",
            },
            {
                "ts": datetime(2026, 12, 20, 19, 25, tzinfo=UTC),
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "status": 404,
                "resp_bytes": 250,
                "cmcd_sid": "cs-1",
            },
            {
                "ts": datetime(2026, 12, 20, 19, 5, tzinfo=UTC),
                "client_ip": "2001:db8::1",
                "ja4": "v6-j",
                "status": 200,
            },
            {
                "ts": datetime(2026, 12, 20, 19, 6, tzinfo=UTC),
                "client_ip": "::",
                "ja4": "zero-j",
                "status": 200,
            },
            {
                "ts": datetime(2026, 12, 20, 19, 7, tzinfo=UTC),
                "client_ip": "",
                "ja4": "zero-j",
                "status": 500,
            },
        ]
        batch2 = [
            {
                "ts": datetime(2026, 12, 20, 19, 40, tzinfo=UTC),
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "status": 200,
                "resp_bytes": 1000,
            },
            # >1800s gap splits into a second session for 2001:db8::1.
            {
                "ts": datetime(2026, 12, 20, 19, 50, tzinfo=UTC),
                "client_ip": "2001:db8::1",
                "ja4": "v6-j",
                "status": 200,
            },
            {
                "ts": datetime(2026, 12, 20, 20, 10, tzinfo=UTC),
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "status": 200,
            },
            {
                "ts": datetime(2026, 12, 20, 20, 35, tzinfo=UTC),
                "client_ip": "198.51.100.1",
                "ja4": "t13d",
                "status": 200,
            },
        ]
        _seed_batch(db, _SERVICE_ID, "b1", batch1)
        _seed_batch(db, _SERVICE_ID, "b2", batch2)
        svc, client = _make_service(db)

        for start_s, end_s, expect_raw_edge in (
            ("2026-12-20T19:00:00Z", "2026-12-20T21:00:00Z", False),
            ("2026-12-20T19:15:00Z", "2026-12-20T20:45:00Z", True),
        ):
            for sort_by in ("req_count", "session_start", "session_end", "ip", "ja4"):
                req = SessionsRequest(page=1, limit=20, sort_by=sort_by, sort_dir="desc")
                _clear_caches()
                monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
                raw_res = sessions.sessions_endpoint(svc, req, start_s, end_s)

                _clear_caches()
                client.calls.clear()
                monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
                rollup_res = sessions.sessions_endpoint(svc, req, start_s, end_s)
                assert rollup_res == raw_res

                page_sqls = [s for s in client.calls if "/* sessions:page */" in s]
                assert len(page_sqls) == 1
                assert SESSION_GAP_BUCKETS_TABLE in page_sqls[0]
                assert not any("sessions:ja4_dict" in s for s in client.calls)
                if not expect_raw_edge:
                    assert "FROM request_facts" not in page_sqls[0]

        # Empty page > 1 must count via rollup CTE.
        _clear_caches()
        client.calls.clear()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        page2 = sessions.sessions_endpoint(
            svc,
            SessionsRequest(page=5, limit=20, sort_by="req_count", sort_dir="desc"),
            "2026-12-20T19:00:00Z",
            "2026-12-20T21:00:00Z",
        )
        assert page2["sessions"] == []
        assert page2["total"] > 0
        count_sqls = [s for s in client.calls if "/* sessions:count */" in s]
        assert len(count_sqls) == 1
        assert SESSION_GAP_BUCKETS_TABLE in count_sqls[0]
        assert "FROM request_facts" not in count_sqls[0]


def test_sessions_rollup_coverage_visibility_and_fallbacks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        _seed_batch(
            db,
            _SERVICE_ID,
            "ok-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 19, 5, tzinfo=UTC),
                    "client_ip": "198.51.100.1",
                    "ja4": "j1",
                    "status": 200,
                }
            ],
        )
        svc, client = _make_service(db)

        # Ineligible: sub-30m interior, filters, flagged_only, streaming_only, full-CTE sorts.
        for req, s_t, e_t in (
            (SessionsRequest(), "2026-12-20T19:10:00Z", "2026-12-20T19:50:00Z"),
            (SessionsRequest(filters={"country": ["US"]}), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"),
            (SessionsRequest(flagged_only=True), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"),
            (SessionsRequest(streaming_only=True), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"),
            (SessionsRequest(sort_by="unique_urls"), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"),
            (SessionsRequest(sort_by="median_rtt_ms"), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"),
        ):
            _clear_caches()
            client.calls.clear()
            sessions.sessions_endpoint(svc, req, s_t, e_t)
            assert not any(SESSION_GAP_BUCKETS_TABLE in sql for sql in client.calls)

        # Short batch inside the same 30-min bucket (batch2 writes agg, misses session_gap_buckets).
        _seed_batch(
            db,
            _SERVICE_ID,
            "miss-sess-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 19, 20, tzinfo=UTC),
                    "client_ip": "198.51.100.2",
                    "ja4": "j2",
                    "status": 200,
                }
            ],
            emit_session_rollup=False,
        )
        _clear_caches()
        client.calls.clear()
        res_short = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="req_count"), "2026-12-20T19:00:00Z", "2026-12-20T20:00:00Z"
        )
        assert res_short["total"] == 2
        assert not any("/* sessions:page */" in s and SESSION_GAP_BUCKETS_TABLE in s for s in client.calls)

        # Uncovered bucket in 20:00-20:30.
        _seed_batch(
            db,
            _SERVICE_ID,
            "uncov-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 20, 5, tzinfo=UTC),
                    "client_ip": "198.51.100.3",
                    "ja4": "j3",
                    "status": 200,
                }
            ],
            emit_session_rollup=False,
        )
        _clear_caches()
        client.calls.clear()
        res_uncov = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="req_count"), "2026-12-20T20:00:00Z", "2026-12-20T20:30:00Z"
        )
        assert res_uncov["total"] == 1
        assert not any("/* sessions:page */" in s and SESSION_GAP_BUCKETS_TABLE in s for s in client.calls)

        # Unfenced/pending row in 21:00-21:30 triggers visibility failure and cache.
        _seed_batch(
            db,
            _SERVICE_ID,
            "pend-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 21, 5, tzinfo=UTC),
                    "client_ip": "198.51.100.4",
                    "ja4": "j4",
                    "status": 200,
                }
            ],
            sess_state="pending",
        )
        _clear_caches()
        client.calls.clear()
        res_pend = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="req_count"), "2026-12-20T21:00:00Z", "2026-12-20T21:30:00Z"
        )
        assert res_pend["total"] == 1
        assert not any("/* sessions:page */" in s and SESSION_GAP_BUCKETS_TABLE in s for s in client.calls)
        assert len(sessions._session_rollup_visibility_cache) == 1
        assert sessions._invalidate_session_rollup_visibility_cache(_SERVICE_ID) == 1
        assert len(sessions._session_rollup_visibility_cache) == 0

        # Orphan bucket (session_gap_buckets present without request_aggregates).
        _seed_batch(
            db,
            _SERVICE_ID,
            "orphan-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 22, 5, tzinfo=UTC),
                    "client_ip": "198.51.100.5",
                    "ja4": "j5",
                    "status": 200,
                }
            ],
            emit_agg=False,
        )
        _clear_caches()
        client.calls.clear()
        res_orphan = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="req_count"), "2026-12-20T22:00:00Z", "2026-12-20T22:30:00Z"
        )
        assert res_orphan["total"] == 1
        assert not any("/* sessions:page */" in s and SESSION_GAP_BUCKETS_TABLE in s for s in client.calls)

        # Active live ingest (pending receipt, no unfenced rows) in a clean 23:00-23:30 bucket
        # should STILL SERVE rollup reads.
        _seed_batch(
            db,
            _SERVICE_ID,
            "live-ok-b",
            [
                {
                    "ts": datetime(2026, 12, 20, 23, 5, tzinfo=UTC),
                    "client_ip": "198.51.100.6",
                    "ja4": "j6",
                    "status": 200,
                }
            ],
        )
        pend_bid = publication_batch_uuid(
            _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id("live-pend:session_gap_buckets")
        )
        _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", pend_bid, "pending")
        _clear_caches()
        client.calls.clear()
        res_live = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="req_count"), "2026-12-20T23:00:00Z", "2026-12-20T23:30:00Z"
        )
        assert res_live["total"] == 1
        assert any("/* sessions:page */" in s and SESSION_GAP_BUCKETS_TABLE in s for s in client.calls)


def test_sessions_rollup_gap_bucket_caps_and_parse() -> None:
    base = datetime(2026, 12, 20, 19, 0, tzinfo=UTC)

    def _ts(slot: int) -> int:
        return int((base + timedelta(minutes=30 * slot)).timestamp())

    assert sessions._MAX_SESSION_GAP_BUCKETS == 4
    assert sessions._MAX_SESSION_GAP_SPANS == 4
    assert sessions._parse_session_gap_buckets(
        {"gap_count": 0, "gap_buckets": []}, base, base + timedelta(hours=2)
    ) == (
        (),
        (),
    )
    # 4 buckets (2h) fits in a 24h window; 5 buckets (2.5h) exceeds the raw-stitch cap.
    four = [_ts(i) for i in range(4)]
    assert sessions._parse_session_gap_buckets(
        {"gap_count": 4, "gap_buckets": four}, base, base + timedelta(hours=24)
    ) == (
        tuple(base + timedelta(minutes=30 * i) for i in range(4)),
        ((base, base + timedelta(hours=2)),),
    )
    five = [_ts(i) for i in range(5)]
    assert (
        sessions._parse_session_gap_buckets({"gap_count": 5, "gap_buckets": five}, base, base + timedelta(hours=24))
        is None
    )
    # >50% of window falls back.
    assert (
        sessions._parse_session_gap_buckets(
            {"gap_count": 3, "gap_buckets": [_ts(0), _ts(1), _ts(2)]},
            base,
            base + timedelta(minutes=150),
        )
        is None
    )
    # > _MAX_SESSION_GAP_BUCKETS falls back.
    assert (
        sessions._parse_session_gap_buckets(
            {"gap_count": sessions._MAX_SESSION_GAP_BUCKETS + 1, "gap_buckets": []},
            base,
            base + timedelta(days=7),
        )
        is None
    )
    # > _MAX_SESSION_GAP_SPANS disjoint spans falls back.
    many = [_ts(i * 2) for i in range(sessions._MAX_SESSION_GAP_SPANS + 1)]
    assert (
        sessions._parse_session_gap_buckets(
            {"gap_count": len(many), "gap_buckets": many},
            base,
            base + timedelta(days=7),
        )
        is None
    )
    # Truncated, misaligned, and bool entries fail closed.
    assert (
        sessions._parse_session_gap_buckets({"gap_count": 2, "gap_buckets": [_ts(0)]}, base, base + timedelta(hours=4))
        is None
    )
    assert (
        sessions._parse_session_gap_buckets(
            {"gap_count": 1, "gap_buckets": [_ts(0) + 60]}, base, base + timedelta(hours=4)
        )
        is None
    )
    assert (
        sessions._parse_session_gap_buckets({"gap_count": 1, "gap_buckets": [True]}, base, base + timedelta(hours=4))
        is None
    )
    # Contiguous buckets coalesce into spans while retaining exact excluded timestamps.
    got = sessions._parse_session_gap_buckets(
        {"gap_count": 3, "gap_buckets": [_ts(1), _ts(2), _ts(4)]},
        base,
        base + timedelta(hours=4),
    )
    assert got == (
        (
            base + timedelta(minutes=30),
            base + timedelta(minutes=60),
            base + timedelta(minutes=120),
        ),
        (
            (base + timedelta(minutes=30), base + timedelta(minutes=90)),
            (base + timedelta(minutes=120), base + timedelta(minutes=150)),
        ),
    )


def test_sessions_rollup_partial_gap_stitching_and_logging_parity(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    caplog.set_level(logging.INFO, logger="backend.high_scale.sessions")
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        # 6 interior 30m buckets: 19:00 ok, 19:30 ok, 20:00 short, 20:30 uncovered, 21:00 orphan, 21:30 ok.
        _seed_batch(
            db,
            _SERVICE_ID,
            "good-b",
            [
                {"ts": datetime(2026, 12, 20, 19, 20, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": datetime(2026, 12, 20, 19, 45, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": datetime(2026, 12, 20, 20, 10, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": datetime(2026, 12, 20, 21, 32, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "short-b",
            [{"ts": datetime(2026, 12, 20, 20, 20, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"}],
            emit_session_rollup=False,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "uncov-b",
            [
                {"ts": datetime(2026, 12, 20, 20, 35, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": datetime(2026, 12, 20, 20, 40, tzinfo=UTC), "client_ip": "198.51.100.2", "ja4": "j2"},
            ],
            emit_session_rollup=False,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "orphan-b",
            [
                {"ts": datetime(2026, 12, 20, 21, 5, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": datetime(2026, 12, 20, 21, 10, tzinfo=UTC), "client_ip": "", "ja4": "j3"},
            ],
            emit_agg=False,
        )
        svc, client = _make_service(db)

        for start_s, end_s in (
            ("2026-12-20T19:00:00Z", "2026-12-20T22:00:00Z"),
            ("2026-12-20T18:50:00Z", "2026-12-20T22:10:00Z"),
        ):
            req = SessionsRequest(sort_by="req_count", sort_dir="desc")
            _clear_caches()
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
            raw_res = sessions.sessions_endpoint(svc, req, start_s, end_s)

            _clear_caches()
            client.calls.clear()
            caplog.clear()
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
            stitched_res = sessions.sessions_endpoint(svc, req, start_s, end_s)
            assert stitched_res == raw_res

            page_sql = next(s for s in client.calls if "/* sessions:page */" in s)
            assert SESSION_GAP_BUCKETS_TABLE in page_sql
            assert "PREWHERE service_id={service_id:String}" in page_sql
            assert "gap_bucket NOT IN (" in page_sql
            import re

            assert re.search(
                r"FROM\s+session_gap_buckets\s+"
                r"PREWHERE\s+service_id=\{service_id:String\}\s+"
                r"AND\s+gap_bucket\s*>=\s*\{sgb_start:DateTime64\(3\)\}\s+"
                r"AND\s+gap_bucket\s*<\s*\{sgb_end:DateTime64\(3\)\}.*?"
                r"AND\s+publication_state='visible'\s+"
                r"WHERE\s+",
                page_sql,
                re.DOTALL,
            )
            for bad_ts in ("2026-12-20 20:00:00", "2026-12-20 20:30:00", "2026-12-20 21:00:00"):
                assert bad_ts in page_sql
            log_text = "\n".join(r.getMessage() for r in caplog.records)
            assert "reason=stitching_gaps" in log_text
            assert "gap_buckets=" in log_text and "gap_spans=" in log_text and "s_unfenced=0" in log_text
            assert "198.51.100." not in log_text and "j1" not in log_text


def test_sessions_rollup_gap_cap_falls_back_to_packed_and_coalesces_adjacent_edge(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    caplog.set_level(logging.INFO, logger="backend.high_scale.sessions")
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        base = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
        # 12 interior 30m buckets (6h window): 7 covered, 5 gap buckets (2.5h > cap of 4 buckets / 2h).
        ok_rows = [
            {"ts": base + timedelta(minutes=30 * slot + 5), "client_ip": "198.51.100.1", "ja4": "j1"}
            for slot in range(12)
            if slot < 7
        ]
        gap_rows = [
            {"ts": base + timedelta(minutes=30 * slot + 10), "client_ip": "198.51.100.2", "ja4": "j2"}
            for slot in range(7, 12)
        ]
        bids = _seed_batch(db, _SERVICE_ID, "cap-ok", ok_rows)
        _seed_batch(db, _SERVICE_ID, "cap-gap", gap_rows, emit_session_rollup=False)
        edge_rows = [
            {"ts": base - timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"},
            {"ts": base + timedelta(hours=6, minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"},
        ]
        _seed_batch(db, _SERVICE_ID, "cap-edge", edge_rows)

        svc, client = _make_service(db)
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        fence_marker = (
            "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
            "WHERE service_id={service_id:String} AND domain='request' "
            "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
        )
        vis_batches = ", ".join(
            f"toUUID('{b}')"
            for b in (
                bids["request"],
                publication_batch_uuid(_SERVICE_ID, "request", "1", build_batch_id_from_manifest_id("cap-gap:request")),
                publication_batch_uuid(
                    _SERVICE_ID, "request", "1", build_batch_id_from_manifest_id("cap-edge:request")
                ),
            )
        )
        monkeypatch.setattr(
            client,
            "rewrite_publication_fence",
            lambda sql, _p=None: sql.replace(fence_marker, f"batch_id IN ({vis_batches})"),
            raising=False,
        )

        # 5 gap buckets exceeds _MAX_SESSION_GAP_BUCKETS (4): must fall back to packed raw query with exact parity.
        req = SessionsRequest(sort_by="req_count", sort_dir="desc")
        start_s = base.isoformat()
        end_s = (base + timedelta(hours=6)).isoformat()
        _clear_caches()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        raw_res = sessions.sessions_endpoint(svc, req, start_s, end_s)

        _clear_caches()
        client.calls.clear()
        caplog.clear()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        fallback_res = sessions.sessions_endpoint(svc, req, start_s, end_s)
        assert fallback_res == raw_res
        page_sql = next(s for s in client.calls if "/* sessions:page */" in s)
        assert SESSION_GAP_BUCKETS_TABLE not in page_sql
        assert "needs_fallback" in page_sql
        assert "reason=gap_limit_exceeded" in "\n".join(r.getMessage() for r in caplog.records)

        # Adjacent edge + gap span coalesces into one raw request_facts branch (2 total branches instead of 3).
        # Window [18:50, 21:10) has interior 19:00..21:00 (4 buckets): 19:00 is a gap (1 <= 4, 1*2 <= 4),
        # and 19:30, 20:00, 20:30 are covered. Leading edge [18:50, 19:00) touches [19:00, 19:30).
        adj_start = datetime(2026, 12, 20, 18, 50, tzinfo=UTC)
        adj_end = datetime(2026, 12, 20, 21, 10, tzinfo=UTC)
        adj_ok_bids = _seed_batch(
            db,
            _SERVICE_ID,
            "adj-ok",
            [
                {"ts": datetime(2026, 12, 20, 18, 55, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"},
                {"ts": datetime(2026, 12, 20, 19, 35, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"},
                {"ts": datetime(2026, 12, 20, 20, 5, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"},
                {"ts": datetime(2026, 12, 20, 20, 35, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"},
                {"ts": datetime(2026, 12, 20, 21, 5, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"},
            ],
        )
        adj_gap_bids = _seed_batch(
            db,
            _SERVICE_ID,
            "adj-gap",
            [{"ts": datetime(2026, 12, 20, 19, 10, tzinfo=UTC), "client_ip": "198.51.100.4", "ja4": "j4"}],
            emit_session_rollup=False,
        )
        adj_vis = f"toUUID('{adj_ok_bids['request']}'), toUUID('{adj_gap_bids['request']}')"
        monkeypatch.setattr(
            client,
            "rewrite_publication_fence",
            lambda sql, _p=None: sql.replace(fence_marker, f"batch_id IN ({adj_vis})"),
            raising=False,
        )
        _clear_caches()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        adj_raw = sessions.sessions_endpoint(svc, req, adj_start.isoformat(), adj_end.isoformat())

        _clear_caches()
        client.calls.clear()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        adj_stitched = sessions.sessions_endpoint(svc, req, adj_start.isoformat(), adj_end.isoformat())
        assert adj_stitched == adj_raw
        adj_page_sql = next(s for s in client.calls if "/* sessions:page */" in s).split("gap_buckets AS (", 1)[1]
        assert adj_page_sql.count("FROM request_facts_v2") == 2
        assert adj_page_sql.count("UNION ALL") == 2

    # v1 subsecond edge + adjacent whole-second gap stays separate when is_real_ch=True.
    v1_sources, _ = sessions._session_rollup_sources(
        svc,
        table="request_facts",
        req_ts_sql=sessions.request_timestamp_sql("request_facts"),
        int_start=datetime(2026, 12, 20, 19, 0, tzinfo=UTC),
        int_end=datetime(2026, 12, 20, 21, 0, tzinfo=UTC),
        edges=[(datetime(2026, 12, 20, 18, 50, 0, 250000, tzinfo=UTC), datetime(2026, 12, 20, 19, 0, tzinfo=UTC))],
        is_real_ch=True,
        gap_buckets=(datetime(2026, 12, 20, 19, 0, tzinfo=UTC),),
        gap_spans=((datetime(2026, 12, 20, 19, 0, tzinfo=UTC), datetime(2026, 12, 20, 19, 30, tzinfo=UTC)),),
    )
    assert len(v1_sources.arms) == 2


def test_sessions_rollup_coverage_cache_hit_watermark_and_invalidation(monkeypatch: pytest.MonkeyPatch) -> None:
    from dataclasses import replace

    from backend.repositories.utils.response_cache import invalidate_service_cache
    from backend.utils.bounded_cache import CacheRegistry

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        _seed_batch(
            db,
            _SERVICE_ID,
            "cov-ok",
            [{"ts": datetime(2026, 12, 20, 19, 5, tzinfo=UTC), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        svc, client = _make_service(db)
        _clear_caches()
        int_start = datetime(2026, 12, 20, 19, 0, tzinfo=UTC)
        int_end = datetime(2026, 12, 20, 19, 30, tzinfo=UTC)

        # First call populates both visibility and coverage caches.
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, int_start, int_end) == ((), ())
        assert len(client.calls) == 1
        assert len(sessions._session_rollup_visibility_cache) == 1
        assert len(sessions._session_rollup_coverage_cache) == 1

        # Warm hit skips coverage SQL completely.
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, int_start, int_end) == ((), ())
        assert client.calls == []

        # Watermark change misses coverage cache even while visibility stays warm.
        bumped_svc = HighScaleService(
            service_id=_SERVICE_ID,
            client=client,  # type: ignore[arg-type]
            cursor_secret=b"test-secret",
            request_watermark=replace(svc.request_watermark, last_visible_event_id="e2"),  # type: ignore[arg-type]
        )
        client.calls.clear()
        assert sessions._session_rollup_coverage(bumped_svc, int_start, int_end) == ((), ())
        assert len(client.calls) == 1
        assert "s_unfenced" not in client.calls[0]

        # Invalidation for another service preserves entries; matching service clears them.
        invalidate_service_cache("other-service", scope="ingest")
        client.calls.clear()
        assert sessions._session_rollup_coverage(bumped_svc, int_start, int_end) == ((), ())
        assert client.calls == []

        invalidate_service_cache(_SERVICE_ID, scope="ingest")
        assert len(sessions._session_rollup_coverage_cache) == 0
        assert len(sessions._session_rollup_visibility_cache) == 0
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, int_start, int_end) == ((), ())
        assert len(client.calls) == 1 and "s_unfenced" in client.calls[0]
        assert client.calls[0].count(f"FROM {SESSION_GAP_BUCKETS_TABLE}") == 1

        # Non-visibility miss (_COV_MISS) is cached and avoids repeating coverage SQL.
        miss_start = datetime(2026, 12, 20, 20, 0, tzinfo=UTC)
        miss_end = datetime(2026, 12, 20, 20, 30, tzinfo=UTC)
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, miss_start, miss_end) is None
        assert len(client.calls) == 1
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, miss_start, miss_end) is None
        assert client.calls == []

        # Orphaned pending rows alongside visible rows stay on the fenced rollup path without caching clean visibility.
        _seed_batch(
            db,
            _SERVICE_ID,
            "cov-pend",
            [{"ts": datetime(2026, 12, 20, 19, 10, tzinfo=UTC), "client_ip": "198.51.100.2", "ja4": "j2"}],
            sess_state="pending",
            emit_agg=False,
        )
        sessions._session_rollup_visibility_cache.clear()
        assert len(sessions._session_rollup_coverage_cache) >= 1
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, int_start, int_end) == ((), ())
        assert any("s_unfenced" in s for s in client.calls)
        vis_key = (
            _SERVICE_ID,
            sessions.client_cache_token(client),
            sessions.normalize_cache_bound(int_start),
            sessions.normalize_cache_bound(int_end),
        )
        assert vis_key not in sessions._session_rollup_visibility_cache
        assert (*vis_key, sessions._watermark_cache_key(svc)) not in sessions._session_rollup_coverage_cache
        client.calls.clear()
        assert sessions._session_rollup_coverage(svc, int_start, int_end) == ((), ())
        assert any("s_unfenced" in s for s in client.calls)

        # Clean lookup populates coverage cache again so CacheRegistry.clear can be verified.
        clean_start = datetime(2026, 12, 20, 21, 0, tzinfo=UTC)
        clean_end = datetime(2026, 12, 20, 21, 30, tzinfo=UTC)
        _seed_batch(
            db,
            _SERVICE_ID,
            "cov-clean-after",
            [{"ts": datetime(2026, 12, 20, 21, 5, tzinfo=UTC), "client_ip": "198.51.100.3", "ja4": "j3"}],
        )
        assert sessions._session_rollup_coverage(svc, clean_start, clean_end) == ((), ())
        assert CacheRegistry.clear("high_scale.sessions._session_rollup_coverage_cache") is True
        assert len(sessions._session_rollup_coverage_cache) == 0


def test_packed_sessions_sql_assume_bounds_enforced_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    with _isolated_chdb() as (db, _name):
        _setup_tables(db)
        base = datetime(2026, 12, 20, 19, 0, tzinfo=UTC)
        end = base + timedelta(hours=1)
        base_s = int(base.timestamp())
        end_s = int(end.timestamp()) + 1
        bids = _seed_batch(
            db,
            _SERVICE_ID,
            "pk-b",
            [
                {"ts": base + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": base + timedelta(minutes=40), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": base + timedelta(minutes=10), "client_ip": "2001:db8::1", "ja4": "j2"},
            ],
        )

        for table, allow_ipv6 in (
            ("request_facts_v2", True),
            ("request_facts", True),
            ("request_facts_v2", False),
            ("request_facts", False),
        ):
            where = (
                f"service_id = '{_SERVICE_ID}' "
                f"AND event_timestamp >= toDateTime({base_s}, 'UTC') "
                f"AND event_timestamp < toDateTime({end_s}, 'UTC')"
            )
            guarded = sessions._build_packed_sessions_page_sql(
                where,
                ja4_values=["", "j1", "j2"],
                base_s=base_s,
                end_s=end_s,
                sort_by="session_start",
                sort_dir="desc",
                allow_ipv6=allow_ipv6,
                table=table,
                assume_bounds_enforced=False,
            )
            enforced = sessions._build_packed_sessions_page_sql(
                where,
                ja4_values=["", "j1", "j2"],
                base_s=base_s,
                end_s=end_s,
                sort_by="session_start",
                sort_dir="desc",
                allow_ipv6=allow_ipv6,
                table=table,
                assume_bounds_enforced=True,
            )
            assert guarded is not None and enforced is not None
            g_sql, g_params = guarded
            e_sql, e_params = enforced
            assert "max_s" not in e_sql
            assert e_sql.count("event_timestamp >= toDateTime(") == 1
            assert g_sql.count("event_timestamp >= toDateTime(") == (
                3 if (allow_ipv6 and table == "request_facts_v2") else 2
            )
            if allow_ipv6 and table == "request_facts":
                assert "IPv6NumToString(_ip16) = client_ip" in e_sql

            common_params = {
                "min_reqs_flag": sessions._DEFAULT_MIN_REQS_FLAG,
                "min_4xx_pct_flag": sessions._DEFAULT_MIN_4XX_PCT_FLAG,
                "limit": 20,
                "offset": 0,
            }
            g_rows = _query_json(
                db, _render_sql(rewrite_materialized_cf_sql(g_sql, g_params), {**g_params, **common_params})
            )
            e_rows = _query_json(
                db, _render_sql(rewrite_materialized_cf_sql(e_sql, e_params), {**e_params, **common_params})
            )
            assert e_rows == g_rows

        # sessions_endpoint omits redundant bounds when not precise_bounds and retains them when precise_bounds.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        svc, client = _make_service(db)
        vis_batch = bids["request"]
        fence_marker = (
            "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
            "WHERE service_id={service_id:String} AND domain='request' "
            "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
        )
        monkeypatch.setattr(
            client,
            "rewrite_publication_fence",
            lambda sql, _p=None: sql.replace(fence_marker, f"batch_id = toUUID('{vis_batch}')"),
            raising=False,
        )

        _clear_caches()
        client.calls.clear()
        sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="session_start", sort_dir="desc"), base.isoformat(), end.isoformat()
        )
        page_exact = next(s for s in client.calls if "/* sessions:page */" in s)
        assert "needs_fallback" in page_exact
        assert "max_s" not in page_exact
        assert "event_timestamp < toDateTime(" not in page_exact

        _clear_caches()
        client.calls.clear()
        sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc"),
            (base + timedelta(milliseconds=250)).isoformat(),
            end.isoformat(),
        )
        page_precise = next(s for s in client.calls if "/* sessions:page */" in s)
        assert "needs_fallback" in page_precise
        assert "max_s" not in page_precise
        assert "event_timestamp < toDateTime(" not in page_precise
        assert "event_timestamp >= {start_time:DateTime64(3)}" in page_precise


def test_session_rollup_catches_overcount_gap_bucket(caplog: pytest.LogCaptureFixture) -> None:
    base = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end = base + timedelta(hours=2)
    extra_bid = str(uuid4())
    with _isolated_chdb() as (db, _):
        _setup_tables(db)
        _seed_batch(
            db,
            _SERVICE_ID,
            "b1",
            [
                {"ts": base + timedelta(minutes=5), "client_ip": "198.51.100.1"},
                {"ts": base + timedelta(minutes=35), "client_ip": "198.51.100.2"},
            ],
        )
        _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", extra_bid, "visible")
        db.query(
            f"INSERT INTO {SESSION_GAP_BUCKETS_TABLE} "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs) "
            f"VALUES ('{_SERVICE_ID}', toDateTime('2026-12-20 10:00:00', 'UTC'), 1, "
            f"toIPv6('198.51.100.99'), '', '{extra_bid}', 'visible', 1, 2, 10)"
        )
        svc, _ = _make_service(db)
        _clear_caches()
        with caplog.at_level("INFO", logger=sessions.logger.name):
            cov = sessions._session_rollup_coverage(svc, base, end)
        assert cov is not None
        gap_buckets, _ = cov
        assert gap_buckets == (base,)
        assert "short=1" in "\n".join(r.getMessage() for r in caplog.records)
