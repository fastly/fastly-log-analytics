"""Unit and chdb parity tests for high-scale security rollup reads (R21e #4)."""

from __future__ import annotations

import json
import re
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from backend.core.clickhouse.constants import REQUEST_AGGREGATES_TABLE, REQUEST_AGGREGATES_V2_TABLE
from backend.high_scale import hourly_rollup as hr
from backend.high_scale import ingest_controller as ic
from backend.high_scale import security as hs_security
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService

pytestmark = pytest.mark.no_postgres

_SERVICE_ID = "svc-sec-agg-rollup"
_BATCH_VISIBLE = "11111111-1111-1111-1111-111111111111"
_BATCH_PENDING = "22222222-2222-2222-2222-222222222222"
_BARE_V1_RE = re.compile(r"\brequest_aggregates\b")
_V2_RE = re.compile(r"\brequest_aggregates_v2\b")


def _clear_caches() -> None:
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()


def _watermark(service_id: str = _SERVICE_ID) -> ServingWatermark:
    return ServingWatermark(
        service_id=service_id,
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 20, 6, 0, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


class _RecordingRealClient:
    enable_hourly_rollups = True

    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        del settings
        bound = dict(params or {})
        self.calls.append((sql, bound))
        return self._handler(sql, bound) if callable(self._handler) else []


def _service(client: Any, sid: str = _SERVICE_ID) -> HighScaleService:
    return HighScaleService(
        service_id=sid,
        client=client,
        cursor_secret=b"sec-agg-rollup-secret-32-bytes!!",
        request_watermark=lambda: _watermark(sid),
    )


def test_security_rollup_routing_and_gating(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    start_3h = "2026-12-20T00:00:00Z"
    end_3h = "2026-12-20T03:00:00Z"
    start_1h = "2026-12-20T01:00:00Z"
    end_1h = "2026-12-20T02:00:00Z"

    # 1. All 4 rollup metrics alone hit zero request_facts queries and stay exact even on 30d.
    _clear_caches()
    client = _RecordingRealClient()
    res_30d = hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        "2026-11-20T00:00:00Z",
        "2026-12-20T00:00:00Z",
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    ).model_dump(by_alias=True)
    assert len(client.calls) == 1
    sql_30d = client.calls[0][0]
    assert "/* hs_security:security_agg_rollup */" in sql_30d
    assert "request_aggregates_1h_v2" in sql_30d
    assert "request_facts" not in sql_30d
    assert "domain='request_aggregate'" in sql_30d
    assert "argMax(publication_state, manifest_version) = 'visible'" in sql_30d
    assert res_30d["_approx"] is False

    # 2. 5-min bucket_seconds on a >2h window keeps fp/proxy/ipv6 on hourly rollup and verified_bots_ts on minute table.
    _clear_caches()
    client = _RecordingRealClient()
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        start_3h,
        end_3h,
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    )
    tags = {sql.split("*/", 1)[0].strip() for sql, _ in client.calls}
    assert tags == {"/* hs_security:security_agg_rollup", "/* hs_security:verified_bots_ts"}
    rollup_sql = next(sql for sql, _ in client.calls if "/* hs_security:security_agg_rollup */" in sql)
    vb_sql = next(sql for sql, _ in client.calls if "/* hs_security:verified_bots_ts */" in sql)
    assert "request_aggregates_1h_v2" in rollup_sql
    assert "waf_sig_ind" not in rollup_sql
    assert "FROM request_aggregates " in vb_sql
    assert "request_aggregates_1h_v2" not in vb_sql
    assert "request_facts" not in vb_sql

    # 3. Aligned 1h window with 5-min bucket_seconds keeps fp/proxy/ipv6 on hourly rollup and verified_bots_ts on minute table.
    _clear_caches()
    client = _RecordingRealClient()
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        start_1h,
        end_1h,
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    )
    tags = {sql.split("*/", 1)[0].strip() for sql, _ in client.calls}
    assert tags == {"/* hs_security:security_agg_rollup", "/* hs_security:verified_bots_ts"}
    rollup_sql = next(sql for sql, _ in client.calls if "/* hs_security:security_agg_rollup */" in sql)
    vb_sql = next(sql for sql, _ in client.calls if "/* hs_security:verified_bots_ts */" in sql)
    assert "request_aggregates_1h_v2" in rollup_sql
    assert "waf_sig_ind" not in rollup_sql
    assert "FROM request_aggregates " in vb_sql
    assert "request_aggregates_1h_v2" not in vb_sql
    assert "request_facts" not in vb_sql

    # 3b. Sub-hour window with 5-min bucket_seconds folds all 4 into one minute-level rollup query.
    _clear_caches()
    client = _RecordingRealClient()
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        "2026-12-20T01:15:00Z",
        end_1h,
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    )
    assert len(client.calls) == 1
    assert "FROM request_aggregates " in client.calls[0][0]
    assert "request_aggregates_1h_v2" not in client.calls[0][0]
    assert "waf_sig_ind" in client.calls[0][0]

    # 4. Non-minute-aligned bucket_seconds keeps verified_bots_ts on request_facts while others use aggregates.
    for bad_bs in (30, 500):
        _clear_caches()
        client = _RecordingRealClient()
        hs_security.security_aggregates(
            _service(client),
            SimpleNamespace(filters={}, bucket_seconds=bad_bs),
            start_1h,
            end_1h,
            sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
        )
        vb_sql = next(sql for sql, _ in client.calls if "/* hs_security:verified_bots_ts */" in sql)
        rollup_sql = next(sql for sql, _ in client.calls if "/* hs_security:security_agg_rollup */" in sql)
        assert "FROM request_facts" in vb_sql
        assert "FROM request_aggregates " in rollup_sql

    # 5. Filtered windows and sub-minute windows with no whole interior minute stay on request_facts;
    # partial-minute windows with a whole interior split rollup + raw sub-minute edges.
    for req_filters, s_time, e_time in (
        ({"country": {"mode": "include", "values": ["US"]}}, start_1h, end_1h),
        ({}, "2026-12-20T01:00:15Z", "2026-12-20T01:00:45Z"),
    ):
        _clear_caches()
        client = _RecordingRealClient()
        hs_security.security_aggregates(
            _service(client),
            SimpleNamespace(filters=req_filters, bucket_seconds=300),
            s_time,
            e_time,
            sections={"fingerprint_coverage", "req_size_dist", "ipv6_adoption", "proxy_dist", "conn_reuse_dist"},
        )
        win_row_calls = [sql for sql, _ in client.calls if "/* hs_network:window_rows */" in sql]
        fact_calls = [sql for sql, _ in client.calls if "/* hs_network:window_rows */" not in sql]
        assert len(win_row_calls) <= 1
        assert len(fact_calls) == 1
        ov_sql = fact_calls[0]
        assert "/* hs_security:overview_5in1 */" in ov_sql
        assert "tls_ciphers_sha" in ov_sql and "is_ipv6" in ov_sql and "p_type" in ov_sql

    _clear_caches()
    client = _RecordingRealClient()
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        "2026-12-20T01:00:15Z",
        "2026-12-20T02:00:45Z",
        sections={"fingerprint_coverage", "req_size_dist", "ipv6_adoption", "proxy_dist", "conn_reuse_dist"},
    )
    partial_rollup_sql, partial_params = next(
        (sql, p) for sql, p in client.calls if "/* hs_security:security_agg_rollup */" in sql
    )
    assert "FROM request_aggregates " in partial_rollup_sql
    assert "UNION ALL" in partial_rollup_sql
    assert "FROM request_facts " in partial_rollup_sql
    assert partial_params["int_start"] == datetime(2026, 12, 20, 1, 1, 0, tzinfo=UTC)
    assert partial_params["int_end"] == datetime(2026, 12, 20, 2, 0, 0, tzinfo=UTC)
    assert partial_params["edge_0_s"] == datetime(2026, 12, 20, 1, 0, 15, tzinfo=UTC)
    assert partial_params["edge_0_e"] == datetime(2026, 12, 20, 1, 1, 0, tzinfo=UTC)
    assert partial_params["edge_1_s"] == datetime(2026, 12, 20, 2, 0, 0, tzinfo=UTC)
    assert partial_params["edge_1_e"] == datetime(2026, 12, 20, 2, 0, 45, tzinfo=UTC)
    assert "toStartOfMinute(" not in partial_rollup_sql

    # 6. HIGH_SCALE_AGG_V2_READ=1 switches all 4 reads cleanly to request_aggregates_v2 with separate memo keys.
    _clear_caches()
    client = _RecordingRealClient(
        lambda sql, _p: (
            [{"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 9, "cnt2": 0}]
            if _V2_RE.search(sql)
            else [{"dimension": "p_type", "bucket_ts": 0, "key": "anonymous", "cnt": 2, "cnt2": 0}]
        )
    )
    svc = _service(client)
    v1_res = hs_security.security_aggregates(
        svc,
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_1h,
        end_1h,
        sections={"proxy_dist"},
    ).model_dump()
    assert v1_res["proxy_dist"] == [{"type": "anonymous", "count": 2}]
    assert _BARE_V1_RE.search(client.calls[0][0]) and not _V2_RE.search(client.calls[0][0])

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    v2_res = hs_security.security_aggregates(
        svc,
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_1h,
        end_1h,
        sections={"proxy_dist"},
    ).model_dump()
    assert v2_res["proxy_dist"] == [{"type": "hosting", "count": 9}]
    assert _V2_RE.search(client.calls[1][0]) and not _BARE_V1_RE.search(client.calls[1][0])

    # 7. When NGWAF workspace is configured, req_size_dist + ngwaf_combined keeps unenriched_vb check on request_facts
    # while fingerprint_coverage reads from request_aggregates.
    _clear_caches()
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "ws-1")
    client = _RecordingRealClient()
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_1h,
        end_1h,
        sections={"fingerprint_coverage", "req_size_dist", "ngwaf_verified_bots", "ngwaf_verified_bots_ts"},
    )
    ov_sql = next(sql for sql, _ in client.calls if "/* hs_security:overview_5in1 */" in sql)
    fp_sql = next(sql for sql, _ in client.calls if "/* hs_security:fingerprint_coverage */" in sql)
    assert "countIf(has_unenriched_vb) AS unenriched_vb" in ov_sql
    assert "req_header_bytes" in ov_sql
    assert "tls_ciphers_sha" not in ov_sql and "is_ipv6" not in ov_sql and "p_type" not in ov_sql
    assert "FROM request_aggregates " in fp_sql


def test_proxy_type_normalize_is_idempotent() -> None:
    for code, name in hs_security._PROXY_TYPE_DECODE.items():
        assert hs_security._normalize_proxy_type(code) == name
        assert hs_security._normalize_proxy_type(name) == name
    for passthrough in ("-", "vpn", "custom-proxy", ""):
        assert hs_security._normalize_proxy_type(passthrough) == passthrough


class _ChdbClient:
    enable_hourly_rollups = True

    def __init__(self, db: Any) -> None:
        self.db = db
        self.lock = threading.Lock()
        self.sqls: list[str] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def _format_param_value(self, value: Any) -> str:
        from backend.core.clickhouse.params import _date_value

        return _date_value(value) if isinstance(value, datetime) else str(value)

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        del settings
        self.sqls.append(sql)
        bound = {k: self._format_param_value(v) for k, v in (params or {}).items()}
        with self.lock:
            raw = str(self.db.query(sql, "JSON", params=bound))
        return json.loads(raw)["data"] if raw.strip() else []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        values_sql: list[str] = []
        for row in rows:
            rendered: list[str] = []
            for item in row:
                if isinstance(item, datetime):
                    rendered.append(f"'{item.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}'")
                elif isinstance(item, str):
                    rendered.append("'" + item.replace("\\", "\\\\").replace("'", "\\'") + "'")
                elif isinstance(item, UUID):
                    rendered.append(f"'{item}'")
                else:
                    rendered.append(str(item))
            values_sql.append(f"({', '.join(rendered)})")
        with self.lock:
            self.db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {', '.join(values_sql)}")


def _load_agg_ddl() -> str:
    raw = Path("backend/high_scale/sql/request_schema.sql").read_text(encoding="utf-8")
    tables = (
        REQUEST_AGGREGATES_TABLE,
        REQUEST_AGGREGATES_V2_TABLE,
        hr.HOURLY_V2_TABLE,
        hr.HOURLY_V2_MARKER_TABLE,
        hr.HOURLY_V2_DIRTY_TABLE,
    )
    stmts: list[str] = []
    for chunk in raw.split(";"):
        stmt = chunk.strip()
        if any(
            stmt.startswith(f"CREATE TABLE IF NOT EXISTS {tbl}\n") or f"\nCREATE TABLE IF NOT EXISTS {tbl}\n" in stmt
            for tbl in tables
        ):
            stmt = re.sub(r"ReplicatedReplacingMergeTree\(([^)]*)\)\s*\([^)]*\)", r"ReplacingMergeTree(\1)", stmt)
            stmt = re.sub(r"ReplicatedMergeTree\([^)]*\)", "MergeTree()", stmt)
            stmts.append(stmt)
    assert len(stmts) == len(tables)
    return ";\n".join(stmts) + ";"


def _esc(val: str) -> str:
    return val.replace("\\", "\\\\").replace("'", "\\'")


def _seed_parity_db(db: Any, raw_rows: tuple[dict[str, Any], ...], *, populate_v1: bool, populate_v2: bool) -> None:
    ddl = _load_agg_ddl()
    db.query(f"""
        SET session_timezone='UTC';
        SET date_time_input_format='best_effort';
        {ddl}
        ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0;
        CREATE TABLE high_scale_batch_publications
            (service_id String, domain String, generation String, batch_id UUID,
             publication_state String, manifest_version UInt64)
            ENGINE = ReplacingMergeTree(manifest_version)
            ORDER BY (service_id, domain, generation, batch_id);
        INSERT INTO high_scale_batch_publications VALUES
            ('{_SERVICE_ID}', 'request', '1', '{_BATCH_VISIBLE}', 'visible', 1),
            ('{_SERVICE_ID}', 'request_aggregate', '1', '{_BATCH_VISIBLE}', 'visible', 1),
            ('{_SERVICE_ID}', 'request_aggregate', '1', '{_BATCH_PENDING}', 'pending', 1);
        CREATE TABLE request_facts
            (service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID,
             publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String),
             client_ip String, url String, custom_fields Map(String, String))
            ENGINE = MergeTree()
            ORDER BY (service_id, event_timestamp);
    """)

    fact_vals: list[str] = []
    for row in raw_rows:
        cf_items = [
            f"'{_esc(k)}':'{_esc(str(v))}'"
            for k, v in row.items()
            if k not in ("timestamp", "country", "client_ip", "url") and v is not None
        ]
        cf_sql = "{" + ", ".join(cf_items) + "}"
        fact_vals.append(
            f"('{_SERVICE_ID}', '{row['timestamp'].replace('T', ' ').rstrip('Z')}', "
            f"'{_BATCH_VISIBLE}', 'visible', 'US', '1.2.3.4', '/', {cf_sql})"
        )
    db.query(f"INSERT INTO request_facts VALUES {', '.join(fact_vals)}")

    agg_counts = ic.compute_dimension_counts("request", raw_rows)
    agg_vals = [
        f"('{_SERVICE_ID}', '{r['bucket_start'].replace('T', ' ').replace('+00:00', '')}', "
        f"'{_esc(r['dimension'])}', '{_esc(r['value'])}', {int(r['count'])}, '{_BATCH_VISIBLE}', 'visible')"
        for r in agg_counts
    ]
    # Pending rows that must be filtered out by the publication fence.
    pending_vals = [
        f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'cache', 'MISS', 99, '{_BATCH_PENDING}', 'pending')",
        f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'tls_ciphers_sha', 'pending-sha', 99, '{_BATCH_PENDING}', 'pending')",
        f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'p_type', 'tor', 99, '{_BATCH_PENDING}', 'pending')",
        f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'is_ipv6', 'true', 99, '{_BATCH_PENDING}', 'pending')",
        f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'waf_sig_ind', 'VERIFIED-BOT.fake', 99, '{_BATCH_PENDING}', 'pending')",
    ]
    all_agg_vals = agg_vals + pending_vals
    if populate_v1:
        db.query(
            f"INSERT INTO {REQUEST_AGGREGATES_TABLE} "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) "
            f"VALUES {', '.join(all_agg_vals)}"
        )
    if populate_v2:
        db.query(
            f"INSERT INTO {REQUEST_AGGREGATES_V2_TABLE} "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) "
            f"VALUES {', '.join(all_agg_vals)}"
        )

    # Seal hour 01:00 (clean) and mark hour 02:00 dirty so reads exercise sealed + live + edge hours together.
    client = _ChdbClient(db)
    source_table = REQUEST_AGGREGATES_TABLE if populate_v1 else REQUEST_AGGREGATES_V2_TABLE
    h01 = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    digest_01 = hr.compute_hour_digest(client, _SERVICE_ID, h01)
    client.execute(
        f"INSERT INTO {hr.HOURLY_V2_TABLE} (service_id, bucket_start, dimension, value, request_count, generation) "
        f"SELECT service_id, toStartOfHour(bucket_start), dimension, value, sum(request_count), 1000 "
        f"FROM {source_table} WHERE service_id = '{_SERVICE_ID}' "
        "AND bucket_start >= '2026-12-20 01:00:00' AND bucket_start < '2026-12-20 02:00:00' "
        f"AND batch_id = '{_BATCH_VISIBLE}' GROUP BY service_id, toStartOfHour(bucket_start), dimension, value"
    )
    client.insert_rows(
        hr.HOURLY_V2_MARKER_TABLE,
        list(hr.HOURLY_V2_MARKER_COLUMNS),
        [
            (
                _SERVICE_ID,
                h01,
                1000,
                digest_01.digest,
                digest_01.source_rows,
                digest_01.status_requests,
                1000,
                digest_01.source_w_requests,
            )
        ],
    )
    client.insert_rows(
        hr.HOURLY_V2_DIRTY_TABLE,
        list(hr.HOURLY_V2_DIRTY_COLUMNS),
        [(_SERVICE_ID, datetime(2026, 12, 20, 2, 0, tzinfo=UTC), 2000)],
    )


def _parity_rows() -> tuple[dict[str, Any], ...]:
    return (
        # Edge early (00:40): '-' sentinels for tls_ciphers_sha and p_type, 't'/'f', multi-sig + duplicate verified-bot.
        {
            "timestamp": "2026-12-20T00:40:00Z",
            "cache": "HIT",
            "status": "200",
            "tls_ciphers_sha": "-",
            "p_type": "-",
            "is_ipv6": "t",
            "waf_sig": "SQLI, VERIFIED-BOT.search-engine, VERIFIED-BOT.ai",
            "req_header_bytes": "128",
            "conn_requests": "1",
        },
        {
            "timestamp": "2026-12-20T00:40:30Z",
            "cache": "MISS",
            "status": "200",
            "tls_ciphers_sha": "",
            "p_type": "H",
            "is_ipv6": "f",
            "waf_sig": "verified-bot.AI,verified-bot.AI,VERIFIED-BOT.",
            "req_header_bytes": "512",
            "conn_requests": "3",
        },
        # Sealed hour (01:10 & 01:15): 'yes'/'no', already-decoded 'hosting', status=0 omitted by status dim but kept by cache.
        {
            "timestamp": "2026-12-20T01:10:00Z",
            "cache": "PASS",
            "status": "",
            "tls_ciphers_sha": "sha-1",
            "p_type": "hosting",
            "is_ipv6": "yes",
            "waf_sig": "VERIFIED-BOT.search-engine",
            "req_header_bytes": "200",
            "conn_requests": "2",
        },
        {
            "timestamp": "2026-12-20T01:15:00Z",
            "cache": "HIT",
            "status": "200",
            "tls_ciphers_sha": "sha-2",
            "p_type": "A",
            "is_ipv6": "NO",
            "waf_sig": "XSS",
            "req_header_bytes": "300",
            "conn_requests": "5",
        },
        # Dirty hour (02:20): unobserved-only is_ipv6 ('-' / 'maybe'), empty p_type.
        {
            "timestamp": "2026-12-20T02:20:00Z",
            "cache": "HIT",
            "status": "200",
            "tls_ciphers_sha": "",
            "p_type": "",
            "is_ipv6": "-",
            "waf_sig": "VERIFIED-BOT.monitor",
            "req_header_bytes": "150",
            "conn_requests": "1",
        },
        # Edge late (03:10): IPv4-only hour ('0') so pct=0.0 must be preserved.
        {
            "timestamp": "2026-12-20T03:10:00Z",
            "cache": "MISS",
            "status": "404",
            "tls_ciphers_sha": "sha-3",
            "p_type": "vpn",
            "is_ipv6": "0",
            "waf_sig": "",
            "req_header_bytes": "600",
            "conn_requests": "10",
        },
    )


def test_chdb_parity_facts_vs_aggregates_v1_and_v2(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    rows = _parity_rows()
    start = "2026-12-20T00:00:00Z"
    end = "2026-12-20T04:00:00Z"
    sections = {
        "fingerprint_coverage",
        "proxy_dist",
        "ipv6_adoption",
        "verified_bots_ts",
        "req_size_dist",
        "conn_reuse_dist",
    }

    # Reference results directly from request_facts via filtered=False _sec_combined_overview + _verified_bots_ts.
    def _run_for(env_v2: bool, bs: int) -> tuple[dict[str, Any], list[str]]:
        _clear_caches()
        if env_v2:
            monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
        else:
            monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
        sub = "v2" if env_v2 else "v1"
        with chdb_session.Session(str(tmp_path / f"{sub}-{bs}")) as db:
            _seed_parity_db(db, rows, populate_v1=not env_v2, populate_v2=env_v2)
            client = _ChdbClient(db)
            svc = _service(client)
            res = hs_security.security_aggregates(
                svc,
                SimpleNamespace(filters={}, bucket_seconds=bs),
                start,
                end,
                sections=sections,
            ).model_dump()
            # Fact baseline inside the same DB using include_agg_metrics=True + request_facts verified_bots_ts.
            if not env_v2 and bs == 300:
                scope_fact = hs_security._Scope(
                    service_id=_SERVICE_ID,
                    start=datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
                    end=datetime(2026, 12, 20, 4, 0, tzinfo=UTC),
                    where=(
                        "service_id={service_id:String} AND publication_state='visible' "
                        "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)} AND 1=1"
                    ),
                    params={
                        "service_id": _SERVICE_ID,
                        "start": datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
                        "end": datetime(2026, 12, 20, 4, 0, tzinfo=UTC),
                    },
                    filtered=True,
                )
                fact_ov = hs_security._sec_combined_overview(
                    svc, scope_fact, None, bucket_seconds=bs, include_agg_metrics=True, include_verified_bots=True
                )
                for key in ("fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"):
                    assert res[key] == fact_ov[key], f"parity mismatch on {key}"
            return res, list(client.sqls)

    v1_300, v1_300_sqls = _run_for(False, 300)
    v2_300, v2_300_sqls = _run_for(True, 300)
    v1_3600, v1_3600_sqls = _run_for(False, 3600)
    v2_3600, v2_3600_sqls = _run_for(True, 3600)

    assert not any(_V2_RE.search(s) for s in v1_300_sqls + v1_3600_sqls)
    assert not any(_BARE_V1_RE.search(s) for s in v2_300_sqls + v2_3600_sqls)
    ov_300 = next(s for s in v1_300_sqls if "/* hs_security:overview_5in1 */" in s)
    assert "req_header_bytes" in ov_300 and "conn_requests" in ov_300
    assert (
        "tls_ciphers_sha" not in ov_300
        and "is_ipv6" not in ov_300
        and "p_type" not in ov_300
        and "waf_sig" not in ov_300
    )

    assert v1_300["fingerprint_coverage"] == {"tls_ciphers_sha": pytest.approx(4 / 6)}
    assert v1_300["proxy_dist"] == [
        {"type": "hosting", "count": 2},
        {"type": "-", "count": 1},
        {"type": "anonymous", "count": 1},
        {"type": "vpn", "count": 1},
    ]
    assert v1_300["ipv6_adoption"] == [
        {"time": "2026-12-20T00:00:00Z", "pct": 50.0},
        {"time": "2026-12-20T01:00:00Z", "pct": 50.0},
        {"time": "2026-12-20T03:00:00Z", "pct": 0.0},
    ]
    assert v1_300["verified_bots_ts"] == [
        {"time": "2026-12-20T00:40:00Z", "bot_type": "AI", "count": 2},
        {"time": "2026-12-20T00:40:00Z", "bot_type": "ai", "count": 1},
        {"time": "2026-12-20T00:40:00Z", "bot_type": "search-engine", "count": 1},
        {"time": "2026-12-20T01:10:00Z", "bot_type": "search-engine", "count": 1},
        {"time": "2026-12-20T02:20:00Z", "bot_type": "monitor", "count": 1},
    ]
    assert v1_3600["verified_bots_ts"] == [
        {"time": "2026-12-20T00:00:00Z", "bot_type": "AI", "count": 2},
        {"time": "2026-12-20T00:00:00Z", "bot_type": "ai", "count": 1},
        {"time": "2026-12-20T00:00:00Z", "bot_type": "search-engine", "count": 1},
        {"time": "2026-12-20T01:00:00Z", "bot_type": "search-engine", "count": 1},
        {"time": "2026-12-20T02:00:00Z", "bot_type": "monitor", "count": 1},
    ]
    for key in sections:
        assert v2_300[key] == v1_300[key]
        assert v2_3600[key] == v1_3600[key]
    assert v1_300["req_size_dist"]
    assert v1_300["conn_reuse_dist"]


def test_security_projection_helpers_split_partial_minutes_without_leading_minute_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert "toStartOfMinute(" not in hs_security._NGWAF_PROJECTION_WHERE
    assert "toStartOfMinute(" not in hs_security._UA_PROJECTION_WHERE
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)

    start_dt = datetime(2026, 12, 20, 1, 0, 15, tzinfo=UTC)
    end_dt = datetime(2026, 12, 20, 1, 5, 45, tzinfo=UTC)
    scope = hs_security._Scope(
        service_id=_SERVICE_ID,
        start=start_dt,
        end=end_dt,
        where="service_id={service_id:String} AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)} AND 1=1",
        params={"service_id": _SERVICE_ID, "start": start_dt, "end": end_dt},
        filtered=False,
    )

    client = _RecordingRealClient()
    svc = _service(client)
    hs_security._ngwaf_summary(svc, scope)
    hs_security._ngwaf_verified_bots_ts(svc, scope, 300)
    hs_security._sec_combined_ngwaf(svc, scope, 300, None)
    hs_security._wellknown_bots(svc, scope)
    hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start_dt, end_dt)
    hs_security._top_bots(svc, scope, 10)

    assert len(client.calls) >= 6
    for sql, params in client.calls:
        assert "toStartOfMinute(" not in sql
        if "UNION ALL" in sql:
            assert params["int_start"] == datetime(2026, 12, 20, 1, 1, 0, tzinfo=UTC)
            assert params["int_end"] == datetime(2026, 12, 20, 1, 5, 0, tzinfo=UTC)
            assert params["edge_0_s"] == start_dt
            assert params["edge_0_e"] == datetime(2026, 12, 20, 1, 1, 0, tzinfo=UTC)
            assert params["edge_1_s"] == datetime(2026, 12, 20, 1, 5, 0, tzinfo=UTC)
            assert params["edge_1_e"] == end_dt

    # Sub-minute window with no whole interior minute skips projections and uses raw facts directly.
    short_scope = hs_security._Scope(
        service_id=_SERVICE_ID,
        start=datetime(2026, 12, 20, 1, 0, 15, tzinfo=UTC),
        end=datetime(2026, 12, 20, 1, 0, 45, tzinfo=UTC),
        where=scope.where,
        params={
            "service_id": _SERVICE_ID,
            "start": datetime(2026, 12, 20, 1, 0, 15, tzinfo=UTC),
            "end": datetime(2026, 12, 20, 1, 0, 45, tzinfo=UTC),
        },
        filtered=False,
    )
    client.calls.clear()
    _clear_caches()
    hs_security._ngwaf_summary(svc, short_scope)
    hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, short_scope.start, short_scope.end)
    hs_security._top_bots(svc, short_scope, 10)
    for sql, _ in client.calls:
        assert "security_minute_dimensions" not in sql
        assert "request_aggregates" not in sql
        assert "FROM request_facts" in sql
