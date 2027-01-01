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
from backend.high_scale import aggregate_query as aq
from backend.high_scale import hourly_rollup as hr
from backend.high_scale import ingest_controller as ic
from backend.high_scale import network as hs_network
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
    aq._agg_hourly_plan_cache.clear()
    hs_network._window_rows_cache.clear()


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

    def _plan_handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:security_agg_rollup_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        return []

    # 1. All 4 rollup metrics alone hit zero request_facts queries and stay exact even on 30d.
    _clear_caches()
    client = _RecordingRealClient(_plan_handler)
    res_30d = hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        "2026-11-20T00:00:00Z",
        "2026-12-20T00:00:00Z",
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    ).model_dump(by_alias=True)
    assert len(client.calls) == 2
    plan_sql_30d, sql_30d = client.calls[0][0], client.calls[1][0]
    assert "/* hs_security:security_agg_rollup_plan */" in plan_sql_30d
    assert "/* hs_security:security_agg_rollup */" in sql_30d
    assert "request_aggregates_1h_v2" in sql_30d
    assert "request_aggregates_1h_v2_marker" not in sql_30d
    assert "request_aggregates_1h_v2_dirty" not in sql_30d
    assert "request_facts" not in sql_30d
    assert "domain='request_aggregate'" in sql_30d
    assert "argMax(publication_state, manifest_version) = 'visible'" in sql_30d
    assert res_30d["_approx"] is False

    # 2. 5-min bucket_seconds on a >2h window keeps fp/proxy/ipv6 on hourly rollup and verified_bots_ts on minute table.
    _clear_caches()
    client = _RecordingRealClient(_plan_handler)
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        start_3h,
        end_3h,
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    )
    tags = {sql.split("*/", 1)[0].strip() for sql, _ in client.calls}
    assert tags == {
        "/* hs_security:security_agg_rollup_plan",
        "/* hs_security:security_agg_rollup",
        "/* hs_security:verified_bots_ts",
    }
    rollup_sql = next(sql for sql, _ in client.calls if "/* hs_security:security_agg_rollup */" in sql)
    vb_sql = next(sql for sql, _ in client.calls if "/* hs_security:verified_bots_ts */" in sql)
    assert "request_aggregates_1h_v2" in rollup_sql
    assert "request_aggregates_1h_v2_marker" not in rollup_sql
    assert "request_aggregates_1h_v2_dirty" not in rollup_sql
    assert "waf_sig_ind" not in rollup_sql
    assert "FROM request_aggregates " in vb_sql
    assert "request_aggregates_1h_v2" not in vb_sql
    assert "request_facts" not in vb_sql

    # 3. Aligned 1h window with 5-min bucket_seconds keeps fp/proxy/ipv6 on hourly rollup and verified_bots_ts on minute table.
    _clear_caches()
    client = _RecordingRealClient(_plan_handler)
    hs_security.security_aggregates(
        _service(client),
        SimpleNamespace(filters={}, bucket_seconds=300),
        start_1h,
        end_1h,
        sections={"fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts"},
    )
    tags = {sql.split("*/", 1)[0].strip() for sql, _ in client.calls}
    assert tags == {
        "/* hs_security:security_agg_rollup_plan",
        "/* hs_security:security_agg_rollup",
        "/* hs_security:verified_bots_ts",
    }
    rollup_sql = next(sql for sql, _ in client.calls if "/* hs_security:security_agg_rollup */" in sql)
    vb_sql = next(sql for sql, _ in client.calls if "/* hs_security:verified_bots_ts */" in sql)
    assert "request_aggregates_1h_v2" in rollup_sql
    assert "request_aggregates_1h_v2_marker" not in rollup_sql
    assert "request_aggregates_1h_v2_dirty" not in rollup_sql
    assert "waf_sig_ind" not in rollup_sql
    assert "FROM request_aggregates " in vb_sql
    assert "request_aggregates_1h_v2" not in vb_sql
    assert "request_facts" not in vb_sql

    # 3a. When _resolve_hourly_rollup_plan returns None, fall back to unpinned hourly_rollup_sql.
    _clear_caches()
    client = _RecordingRealClient()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(aq, "_resolve_hourly_rollup_plan", lambda *_a, **_kw: None)
        hs_security.security_aggregates(
            _service(client),
            SimpleNamespace(filters={}, bucket_seconds=3600),
            start_1h,
            end_1h,
            sections={"fingerprint_coverage", "proxy_dist"},
        )
    assert len(client.calls) == 1
    assert "request_aggregates_1h_v2_marker" in client.calls[0][0]
    assert "request_aggregates_1h_v2_dirty" in client.calls[0][0]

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
        fact_calls = [
            sql
            for sql, _ in client.calls
            if "/* hs_network:window_rows */" not in sql and "/* hs_network:window_rows_plan */" not in sql
        ]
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
            []
            if "/* hs_security:proxy_dist_plan */" in sql
            else (
                [{"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 9, "cnt2": 0}]
                if _V2_RE.search(sql)
                else [{"dimension": "p_type", "bucket_ts": 0, "key": "anonymous", "cnt": 2, "cnt2": 0}]
            )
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
    v1_sql = next(sql for sql, _ in client.calls if "/* hs_security:proxy_dist */" in sql)
    assert _BARE_V1_RE.search(v1_sql) and not _V2_RE.search(v1_sql)

    client.calls.clear()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    v2_res = hs_security.security_aggregates(
        svc,
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_1h,
        end_1h,
        sections={"proxy_dist"},
    ).model_dump()
    assert v2_res["proxy_dist"] == [{"type": "hosting", "count": 9}]
    v2_sql = next(sql for sql, _ in client.calls if "/* hs_security:proxy_dist */" in sql)
    assert _V2_RE.search(v2_sql) and not _BARE_V1_RE.search(v2_sql)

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


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("clean_hours", [4, 52])
def test_security_agg_rollup_pinned_plan_inline_and_cte_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    enable_analyzer: int,
    clean_hours: int,
) -> None:
    from datetime import timedelta

    chdb_session = pytest.importorskip("chdb.session")
    _clear_caches()
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)

    start = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=5)
    dirty_hour = start + timedelta(hours=clean_hours)
    h_end = dirty_hour + timedelta(hours=1)
    end = h_end + timedelta(minutes=15)
    scope = hs_security._Scope(
        service_id=_SERVICE_ID,
        start=start,
        end=end,
        where=(
            "service_id={service_id:String} AND event_timestamp >= {start:DateTime64(3)} "
            "AND event_timestamp < {end:DateTime64(3)} AND 1=1"
        ),
        params={"service_id": _SERVICE_ID, "start": start, "end": end},
        filtered=False,
    )
    wanted = ("fingerprint_coverage", "proxy_dist", "ipv6_adoption", "verified_bots_ts")

    with chdb_session.Session(str(tmp_path / f"sec-plan-{clean_hours}-{enable_analyzer}")) as db:
        db.query(f"""
            SET session_timezone='UTC';
            SET date_time_input_format='best_effort';
            SET enable_analyzer={enable_analyzer};
            {_load_agg_ddl()}
            ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
            ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
            ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0;
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UUID,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version)
                ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES
                ('{_SERVICE_ID}', 'request_aggregate', '1', '{_BATCH_VISIBLE}', 'visible', 1);
        """)
        sealed_vals: list[str] = []
        marker_vals: list[str] = []
        for h in range(clean_hours):
            ts = (start + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")
            gen = 1 if clean_hours <= 48 else (1 if h % 2 == 0 else 2)
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'cache', 'HIT', 10, {gen}, 0)")
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'tls_ciphers_sha', 'sha-a', 4, {gen}, 0)")
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'p_type', 'H', 3, {gen}, 0)")
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'is_ipv6', 'true', 2, {gen}, 0)")
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'is_ipv6', 'false', 8, {gen}, 0)")
            sealed_vals.append(f"('{_SERVICE_ID}', '{ts}', 'waf_sig_ind', 'VERIFIED-BOT.search', 1, {gen}, 0)")
            marker_vals.append(f"('{_SERVICE_ID}', '{ts}', {gen}, 'd{h}', 1, 10, 200, 0)")
        dirty_ts = dirty_hour.strftime("%Y-%m-%d %H:%M:%S")
        edge_ts = (h_end + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
        marker_vals.append(f"('{_SERVICE_ID}', '{dirty_ts}', 1, 'dirty', 1, 99, 200, 0)")
        db.query(
            f"INSERT INTO {hr.HOURLY_V2_TABLE} "
            "(service_id, bucket_start, dimension, value, request_count, generation, w_request_count) VALUES "
            + ", ".join(sealed_vals)
        )
        db.query(
            f"INSERT INTO {hr.HOURLY_V2_MARKER_TABLE} "
            "(service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at, source_w_requests) VALUES "
            + ", ".join(marker_vals)
        )
        db.query(
            f"INSERT INTO {hr.HOURLY_V2_DIRTY_TABLE} (service_id, bucket_start, dirty_at) VALUES "
            f"('{_SERVICE_ID}', '{dirty_ts}', 300)"
        )
        db.query(
            f"INSERT INTO {REQUEST_AGGREGATES_TABLE} "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
            f"('{_SERVICE_ID}', '{dirty_ts}', 'cache', 'MISS', 7, '{_BATCH_VISIBLE}', 'visible', 0), "
            f"('{_SERVICE_ID}', '{dirty_ts}', 'tls_ciphers_sha', 'sha-d', 5, '{_BATCH_VISIBLE}', 'visible', 0), "
            f"('{_SERVICE_ID}', '{edge_ts}', 'cache', 'HIT', 3, '{_BATCH_VISIBLE}', 'visible', 0), "
            f"('{_SERVICE_ID}', '{edge_ts}', 'waf_sig_ind', 'VERIFIED-BOT.ai', 2, '{_BATCH_VISIBLE}', 'visible', 0)"
        )

        client = _ChdbClient(db)
        svc = _service(client)
        pinned = hs_security._query_sec_agg_rollup(svc, scope, wanted, bucket_seconds=3600, include_total_rows=True)
        assert any("/* hs_security:security_agg_rollup_plan */" in s for s in client.sqls)
        main_sql = next(s for s in client.sqls if "/* hs_security:security_agg_rollup */" in s)
        assert "request_aggregates_1h_v2_marker" not in main_sql
        assert "request_aggregates_1h_v2_dirty" not in main_sql
        if clean_hours <= 48:
            assert "WITH _clean_pairs AS" not in main_sql
            assert "generation = toUInt64(1)" in main_sql
        else:
            assert "WITH _clean_pairs AS (SELECT toDateTime(tupleElement(p, 1)" in main_sql

        client.sqls.clear()
        monkeypatch.setattr(aq, "_resolve_hourly_rollup_plan", lambda *_a, **_kw: None)
        unpinned = hs_security._query_sec_agg_rollup(svc, scope, wanted, bucket_seconds=3600, include_total_rows=True)
        unpinned_sql = next(s for s in client.sqls if "/* hs_security:security_agg_rollup */" in s)
        assert "request_aggregates_1h_v2_marker" in unpinned_sql
        assert pinned == unpinned
        assert pinned["_total_rows"] == clean_hours * 10 + 7 + 3


def test_security_aggregates_defers_agg_rollup_when_stride_known_or_long_span(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import timedelta

    from backend.high_scale import dashboard as hs_dashboard

    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a, **_kw: None)
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_30d = end - timedelta(days=30)
    sections = {
        "fingerprint_coverage",
        "proxy_dist",
        "tls_fingerprints",
        "top_ips_header",
        "req_size_dist",
        "conn_reuse_dist",
    }

    def _make_client(total_rows: int) -> _RecordingRealClient:
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* hs_network:window_rows */" in sql:
                raise AssertionError("window_rows must not fire when _combined_agg_rollup handles totals")
            if "/* hs_security:security_agg_rollup */" in sql:
                return [
                    {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": total_rows, "cnt2": 0},
                    {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": total_rows // 2, "cnt2": 0},
                    {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 5, "cnt2": 0},
                ]
            if "/* hs_security:tls_and_ips */" in sql:
                return [
                    {"kind": "fp", "k": "fp-1", "v1": 2, "v2": 5},
                    {"kind": "ip", "k": "203.0.113.10", "v1": 512, "v2": 0},
                    {"kind": "ov", "k": "", "v1": 0, "v2": 0, "h_b_0": 5, "c_b_0": 4, "unenriched_vb": 0},
                ]
            return []

        return _RecordingRealClient(_handler)

    serial_sections: list[str] = []
    parallel_sections: list[str] = []
    in_parallel = threading.Event()
    orig_run = hs_security.HighScaleSections.run
    orig_run_parallel = hs_security.HighScaleSections.run_parallel

    def _spy_run(self: Any, section: str, fn: Any, **kw: Any) -> Any:
        if not in_parallel.is_set():
            serial_sections.append(section)
        return orig_run(self, section, fn, **kw)

    def _spy_run_parallel(self: Any, tasks: Any, **kw: Any) -> Any:
        parallel_sections.extend(k for k, _ in tasks)
        in_parallel.set()
        try:
            return orig_run_parallel(self, tasks, **kw)
        finally:
            in_parallel.clear()

    monkeypatch.setattr(hs_security.HighScaleSections, "run", _spy_run)
    monkeypatch.setattr(hs_security.HighScaleSections, "run_parallel", _spy_run_parallel)

    # 1. Warm _window_rows_cache on 1h defers _combined_agg_rollup into executor pool with exact stride.
    for cached_total, exp_approx, exp_note in (
        (1_000_000, False, None),
        (21_000_000, True, "Security counts are sampled at 1/20 and scaled."),
    ):
        _clear_caches()
        serial_sections.clear()
        parallel_sections.clear()
        c = _make_client(cached_total)
        sid = f"svc-sec-warm-1h-{cached_total}"
        key_info = hs_network._window_rows_cache_key(c, sid, start_1h, end)
        assert key_info is not None
        hs_network._window_rows_cache[key_info[0]] = float(cached_total)
        res = hs_security.security_aggregates(
            _service(c, sid),
            SimpleNamespace(filters={}, bucket_seconds=3600),
            start_1h.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        assert "_combined_agg_rollup" not in serial_sections
        assert "_combined_agg_rollup" in parallel_sections
        assert res["_approx"] is exp_approx
        assert res.get("_approx_note") == exp_note

    # 2. Cold 30d skips serial prefetch and window_rows, runs concurrently, and caches _total_rows.
    _clear_caches()
    hs_dashboard._header_metrics_cache._cache.clear()
    serial_sections.clear()
    parallel_sections.clear()
    c_cold = _make_client(504_000_000)
    res_cold = hs_security.security_aggregates(
        _service(c_cold, "svc-sec-cold-30d"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
        sections=sections,
    ).model_dump(by_alias=True)
    assert "_combined_agg_rollup" not in serial_sections
    assert "_combined_agg_rollup" in parallel_sections
    assert res_cold["_approx"] is True
    assert res_cold["_approx_note"] == "Security counts are sampled at 1/200 and scaled."
    cold_key = hs_network._window_rows_cache_key(c_cold, "svc-sec-cold-30d", start_30d, end)
    assert cold_key is not None
    assert hs_network._window_rows_cache.get(cold_key[0]) == 504_000_000.0

    # 3. Warm _header_metrics_cache on 30d skips serial prefetch, uses stride=500, and caches exact _total_rows.
    _clear_caches()
    serial_sections.clear()
    parallel_sections.clear()
    c_hdr = _make_client(504_000_000)
    hs_dashboard._header_metrics_cache.set(
        ("svc-sec-hdr-30d", hs_security.client_cache_token(c_hdr)),
        {
            "request": {
                "total_rows": 504_000_000,
                "earliest_log_at": start_30d.isoformat(),
                "latest_log_at": end.isoformat(),
            }
        },
    )
    try:
        res_hdr = hs_security.security_aggregates(
            _service(c_hdr, "svc-sec-hdr-30d"),
            SimpleNamespace(filters={}, bucket_seconds=3600),
            start_30d.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        assert "_combined_agg_rollup" not in serial_sections
        assert "_combined_agg_rollup" in parallel_sections
        assert res_hdr["_approx_note"] == "Security counts are sampled at 1/500 and scaled."
        hdr_key = hs_network._window_rows_cache_key(c_hdr, "svc-sec-hdr-30d", start_30d, end)
        assert hdr_key is not None
        assert hs_network._window_rows_cache.get(hdr_key[0]) == 504_000_000.0

        # 4. Warm _header_metrics_cache on 1h (<= 86400s) with cold _window_rows_cache still prefetches serially for exactness.
        _clear_caches()
        serial_sections.clear()
        parallel_sections.clear()
        c_hdr_1h = _make_client(1_000_000)
        hs_dashboard._header_metrics_cache.set(
            ("svc-sec-hdr-1h", hs_security.client_cache_token(c_hdr_1h)),
            {
                "request": {
                    "total_rows": 504_000_000,
                    "earliest_log_at": (end - timedelta(hours=24)).isoformat(),
                    "latest_log_at": end.isoformat(),
                }
            },
        )
        res_hdr_1h = hs_security.security_aggregates(
            _service(c_hdr_1h, "svc-sec-hdr-1h"),
            SimpleNamespace(filters={}, bucket_seconds=3600),
            start_1h.isoformat(),
            end.isoformat(),
            sections=sections,
        ).model_dump(by_alias=True)
        assert "_combined_agg_rollup" in serial_sections
        assert "_combined_agg_rollup" not in parallel_sections
        assert res_hdr_1h["_approx"] is False
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()


def test_sec_agg_rollup_cache_split_hits_proj_hour_totals_without_alias_shadowing() -> None:
    chdb = pytest.importorskip("chdb.session")
    with chdb.Session() as db:
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "dimension LowCardinality(String), value String, request_count UInt64, "
            "generation UInt64, w_request_count Float64 DEFAULT 0, "
            "PROJECTION proj_hour_totals ("
            "SELECT service_id, dimension, bucket_start, generation, "
            "sum(if(w_request_count > 0, w_request_count, toFloat64(request_count))) "
            "GROUP BY service_id, dimension, bucket_start, generation)"
            ") ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start, generation, value)"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2 VALUES "
            "('svc-proj', '2026-12-20 00:00:00', 'cache', 'HIT', 5, 1, 5.0), "
            "('svc-proj', '2026-12-20 00:00:00', 'cache', 'MISS', 3, 1, 3.0), "
            "('svc-proj', '2026-12-20 00:00:00', 'tls_ciphers_sha', 'abc', 2, 1, 2.0), "
            "('svc-proj', '2026-12-20 00:00:00', 'p_type', 'vpn', 9, 1, 9.0)"
        )
        sql = (
            "SELECT dimension, toUInt64(0) AS bucket_ts, '' AS key, "
            "sum(if(w_request_count > 0, w_request_count, toFloat64(request_count))) AS cnt, toFloat64(0) AS cnt2 "
            "FROM request_aggregates_1h_v2 "
            "PREWHERE service_id='svc-proj' AND dimension = 'cache' "
            "AND bucket_start >= toDateTime('2026-12-20 00:00:00', 'UTC') "
            "AND bucket_start < toDateTime('2026-12-20 01:00:00', 'UTC') "
            "WHERE generation = toUInt64(1) GROUP BY dimension"
        )
        explain = str(db.query(f"EXPLAIN projections = 1 {sql}"))
        assert "proj_hour_totals" in explain
        rows = [json.loads(line) for line in str(db.query(sql, "JSONEachRow")).splitlines() if line.strip()]
        assert rows == [{"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 8, "cnt2": 0}]
