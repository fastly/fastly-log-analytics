"""Focused tests and chDB parity checks for R24 High-Scale insight and RUM fixes."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import chdb
import pytest
from chdb import session as chs

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE
from backend.high_scale import rum as hs_rum
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import evaluator, rollup, sql_queries

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r24"
_SCHEMA_SQL = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql" / "request_schema.sql"


class _ChdbClient:
    def __init__(self, session: Any, *, analyzer: int = 1, join_use_nulls: int = 0) -> None:
        self._session = session
        self._analyzer = analyzer
        self._join_use_nulls = join_use_nulls
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        q_params = params or {}
        self.calls.append((sql, dict(q_params)))
        rendered = _render_sql(sql, q_params)
        q = f"{rendered} SETTINGS enable_analyzer={self._analyzer}, join_use_nulls={self._join_use_nulls}"
        raw = self._session.query(q, "JSONEachRow").data().strip()
        if not raw:
            return []
        return [json.loads(line) for line in raw.splitlines() if line.strip()]


def _render_sql(sql: str, params: dict[str, Any]) -> str:
    import re

    def _sub(match: re.Match[str]) -> str:
        name, ch_type = match.group(1), match.group(2)
        val = params[name]
        if isinstance(val, datetime):
            utc = val.astimezone(UTC)
            return f"toDateTime64('{utc.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        if ch_type in ("Int64", "Int32", "UInt64", "UInt32"):
            return str(int(val))
        if ch_type == "Float64":
            return repr(float(val))
        escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"

    return re.sub(r"\{([A-Za-z0-9_]+):([^}]+)\}", _sub, sql)


def _clear_caches() -> None:
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def _create_rollup_tables(session: Any) -> None:
    rcols = (
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), shape LowCardinality(String), "
        "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
        "country LowCardinality(String), cf_status LowCardinality(String), cf_cache LowCardinality(String), "
        "cf_transport LowCardinality(String), cf_ost LowCardinality(String), cf_p_type LowCardinality(String), "
        "cf_method LowCardinality(String), cf_c_type LowCardinality(String), cf_c_speed LowCardinality(String), "
        "cf_city LowCardinality(String), cf_region LowCardinality(String), cf_asn LowCardinality(String), "
        "cf_ua LowCardinality(String), cf_referer LowCardinality(String), cf_waf_sig LowCardinality(String), "
        "request_count Float64, row_count UInt64"
    )
    order = (
        "(service_id, shape, bucket_start, batch_id, publication_state, url, country, "
        "cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, "
        "cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig)"
    )
    session.query(
        "CREATE TABLE high_scale_batch_publications ("
        "batch_id UUID, service_id String, domain String, generation UInt64, batch_digest String, "
        "expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, domain, batch_id)"
    )
    session.query(
        f"CREATE TABLE request_insight_hourly_v2 ({rcols}) "
        f"ENGINE = SummingMergeTree() PARTITION BY toYYYYMMDD(bucket_start) ORDER BY {order}"
    )
    session.query(
        f"CREATE TABLE request_insight_hourly_v2_repair ({rcols}, repair_generation UInt64, source_checksum String) "
        f"ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) ORDER BY {order}"
    )
    session.query(
        "CREATE TABLE request_insight_hourly_v2_repair_marker ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), batch_id UUID, "
        "repair_generation UInt64, source_checksum String"
        ") ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) "
        "ORDER BY (service_id, bucket_start, batch_id)"
    )
    session.query(
        "CREATE VIEW request_insight_hourly_v2_effective AS "
        "WITH latest_markers AS ("
        "SELECT service_id, bucket_start, batch_id, repair_generation "
        "FROM request_insight_hourly_v2_repair_marker FINAL"
        ") "
        "SELECT b.* FROM request_insight_hourly_v2 AS b "
        "WHERE (b.service_id, b.bucket_start, b.batch_id) NOT IN "
        "(SELECT service_id, bucket_start, batch_id FROM latest_markers) "
        "UNION ALL "
        "SELECT r.service_id, r.bucket_start, r.shape, r.batch_id, r.publication_state, r.url, r.country, "
        "r.cf_status, r.cf_cache, r.cf_transport, r.cf_ost, r.cf_p_type, r.cf_method, r.cf_c_type, "
        "r.cf_c_speed, r.cf_city, r.cf_region, r.cf_asn, r.cf_ua, r.cf_referer, r.cf_waf_sig, "
        "r.request_count, r.row_count "
        "FROM request_insight_hourly_v2_repair AS r FINAL "
        "INNER JOIN latest_markers AS m ON r.service_id = m.service_id AND r.bucket_start = m.bucket_start "
        "AND r.batch_id = m.batch_id AND r.repair_generation = m.repair_generation"
    )


def _create_fact_tables(session: Any) -> None:
    session.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
        "ingest_timestamp DateTime64(3, 'UTC'), source_object_key String, source_object_version String, "
        "line_ordinal UInt64, transform_version LowCardinality(String), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
        "client_ip String, url String, capture_v1 UInt64 DEFAULT 0, "
        "custom_fields Map(LowCardinality(String), String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
    )
    session.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
        "ingest_timestamp DateTime64(3, 'UTC'), source_object_key String, source_object_version String, "
        "line_ordinal UInt64, transform_version LowCardinality(String), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
        "client_ip Nullable(IPv6), url String, url_is_probe UInt8 DEFAULT 0, capture_v1 UInt64 DEFAULT 0, "
        "`_cf_status` LowCardinality(String) DEFAULT '', `_cf_referer` LowCardinality(String) DEFAULT '', "
        "`_cf_sample_prob` Nullable(Float64) DEFAULT NULL, "
        "custom_fields Map(LowCardinality(String), String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
    )


def test_repair_table_schema_codecs_match_base_table() -> None:
    sql = _SCHEMA_SQL.read_text()
    marker = "CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair\n("
    body = sql.split(marker, 1)[1].split(")\nENGINE", 1)[0]
    assert "bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1))," in body
    assert "url String CODEC(ZSTD(1))," in body


def test_coverage_sql_for_spans_prewhere_tuple_in_and_unmarked_gen_chdb_parity(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    session = chs.Session(str(tmp_path / "r24_cov"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r24_cov")
    session.query("USE r24_cov")
    _create_rollup_tables(session)
    b1 = "00000000-0000-0000-0000-000000000101"
    b2 = "00000000-0000-0000-0000-000000000102"
    b3 = "00000000-0000-0000-0000-000000000103"
    for bid in (b1, b2, b3):
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
        )
    # Base rows across clean hour 10:00 and mixed hour 11:00.
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count) VALUES "
        f"('{_SVC}', '2026-11-25 10:00:00', 'url_status', '{b1}', 'visible', '/', 'US', 5.0, 5), "
        f"('{_SVC}', '2026-11-25 11:00:00', 'url_status', '{b2}', 'visible', '/', 'US', 4.0, 4), "
        f"('{_SVC}', '2026-11-25 11:00:00', 'url_status', '{b3}', 'visible', '/', 'US', 3.0, 3)"
    )
    c_start = datetime(2026, 11, 25, 10, 0, tzinfo=UTC)
    c_end = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
    spans = [(int(c_start.timestamp()), int(c_end.timestamp()))]
    params = {"service_id": _SVC, "coverage_start": c_start, "coverage_end": c_end}
    eff_sql = rollup.coverage_sql_for_spans(spans, table=rollup.ROLLUP_TABLE)
    scoped_sql = rollup.coverage_sql_for_spans(spans, table=rollup.ROLLUP_TABLE, scoped_effective=True)

    # Empty latest_markers case.
    for analyzer in (0, 1):
        for nulls in (0, 1):
            c = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            assert c.execute(scoped_sql, params) == c.execute(eff_sql, params)

    # Add marked repair for b2 (gen 1) AND an unmarked newer gen 2 on b3: FINAL must not drop gen 2 for b3
    # or leak stale rows.
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count, repair_generation, source_checksum) VALUES "
        f"('{_SVC}', '2026-11-25 11:00:00', 'url_status', '{b2}', 'visible', '/', 'US', 9.0, 9, 1, 'r1'), "
        f"('{_SVC}', '2026-11-25 11:00:00', 'url_status', '{b2}', 'visible', '/', 'US', 99.0, 99, 2, 'unmarked'), "
        f"('{_SVC}', '2026-11-25 11:00:00', 'url_status', '{b3}', 'visible', '/', 'US', 77.0, 77, 1, 'orphan')"
    )
    session.query(
        f"INSERT INTO request_insight_hourly_v2_repair_marker VALUES ('{_SVC}', '2026-11-25 11:00:00', '{b2}', 1, 'r1')"
    )
    for analyzer in (0, 1):
        for nulls in (0, 1):
            c = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            assert c.execute(scoped_sql, params) == c.execute(eff_sql, params)
        plan = session.query(
            f"EXPLAIN actions=1 {_render_sql(scoped_sql, params)} SETTINGS enable_analyzer={analyzer}"
        ).data()
        assert "Prewhere filter column:" in plan and "tuple(bucket_start, batch_id) IN" in plan, plan


def test_new_probe_urls_and_error_spikes_mixed_two_phase_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    session = chs.Session(str(tmp_path / "r24_mixed"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r24_mixed")
    session.query("USE r24_mixed")
    _create_rollup_tables(session)
    _create_fact_tables(session)
    batch = "00000000-0000-0000-0000-000000000201"
    session.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{batch}', '{_SVC}', 'request', 1, 'd', 20, 20, 1, 'visible', 1)"
    )
    # Baseline 10:00 (covered): 10 x 200 on /api/ok.
    # Window closed 11:00 (covered): 6 x 500 on /api/ok, 2 x 404 on /.env, 1 x 1000 on ''.
    # Window open 12:00 (raw): 1 x 200 on /.env, 1 x 500 on ''.
    fact_rows = (
        [
            f"('{_SVC}','00000000-0000-0000-0000-000000001{i:03d}','2026-12-20 10:{i:02d}:00.000','2026-12-20 10:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.1','/api/ok',0,map('status','200'))"
            for i in range(10)
        ]
        + [
            f"('{_SVC}','00000000-0000-0000-0000-000000002{i:03d}','2026-12-20 11:{i:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.2','/api/ok',0,map('status','500'))"
            for i in range(6)
        ]
        + [
            f"('{_SVC}','00000000-0000-0000-0000-000000003{i:03d}','2026-12-20 11:{20 + i:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.3','/.env',0,map('status','404'))"
            for i in range(2)
        ]
        + [
            f"('{_SVC}','00000000-0000-0000-0000-000000004001','2026-12-20 11:40:00.000','2026-12-20 11:59:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.4','',0,map('status','1000'))",
            f"('{_SVC}','00000000-0000-0000-0000-000000005001','2026-12-20 12:05:00.000','2026-12-20 12:06:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.4','/.env',0,map('status','200'))",
            f"('{_SVC}','00000000-0000-0000-0000-000000005002','2026-12-20 12:06:00.000','2026-12-20 12:07:00.000','k','v1',2,'1','{batch}','visible','US','198.51.100.4','',0,map('status','500'))",
        ]
    )
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
        "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, capture_v1, custom_fields) VALUES "
        + ", ".join(fact_rows)
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_status, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','url_status','{batch}','visible','/api/ok','200',10.0,10), "
        f"('{_SVC}','2026-12-20 11:00:00','url_status','{batch}','visible','/api/ok','500',6.0,6), "
        f"('{_SVC}','2026-12-20 11:00:00','url_status','{batch}','visible','/.env','404',2.0,2), "
        f"('{_SVC}','2026-12-20 11:00:00','url_status','{batch}','visible','','1000',1.0,1)"
    )

    b_start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    now = datetime(2026, 12, 20, 12, 30, tzinfo=UTC)
    w_span = (w_start, datetime(2026, 12, 20, 12, 0, tzinfo=UTC))
    base_params = {
        "service_id": _SVC,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "rollup_start": b_start,
        "rollup_end": w_start,
        "w_rollup_start": w_span[0],
        "w_rollup_end": w_span[1],
        "baseline_hours": 1.0,
        "window_hours": 1.5,
        "probe_regex": r"(\.env)",
    }
    for analyzer in (0, 1):
        c = _ChdbClient(session, analyzer=analyzer)
        for insight_id in ("error_spikes", "new_probe_urls"):
            mixed_sql = rollup.rollup_base_sql(
                sql_queries.DETECTIONS[insight_id],
                insight_id,
                "url_status",
                rollup_span=(b_start, w_start),
                window_rollup_span=w_span,
                window_start=w_start,
                window_end=now,
            )
            if insight_id == "new_probe_urls":
                win_sql = rollup.new_probe_urls_mixed_window_sql(
                    sql_queries.DETECTIONS[insight_id],
                    "url_status",
                    window_start=w_start,
                    window_end=now,
                    window_rollup_span=w_span,
                )
                win_urls = sorted({str(r["url"]) for r in c.execute(win_sql, base_params) if r.get("url")})
                assert win_urls == ["/.env"]
                prior_sql = sql_queries.new_probe_urls_prior_sql("('/.env')")
                assert c.execute(prior_sql, base_params) == []
                phase2_sql = mixed_sql.split(", base AS (", 1)[1]
                phase2_sql = f"/* insight:new_probe_urls */ WITH base AS ({phase2_sql}".replace(
                    "url IN (SELECT url FROM probe_w_urls)", "url IN ('/.env')"
                )
                assert "probe_w_urls" not in phase2_sql
                assert c.execute(phase2_sql, base_params) == c.execute(mixed_sql, base_params)
            else:
                win_sql = rollup.error_spikes_mixed_window_sql(
                    "url_status",
                    window_start=w_start,
                    window_end=now,
                    window_rollup_span=w_span,
                )
                err_urls = sorted({str(r["url"]) for r in c.execute(win_sql, base_params) if r.get("url") is not None})
                assert err_urls == ["", "/api/ok"]
                phase2_sql = mixed_sql.split(", base AS (", 1)[1]
                phase2_sql = f"/* insight:error_spikes */ WITH base AS ({phase2_sql}".replace(
                    "url IN (SELECT url FROM err_w_urls)", "url IN ('', '/api/ok')"
                )
                assert "err_w_urls" not in phase2_sql
                assert c.execute(phase2_sql, base_params) == c.execute(mixed_sql, base_params)

    # Verify evaluator._evaluate uses 2-phase on source == "mixed" and short-circuits when Phase 1 is empty.
    fields = frozenset({"timestamp", "url", "status"})
    mask = insight_capture_mask(fields)
    all_h = [int(b_start.timestamp()), int(w_start.timestamp())]

    class _EvalMixedClient:
        def __init__(self, empty: bool) -> None:
            self.empty = empty
            self.calls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 100,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": mask,
                        "window_mask": mask,
                        "hours": all_h,
                        "hour_rows": [10, 10],
                        "hour_checksums": [str(h) for h in all_h],
                    }
                ]
            if "/* insight:rollup_coverage */" in sql or "/* insight:rollup_window_coverage */" in sql:
                return [
                    {"shape": shape, "hour": str(h), "covered_rows": "10", "batch_checksum": str(h)}
                    for shape in rollup.ROLLUP_SHAPES
                    for h in all_h
                ]
            if self.empty:
                return []
            if "/* insight:new_probe_urls_window */" in sql:
                return [{"url": "/.env"}]
            if "/* insight:error_spikes_window */" in sql:
                return [{"url": "/api/ok"}]
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    for empty in (True, False):
        _clear_caches()
        ec = _EvalMixedClient(empty=empty)
        svc = SimpleNamespace(
            service_id=f"svc-r24-eval-{empty}",
            client=ec,
            cursor_secret=b"hs-r24-secret-32-bytes-long!!",
            request_watermark=lambda: now,
        )
        evaluator._evaluate(svc, 1.5, 1.0, None, now.isoformat(), False, "", {}, fields)  # type: ignore[arg-type]
        if empty:
            assert any("/* insight:new_probe_urls_window */" in s for s in ec.calls)
            assert any("/* insight:error_spikes_window */" in s for s in ec.calls)
            assert not any("/* insight:new_probe_urls_prior */" in s for s in ec.calls)
            assert not any("/* insight:new_probe_urls */" in s for s in ec.calls)
            assert not any("/* insight:error_spikes */" in s for s in ec.calls)
        else:
            np_sql = next(s for s in ec.calls if "/* insight:new_probe_urls */" in s)
            es_sql = next(s for s in ec.calls if "/* insight:error_spikes */" in s)
            assert "probe_w_urls" not in np_sql and "'/.env'" in np_sql
            assert "err_w_urls" not in es_sql and "'/api/ok'" in es_sql
            # new_probe_urls keeps window raw (avgIf) while error_spikes uses window rollup.
            assert "rollup_start" in np_sql and "w_rollup_start" not in np_sql
            assert "w_rollup_start" in es_sql


@pytest.mark.parametrize("table", ["request_facts", REQUEST_FACTS_V2_TABLE])
def test_orphaned_deep_crawl_two_phase_prewhere_and_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, request: pytest.FixtureRequest, table: str
) -> None:
    session = chs.Session(str(tmp_path / f"r24_od_{table}"))
    request.addfinalizer(session.close)
    db = f"r24_od_{table}"
    session.query(f"CREATE DATABASE {db}")
    session.query(f"USE {db}")
    _create_fact_tables(session)
    session.query(
        "CREATE TABLE high_scale_batch_publications ("
        "batch_id UUID, service_id String, domain String, generation UInt64, batch_digest String, "
        "expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, domain, batch_id)"
    )
    batch = "00000000-0000-0000-0000-000000000301"
    session.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{batch}', '{_SVC}', 'request', 1, 'd', 200, 200, 1, 'visible', 1)"
    )
    # IP1: 55 window rows across 12 deep URLs (qualifies) + 4 baseline rows.
    # IP2: 50 window rows across 10 deep URLs (qualifies) + 0 baseline rows.
    # IP3: 55 window rows across only 5 deep URLs (does not qualify).
    rows_v1: list[str] = []
    rows_v2: list[str] = []
    for i in range(55):
        u = f"/a/b/c{i % 12}"
        rows_v1.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000001{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.10','{u}',32768,map('referer','','sample_prob','0.5'))"
        )
        rows_v2.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000001{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US',toIPv6('198.51.100.10'),'{u}',0,32768,'',0.5,map())"
        )
    for i in range(4):
        rows_v1.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000002{i:04d}','2026-12-20 10:{i:02d}:00.000','2026-12-20 10:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.10','/a/b/c0',32768,map('referer','','sample_prob','0.5'))"
        )
        rows_v2.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000002{i:04d}','2026-12-20 10:{i:02d}:00.000','2026-12-20 10:59:00.000','k','v1',{i},'1','{batch}','visible','US',toIPv6('198.51.100.10'),'/a/b/c0',0,32768,'',0.5,map())"
        )
    for i in range(50):
        u = f"/a/b/d{i % 10}"
        rows_v1.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000003{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.20','{u}',32768,map('referer','-','sample_prob','1'))"
        )
        rows_v2.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000003{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US',toIPv6('198.51.100.20'),'{u}',0,32768,'-',1.0,map())"
        )
    for i in range(55):
        u = f"/a/b/e{i % 5}"
        rows_v1.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000004{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.30','{u}',32768,map('referer','-','sample_prob','1'))"
        )
        rows_v2.append(
            f"('{_SVC}','00000000-0000-0000-0000-00000004{i:04d}','2026-12-20 11:{i % 60:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US',toIPv6('198.51.100.30'),'{u}',0,32768,'-',1.0,map())"
        )
    if table == "request_facts":
        session.query(
            "INSERT INTO request_facts "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, capture_v1, custom_fields) VALUES "
            + ", ".join(rows_v1)
        )
    else:
        session.query(
            "INSERT INTO request_facts_v2 "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, url_is_probe, capture_v1, "
            "`_cf_referer`, `_cf_sample_prob`, custom_fields) VALUES " + ", ".join(rows_v2)
        )

    b_start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    params = {
        "service_id": _SVC,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "baseline_hours": 1.0,
        "window_hours": 1.0,
    }
    fields = frozenset({"timestamp", "ip", "url", "referer"})
    det = sql_queries.DETECTIONS["orphaned_deep_crawl"]
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    monkeypatch.setattr(evaluator, "request_facts_read_table", lambda: table)

    for analyzer in (0, 1):
        c = _ChdbClient(session, analyzer=analyzer)
        raw_sql = sql_queries._base_sql(
            det,
            "orphaned_deep_crawl",
            baseline_hours=1.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            weight_counts=True,
            table=table,
        )
        expected = c.execute(raw_sql, params)
        assert len(expected) == 2

        _clear_caches()
        od_client = _ChdbClient(session, analyzer=analyzer)

        class _EvalODClient:
            def __init__(self, inner: _ChdbClient) -> None:
                self._inner = inner

            def execute(self, sql: str, q_params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                if "/* insight:history */" in sql:
                    return [
                        {
                            "earliest": b_start - timedelta(hours=1),
                            "window_total": 160,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": ALL_CAPTURED,
                            "window_captured": ALL_CAPTURED,
                            "insight_mask": insight_capture_mask(fields),
                            "window_mask": insight_capture_mask(fields),
                        }
                    ]
                if "/* insight:orphaned_deep_crawl" in sql:
                    return self._inner.execute(sql, q_params)
                return []

        svc = SimpleNamespace(
            service_id=_SVC,
            client=_EvalODClient(od_client),
            cursor_secret=b"hs-r24-secret-32-bytes-long!!",
            request_watermark=lambda: now,
        )
        env, has_err = evaluator._evaluate(
            svc,
            1.0,
            1.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            fields,  # type: ignore[arg-type]
        )
        assert not has_err
        card = next(item for item in env["insights"] if item["id"] == "orphaned_deep_crawl")
        win_sql = next(q for q, _ in od_client.calls if "/* insight:orphaned_deep_crawl_window */" in q)
        base_sql = next(q for q, _ in od_client.calls if "/* insight:orphaned_deep_crawl */" in q)
        assert "uniqExact(url)" in win_sql
        assert "uniqExact(url)" not in base_sql
        assert "window_end" not in base_sql
        pre = base_sql.split("PREWHERE ", 1)[1].rsplit(" WHERE ", 1)[0]
        ref_needle = (
            "`_cf_referer` IN ('', '-')"
            if "`_cf_referer` IN ('', '-')" in pre
            else "custom_fields['referer'] IN ('', '-')"
        )
        assert pre.index("client_ip IN ") < pre.index(ref_needle)
        actual_by_ip = {item["label"]: item for item in card["items"]}
        assert set(actual_by_ip) == {"198.51.100.10", "198.51.100.20"}
        assert actual_by_ip["198.51.100.10"]["current_val"] == 110
        assert actual_by_ip["198.51.100.10"]["baseline_val"] == 8
        assert actual_by_ip["198.51.100.20"]["current_val"] == 50
        assert actual_by_ip["198.51.100.20"]["baseline_val"] == 0
        # Double-check parity with _base_sql expectations.
        exp_by_ip = {r["label"]: r for r in expected}
        assert actual_by_ip["198.51.100.10"]["meta"]["distinct_urls"] == exp_by_ip["198.51.100.10"]["w_distinct_urls"]
        assert actual_by_ip["198.51.100.20"]["meta"]["distinct_urls"] == exp_by_ip["198.51.100.20"]["w_distinct_urls"]


def test_rum_ctp_starts_before_rid_probe_finishes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    ctp_started = threading.Event()
    rid_released = threading.Event()
    events: list[str] = []

    class _OverlapClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* rum_analytics_any_data */" in sql:
                return [{"has_data": 1}]
            if "/* rum_analytics_sample_rate_probe */" in sql:
                events.append("rate_done")
                return []
            if "/* rum_analytics_slowest_rids */" in sql:
                events.append("rid_started")
                # If ctp_fut were blocked behind rid_fut, this wait would time out!
                assert ctp_started.wait(timeout=3.0), "counts_trends_pages_sql waited for rid_probe_sql"
                rid_released.set()
                events.append("rid_done")
                return [{"sample_rids": ["r1"], "min_ttlb_ts": None, "max_ttlb_ts": None}]
            if "/* rum_analytics_counts_trends_pages */" in sql:
                events.append("ctp_started")
                ctp_started.set()
                return []
            if "/* rum_analytics_slowest */" in sql:
                assert rid_released.is_set(), "slowest ran before rid_probe_sql finished"
                assert "r1" in (params or {}).values()
                events.append("slowest_done")
                return []
            return []

    svc = SimpleNamespace(
        service_id="svc-r24-rum-overlap",
        client=_OverlapClient(),
        cursor_secret=b"hs-r24-rum-secret-32-bytes!!",
        request_watermark=lambda: datetime(2026, 11, 25, 12, 0, tzinfo=UTC),
    )
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(svc, "2026-11-25T10:00:00Z", "2026-11-25T10:20:00Z")  # type: ignore[arg-type]
    assert "ctp_started" in events and "slowest_done" in events
    assert events.index("rate_done") < events.index("ctp_started") < events.index("rid_done")
    assert events.index("rid_done") < events.index("slowest_done")
    assert chdb.__version__
