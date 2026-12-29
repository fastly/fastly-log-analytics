from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale._common import clickhouse_string_literal
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.rollup import ROLLUP_BASE_TABLE, ROLLUP_SHAPES, ROLLUP_TABLE
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r45-speed"
_PARAM_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*):[^}]+\}")


def _render_sql(sql: str, params: dict[str, Any]) -> str:
    def _sub(m: re.Match[str]) -> str:
        val = params[m.group(1)]
        if isinstance(val, datetime):
            return f"toDateTime64('{val.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        if isinstance(val, str):
            return clickhouse_string_literal(val)
        return _parameter(val)

    return _PARAM_RE.sub(_sub, sql)


class _IsolatedChdbClient:
    def __init__(self) -> None:
        import chdb

        self._conn = chdb.connect()

    def query(self, sql: str, fmt: str = "JSON") -> Any:
        return self._conn.query(sql, fmt)

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        rendered = _render_sql(sql, params or {})
        raw = str(self._conn.query(rendered, "JSON"))
        return json.loads(raw)["data"] if raw.strip() else []


def _seed_publications(client: _IsolatedChdbClient, batch_ids: list[str]) -> None:
    client.query(
        """
        CREATE TABLE high_scale_batch_publications (
            service_id LowCardinality(String),
            domain LowCardinality(String),
            generation UInt64,
            batch_id UUID,
            manifest_version UInt64,
            publication_state Enum8('pending' = 1, 'visible' = 2)
        ) ENGINE = MergeTree()
        ORDER BY (service_id, domain, generation, batch_id)
        """
    )
    vals = ", ".join(f"('{_SVC}', 'request', 1, '{bid}', 1, 'visible')" for bid in batch_ids)
    client.query(f"INSERT INTO high_scale_batch_publications VALUES {vals}")


def _seed_chdb(client: _IsolatedChdbClient, *, now: datetime, w_start: datetime, b_start: datetime) -> None:
    _seed_publications(client, [f"00000000-0000-0000-0000-00000000000{i}" for i in range(1, 7)])
    client.query(
        """
        CREATE TABLE request_facts (
            service_id LowCardinality(String),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            event_timestamp DateTime64(3, 'UTC'),
            country LowCardinality(String),
            client_ip String,
            url String CODEC(ZSTD(1)),
            custom_fields Map(String, String)
        ) ENGINE = MergeTree()
        ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
        """
    )
    client.query(
        f"""
        CREATE TABLE {ROLLUP_BASE_TABLE} (
            service_id LowCardinality(String),
            bucket_start DateTime('UTC'),
            shape LowCardinality(String),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            url String,
            country LowCardinality(String),
            cf_status LowCardinality(String),
            cf_cache LowCardinality(String),
            cf_transport LowCardinality(String),
            cf_ost LowCardinality(String),
            cf_p_type LowCardinality(String),
            cf_method LowCardinality(String),
            cf_c_type LowCardinality(String),
            cf_c_speed LowCardinality(String),
            cf_city LowCardinality(String),
            cf_region LowCardinality(String),
            cf_asn LowCardinality(String),
            cf_ua String,
            cf_referer String,
            cf_waf_sig String,
            request_count Float64,
            row_count UInt64
        ) ENGINE = MergeTree()
        ORDER BY (service_id, shape, bucket_start)
        """
    )
    client.query(f"CREATE VIEW {ROLLUP_TABLE} AS SELECT * FROM {ROLLUP_BASE_TABLE} WHERE publication_state = 'visible'")
    client.query(
        """
        CREATE TABLE request_insight_hourly_v2_repair (
            service_id LowCardinality(String),
            bucket_start DateTime('UTC'),
            shape LowCardinality(String),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            url String,
            country LowCardinality(String),
            cf_status LowCardinality(String),
            cf_cache LowCardinality(String),
            cf_transport LowCardinality(String),
            cf_ost LowCardinality(String),
            cf_p_type LowCardinality(String),
            cf_method LowCardinality(String),
            cf_c_type LowCardinality(String),
            cf_c_speed LowCardinality(String),
            cf_city LowCardinality(String),
            cf_region LowCardinality(String),
            cf_asn LowCardinality(String),
            cf_ua String,
            cf_referer String,
            cf_waf_sig String,
            request_count Float64,
            row_count UInt64,
            repair_generation UInt64,
            source_checksum String
        ) ENGINE = ReplacingMergeTree(repair_generation)
        ORDER BY (service_id, shape, bucket_start, batch_id)
        """
    )
    client.query(
        """
        CREATE TABLE request_insight_hourly_v2_repair_marker (
            service_id LowCardinality(String),
            bucket_start DateTime('UTC'),
            batch_id UUID,
            repair_generation UInt64,
            source_checksum String,
            built_at UInt64 DEFAULT 0
        ) ENGINE = ReplacingMergeTree(repair_generation)
        ORDER BY (service_id, bucket_start, batch_id)
        """
    )

    def _ts(dt: datetime) -> str:
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    # Partial head hour [21:30, 22:00), whole window hours [22:00, 01:00), partial tail hour [01:00, 01:30)
    b_row_ts = _ts(b_start + timedelta(minutes=15))
    b_whole_ts = _ts(b_start + timedelta(hours=1))
    w_head_ts = _ts(w_start + timedelta(minutes=10))
    w_whole_ts = _ts(w_start + timedelta(hours=1))
    w_tail_ts = _ts(now - timedelta(minutes=10))

    client.query(
        f"""
        INSERT INTO request_facts VALUES
        ('{_SVC}', '00000000-0000-0000-0000-000000000001', 'visible', '{b_row_ts}', 'US', '10.0.0.1', '/a', {{'cache':'HIT','method':'GET','ost':'200','transport':'quic','p_type':'','c_type':'wifi','c_speed':'fast'}}),
        ('{_SVC}', '00000000-0000-0000-0000-000000000002', 'visible', '{b_whole_ts}', 'US', '10.0.0.2', '/a', {{'cache':'HIT','method':'GET','ost':'200','transport':'quic','p_type':'','c_type':'wifi','c_speed':'fast'}}),
        ('{_SVC}', '00000000-0000-0000-0000-000000000003', 'visible', '{w_head_ts}', 'US', '10.0.0.3', '/a', {{'cache':'MISS','method':'POST','ost':'503','transport':'tcp','p_type':'hosting','c_type':'cellular','c_speed':'slow'}}),
        ('{_SVC}', '00000000-0000-0000-0000-000000000004', 'visible', '{w_whole_ts}', 'US', '10.0.0.4', '/a', {{'cache':'MISS','method':'POST','ost':'503','transport':'tcp','p_type':'hosting','c_type':'cellular','c_speed':'slow'}}),
        ('{_SVC}', '00000000-0000-0000-0000-000000000005', 'visible', '{w_whole_ts}', 'US', '10.0.0.5', '/b', {{'cache':'HIT','method':'GET','ost':'200','transport':'quic','p_type':'','c_type':'wifi','c_speed':'fast'}}),
        ('{_SVC}', '00000000-0000-0000-0000-000000000006', 'visible', '{w_tail_ts}', 'US', '10.0.0.6', '/b', {{'cache':'MISS','method':'POST','ost':'503','transport':'tcp','p_type':'hosting','c_type':'cellular','c_speed':'slow'}})
        """
    )
    client.query(
        f"""
        INSERT INTO {ROLLUP_BASE_TABLE} VALUES
        ('{_SVC}', '{b_whole_ts}', 'misc', '00000000-0000-0000-0000-000000000002', 'visible', '', '', '', 'HIT', 'quic', '200', '', 'GET', 'wifi', 'fast', '', '', '', '', '', '', 1.0, 1),
        ('{_SVC}', '{w_whole_ts}', 'misc', '00000000-0000-0000-0000-000000000004', 'visible', '', '', '', 'MISS', 'tcp', '503', 'hosting', 'POST', 'cellular', 'slow', '', '', '', '', '', '', 1.0, 1),
        ('{_SVC}', '{w_whole_ts}', 'misc', '00000000-0000-0000-0000-000000000005', 'visible', '', '', '', 'HIT', 'quic', '200', '', 'GET', 'wifi', 'fast', '', '', '', '', '', '', 1.0, 1)
        """
    )


def test_build_misc_geo_asn_url_cache_forward_window_and_row_sample_stride() -> None:
    end = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    r_span = (b_start + timedelta(hours=1), w_start)

    misc_sql, misc_src = batches._build_misc(
        {"cache_hit_cliff", "method_drift"},
        present={"cache", "method"},
        rollup_span=r_span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
        row_sample_stride=20,
    )
    assert misc_src == "mixed"
    raw_part, rollup_part = misc_sql.split("UNION ALL", 1)
    assert "toFloat64(20)" in raw_part
    assert "toFloat64(8)" in raw_part
    assert "bucket_start >= toDateTime(" not in rollup_part
    assert "request_count AS n" in rollup_part

    for builder, active, present in (
        (batches._build_geo, {"new_country_traffic", "city_surges"}, {"country", "city", "region"}),
        (batches._build_asn, {"asn_concentration", "new_asn_traffic"}, {"asn"}),
        (batches._build_url_cache, {"cache_collapse", "cacheability_regression"}, {"url", "cache"}),
    ):
        sql, src = builder(
            active,
            present=present,
            rollup_span=r_span,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=end,
            row_sample_stride=20,
        )
        assert src == "mixed"
        assert "toFloat64(20)" in sql.split("UNION ALL", 1)[0]


def test_build_misc_window_rollup_exact_parity_and_partial_tail_unsampled() -> None:
    now = datetime(2026, 12, 25, 1, 30, tzinfo=UTC)
    w_start = datetime(2026, 12, 24, 21, 30, tzinfo=UTC)
    b_start = datetime(2026, 12, 24, 19, 30, tzinfo=UTC)
    b_span = (datetime(2026, 12, 24, 20, 0, tzinfo=UTC), datetime(2026, 12, 24, 21, 0, tzinfo=UTC))
    w_span = (datetime(2026, 12, 24, 22, 0, tzinfo=UTC), datetime(2026, 12, 25, 1, 0, tzinfo=UTC))
    params = {
        "service_id": _SVC,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "rollup_start": b_span[0],
        "rollup_end": b_span[1],
        "w_rollup_start": w_span[0],
        "w_rollup_end": w_span[1],
    }

    client = _IsolatedChdbClient()
    _seed_chdb(client, now=now, w_start=w_start, b_start=b_start)

    active = {
        "cache_hit_cliff",
        "http3_fallback",
        "origin_error_rate",
        "proxy_surge",
        "method_drift",
        "connection_type_mix",
    }
    present = {"cache", "transport", "ost", "p_type", "method", "c_type", "c_speed"}

    raw_sql, raw_src = batches._build_misc(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=1,
    )
    mixed_sql, mixed_src = batches._build_misc(
        active,
        present=present,
        rollup_span=b_span,
        window_rollup_span=w_span,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=20,
    )
    # Only 1h of partial head+tail remains outside w_span, so raw window rows stay unsampled (exact).
    assert raw_src == "fact"
    assert mixed_src == "mixed"
    assert "toFloat64(20)" not in mixed_sql
    assert "toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n" in mixed_sql

    w_only_sql, w_only_src = batches._build_misc(
        active,
        present=present,
        rollup_span=None,
        window_rollup_span=w_span,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=20,
    )
    assert w_only_src == "mixed"
    assert "toUInt8(1) AS is_b, toUInt8(0) AS is_w" not in w_only_sql
    assert "toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n" in w_only_sql

    def _sort_key(r: dict[str, Any]) -> tuple[str, ...]:
        return tuple(str(r[k]) for k in sorted(r))

    raw_rows = sorted(client.execute(raw_sql, params), key=_sort_key)
    mixed_rows = sorted(client.execute(mixed_sql, params), key=_sort_key)
    w_only_rows = sorted(client.execute(w_only_sql, params), key=_sort_key)
    assert mixed_rows == raw_rows
    assert w_only_rows == raw_rows


def test_build_misc_window_rollup_samples_only_uncovered_window_when_over_2h() -> None:
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    w_span = (w_start + timedelta(hours=10), now)
    sql, src = batches._build_misc(
        {"cache_hit_cliff", "method_drift"},
        present={"cache", "method"},
        rollup_span=None,
        window_rollup_span=w_span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=20,
    )
    assert src == "mixed"
    raw_part, w_rollup_part = sql.split("UNION ALL", 1)
    assert "toFloat64(20)" in raw_part
    assert (
        "event_timestamp < {w_rollup_start:DateTime64(3)} OR event_timestamp >= {w_rollup_end:DateTime64(3)}"
        in raw_part
    )
    assert (
        "bucket_start >= {w_rollup_start:DateTime64(3)} AND bucket_start < {w_rollup_end:DateTime64(3)}"
        in w_rollup_part
    )


def test_evaluator_wires_window_rollup_spans_into_batch_misc(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 25, 12, 30, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    calls: list[tuple[str, dict[str, Any]]] = []

    b_h = int((b_start + timedelta(minutes=30)).timestamp())
    end_h = int((now - timedelta(minutes=30)).timestamp())
    all_hours = list(range(b_h, end_h, 3600))

    all_fields_mask = insight_capture_mask(ALL_FIELDS)

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            p = params or {}
            calls.append((sql, p))
            if "/* insight:hour_requests */" in sql:
                return []
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=2),
                        "window_total": 5000,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": all_fields_mask,
                        "window_mask": all_fields_mask,
                        "hours": all_hours,
                        "hour_rows": [10] * len(all_hours),
                        "hour_checksums": [str(h * 11) for h in all_hours],
                    }
                ]
            if "/* insight:rollup_coverage */" in sql or "/* insight:rollup_window_coverage */" in sql:
                cov_s = int(p["coverage_start"].timestamp())
                cov_e = int(p["coverage_end"].timestamp())
                return [
                    {"shape": shape, "hour": str(h), "row_count": "10", "batch_checksum": str(h * 11)}
                    for shape in ROLLUP_SHAPES
                    for h in range(cov_s, cov_e, 3600)
                    if h in all_hours
                ]
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    svc = HighScaleService(
        service_id=_SVC,
        client=_FakeCH(),  # type: ignore[arg-type]
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(
        svc,
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
    )
    misc_sql, misc_params = next((s, p) for s, p in calls if "/* insight:batch_misc */" in s)
    assert "w_rollup_start" in misc_params and "w_rollup_end" in misc_params
    assert misc_params["w_rollup_start"] == datetime(2026, 12, 24, 13, 0, tzinfo=UTC)
    assert misc_params["w_rollup_end"] == datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    assert "toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n" in misc_sql


def test_low_and_slow_window_only_and_prewhere_excludes_url_in_chdb() -> None:
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    client = _IsolatedChdbClient()
    _seed_publications(client, ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"])
    client.query(
        """
        CREATE TABLE request_facts (
            service_id LowCardinality(String),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            event_timestamp DateTime64(3, 'UTC'),
            client_ip String,
            url String CODEC(ZSTD(1)),
            custom_fields Map(String, String)
        ) ENGINE = MergeTree()
        ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
        """
    )
    rows_sql = []
    # Baseline-only slow scanner (must NOT be reported now that low_and_slow is window_only).
    for i, path in enumerate(("/admin/a", "/.env", "/.git/config", "/wp-login.php", "/phpmyadmin/")):
        ts = (b_start + timedelta(hours=2, minutes=i * 15)).strftime("%Y-%m-%d %H:%M:%S")
        rows_sql.append(
            f"('{_SVC}', '00000000-0000-0000-0000-000000000001', 'visible', '{ts}', '198.51.100.1', '{path}', {{}})"
        )
    # Current-window slow scanner (must be reported).
    for i, path in enumerate(("/admin/a", "/.env", "/.git/config", "/wp-login.php", "/phpmyadmin/")):
        ts = (w_start + timedelta(hours=2, minutes=i * 15)).strftime("%Y-%m-%d %H:%M:%S")
        rows_sql.append(
            f"('{_SVC}', '00000000-0000-0000-0000-000000000002', 'visible', '{ts}', '198.51.100.2', '{path}', {{}})"
        )
    client.query(f"INSERT INTO request_facts VALUES {', '.join(rows_sql)}")

    sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["low_and_slow"],
        "low_and_slow",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    params = {"service_id": _SVC, "baseline_start": b_start, "window_start": w_start, "window_end": now}
    res = client.execute(sql, params)
    assert [r["ip"] for r in res] == ["198.51.100.2"]

    rendered = _render_sql(sql, params)
    explain = str(client.query(f"EXPLAIN actions = 1 {rendered}", "TSV"))
    pre_line = next(line for line in explain.splitlines() if "Prewhere filter column:" in line)
    assert "multiSearchAnyCaseInsensitive" not in pre_line
    assert "service_id" in pre_line and "event_timestamp" in pre_line


def test_batch_beaconing_trailing_subwindow_prunes_old_rows_and_keeps_1h_full() -> None:
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    w_start_24h = now - timedelta(hours=24)
    w_start_1h = now - timedelta(hours=1)

    sql_24h, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=20,
        window_start=w_start_24h,
        window_end=now,
    )
    sub_ts = int((now - timedelta(hours=4)).timestamp())
    assert f"event_timestamp >= toDateTime({sub_ts}, 'UTC') AND (" in sql_24h
    assert "cityHash64(client_ip) % 20 = 0" in sql_24h

    sql_1h, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=20,
        window_start=w_start_1h,
        window_end=now,
    )
    assert "toDateTime(" not in sql_1h

    client = _IsolatedChdbClient()
    _seed_publications(client, ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"])
    client.query(
        """
        CREATE TABLE request_facts (
            service_id LowCardinality(String),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            event_timestamp DateTime64(3, 'UTC'),
            client_ip String,
            custom_fields Map(String, String)
        ) ENGINE = MergeTree()
        ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
        """
    )
    keep_ip = next(
        ip
        for i in range(1, 500)
        for ip in [f"203.0.113.{i}"]
        if int(str(client.query(f"SELECT cityHash64('{ip}') % 20", "TSV")).strip()) == 0
    )
    rows = []
    # Recent 60s beacon inside trailing 4h sub-window (detected).
    for i in range(20):
        ts = (now - timedelta(minutes=30) + timedelta(seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(
            f"('{_SVC}', '00000000-0000-0000-0000-000000000001', 'visible', '{ts}', '{keep_ip}', {{'ua':'curl/8','ja4':''}})"
        )
    # Old beacon 20h ago outside trailing 4h sub-window (pruned by PK when stride=20).
    old_ip = next(
        ip
        for i in range(1, 500)
        for ip in [f"198.51.100.{i}"]
        if ip != keep_ip and int(str(client.query(f"SELECT cityHash64('{ip}') % 20", "TSV")).strip()) == 0
    )
    for i in range(20):
        ts = (w_start_24h + timedelta(hours=2, seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(
            f"('{_SVC}', '00000000-0000-0000-0000-000000000002', 'visible', '{ts}', '{old_ip}', {{'ua':'curl/8','ja4':''}})"
        )
    client.query(f"INSERT INTO request_facts VALUES {', '.join(rows)}")

    params = {
        "service_id": _SVC,
        "window_start": w_start_24h,
        "window_end": now,
        "bot_ua_regex": "googlebot",
    }
    res_sampled = client.execute(sql_24h, params)
    assert [r["entity"] for r in res_sampled] == [keep_ip]
    assert float(res_sampled[0]["avg_interval"]) == pytest.approx(60.0)
    assert float(res_sampled[0]["modal_frac"]) == pytest.approx(1.0)


@pytest.mark.parametrize(
    ("v2_read", "probe_ready", "expect_two_phase"),
    [
        ("false", False, False),
        ("true", False, False),
        ("true", True, True),
    ],
)
def test_low_and_slow_skips_phase1_unless_v2_probe_column_ready(
    monkeypatch: pytest.MonkeyPatch,
    v2_read: str,
    probe_ready: bool,
    expect_two_phase: bool,
) -> None:
    from types import SimpleNamespace

    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_read)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr(evaluator, "_has_url_is_probe", lambda _client, table: probe_ready)
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()

    seen: list[str] = []

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            seen.append(sql)
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": now - timedelta(hours=24),
                        "window_total": 100,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                    }
                ]
            if "/* insight:low_and_slow_candidates */" in sql:
                return [{"ip": "198.51.100.7"}]
            if "/* insight:low_and_slow */" in sql:
                return [{"ip": "198.51.100.7", "hits": 5, "distinct_paths": 5, "span_s": 3600, "rps": 0.00139}]
            if "/* insight:group_fact_baseline */" in sql and "SELECT 'low_and_slow' AS _q" in sql:
                return [
                    {
                        "_q": "low_and_slow",
                        "_r": json.dumps(
                            {"ip": "198.51.100.7", "hits": 5, "distinct_paths": 5, "span_s": 3600, "rps": 0.00139}
                        ),
                    }
                ]
            return []

    svc = SimpleNamespace(service_id=f"svc-ls-{v2_read}-{int(probe_ready)}", client=_FakeCH())
    result, _ = evaluator._evaluate(
        svc,  # type: ignore[arg-type]
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    cand_calls = [s for s in seen if "/* insight:low_and_slow_candidates */" in s]
    ls_prefix = "SELECT 'low_and_slow' AS _q, formatRow('JSONEachRow', *) AS _r FROM ("
    main_calls = [s for s in seen if "/* insight:low_and_slow */" in s]
    if not main_calls:
        main_calls = [
            s.split(ls_prefix, 1)[1].split(") UNION ALL SELECT '", 1)[0]
            for s in seen
            if "/* insight:group_fact_baseline */" in s and ls_prefix in s
        ]
    assert bool(cand_calls) is expect_two_phase
    assert len(main_calls) == 1
    assert f" WHERE ({sql_queries._PROBE_PREWHERE})" in main_calls[0]
    if expect_two_phase:
        assert "url_is_probe = 1" in cand_calls[0]
        assert "client_ip IN arrayFilter(" in main_calls[0]
        assert "JSONExtract(" in main_calls[0]
        assert "url_is_probe = 1" in main_calls[0]
    else:
        assert "client_ip IN arrayFilter(" not in main_calls[0]
        assert "JSONExtract(" not in main_calls[0]
        assert "url_is_probe = 1" not in main_calls[0]
    card = next(c for c in result["insights"] if c["id"] == "low_and_slow")
    assert card["items"] and card["items"][0]["label"] == "198.51.100.7"
