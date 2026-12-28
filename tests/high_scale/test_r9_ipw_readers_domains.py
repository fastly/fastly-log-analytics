"""Real chDB tests for Round 9 High-Scale additive Float64 IPW rollup readers."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import cmcd_rollup as hs_cmcd_rollup
from backend.high_scale import network as hs_network
from backend.high_scale import origin as hs_origin
from backend.high_scale import performance as hs_perf
from backend.high_scale import value_rollup as hs_value_rollup
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.network import build_network_projection_rows
from backend.high_scale.origin import build_origin_projection_rows
from backend.high_scale.performance import build_performance_projection_rows
from backend.models.analytics import (
    CmcdRequest,
    NetworkHealthRequest,
    OriginAggregatesRequest,
    PerformanceRequest,
    ValueSummaryRequest,
)

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_PARAM_RE = re.compile(r"\{([a-zA-Z0-9_]+):[^}]+\}")
_SVC = "svc-r9-ipw"

_R9_ALTERS = (
    # origin_minute_summary
    "ALTER TABLE origin_minute_summary "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_misses Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_passes Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_5xx Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_status_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_bytes Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttlb_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_overhead_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_bytes_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS latency_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS ttlb_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS overhead_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS origin_bytes_sk_wf Array(Float64) DEFAULT []",
    # origin_minute_dimensions
    "ALTER TABLE origin_minute_dimensions "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_5xx Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_bytes Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS latency_sk_wf Array(Float64) DEFAULT []",
    # performance_minute_dimensions
    "ALTER TABLE performance_minute_dimensions "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_sum_ms Nullable(Float64) DEFAULT NULL, "
    "ADD COLUMN IF NOT EXISTS latency_sk_wf Array(Float64) DEFAULT []",
    # performance_minute_dimensions_v2
    "ALTER TABLE performance_minute_dimensions_v2 "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_latency_sum_ms Nullable(Float64) DEFAULT NULL, "
    "ADD COLUMN IF NOT EXISTS latency_sk_wf Array(Float64) DEFAULT []",
    # performance_minute_summary
    "ALTER TABLE performance_minute_summary "
    "ADD COLUMN IF NOT EXISTS w_component_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_first_byte_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_last_byte_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_edge_processing_sum_ms Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_wait_sum_ms Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_download_sum_ms Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_client_download_sum_ms Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttl_lt_60s Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttl_1m_1h Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttl_1h_1d Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttl_gt_1d Float64 DEFAULT 0",
    # network_minute_dimensions
    "ALTER TABLE network_minute_dimensions "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_errors Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_tcp_rtt_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ploss_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_bytes Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_cache_hits Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_cache_cacheable Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_delivery_rate_sum Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_delivery_rate_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_non_tq_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_retrans_pos_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_retrans_unverified_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_tcp_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ttfb_count Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_tcp_rtt_sum Nullable(Float64) DEFAULT NULL, "
    "ADD COLUMN IF NOT EXISTS w_ploss_sum Nullable(Float64) DEFAULT NULL, "
    "ADD COLUMN IF NOT EXISTS tcp_rtt_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS ttfb_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS rtt_min_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS rtt_cong_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS rtt_var_sk_wf Array(Float64) DEFAULT [], "
    "ADD COLUMN IF NOT EXISTS throughput_sk_wf Array(Float64) DEFAULT []",
    # value_minute_summary
    "ALTER TABLE value_minute_summary "
    "ADD COLUMN IF NOT EXISTS w_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_hit_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_miss_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_pass_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_synth_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_origin_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_shield_hit Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_shield_cacheable Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_bandwidth_saved Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_total_bytes Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_sum_hit_elapsed Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_cnt_hit_elapsed Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_sum_miss_elapsed Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_cnt_miss_elapsed Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_elapsed_hist SimpleAggregateFunction(sumMap, Map(UInt16, Float64)), "
    "ADD COLUMN IF NOT EXISTS w_waf_sample_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_waf_inspected Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_waf_blocked Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_waf_logged Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_waf_passed Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_waf_sig_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_proto_sample_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_http3_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_h2_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_h11_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_tls_sample_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_tls_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ipv6_sample_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ipv6_cnt Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_bot_requests Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_verified_bots Float64 DEFAULT 0, "
    "ADD COLUMN IF NOT EXISTS w_ua_cnt Float64 DEFAULT 0",
    # cmcd_minute_summary
    "ALTER TABLE cmcd_minute_summary "
    "ADD COLUMN IF NOT EXISTS w_events SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bs_true_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_su_true_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_sum SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_sum SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_util_sum SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_util_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_hist SimpleAggregateFunction(sumMap, Map(UInt16, Float64)), "
    "ADD COLUMN IF NOT EXISTS w_mtp_hist SimpleAggregateFunction(sumMap, Map(UInt16, Float64))",
    # cmcd_minute_dims
    "ALTER TABLE cmcd_minute_dims "
    "ADD COLUMN IF NOT EXISTS w_request_count SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bs_true_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_sum SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_cnt SimpleAggregateFunction(sum, Float64)",
    # cmcd_session_minute
    "ALTER TABLE cmcd_session_minute "
    "ADD COLUMN IF NOT EXISTS w_events SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bs_true_cnt SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_sum_v SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_cnt_v SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_sum_all SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_br_cnt_all SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_sum_v SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_cnt_v SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_sum_all SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_bl_cnt_all SimpleAggregateFunction(sum, Float64), "
    "ADD COLUMN IF NOT EXISTS w_mtp_hist_v SimpleAggregateFunction(sumMap, Map(UInt16, Float64)), "
    "ADD COLUMN IF NOT EXISTS w_mtp_hist_all SimpleAggregateFunction(sumMap, Map(UInt16, Float64))",
    # cmcd_projection_facts
    "ALTER TABLE cmcd_projection_facts ADD COLUMN IF NOT EXISTS sample_prob Float64 DEFAULT 1.0",
)


def _sql_lit(val: Any) -> str:
    if isinstance(val, datetime):
        return f"toDateTime64('{_date_value(val)}', 3, 'UTC')"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _bind_sql(sql: str, params: dict[str, Any]) -> str:
    return _PARAM_RE.sub(lambda m: _sql_lit(params[m.group(1)]), sql)


class _RealChdbClient:
    def __init__(self, sess: Any) -> None:
        self.sess = sess
        self.calls: list[str] = []
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        del settings
        self.calls.append(sql)
        bound = _bind_sql(sql, dict(params or {}))
        raw = str(self.sess.query(bound, "JSONEachRow")).splitlines()
        return [json.loads(line) for line in raw if line.strip()]


@contextmanager
def _r9_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r9_ipw_{uuid4().hex[:12]}"
    with chdb_session.Session() as sess:
        sess.query("SET session_timezone='UTC', date_time_input_format='best_effort'")
        sess.query(f"CREATE DATABASE {db_name}")
        sess.query(f"USE {db_name}")
        for fname in (
            "publication_schema.sql",
            "request_schema.sql",
            "origin_schema.sql",
            "performance_schema.sql",
            "network_schema.sql",
            "value_schema.sql",
            "cmcd_schema.sql",
            "cmcd_rollup_schema.sql",
        ):
            ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
            for raw_stmt in ddl.split(";"):
                lines = [line for line in raw_stmt.splitlines() if not line.lstrip().startswith("--")]
                stmt = "\n".join(lines).strip()
                if stmt:
                    sess.query(stmt)
        for alter in _R9_ALTERS:
            sess.query(alter)
        try:
            yield sess
        finally:
            sess.query(f"DROP DATABASE IF EXISTS {db_name}")


def _make_service(client: Any) -> SimpleNamespace:
    empty_wm = SimpleNamespace(coverage_start=None, coverage_end=None, last_visible_event_id=None)
    return SimpleNamespace(
        service_id=_SVC,
        client=client,
        watermark=lambda: empty_wm,
        watermark_for=lambda domain="request": empty_wm,
    )


def _pub(sess: Any, batch_id: str, *domains: str) -> None:
    for dom in domains:
        sess.query(
            "INSERT INTO high_scale_batch_publications VALUES ("
            f"'{batch_id}', '{_SVC}', '{dom}', '1', 'dg', 1, 1, 1, 'visible', 1, now64(3))"
        )


def _insert_json(sess: Any, table: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    body = "\n".join(json.dumps(r) for r in rows)
    sess.query(f"INSERT INTO {table} FORMAT JSONEachRow\n{body}")


def _clear_caches() -> None:
    hs_origin._origin_memo.cache.clear()
    hs_origin._invalidate_legacy_precheck_cache(_SVC)
    hs_perf._perf_memo.cache.clear()
    hs_perf._invalidate_perf_legacy_precheck_cache(_SVC)
    hs_network._network_memo.cache.clear()
    hs_network._invalidate_network_caches(_SVC)
    hs_cmcd._memo.cache.clear()
    hs_cmcd_rollup._invalidate_visibility_cache(_SVC)


def test_python_fallback_accumulators_emit_r9_ipw_fields() -> None:
    ts = "2026-12-28T10:00:10Z"
    origin_rows = (
        {
            "timestamp": ts,
            "url": "/a",
            "cache": "MISS",
            "pop": "IAD",
            "edge": True,
            "oip": "203.0.113.1",
            "ost": 502,
            "ottfb": 40_000.0,
            "ottlb": 90_000.0,
            "elapsed": 70_000.0,  # negative overhead (-20_000) exercises signed log-slot
            "obytes": 1000,
            "sample_prob": 0.4,  # weight 2.5
        },
    )
    op = build_origin_projection_rows(origin_rows, emit_weighted=True)
    assert op.summary_rows[0]["semantic_version"] == 3
    assert op.summary_rows[0]["w_requests"] == pytest.approx(2.5)
    assert op.summary_rows[0]["w_misses"] == pytest.approx(2.5)
    assert op.summary_rows[0]["w_origin_5xx"] == pytest.approx(2.5)
    assert op.summary_rows[0]["w_origin_bytes"] == pytest.approx(2500.0)
    assert op.summary_rows[0]["latency_sk_wf"] == [pytest.approx(2.5)]
    assert op.summary_rows[0]["overhead_sk_v"][0] < 0
    assert op.summary_rows[0]["overhead_sk_wf"] == [pytest.approx(2.5)]

    perf_rows = (
        {
            "event_id": "e1",
            "timestamp": ts,
            "url": "/a",
            "asn": "64500",
            "elapsed": 50_000.0,
            "ttfb": 0.03,
            "ottfb": 10_000.0,
            "ottlb": 25_000.0,
            "cache": "MISS",
            "ttl": 120.0,
            "sample_prob": 0.4,
        },
    )
    pp = build_performance_projection_rows(perf_rows, emit_weighted=True)
    assert pp.dimension_rows[0]["semantic_version"] == 3
    assert pp.dimension_rows[0]["w_requests"] == pytest.approx(2.5)
    assert pp.dimension_rows[0]["w_latency_count"] == pytest.approx(2.5)
    assert pp.dimension_rows[0]["w_latency_sum_ms"] == pytest.approx(125_000.0)
    assert pp.dimension_rows[0]["latency_sk_wf"] == [pytest.approx(2.5)]
    assert pp.summary_rows[0]["semantic_version"] == 4
    assert pp.summary_rows[0]["ttl_semantic_version"] == 2
    assert pp.summary_rows[0]["w_component_count"] == pytest.approx(2.5)
    assert pp.summary_rows[0]["w_ttl_1m_1h"] == pytest.approx(2.5)

    net_rows = (
        {
            "timestamp": ts,
            "country": "US",
            "region": "VA",
            "city": "Ashburn",
            "metro": "511",
            "pop": "IAD",
            "asn": "64500",
            "c_speed": "broadband",
            "status": 500,
            "tcp_rtt": 20_000.0,
            "rtt_min": 25_000.0,  # negative rtt_cong (-5_000) exercises signed log-slot
            "rtt_var": 3_000.0,
            "ttfb": 0.05,
            "ploss": 0.02,
            "resp_bytes": 2000,
            "cache": "HIT",
            "delivery_rate": 1000.0,
            "transport": "tcp",
            "retrans": 1.0,
            "elapsed": 10_000.0,
            "proto": "2.0",
            "sample_prob": 0.4,
        },
    )
    np_res = build_network_projection_rows(net_rows, emit_weighted=True)
    sum_row = next(r for r in np_res.dimension_rows if r["dimension"] == "summary")
    asn_row = next(r for r in np_res.dimension_rows if r["dimension"] == "asn")
    assert sum_row["semantic_version"] == 3
    assert sum_row["w_requests"] == pytest.approx(2.5)
    assert sum_row["w_errors"] == pytest.approx(2.5)
    assert sum_row["w_bytes"] == pytest.approx(5000.0)
    assert asn_row["rtt_cong_sk_v"][0] < 0
    assert asn_row["rtt_cong_sk_wf"] == [pytest.approx(2.5)]
    assert asn_row["throughput_sk_wf"] == [pytest.approx(2.5)]


def test_origin_mixed_v2_v3_and_weighted_subminute_edge(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    _clear_caches()
    b1 = str(uuid4())
    with _r9_chdb() as sess:
        _pub(sess, b1, "request", "origin_summary", "origin_dimensions")
        # Minute 10:00 (v2 old row: weight 1), Minute 10:01 (v3 row: weight 2.5), Edge 10:02:10 (raw sample_prob=0.25 -> weight 4.0)
        cap_mask = hs_origin.ALL_CAPTURED
        _insert_json(
            sess,
            "origin_minute_summary",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "requests": 1,
                    "misses": 1,
                    "passes": 0,
                    "origin_5xx": 0,
                    "status_count": 1,
                    "origin_bytes": 1000,
                    "latency_count": 1,
                    "ttlb_count": 1,
                    "overhead_count": 1,
                    "origin_bytes_count": 1,
                    "latency_sk_v": [10_000.0],
                    "latency_sk_w": [1],
                    "ttlb_sk_v": [20_000.0],
                    "ttlb_sk_w": [1],
                    "overhead_sk_v": [-5_000.0],
                    "overhead_sk_w": [1],
                    "origin_bytes_sk_v": [1000.0],
                    "origin_bytes_sk_w": [1],
                    "batch_id": b1,
                    "publication_state": "visible",
                    "capture_v1": cap_mask,
                    "semantic_version": 2,
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "requests": 1,
                    "misses": 999,  # ignored because v3 reads w_misses
                    "passes": 0,
                    "origin_5xx": 0,
                    "status_count": 1,
                    "origin_bytes": 1000,
                    "latency_count": 1,
                    "ttlb_count": 1,
                    "overhead_count": 1,
                    "origin_bytes_count": 1,
                    "latency_sk_v": [50_000.0],
                    "latency_sk_w": [1],
                    "ttlb_sk_v": [80_000.0],
                    "ttlb_sk_w": [1],
                    "overhead_sk_v": [10_000.0],
                    "overhead_sk_w": [1],
                    "origin_bytes_sk_v": [2000.0],
                    "origin_bytes_sk_w": [1],
                    "w_requests": 2.5,
                    "w_misses": 2.5,
                    "w_passes": 0.0,
                    "w_origin_5xx": 0.0,
                    "w_status_count": 2.5,
                    "w_origin_bytes": 2500.0,
                    "w_latency_count": 2.5,
                    "w_ttlb_count": 2.5,
                    "w_overhead_count": 2.5,
                    "w_origin_bytes_count": 2.5,
                    "latency_sk_wf": [2.5],
                    "ttlb_sk_wf": [2.5],
                    "overhead_sk_wf": [2.5],
                    "origin_bytes_sk_wf": [2.5],
                    "batch_id": b1,
                    "publication_state": "visible",
                    "capture_v1": cap_mask,
                    "semantic_version": 3,
                },
            ],
        )
        _insert_json(
            sess,
            "origin_minute_dimensions",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "url",
                    "value": "/hot",
                    "requests": 5,
                    "origin_5xx": 0,
                    "origin_bytes": 5000,
                    "latency_count": 5,
                    "latency_sk_v": [10_000.0],
                    "latency_sk_w": [5],
                    "batch_id": b1,
                    "publication_state": "visible",
                    "capture_v1": cap_mask,
                    "semantic_version": 2,
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "url",
                    "value": "/hot",
                    "requests": 1,
                    "origin_5xx": 0,
                    "origin_bytes": 1000,
                    "latency_count": 1,
                    "latency_sk_v": [100_000.0],
                    "latency_sk_w": [1],
                    "w_requests": 7.5,
                    "w_origin_5xx": 2.5,
                    "w_origin_bytes": 7500.0,
                    "w_latency_count": 7.5,
                    "latency_sk_wf": [7.5],
                    "batch_id": b1,
                    "publication_state": "visible",
                    "capture_v1": cap_mask,
                    "semantic_version": 3,
                },
            ],
        )
        _insert_json(
            sess,
            "request_facts",
            [
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": "2026-12-28 10:02:10.000",
                    "ingest_timestamp": "2026-12-28 10:02:10.000",
                    "source_object_key": "obj",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "batch_id": b1,
                    "publication_state": "visible",
                    "country": "US",
                    "client_ip": "198.51.100.1",
                    "url": "/hot",
                    "custom_fields": {
                        "cache": "MISS",
                        "ottfb": "200000",
                        "ottlb": "250000",
                        "elapsed": "230000",
                        "obytes": "4000",
                        "ost": "502",
                        "sample_prob": "0.25",
                    },
                    "cmcd": {},
                    "capture_v1": cap_mask,
                }
            ],
        )
        client = _RealChdbClient(sess)
        svc = _make_service(client)
        res = hs_origin.origin_aggregates(
            svc,
            OriginAggregatesRequest(bucket_minutes=1, slow_urls_min_requests=10),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:02:30Z",
            sections={"summary", "timeseries", "slow_urls"},
        )
        # 1 (v2) + 2.5 (v3) + 4.0 (edge 1/0.25) = 7.5 -> rounds to 8
        assert res["summary"]["total_misses"] == 8
        # url /hot: 5 + 7.5 + 4.0 = 16.5 -> rounds to 16 (banker's rounding)
        assert res["slow_urls"]["rows"][0]["url"] == "/hot"
        assert res["slow_urls"]["rows"][0]["requests"] == 16
        assert res["summary"]["ottfb_p95_ms"] is not None
        assert res["summary"]["cdn_overhead_p50_ms"] is not None
        assert not any("quantilesExactWeighted" in c for c in client.calls)


def test_performance_mixed_versions_unweighted_guard_and_weighted_edge(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _sid, _asns: {})
    _clear_caches()
    b1 = str(uuid4())
    with _r9_chdb() as sess:
        _pub(sess, b1, "request", "performance_dimensions", "performance_summary")
        _insert_json(
            sess,
            "performance_minute_dimensions",
            [
                # Minute 10:00 (v2 old row: count 3, sk_w 3 -> complete)
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "url",
                    "value": "/p",
                    "requests": 3,
                    "latency_count": 3,
                    "latency_sum_ms": 30_000.0,
                    "latency_p50_ms": 10_000.0,
                    "latency_p95_ms": 10_000.0,
                    "latency_p99_ms": 10_000.0,
                    "latency_min_us": 10_000.0,
                    "latency_max_us": 10_000.0,
                    "latency_sk_v": [10_000.0],
                    "latency_sk_w": [3],
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                # Minute 10:01 (v3 row: unweighted sk_w 1 < latency_count 2 -> INCOMPLETE guard triggers NULL quantiles even though wf=10.5!)
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "url",
                    "value": "/incomplete",
                    "requests": 2,
                    "latency_count": 2,
                    "latency_sum_ms": 20_000.0,
                    "latency_min_us": 10_000.0,
                    "latency_max_us": 10_000.0,
                    "latency_sk_v": [10_000.0],
                    "latency_sk_w": [1],
                    "w_requests": 10.5,
                    "w_latency_count": 10.5,
                    "w_latency_sum_ms": 105_000.0,
                    "latency_sk_wf": [10.5],
                    "semantic_version": 3,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                # Minute 10:01 (v3 row: complete, unweighted sk_w 2 == latency_count 2, weighted wf=5.0)
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "url",
                    "value": "/p",
                    "requests": 2,
                    "latency_count": 2,
                    "latency_sum_ms": 40_000.0,
                    "latency_min_us": 20_000.0,
                    "latency_max_us": 20_000.0,
                    "latency_sk_v": [20_000.0],
                    "latency_sk_w": [2],
                    "w_requests": 5.0,
                    "w_latency_count": 5.0,
                    "w_latency_sum_ms": 100_000.0,
                    "latency_sk_wf": [5.0],
                    "semantic_version": 3,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        _insert_json(
            sess,
            "performance_minute_summary",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "component_count": 2,
                    "first_byte_count": 2,
                    "last_byte_count": 2,
                    "edge_processing_sum_ms": 20.0,
                    "origin_wait_sum_ms": 40.0,
                    "origin_download_sum_ms": 10.0,
                    "client_download_sum_ms": 30.0,
                    "semantic_version": 3,
                    "ttl_lt_60s": 2,
                    "ttl_1m_1h": 0,
                    "ttl_1h_1d": 0,
                    "ttl_gt_1d": 0,
                    "ttl_semantic_version": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "component_count": 1,
                    "first_byte_count": 1,
                    "last_byte_count": 1,
                    "edge_processing_sum_ms": 999.0,
                    "origin_wait_sum_ms": 999.0,
                    "origin_download_sum_ms": 999.0,
                    "client_download_sum_ms": 999.0,
                    "semantic_version": 4,
                    "w_component_count": 2.5,
                    "w_first_byte_count": 2.5,
                    "w_last_byte_count": 2.5,
                    "w_edge_processing_sum_ms": 50.0,
                    "w_origin_wait_sum_ms": 100.0,
                    "w_origin_download_sum_ms": 25.0,
                    "w_client_download_sum_ms": 75.0,
                    "ttl_lt_60s": 999,
                    "w_ttl_lt_60s": 2.5,
                    "w_ttl_1m_1h": 0.0,
                    "w_ttl_1h_1d": 0.0,
                    "w_ttl_gt_1d": 0.0,
                    "ttl_semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        _insert_json(
            sess,
            "request_facts",
            [
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": "2026-12-28 10:02:10.000",
                    "ingest_timestamp": "2026-12-28 10:02:10.000",
                    "source_object_key": "obj",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "batch_id": b1,
                    "publication_state": "visible",
                    "country": "US",
                    "client_ip": "198.51.100.1",
                    "url": "/p",
                    "custom_fields": {
                        "cache": "MISS",
                        "elapsed": "30000",
                        "ttfb": "0.02",
                        "ottfb": "0.0",
                        "ottlb": "0.0",
                        "ttl": "10",
                        "sample_prob": "0.5",  # weight 2.0
                    },
                    "cmcd": {},
                    "capture_v1": 0,
                }
            ],
        )
        client = _RealChdbClient(sess)
        svc = _make_service(client)
        res = hs_perf.performance_aggregates(
            svc,
            PerformanceRequest(sort_by="p50"),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:02:30Z",
            sections={"top_urls", "ttl_dist", "waterfall"},
        )
        by_url = {r.url: r for r in res.top_urls}
        # /incomplete has unweighted sumArray(latency_sk_w)=1 < sum(latency_count)=2 -> SQL returns NULL (shaped as 0.0 by shape_latency_percentiles)
        assert by_url["/incomplete"].p50 == 0.0
        # /p: 3 (v2) + 5 (v3) + 2 (edge) = 10
        assert by_url["/p"].requests == 10
        # avg_ms = (30000 + 100000 + 60000) / 10 / 1000 = 19.0
        assert by_url["/p"].avg == pytest.approx(19.0)
        # ttl_lt_60s: 2 (v1) + 2.5 (v2) + 2.0 (edge) = 6.5 -> 6 (banker's rounding)
        assert res.ttl_dist[0].count == 6
        # waterfall total_requests: 2 + 2.5 + 2.0 = 6.5 -> 6
        assert res.waterfall.total_requests == 6
        # Verify single-dim path uses arrayZip(groupArrayArray(...))
        single = hs_perf._projection_percentile_rows(
            svc,
            marker="top_urls",
            dimension="url",
            start_time="2026-12-28T10:00:00Z",
            end_time="2026-12-28T10:02:00Z",
            sort_column="p50_ms",
            min_requests=1,
        )
        assert any("arrayZip(groupArrayArray(latency_sk_v), groupArrayArray(latency_sk_wf))" in c for c in client.calls)
        single_by_url = {r["value"]: r for r in single}
        assert single_by_url["/incomplete"]["p50_ms"] is None
        assert single_by_url["/p"]["p50_ms"] is not None
        assert not any("quantilesExactWeighted" in c for c in client.calls)


def test_network_mixed_v2_v3_and_weighted_edge_and_unweighted_gap_cond(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _sid, _asns: {})
    _clear_caches()
    b1 = str(uuid4())
    with _r9_chdb() as sess:
        _pub(sess, b1, "request", "request_aggregate", "network_dimensions")
        _insert_json(
            sess,
            "request_aggregates",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        _insert_json(
            sess,
            "network_minute_dimensions",
            [
                # Minute 10:00 v2 summary (unweighted requests=2 matches agg=2)
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "summary",
                    "value": "",
                    "c_speed": "",
                    "requests": 2,
                    "errors": 0,
                    "tcp_rtt_count": 2,
                    "tcp_rtt_sum": 20_000.0,
                    "ploss_count": 0,
                    "bytes": 200,
                    "tcp_rtt_sk_v": [10_000.0],
                    "tcp_rtt_sk_w": [2],
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                # Minute 10:01 v3 summary (unweighted requests=1 matches agg=1, while w_requests=4.5!)
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "summary",
                    "value": "",
                    "c_speed": "",
                    "requests": 1,
                    "w_requests": 4.5,
                    "errors": 0,
                    "w_errors": 0.0,
                    "tcp_rtt_count": 1,
                    "w_tcp_rtt_count": 4.5,
                    "tcp_rtt_sum": 999.0,
                    "w_tcp_rtt_sum": 450_000.0,
                    "bytes": 999,
                    "w_bytes": 4500.0,
                    "ploss_count": 0,
                    "w_ploss_count": 0.0,
                    "tcp_rtt_sk_v": [100_000.0],
                    "tcp_rtt_sk_w": [1],
                    "tcp_rtt_sk_wf": [4.5],
                    "semantic_version": 3,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "pop",
                    "value": "IAD",
                    "c_speed": "",
                    "requests": 2,
                    "errors": 0,
                    "tcp_rtt_count": 2,
                    "tcp_rtt_sum": 20_000.0,
                    "ploss_count": 0,
                    "bytes": 200,
                    "cache_hits": 2,
                    "cache_cacheable": 2,
                    "tcp_rtt_sk_v": [10_000.0],
                    "tcp_rtt_sk_w": [2],
                    "ttfb_sk_v": [0.02],
                    "ttfb_sk_w": [2],
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "pop",
                    "value": "IAD",
                    "c_speed": "",
                    "requests": 1,
                    "w_requests": 4.5,
                    "errors": 0,
                    "w_errors": 0.0,
                    "tcp_rtt_count": 1,
                    "w_tcp_rtt_count": 4.5,
                    "ploss_count": 0,
                    "w_ploss_count": 0.0,
                    "bytes": 999,
                    "w_bytes": 4500.0,
                    "cache_hits": 1,
                    "w_cache_hits": 4.5,
                    "cache_cacheable": 1,
                    "w_cache_cacheable": 4.5,
                    "tcp_rtt_sk_v": [100_000.0],
                    "tcp_rtt_sk_w": [1],
                    "tcp_rtt_sk_wf": [4.5],
                    "ttfb_sk_v": [0.08],
                    "ttfb_sk_w": [1],
                    "ttfb_sk_wf": [4.5],
                    "semantic_version": 3,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        _insert_json(
            sess,
            "request_facts",
            [
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": "2026-12-28 10:02:05.000",
                    "ingest_timestamp": "2026-12-28 10:02:05.000",
                    "source_object_key": "obj",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "batch_id": b1,
                    "publication_state": "visible",
                    "country": "US",
                    "client_ip": "198.51.100.1",
                    "url": "/",
                    "custom_fields": {
                        "pop": "IAD",
                        "status": "200",
                        "cache": "HIT",
                        "tcp_rtt": "50000",
                        "ttfb": "0.04",
                        "resp_bytes": "500",
                        "sample_prob": "0.25",  # weight 4.0
                    },
                    "cmcd": {},
                    "capture_v1": 0,
                }
            ],
        )
        client = _RealChdbClient(sess)
        svc = _make_service(client)
        assert (
            hs_network._network_v2_coverage_status(
                client, _SVC, datetime(2026, 12, 28, 10, 0, tzinfo=UTC), datetime(2026, 12, 28, 10, 2, tzinfo=UTC)
            )
            == "v2"
        )
        pop = hs_network.get_pop_health(
            svc,
            datetime(2026, 12, 28, 10, 0, tzinfo=UTC),
            datetime(2026, 12, 28, 10, 2, 30, tzinfo=UTC),
        )
        assert pop.data[0].pop == "IAD"
        # 2 (v2) + 4.5 (v3) + 4.0 (edge) = 10.5 -> rounds to 10 (banker's)
        assert pop.data[0].requests == 10
        assert pop.data[0].bandwidth_bytes == 6700  # 200 + 4500 + 4*500
        tr = hs_network.get_transport_metrics(svc, "2026-12-28T10:00:00Z", "2026-12-28T10:02:00Z")
        assert tr.tcp_rtt_p50_ms is not None
        # Health endpoint runs sumMapState/sumMapMerge cleanly
        _ = hs_network.network_health(
            svc,
            NetworkHealthRequest(bucket_seconds=60, sections={"buckets", "cities", "map_buckets"}),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:02:30Z",
        )
        assert not any("quantilesExactWeighted" in c for c in client.calls)


def test_value_rollup_mixed_v1_v2_and_weighted_edge_and_float_hist(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_READ", "1")
    _clear_caches()
    # Float histogram merge & percentiles
    merged = hs_value_rollup.merge_elapsed_hist([{"elapsed_hist": {256: 2.5}}, {"elapsed_hist": {256: 1.5, 300: 6.0}}])
    assert merged == {256: 4.0, 300: 6.0}
    p50, p95 = hs_value_rollup.hist_percentiles_ms(merged, (0.5, 0.95))
    assert p50 is not None and p95 is not None and p95 >= p50

    b1 = str(uuid4())
    with _r9_chdb() as sess:
        _pub(sess, b1, "request", "request_aggregate", "value_summary")
        _insert_json(
            sess,
            "request_aggregates",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        _insert_json(
            sess,
            "value_minute_summary",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "semantic_version": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "requests": 2,
                    "hit_cnt": 2,
                    "miss_cnt": 0,
                    "pass_cnt": 0,
                    "synth_cnt": 0,
                    "origin_cnt": 0,
                    "shield_hit": 0,
                    "shield_cacheable": 2,
                    "bandwidth_saved": 200,
                    "total_bytes": 200,
                    "sum_hit_elapsed": 20_000.0,
                    "cnt_hit_elapsed": 2,
                    "sum_miss_elapsed": 0.0,
                    "cnt_miss_elapsed": 0,
                    "elapsed_hist": {"256": 2},
                    "waf_sample_cnt": 0,
                    "waf_inspected": 0,
                    "waf_blocked": 0,
                    "waf_logged": 0,
                    "waf_passed": 0,
                    "waf_sig_cnt": 0,
                    "proto_sample_cnt": 2,
                    "http3_cnt": 2,
                    "h2_cnt": 0,
                    "h11_cnt": 0,
                    "tls_sample_cnt": 2,
                    "tls_cnt": 2,
                    "ipv6_sample_cnt": 2,
                    "ipv6_cnt": 0,
                    "bot_requests": 0,
                    "verified_bots": 0,
                    "ua_cnt": 0,
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "requests": 1,  # unweighted guard matches agg_reqs=1
                    "w_requests": 2.5,
                    "hit_cnt": 99,
                    "w_hit_cnt": 2.5,
                    "miss_cnt": 0,
                    "pass_cnt": 0,
                    "synth_cnt": 0,
                    "origin_cnt": 0,
                    "shield_hit": 0,
                    "shield_cacheable": 1,
                    "w_shield_cacheable": 2.5,
                    "bandwidth_saved": 99,
                    "w_bandwidth_saved": 500.0,
                    "total_bytes": 99,
                    "w_total_bytes": 500.0,
                    "sum_hit_elapsed": 999_999.0,
                    "w_sum_hit_elapsed": 50_000.0,
                    "cnt_hit_elapsed": 1,
                    "w_cnt_hit_elapsed": 2.5,
                    "sum_miss_elapsed": 0.0,
                    "cnt_miss_elapsed": 0,
                    "elapsed_hist": {"256": 1},
                    "w_elapsed_hist": {"300": 2.5},
                    "waf_sample_cnt": 0,
                    "waf_inspected": 0,
                    "waf_blocked": 0,
                    "waf_logged": 0,
                    "waf_passed": 0,
                    "waf_sig_cnt": 0,
                    "proto_sample_cnt": 1,
                    "w_proto_sample_cnt": 2.5,
                    "http3_cnt": 0,
                    "w_http3_cnt": 0.0,
                    "h2_cnt": 1,
                    "w_h2_cnt": 2.5,
                    "h11_cnt": 0,
                    "tls_sample_cnt": 1,
                    "w_tls_sample_cnt": 2.5,
                    "tls_cnt": 1,
                    "w_tls_cnt": 2.5,
                    "ipv6_sample_cnt": 1,
                    "w_ipv6_sample_cnt": 2.5,
                    "ipv6_cnt": 1,
                    "w_ipv6_cnt": 2.5,
                    "bot_requests": 0,
                    "verified_bots": 0,
                    "ua_cnt": 0,
                },
            ],
        )
        _insert_json(
            sess,
            "request_facts",
            [
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": "2026-12-28 10:02:15.000",
                    "ingest_timestamp": "2026-12-28 10:02:15.000",
                    "source_object_key": "obj",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "batch_id": b1,
                    "publication_state": "visible",
                    "country": "US",
                    "client_ip": "198.51.100.1",
                    "url": "/",
                    "custom_fields": {
                        "cache": "HIT",
                        "resp_bytes": "100",
                        "elapsed": "5000",
                        "proto": "2.0",
                        "is_ssl": "true",
                        "is_ipv6": "false",
                        "sample_prob": "0.25",  # weight 4.0
                    },
                    "cmcd": {},
                    "capture_v1": 0,
                }
            ],
        )
        client = _RealChdbClient(sess)
        svc = _make_service(client)
        res = hs_perf.value_summary(
            svc,
            ValueSummaryRequest(chart_interval="1 minute"),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:02:30Z",
            sections={"overview", "caching", "performance", "network"},
        )
        # 2 (v1) + 2.5 (v2) + 4.0 (edge) = 8.5 -> 8 (banker's rounding)
        assert res.overview.total_requests == 8
        assert res.overview.total_bandwidth_bytes == 1100  # 200 + 500 + 4*100
        assert res.performance.p99_latency_ms is not None
        assert math.isclose(res.network.tls_pct or 0.0, 100.0, rel_tol=1e-6)


def test_cmcd_mixed_v1_v2_exact_cdf_and_weighted_gap_stitch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
    _clear_caches()
    b1 = str(uuid4())
    with _r9_chdb() as sess:
        _pub(sess, b1, "cmcd", "request_aggregate", "cmcd_summary", "cmcd_dims", "cmcd_session_minute")
        _insert_json(
            sess,
            "request_aggregates",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:02:00",
                    "dimension": "status",
                    "value": "200",
                    "request_count": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                },
            ],
        )
        pres = hs_cmcd_rollup.PRES_BL | hs_cmcd_rollup.PRES_BR | hs_cmcd_rollup.PRES_MTP | hs_cmcd_rollup.PRES_OT
        _insert_json(
            sess,
            "cmcd_minute_summary",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "ot": "v",
                    "semantic_version": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "events": 1,
                    "presence_bits": pres,
                    "bs_true_cnt": 0,
                    "su_true_cnt": 0,
                    "br_sum": 1000.0,
                    "br_cnt": 1,
                    "bl_sum": 1000.0,
                    "bl_cnt": 1,
                    "util_sum": 0.5,
                    "util_cnt": 1,
                    "bl_hist": {"372": 1},
                    "mtp_hist": {"400": 1},
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "ot": "v",
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "events": 1,
                    "w_events": 4.5,
                    "presence_bits": pres,
                    "bs_true_cnt": 0,
                    "w_bs_true_cnt": 0.0,
                    "su_true_cnt": 0,
                    "w_su_true_cnt": 0.0,
                    "br_sum": 999_999.0,
                    "w_br_sum": 9000.0,
                    "br_cnt": 1,
                    "w_br_cnt": 4.5,
                    "bl_sum": 999_999.0,
                    "w_bl_sum": 18_000.0,
                    "bl_cnt": 1,
                    "w_bl_cnt": 4.5,
                    "util_sum": 0.0,
                    "w_util_sum": 4.5,
                    "util_cnt": 1,
                    "w_util_cnt": 4.5,
                    "bl_hist": {"256": 1},
                    "w_bl_hist": {"450": 4.5},
                    "mtp_hist": {"256": 1},
                    "w_mtp_hist": {"500": 4.5},
                },
            ],
        )
        _insert_json(
            sess,
            "cmcd_minute_dims",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "dimension": "ot",
                    "value": "v",
                    "semantic_version": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "request_count": 1,
                    "bs_true_cnt": 0,
                    "br_sum": 1000.0,
                    "br_cnt": 1,
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "dimension": "ot",
                    "value": "v",
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "request_count": 1,
                    "w_request_count": 4.5,
                    "bs_true_cnt": 0,
                    "w_bs_true_cnt": 0.0,
                    "br_sum": 999_999.0,
                    "w_br_sum": 9000.0,
                    "br_cnt": 1,
                    "w_br_cnt": 4.5,
                },
            ],
        )
        _insert_json(
            sess,
            "cmcd_session_minute",
            [
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:00:00",
                    "sid_h": 1,
                    "cid": "c1",
                    "country": "US",
                    "asn": 64500,
                    "sf": "h",
                    "st": "v",
                    "semantic_version": 1,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "first_ts_ms": int(datetime(2026, 12, 28, 10, 0, tzinfo=UTC).timestamp() * 1000),
                    "last_ts_ms": int(datetime(2026, 12, 28, 10, 0, 10, tzinfo=UTC).timestamp() * 1000),
                    "events": 1,
                    "bs_true_cnt": 0,
                    "ladder_mask": 1,
                    "br_sum_v": 1000.0,
                    "br_cnt_v": 1,
                    "br_sum_all": 1000.0,
                    "br_cnt_all": 1,
                    "bl_sum_v": 1000.0,
                    "bl_cnt_v": 1,
                    "bl_sum_all": 1000.0,
                    "bl_cnt_all": 1,
                    "mtp_hist_v": {"400": 1},
                    "mtp_hist_all": {"400": 1},
                },
                {
                    "service_id": _SVC,
                    "bucket_start": "2026-12-28 10:01:00",
                    "sid_h": 1,
                    "cid": "c1",
                    "country": "US",
                    "asn": 64500,
                    "sf": "h",
                    "st": "v",
                    "semantic_version": 2,
                    "batch_id": b1,
                    "publication_state": "visible",
                    "first_ts_ms": int(datetime(2026, 12, 28, 10, 1, tzinfo=UTC).timestamp() * 1000),
                    "last_ts_ms": int(datetime(2026, 12, 28, 10, 1, 10, tzinfo=UTC).timestamp() * 1000),
                    "events": 1,
                    "w_events": 4.5,
                    "bs_true_cnt": 0,
                    "w_bs_true_cnt": 0.0,
                    "ladder_mask": 1,
                    "br_sum_v": 999_999.0,
                    "w_br_sum_v": 9000.0,
                    "br_cnt_v": 1,
                    "w_br_cnt_v": 4.5,
                    "br_sum_all": 999_999.0,
                    "w_br_sum_all": 9000.0,
                    "br_cnt_all": 1,
                    "w_br_cnt_all": 4.5,
                    "bl_sum_v": 999_999.0,
                    "w_bl_sum_v": 18_000.0,
                    "bl_cnt_v": 1,
                    "w_bl_cnt_v": 4.5,
                    "bl_sum_all": 999_999.0,
                    "w_bl_sum_all": 18_000.0,
                    "bl_cnt_all": 1,
                    "w_bl_cnt_all": 4.5,
                    "mtp_hist_v": {"256": 1},
                    "w_mtp_hist_v": {"500": 4.5},
                    "mtp_hist_all": {"256": 1},
                    "w_mtp_hist_all": {"500": 4.5},
                },
            ],
        )
        # Raw sub-minute edge row with sample_prob = 0.25 -> weight 4.0
        _insert_json(
            sess,
            "cmcd_projection_facts",
            [
                {
                    "service_id": _SVC,
                    "projection_key": str(uuid4()),
                    "request_event_id": str(uuid4()),
                    "event_timestamp": (datetime(2026, 12, 28, 10, 2, 10, tzinfo=UTC)).strftime("%Y-%m-%d %H:%M:%S.%f")[
                        :-3
                    ],
                    "batch_id": b1,
                    "publication_state": "visible",
                    "cmcd": {"sid": "s1", "ot": "v", "br": "3000", "bl": "5000", "mtp": "8000", "tb": "4000"},
                    "country": "US",
                    "asn": 64500,
                    "sample_prob": 0.25,
                }
            ],
        )
        client = _RealChdbClient(sess)
        svc = _make_service(client)
        # Aligned window serves from cmcd_minute_* rollups (mixed v1 + v2 exact Float64 CDF)
        res = hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:02:00Z",
            {"bitrate_ts", "buffer_health_ts", "throughput_ts", "object_type_dist"},
            False,
        )
        # object_type_dist 'v': 1 (v1) + 4.5 (v2) = 5.5 -> 6 (banker's)
        assert res["object_type_dist"][0]["request_count"] == 6
        assert res["bitrate_ts"][0]["avg_bitrate"] == pytest.approx(1000.0)
        assert res["bitrate_ts"][1]["avg_bitrate"] == pytest.approx(2000.0)
        assert res["buffer_health_ts"][1]["p50_buffer"] is not None
        assert res["throughput_ts"][1]["p95"] is not None
        assert not any("TDigestWeighted" in c for c in client.calls)
        # Aligned window with gap minute 10:02 stitches raw cmcd_projection_facts weighted by 1/sample_prob (4.0)
        stitched = hs_cmcd.cmcd_aggregates(
            svc,
            CmcdRequest(bucket_seconds=60),
            "2026-12-28T10:00:00Z",
            "2026-12-28T10:03:00Z",
            {"bitrate_ts", "buffer_health_ts", "throughput_ts", "object_type_dist"},
            False,
        )
        # object_type_dist 'v': 1 (v1) + 4.5 (v2) + 4.0 (gap 1/0.25) = 9.5 -> 10 (banker's)
        assert stitched["object_type_dist"][0]["request_count"] == 10
        assert stitched["bitrate_ts"][0]["avg_bitrate"] == pytest.approx(1000.0)
        assert stitched["bitrate_ts"][1]["avg_bitrate"] == pytest.approx(2000.0)
        assert stitched["bitrate_ts"][2]["avg_bitrate"] == pytest.approx(3000.0)
        assert stitched["buffer_health_ts"][2]["p50_buffer"] is not None
        assert stitched["throughput_ts"][2]["p95"] is not None
        assert not any("TDigestWeighted" in c for c in client.calls)
