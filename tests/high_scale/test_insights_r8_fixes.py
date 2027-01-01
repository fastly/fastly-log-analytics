"""Regression tests for Round 8 High-Scale Insights accuracy and coverage fixes."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import batch_delete_generation
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import batches, evaluator, rollup, sql_queries
from backend.high_scale.insights.settled_rollup import SettledHourMarker
from backend.models.analytics.insights import CacheCollapseDetailRequest
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale.conftest import clickhouse_single_node_ddl

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r8-insights"


def _bind_sql(sql: str, params: dict[str, Any]) -> str:
    rendered = sql
    for key, val in params.items():
        if isinstance(val, datetime):
            lit = f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')"
            rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
        elif isinstance(val, (int, float)):
            rendered = rendered.replace(f"{{{key}:Float64}}", str(float(val)))
            rendered = rendered.replace(f"{{{key}:UInt64}}", str(int(val)))
        else:
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            rendered = rendered.replace(f"{{{key}:String}}", f"'{escaped}'")
    return rendered


class _ChdbClient:
    enable_hourly_rollups = True

    def __init__(self, session: Any) -> None:
        self._db = session
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        raw = str(self._db.query(_bind_sql(sql, bound), "JSONEachRow")).strip()
        return [json.loads(line) for line in raw.splitlines() if line]


def _setup_chdb(db_name: str) -> Any:
    chdb = pytest.importorskip("chdb")
    session = chdb.session.Session()
    session.query(f"CREATE DATABASE IF NOT EXISTS {db_name}")
    session.query(f"USE {db_name}")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)
    return session


def _clear_eval_caches() -> None:
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def test_cache_collapse_uses_request_count_and_weights_raw_for_sampled_services() -> None:
    session = _setup_chdb("fla_r8_cc_weight")
    batch = "00000000-0000-0000-0000-000000000801"
    agg_batch = "00000000-0000-0000-0000-000000000802"
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
        f"('{batch}','{_SVC}','request',1,'d1',3,3,1,'visible',1),"
        f"('{agg_batch}','{_SVC}','request_aggregate',1,'d2',3,3,1,'visible',1)"
    )
    # 10:00 covered (sample_prob=0.5 => weight 2.0), 11:00 uncovered (sample_prob=0.25 => weight 4.0),
    # 12:00 covered (sample_prob=0.5 => weight 2.0).
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
        f"('{_SVC}','00000000-0000-0000-0000-000000001801','2026-12-20 10:05:00.000','2026-12-20 10:06:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.1','/hot',map('cache','HIT','pop','SJC','status','200','sample_prob','0.5')),"
        f"('{_SVC}','00000000-0000-0000-0000-000000001802','2026-12-20 11:05:00.000','2026-12-20 11:06:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.2','/hot',map('cache','MISS','pop','SJC','status','500','sample_prob','0.25')),"
        f"('{_SVC}','00000000-0000-0000-0000-000000001803','2026-12-20 12:05:00.000','2026-12-20 12:06:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.3','/hot',map('cache','PASS','pop','SJC','status','200','sample_prob','0.5'))"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{batch}','visible','/hot','HIT',2.0,1),"
        f"('{_SVC}','2026-12-20 12:00:00','url_cache','{batch}','visible','/hot','PASS',2.0,1)"
    )
    session.query(
        "INSERT INTO request_aggregates "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','cache','HIT',2,'{agg_batch}','visible'),"
        f"('{_SVC}','2026-12-20 11:00:00','cache','MISS',4,'{agg_batch}','visible'),"
        f"('{_SVC}','2026-12-20 12:00:00','cache','PASS',2,'{agg_batch}','visible')"
    )
    _clear_eval_caches()
    try:
        client = _ChdbClient(session)
        svc = SimpleNamespace(service_id=_SVC, client=client)
        req_long = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1.0, baseline_hours=48.0)
        cold = evaluator.cache_collapse_detail_endpoint(
            svc,
            req_long,
            "2026-12-20T10:00:00Z",
            "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
        ).model_dump(by_alias=True)
        assert cold["breakdown"] == {"hits": 0, "misses": 0, "passes": 2, "other": 0}
        assert [(p["total_requests"], p["real_hits"], p["misses"]) for p in cold["timeline"]] == [
            (2, 2, 0),
            (4, 0, 4),
            (2, 0, 0),
        ]

        cs_1 = int(
            json.loads(str(session.query(f"SELECT toString(cityHash64(toUUID('{batch}'))) AS c", "JSONEachRow")))["c"]
        )
        del_gen = batch_delete_generation()
        tok = client_cache_token(client)
        for h_dt, reqs in (
            (datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2),
            (datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 2),
        ):
            h_ts = int(h_dt.timestamp())
            evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(_SVC, tok, del_gen, h_ts)] = {
                "row_count": 1,
                "batch_checksum": str(cs_1),
                "requests": reqs,
            }
            evaluator._INSIGHTS_HOUR_COVERAGE_CACHE[(_SVC, tok, del_gen, h_ts, 1, str(cs_1))] = [
                {"shape": "url_cache", "covered_rows": 1, "batch_checksum": str(cs_1)}
            ]
        client.calls.clear()
        warm = evaluator.cache_collapse_detail_endpoint(
            svc,
            req_long,
            "2026-12-20T10:00:00Z",
            "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
        ).model_dump(by_alias=True)
        assert warm == cold
        rates_sql = next(s for s, _ in client.calls if "cache_collapse_rates" in s)
        tl_sql = next(s for s, _ in client.calls if "cache_collapse_timeline" in s)
        assert "request_count" in rates_sql and "row_count" not in rates_sql
        assert "request_count" in tl_sql and "row_count" not in tl_sql
    finally:
        _clear_eval_caches()


def test_cache_collapse_covered_hours_checks_pg_cache_and_settled_verified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h10 = int(datetime(2026, 12, 20, 10, 0, tzinfo=UTC).timestamp())
    h11 = int(datetime(2026, 12, 20, 11, 0, tzinfo=UTC).timestamp())
    h12 = int(datetime(2026, 12, 20, 12, 0, tzinfo=UTC).timestamp())
    sig = ",".join(sorted(rollup.ROLLUP_SHAPES))
    seen_calls: list[str] = []

    class _FakeRealCH:
        enable_hourly_rollups = True
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            seen_calls.append(sql)
            if "/* insight:hour_requests */" in sql:
                return [
                    {"hour": h10, "requests": 10},
                    {"hour": h11, "requests": 20},
                    {"hour": h12, "requests": 30},
                ]
            if "/* insight:cache_collapse_rates */" in sql:
                return [
                    {
                        "w_hits": 0,
                        "w_miss": 0,
                        "w_pass": 0,
                        "w_total": 0,
                        "b_hits": 0,
                        "b_miss": 0,
                        "b_pass": 0,
                        "b_total": 0,
                    }
                ]
            return []

    monkeypatch.setattr(
        "backend.high_scale.postgres_control.insights_hour_cache.load_insights_hour_history",
        lambda _sid, _gen, _tbl, hours: {
            h10: {"row_count": 5, "batch_checksum": "101", "requests": 10},
            h12: {"row_count": 7, "batch_checksum": "202", "requests": 30, "coverage_shapes_sig": sig},
        },
    )
    monkeypatch.setattr(
        evaluator,
        "read_settled_hours",
        lambda _c, _sid, _s, _e: {
            h10: SettledHourMarker(generation=3, source_rows=5, batch_checksum=101, source_digest="d", built_at=1),
        },
    )
    _clear_eval_caches()
    try:
        svc = SimpleNamespace(service_id=_SVC, client=_FakeRealCH())
        covered, settled = evaluator._cache_collapse_covered_hours(
            svc,  # type: ignore[arg-type]
            datetime(2026, 12, 20, 10, 0, tzinfo=UTC),
            datetime(2026, 12, 20, 13, 0, tzinfo=UTC),
        )
        assert covered == [h10, h12]
        assert list(settled) == [h10]

        seen_calls.clear()
        req_long = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1.0, baseline_hours=48.0)
        evaluator.cache_collapse_detail_endpoint(
            svc,  # type: ignore[arg-type]
            req_long,
            "2026-12-20T10:00:00Z",
            "2026-12-20T13:00:00Z",
        )
        rates_sql = next(s for s in seen_calls if "/* insight:cache_collapse_rates */" in s)
        tl_sql = next(s for s in seen_calls if "/* insight:cache_collapse_timeline */" in s)
        assert "request_insight_hourly_settled_v1" in rates_sql
        assert "request_insight_hourly_settled_v1" in tl_sql
        # Uncovered gap hour (h11) must stay out of settled AND unsettled rollup predicates.
        assert f"toDateTime({h11}, 'UTC')" in rates_sql.split("UNION ALL", 1)[1]
    finally:
        _clear_eval_caches()


def test_batches_misc_and_url_cache_read_full_baseline_rollup_hours() -> None:
    end = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    for b_hours in (168.0, 336.0):
        b_start = w_start - timedelta(hours=b_hours)
        for builder, active, present in (
            (batches._build_misc, {"cache_hit_cliff", "method_drift"}, {"cache", "method"}),
            (batches._build_url_cache, {"cache_collapse", "cacheability_regression"}, {"url", "cache"}),
        ):
            sql, src = builder(
                active,
                present=present,
                rollup_span=(b_start, w_start),
                filter_clause="",
                baseline_hours=b_hours,
                window_hours=24.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=end,
            )
            assert src == "mixed"
            rollup_part = sql.split("UNION ALL", 1)[1]
            assert "request_count AS n" in rollup_part
            assert "bucket_start >= toDateTime(" not in rollup_part
            assert "request_count * 4" not in rollup_part
            assert "request_count * 8" not in rollup_part


def test_covered_spans_and_multispan_rollup_preserve_dirty_middle_hour_chdb() -> None:
    day = datetime(2026, 12, 20, tzinfo=UTC)
    b_start = day.replace(hour=10)
    w_start = day.replace(hour=16)
    raw = {int((day + timedelta(hours=h)).timestamp()): (10 + h, 100 + h) for h in range(10, 16)}
    rolled = {h: v for h, v in raw.items() if h != int(day.replace(hour=12).timestamp())}
    assert rollup.covered_spans(b_start, w_start, raw, rolled) == [
        (day.replace(hour=10), day.replace(hour=12)),
        (day.replace(hour=13), day.replace(hour=16)),
    ]

    session = _setup_chdb("fla_r8_multispan")
    batch = "00000000-0000-0000-0000-000000000811"
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
        f"('{batch}','{_SVC}','request',1,'d1',10,10,1,'visible',1)"
    )
    # Dirty middle hour 11:00 has 1 POST in raw only (missing from rollup); 10:00 and 12:00 are in rollup.
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
        f"('{_SVC}','00000000-0000-0000-0000-000000002801','2026-12-20 10:10:00.000','2026-12-20 10:11:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.1','/a',map('method','GET','status','200')),"
        f"('{_SVC}','00000000-0000-0000-0000-000000002802','2026-12-20 11:10:00.000','2026-12-20 11:11:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.1','/a',map('method','POST','status','500')),"
        f"('{_SVC}','00000000-0000-0000-0000-000000002803','2026-12-20 12:10:00.000','2026-12-20 12:11:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.1','/a',map('method','GET','status','200')),"
        f"('{_SVC}','00000000-0000-0000-0000-000000002804','2026-12-20 13:10:00.000','2026-12-20 13:11:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.1','/a',map('method','GET','status','500'))"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_status, cf_method, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','misc','{batch}','visible','','','GET',1.0,1),"
        f"('{_SVC}','2026-12-20 12:00:00','misc','{batch}','visible','','','GET',1.0,1),"
        f"('{_SVC}','2026-12-20 10:00:00','url_status','{batch}','visible','/a','200','',1.0,1),"
        f"('{_SVC}','2026-12-20 12:00:00','url_status','{batch}','visible','/a','200','',1.0,1)"
    )
    client = _ChdbClient(session)
    b_spans = [
        (datetime(2026, 12, 20, 10, 0, tzinfo=UTC), datetime(2026, 12, 20, 11, 0, tzinfo=UTC)),
        (datetime(2026, 12, 20, 12, 0, tzinfo=UTC), datetime(2026, 12, 20, 13, 0, tzinfo=UTC)),
    ]
    params = {
        "service_id": _SVC,
        "baseline_start": datetime(2026, 12, 20, 10, 0, tzinfo=UTC),
        "window_start": datetime(2026, 12, 20, 13, 0, tzinfo=UTC),
        "window_end": datetime(2026, 12, 20, 14, 0, tzinfo=UTC),
        "rollup_start": b_spans[0][0],
        "rollup_end": b_spans[-1][1],
        "baseline_hours": 3.0,
        "window_hours": 1.0,
        "probe_regex": r"(\.env)",
    }
    raw_misc_sql, _ = batches._build_misc(
        {"method_drift"},
        present={"method"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=3.0,
        window_hours=1.0,
    )
    mix_misc_sql, mix_src = batches._build_misc(
        {"method_drift"},
        present={"method"},
        rollup_span=(b_spans[0][0], b_spans[-1][1]),
        rollup_spans=b_spans,
        filter_clause="",
        baseline_hours=3.0,
        window_hours=1.0,
    )
    assert mix_src == "mixed"
    assert "AND NOT (" in mix_misc_sql
    assert client.execute(mix_misc_sql, params) == client.execute(raw_misc_sql, params)

    # Also prove error_spikes multi-span baseline + window_rollup_span parity!
    err_raw = sql_queries._base_sql(
        sql_queries.DETECTIONS["error_spikes"], "error_spikes", baseline_hours=3.0, window_hours=1.0
    )
    err_mix = rollup.rollup_base_sql(
        sql_queries.DETECTIONS["error_spikes"],
        "error_spikes",
        "url_status",
        rollup_span=(b_spans[0][0], b_spans[-1][1]),
        rollup_spans=b_spans,
    )
    assert "AND NOT (" in err_mix
    assert client.execute(err_mix, params) == client.execute(err_raw, params)


def test_error_spikes_and_new_probe_urls_window_rollup_chdb_parity() -> None:
    session = _setup_chdb("fla_r8_wrollup")
    batch = "00000000-0000-0000-0000-000000000821"
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
        f"('{batch}','{_SVC}','request',1,'d1',20,20,1,'visible',1)"
    )
    rows_sql = []
    rollup_sql = []
    # Baseline 10:00: 10 x 200 on /api/ok.
    for i in range(10):
        rows_sql.append(
            f"('{_SVC}','00000000-0000-0000-0000-000000003{i:03d}','2026-12-20 10:{i:02d}:00.000','2026-12-20 10:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.1','/api/ok',map('status','200'))"
        )
    rollup_sql.append(f"('{_SVC}','2026-12-20 10:00:00','url_status','{batch}','visible','/api/ok','200',10.0,10)")
    # Window closed hour 11:00: 6 x 500 on /api/ok and 2 x 404 on /.env (only in closed window hour!).
    for i in range(6):
        rows_sql.append(
            f"('{_SVC}','00000000-0000-0000-0000-000000004{i:03d}','2026-12-20 11:{i:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.2','/api/ok',map('status','500'))"
        )
    for i in range(2):
        rows_sql.append(
            f"('{_SVC}','00000000-0000-0000-0000-000000005{i:03d}','2026-12-20 11:{20 + i:02d}:00.000','2026-12-20 11:59:00.000','k','v1',{i},'1','{batch}','visible','US','198.51.100.3','/.env',map('status','404'))"
        )
    rollup_sql.append(f"('{_SVC}','2026-12-20 11:00:00','url_status','{batch}','visible','/api/ok','500',6.0,6)")
    rollup_sql.append(f"('{_SVC}','2026-12-20 11:00:00','url_status','{batch}','visible','/.env','404',2.0,2)")
    # Window open hour 12:00: 1 x 200 on /.env (so w_error_pct = 2/3 * 100 = 66.666...%).
    rows_sql.append(
        f"('{_SVC}','00000000-0000-0000-0000-000000006001','2026-12-20 12:05:00.000','2026-12-20 12:06:00.000','k','v1',1,'1','{batch}','visible','US','198.51.100.4','/.env',map('status','200'))"
    )
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
        + ", ".join(rows_sql)
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_status, request_count, row_count) VALUES "
        + ", ".join(rollup_sql)
    )
    client = _ChdbClient(session)
    b_start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    now = datetime(2026, 12, 20, 12, 30, tzinfo=UTC)
    w_span = (w_start, datetime(2026, 12, 20, 12, 0, tzinfo=UTC))
    params = {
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
    for insight_id in ("error_spikes", "new_probe_urls"):
        raw_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS[insight_id], insight_id, baseline_hours=1.0, window_hours=1.5
        )
        mix_sql = rollup.rollup_base_sql(
            sql_queries.DETECTIONS[insight_id],
            insight_id,
            "url_status",
            rollup_span=(b_start, w_start),
            window_rollup_span=w_span,
            window_start=w_start,
            window_end=now,
            row_sample_stride=20,
            uncovered_window_rows=100.0,
        )
        raw_out = client.execute(raw_sql, params)
        mix_out = client.execute(mix_sql, params)
        if insight_id == "new_probe_urls":
            assert len(mix_out) == len(raw_out) == 1
            assert mix_out[0]["url"] == raw_out[0]["url"]
            assert mix_out[0]["w_cnt"] == raw_out[0]["w_cnt"]
            assert mix_out[0]["b_cnt"] == raw_out[0]["b_cnt"]
            assert float(mix_out[0]["w_error_pct"]) == pytest.approx(float(raw_out[0]["w_error_pct"]))
            assert float(mix_out[0]["w_error_pct"]) == pytest.approx(200.0 / 3.0)
        else:
            assert mix_out == raw_out, (insight_id, mix_out, raw_out)


@pytest.mark.parametrize("enabled_subset", [("ua",), ("referer",), ("waf_sig",), ("country",), ("method",)])
def test_window_rollup_eligible_for_single_field_and_error_probes(
    monkeypatch: pytest.MonkeyPatch, enabled_subset: tuple[str, ...]
) -> None:
    now = datetime(2026, 12, 28, 12, 30, tzinfo=UTC)
    w_start = now - timedelta(hours=2)
    b_start = w_start - timedelta(hours=2)
    fields = frozenset({"timestamp", "url", "status", *enabled_subset})
    mask = insight_capture_mask(fields)
    all_h = [int((b_start + timedelta(minutes=30) + timedelta(hours=i)).timestamp()) for i in range(3)]
    calls: list[str] = []

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "/* insight:hour_requests */" in sql:
                return []
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 1000,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": mask,
                        "window_mask": mask,
                        "hours": all_h,
                        "hour_rows": [10] * len(all_h),
                        "hour_checksums": [str(h) for h in all_h],
                    }
                ]
            if "/* insight:rollup_coverage */" in sql or "/* insight:rollup_window_coverage */" in sql:
                return [
                    {"shape": shape, "hour": str(h), "covered_rows": "10", "batch_checksum": str(h)}
                    for shape in rollup.ROLLUP_SHAPES
                    for h in all_h
                ]
            if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
                return [{"url": "/err"}]
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    _clear_eval_caches()
    svc = HighScaleService(
        service_id=_SVC,
        client=_FakeCH(),  # type: ignore[arg-type]
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(svc, 2.0, 2.0, None, now.isoformat(), False, "", {}, fields)
    assert any("/* insight:rollup_window_coverage */" in s for s in calls)
    err_win_sql = next(s for s in calls if "/* insight:error_spikes_window */" in s)
    err_qual_sql = next(s for s in calls if "/* insight:error_spikes_window_qual */" in s)
    err_sql = next(s for s in calls if "/* insight:error_spikes */" in s)
    assert "w_rollup_start" in err_win_sql
    assert "w_rollup_start" in err_qual_sql
    assert "w_rollup_start" in err_sql
    assert "err_w_urls" not in err_sql
    assert "'/err'" in err_sql


def test_subsecond_now_keeps_cached_hours_instead_of_full_raw_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 28, 12, 0, 0, 500000, tzinfo=UTC)
    w_start = datetime(2026, 12, 28, 11, 0, tzinfo=UTC)
    b_start = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
    window_hours = (now - w_start).total_seconds() / 3600.0
    h10 = int(datetime(2026, 12, 28, 10, 0, tzinfo=UTC).timestamp())
    h11 = int(datetime(2026, 12, 28, 11, 0, tzinfo=UTC).timestamp())
    history_sqls: list[str] = []

    class _FakeCH:
        enable_hourly_rollups = True
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:hour_requests */" in sql:
                return [{"hour": h10, "requests": 5}, {"hour": h11, "requests": 5}]
            if "/* insight:history */" in sql:
                history_sqls.append(sql)
                return []
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["timestamp", "url", "status"])
    _clear_eval_caches()
    client = _FakeCH()
    del_gen = batch_delete_generation()
    tok = client_cache_token(client)
    for h_ts in (h10, h11):
        evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(_SVC, tok, del_gen, h_ts)] = {
            "empty": False,
            "row_count": 5,
            "batch_checksum": "123",
            "earliest": datetime.fromtimestamp(h_ts + 60, UTC),
            "hour_total": 5.0,
            "min_sample_prob": 1.0,
            "invalid_status": 0,
            "captured": ALL_CAPTURED,
            "insight_mask": insight_capture_mask({"timestamp", "url", "status"}),
            "requests": 5,
            "minute_slices": [
                {
                    "minute": h_ts,
                    "row_count": 5,
                    "total": 5.0,
                    "min_sample_prob": 1.0,
                    "invalid_status": 0,
                    "captured": ALL_CAPTURED,
                    "insight_mask": insight_capture_mask({"timestamp", "url", "status"}),
                    "earliest": datetime.fromtimestamp(h_ts + 60, UTC).isoformat(),
                }
            ],
        }
    try:
        svc = HighScaleService(
            service_id=_SVC,
            client=client,  # type: ignore[arg-type]
            cursor_secret=b"hs-test-secret-32-bytes-long!",
            request_watermark=lambda: now,
        )
        evaluator._evaluate(
            svc,
            window_hours,
            1.0,
            b_start.isoformat(),
            now.isoformat(),
            False,
            "",
            {},
            frozenset({"timestamp", "url", "status"}),
        )
        assert len(history_sqls) == 1
        assert f"event_timestamp >= toDateTime({h11 + 3600}, 'UTC')" in history_sqls[0]
    finally:
        _clear_eval_caches()


def test_pk_range_windows_and_compression_sample_pin_live_trailing_edge(monkeypatch: pytest.MonkeyPatch) -> None:
    end_ts = int(datetime(2026, 12, 28, 12, 30, tzinfo=UTC).timestamp())
    for span_h, stride in ((1, 20), (24, 100), (168, 8), (720, 8)):
        windows = sql_queries._pk_range_windows(end_ts - span_h * 3600, end_ts, stride)
        assert windows and windows[-1][1] == end_ts

    # Verify _compression_sample_clause keeps the sub-second trailing edge on the latest populated hour.
    now = datetime(2026, 12, 28, 12, 30, 0, 400000, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=1)
    h11 = int(datetime(2026, 12, 28, 11, 0, tzinfo=UTC).timestamp())
    h12 = int(datetime(2026, 12, 28, 12, 0, tzinfo=UTC).timestamp())
    fields = frozenset({"timestamp", "url", "status", "resp_bytes", "resp_header_content_encoding"})
    mask = insight_capture_mask(fields)
    comp_sqls: list[str] = []

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 10_000_000,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": mask,
                        "window_mask": mask,
                        "hours": [h11, h12],
                        "hour_rows": [5_000_000, 10_000_000],
                        "hour_checksums": ["1", "2"],
                    }
                ]
            if "compression" in sql:
                comp_sqls.append(sql)
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    _clear_eval_caches()
    svc = HighScaleService(
        service_id=_SVC,
        client=_FakeCH(),  # type: ignore[arg-type]
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(svc, 1.0, 1.0, None, now.isoformat(), False, "", {}, fields)
    assert comp_sqls
    expected_end_s = int(now.timestamp()) + 1
    parsed_ranges = [
        (int(a), int(b))
        for a, b in re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            comp_sqls[0],
        )
    ]
    assert parsed_ranges and parsed_ranges[-1][1] == expected_end_s


def test_partial_window_truncation_marks_cards_and_envelope_explicitly(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 28, 6, 14, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=1)
    fields = frozenset({"timestamp", "url", "status", "referer", "ip", "ua", "ja4", "auth_result"})
    mask = insight_capture_mask(fields)

    class _FakeCH:
        enable_hourly_rollups = True
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:hour_requests */" in sql:
                return []
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 67_000_000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": mask,
                        "window_mask": mask,
                    }
                ]
            return []

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    monkeypatch.setattr(
        "backend.high_scale.network._hs_estimated_window_rows",
        lambda *_args, **_kwargs: 67_000_000.0,
    )
    _clear_eval_caches()
    svc = HighScaleService(
        service_id=_SVC,
        client=_FakeCH(),  # type: ignore[arg-type]
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )
    payload, has_err = evaluator._evaluate(svc, 1.0, 1.0, None, now.isoformat(), False, "", {}, fields)
    assert not has_err
    assert payload["_approx"] is True
    assert "Partial coverage: scanned latest" in payload["_approx_note"]
    assert "sample_prob" not in payload["_approx_note"]
    by_id = {c["id"]: c for c in payload["insights"]}
    for cid in ("low_and_slow", "content_discovery", "repeated_patterns"):
        card = by_id[cid]
        assert "Partial coverage: scanned latest" in card["summary"], (cid, card)
        assert card["severity"] == "info", (cid, card)
        assert card["_approx"] is True, (cid, card)
