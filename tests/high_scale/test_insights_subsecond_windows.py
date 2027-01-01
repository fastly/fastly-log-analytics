from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    _FP_SPREAD_CANDIDATE_LIMIT,
    DETECTION_BATCHES,
    _build_fingerprint_spread,
    _build_fingerprint_spread_candidates,
    _build_ip_outlier,
)
from backend.high_scale.insights.rollup import ROLLUP_SHAPES, rollup_base_sql
from backend.high_scale.insights.sql_queries import (
    _PROBE_PREWHERE,
    DETECTIONS,
    _base_sql,
    window_sample_stride,
)
from backend.high_scale.sampling import clickhouse_sample_weight_sql
from backend.models.analytics import InsightsRequest
from backend.repositories.insights.shaping import NEW_PROBES
from backend.utils.bounded_cache import CacheRegistry
from tests.high_scale._ch_test_helpers import ALL_FIELDS, complete_insight_history, make_ch_test_service
from tests.high_scale._ch_test_helpers import FakeRealCHClient as _FakeRealClickHouseClient

pytestmark = pytest.mark.no_postgres


def _service(client: Any, sid: str = "svc-subsec") -> HighScaleService:
    return make_ch_test_service(client, sid, b"subsec-test-secret-32-bytes-000!")


@pytest.fixture(autouse=True)
def _stub_config_and_clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()


def test_probe_prewhere_uses_multi_search_before_match() -> None:
    assert _PROBE_PREWHERE.startswith("multiSearchAnyCaseInsensitive(url, [")
    assert _PROBE_PREWHERE.endswith("])")
    assert "match(" not in _PROBE_PREWHERE
    assert "{probe_regex:String}" not in _PROBE_PREWHERE
    assert "{window_start" not in _PROBE_PREWHERE
    assert "{window_end" not in _PROBE_PREWHERE
    for needle in NEW_PROBES:
        assert f"'{needle}'" in _PROBE_PREWHERE

    for insight_id in ("new_probe_urls", "low_and_slow"):
        assert DETECTIONS[insight_id].prewhere == _PROBE_PREWHERE
        sql = _base_sql(DETECTIONS[insight_id], insight_id)
        if insight_id == "new_probe_urls":
            pre = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql)
            assert pre is not None
            assert (
                pre.group(1)
                == f"{_PROBE_PREWHERE} AND service_id={{service_id:String}} AND publication_state='visible'"
            )
            assert "match(url, {probe_regex:String})" in DETECTIONS[insight_id].row_filter
            assert sql.count("{probe_regex:String}") == 1
            assert sql.index("WHERE ") < sql.index("{probe_regex:String}")
        else:
            ls_pre, ls_where = sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE (", 1)
            assert "service_id={service_id:String}" in ls_pre
            assert "event_timestamp >= {window_start:DateTime64(3)}" in ls_pre
            assert _PROBE_PREWHERE not in ls_pre
            assert _PROBE_PREWHERE in ls_where
            assert DETECTIONS[insight_id].row_filter == "ip != ''"
            assert "match(" not in sql
            assert "{probe_regex:String}" not in sql
            assert "url != ''" not in sql


def test_rollup_base_sql_never_samples_long_windows_and_keeps_probe_prewhere() -> None:
    assert window_sample_stride(12.0) == 1
    assert window_sample_stride(24.0) == 4
    assert window_sample_stride(48.0) == 6

    sample_weight = "1.0 / toFloat64OrNull(custom_fields['sample_prob'])"
    for insight_id, shape in (
        ("ua_monoculture", "ua"),
        ("referer_monoculture", "referer"),
        ("waf_signal_spikes", "waf"),
    ):
        sql = rollup_base_sql(DETECTIONS[insight_id], insight_id, shape)
        raw_part, rollup_part = sql.split("UNION ALL", 1)
        assert "intDiv(toUnixTimestamp(event_timestamp)" not in sql
        assert "PREWHERE" not in raw_part.split("base AS (", 1)[1]
        assert sample_weight in raw_part
        assert "request_count AS n" in rollup_part

    err_sql = rollup_base_sql(DETECTIONS["error_spikes"], "error_spikes", "url_status")
    err_raw_part, err_rollup_part = err_sql.split("UNION ALL", 1)
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in err_sql
    assert "PREWHERE service_id={service_id:String}" in err_raw_part.split("base AS (", 1)[1]
    assert sample_weight in err_raw_part
    assert "request_count AS n" in err_rollup_part

    probe_sql = rollup_base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status")
    assert f"PREWHERE {_PROBE_PREWHERE}" in probe_sql
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in probe_sql
    assert sample_weight in probe_sql


def test_coverage_cache_reuses_when_checksums_match_and_invalidates_on_change() -> None:
    assert "high_scale.insights._INSIGHTS_COVERAGE_CACHE" in CacheRegistry.names()
    assert evaluator._INSIGHTS_COVERAGE_CACHE.maxsize == 128
    assert evaluator._INSIGHTS_COVERAGE_CACHE.ttl_seconds == 900.0

    def _hours(start: datetime, end: datetime) -> list[int]:
        hour = int(start.timestamp()) // 3600 * 3600
        return list(range(hour, int(end.timestamp()) + 1, 3600))

    state = {"checksum_mult": 7, "fail_coverage": False}

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            hours = _hours(params["baseline_start"], params["window_end"])
            return [
                {
                    **complete_insight_history(),
                    "earliest": datetime(2026, 11, 26, 12, 0, tzinfo=UTC) - timedelta(days=10),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [str(h * state["checksum_mult"]) for h in hours],
                }
            ]
        if "/* insight:rollup_coverage */" in sql:
            if state["fail_coverage"]:
                raise RuntimeError("coverage boom")
            hours = _hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            return [
                {
                    "shape": shape,
                    "hour": str(h),
                    "row_count": "10",
                    "batch_checksum": str(h * state["checksum_mult"]),
                }
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        return []

    client = _FakeRealClickHouseClient(_handler)
    svc = _service(client, "svc-ch-cov")

    evaluator._evaluate(svc, 24.0, 168.0, None, "2026-11-26T12:00:00Z", False, "", {}, frozenset(ALL_FIELDS))
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 1
    ref_sql_1 = next(q for q, _, _ in client.calls if "/* insight:referer_monoculture */" in q)
    assert (
        "FROM request_insight_hourly_v2 AS b PREWHERE service_id={service_id:String} AND shape = 'referer'" in ref_sql_1
    )
    assert (
        "FROM request_insight_hourly_v2_repair FINAL PREWHERE service_id={service_id:String} AND shape = 'referer'"
        in ref_sql_1
    )
    assert "toDateTime(" not in ref_sql_1
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) %" not in ref_sql_1
    assert "toFloat64(4)" not in ref_sql_1
    assert clickhouse_sample_weight_sql() in ref_sql_1

    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 168.0, None, "2026-11-26T12:00:00Z", False, "", {}, frozenset(ALL_FIELDS))
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 1

    state["checksum_mult"] = 11
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 168.0, None, "2026-11-26T12:00:00Z", False, "", {}, frozenset(ALL_FIELDS))
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 2

    evaluator._evaluate(
        svc,
        24.0,
        168.0,
        None,
        "2026-11-26T12:00:00Z",
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 3

    state["checksum_mult"] = 13
    state["fail_coverage"] = True
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 168.0, None, "2026-11-26T12:00:00Z", False, "", {}, frozenset(ALL_FIELDS))
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 4

    state["fail_coverage"] = False
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 168.0, None, "2026-11-26T12:00:00Z", False, "", {}, frozenset(ALL_FIELDS))
    assert sum(1 for q, _, _ in client.calls if "/* insight:rollup_coverage */" in q) == 5


def test_fingerprint_spread_hashes_ip_once_and_tightens_candidates() -> None:
    assert _FP_SPREAD_CANDIDATE_LIMIT == 2000
    present = {"ip", "ja4", "asn", "p_type", "tls_ciphers_sha"}
    active = {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"}

    cand_sql = _build_fingerprint_spread_candidates(active, present=present, rollup_span=None, filter_clause="")
    assert "UNION ALL" not in cand_sql
    assert "GROUP BY GROUPING SETS ((_fp), (_cipher))" in cand_sql
    assert "LIMIT 2001 BY kind" in cand_sql
    assert ">= 4" not in cand_sql
    single_cand_sql = _build_fingerprint_spread_candidates(
        {"cipher_spread"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "UNION ALL" not in single_cand_sql
    assert "HAVING w_ips >= 5 LIMIT 2001" in single_cand_sql

    batch = next(b for b in DETECTION_BATCHES if b.name == "fingerprint_spread")
    assert batch.parse_candidates is not None
    at_limit = [{"kind": "fp", "k": f"fp-{i}"} for i in range(2000)] + [{"kind": "cipher", "k": "c-0"}]
    parsed_ok = batch.parse_candidates(active, at_limit)
    assert parsed_ok == {"fp": [f"fp-{i}" for i in range(2000)], "cipher": ["c-0"]}
    above_limit = [{"kind": "fp", "k": f"fp-{i}"} for i in range(2001)]
    assert batch.parse_candidates(active, above_limit) == {"fp": None, "cipher": []}

    fp_sql, _ = _build_fingerprint_spread(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        candidates={"fp": ["fp-1"], "cipher": ["c-1"]},
        candidate_params={},
    )
    assert "cityHash64(client_ip) AS ip_h" in fp_sql
    assert "client_ip AS ip" not in fp_sql
    assert "uniqCombinedIf(ip_h, is_w) AS w_ips" in fp_sql
    assert "uniqCombinedIf(ip_h, is_b) AS b_ips" in fp_sql
    assert "uniqCombinedIf(ip_h, d = 0 AND is_w AND p_type != 'hosting') AS res_w_ips" in fp_sql
    assert "uniqCombinedIf(ip_h, d = 0 AND is_b AND p_type != 'hosting') AS res_b_ips" in fp_sql
    assert "uniqCombinedIf(ip," not in fp_sql


def test_ip_outlier_samples_24h_and_48h_windows() -> None:
    present = {"ip", "req_header_bytes", "conn_requests"}
    active = {"request_size_anomaly", "connection_abuse"}

    sql_24h, _ = _build_ip_outlier(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={"ip": ["198.51.100.1"]},
        candidate_params={},
    )
    assert (
        "((event_timestamp >= {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        " OR (event_timestamp < {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0))"
        in sql_24h
    )
    assert "countIf(is_w AND req_header_bytes > 0) * 4 AS rs_w_total" in sql_24h
    assert "countIf(is_b AND req_header_bytes > 0) * 8 AS rs_b_total" in sql_24h
    assert "countIf(is_w AND conn_requests > 0) * 4 AS ca_w_total" in sql_24h
    assert "countIf(is_b AND conn_requests > 0) * 8 AS ca_b_total" in sql_24h

    sql_48h, _ = _build_ip_outlier(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=48.0,
        candidates={"ip": ["198.51.100.1"]},
        candidate_params={},
    )
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 6 = 0" in sql_48h
    assert "countIf(is_w AND req_header_bytes > 0) * 6 AS rs_w_total" in sql_48h
    assert "countIf(is_w AND conn_requests > 0) * 6 AS ca_w_total" in sql_48h

    def _handler(q: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in q:
            return [complete_insight_history()]
        if "/* insight:group_candidates */" in q and "batch_ip_outlier_candidates" in q:
            return [{"_q": "batch_ip_outlier_candidates", "_r": json.dumps({"k": "198.51.100.1"})}]
        if "/* insight:batch_ip_outlier_candidates */" in q:
            return [{"k": "198.51.100.1"}]
        return []

    client = _FakeRealClickHouseClient(_handler)
    evaluator.insights_endpoint(
        _service(client, "svc-ch-ip"),
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    ip_out_q = next(q for q, _, _ in client.calls if "/* insight:batch_ip_outlier */" in q)
    assert "countIf(is_w AND req_header_bytes > 0) * 4 AS rs_w_total" in ip_out_q
    assert "countIf(is_w AND conn_requests > 0) * 4 AS ca_w_total" in ip_out_q


def test_hour_coverage_cache_skips_unchanged_hours_and_never_caches_mismatches() -> None:
    def _hours(start: datetime, end: datetime) -> list[int]:
        hour = int(start.timestamp()) // 3600 * 3600
        return list(range(hour, int(end.timestamp()) + 1, 3600))

    anchor = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    cov_calls: list[tuple[str, dict[str, Any]]] = []
    state: dict[str, Any] = {"mismatch_hour": None, "checksum_bump": 0}

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            hours = _hours(params["baseline_start"], params["window_end"])
            return [
                {
                    "earliest": anchor - timedelta(days=10),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [
                        str(
                            h * 7
                            + (state["checksum_bump"] if h == int((anchor - timedelta(hours=25)).timestamp()) else 0)
                        )
                        for h in hours
                    ],
                }
            ]
        if "/* insight:rollup_coverage */" in sql:
            cov_calls.append((sql, params))
            hours = _hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            rows = []
            for h in hours:
                cs = h * 7 + (state["checksum_bump"] if h == int((anchor - timedelta(hours=25)).timestamp()) else 0)
                if state["mismatch_hour"] == h:
                    cs += 999
                for shape in ROLLUP_SHAPES:
                    rows.append({"shape": shape, "hour": str(h), "covered_rows": "10", "batch_checksum": str(cs)})
            return rows
        return []

    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()
    client = _FakeRealClickHouseClient(_handler)
    svc = _service(client, "svc-ch-hour-cov")

    bumped_h = int((anchor - timedelta(hours=25)).timestamp())
    state["mismatch_hour"] = bumped_h
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 1
    assert "GROUP BY shape, hour, batch_id" in cov_calls[0][0]
    assert "toDateTime(" in cov_calls[0][0]

    # Clearing full-range caches leaves all matched hours warm and re-queries only the mismatched hour.
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    state["mismatch_hour"] = None
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 2
    assert cov_calls[1][1]["coverage_start"] == datetime.fromtimestamp(bumped_h, UTC)
    assert cov_calls[1][1]["coverage_end"] == datetime.fromtimestamp(bumped_h + 3600, UTC)

    # Now every hour is cached; clearing full-range caches skips ClickHouse completely.
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 2

    # Routine ingest invalidation keeps per-hour coverage warm because keys include row count and checksum.
    from backend.repositories.utils.response_cache import invalidate_service_cache

    invalidate_service_cache("svc-ch-hour-cov", scope="ingest")
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 2

    # Service invalidation clears per-hour coverage cache too.
    evaluator._invalidate_history("svc-ch-hour-cov")
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 3

    # Full scope invalidation clears per-hour coverage cache via _invalidate_finished_hours.
    invalidate_service_cache("svc-ch-hour-cov", scope="all")
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 4

    # Changing one hour's raw checksum re-queries only that hour.
    state["checksum_bump"] = 1
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._evaluate(svc, 24.0, 48.0, None, anchor.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    assert len(cov_calls) == 5
    assert cov_calls[4][1]["coverage_start"] == datetime.fromtimestamp(bumped_h, UTC)
    assert cov_calls[4][1]["coverage_end"] == datetime.fromtimestamp(bumped_h + 3600, UTC)
