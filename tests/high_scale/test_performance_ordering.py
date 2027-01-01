from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from backend.high_scale.performance import (
    DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION,
    _facts_percentile_rows,
    _projection_percentile_rows,
    build_performance_projection_rows,
    performance_aggregates,
)
from backend.models.analytics import PerformanceRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres


class _Client:
    def __init__(self, responses: list[list[dict[str, Any]]] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._responses = list(responses or [])

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        if self._responses:
            return self._responses.pop(0)
        return []


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-11-24T16:00:30Z", "2026-11-24T16:01:00Z"),
        ("2026-11-24T16:00:30Z", "2026-11-24T16:01:00.001Z"),
    ],
)
def test_no_whole_minute_reads_half_open_facts_for_every_section(start: str, end: str) -> None:
    client = _Client()
    service = make_ch_test_service(client, "svc-partial", b"")
    performance_aggregates(service, PerformanceRequest(), start, end)
    assert len(client.calls) == 4
    for sql, _ in client.calls:
        assert "FROM request_facts" in sql
        assert "event_timestamp >= {start:DateTime64(3)}" in sql
        assert "event_timestamp < {end:DateTime64(3)}" in sql


def test_partial_day_combines_clipped_events_with_complete_minutes_before_ranking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chdb = pytest.importorskip("chdb.session")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
    db = chdb.Session(str(tmp_path))

    service = make_ch_test_service(EmbeddedInsightClient(db), "svc", b"")
    try:
        db.query(
            "CREATE TABLE high_scale_batch_publications (service_id String, domain String, generation String, "
            "batch_id UInt8, publication_state String, manifest_version UInt64) "
            "ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        shared = "'svc' AS service_id, 1 AS batch_id, 'visible' AS publication_state"
        db.query(
            "INSERT INTO high_scale_batch_publications SELECT 'svc', arrayJoin(['request', 'performance_dimensions', "
            "'performance_summary', 'request_aggregate', 'performance_scatter']), '1', 1, 'visible', 1"
        )
        db.query(
            "CREATE TABLE request_facts ENGINE = MergeTree ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
            f"SETTINGS index_granularity=32 AS SELECT {shared}, number AS event_id, "
            "multiIf(number < 13, '/tail', number < 24, '/steady', '') AS url, "
            "toDateTime64('2026-11-24 00:00:30.500', 3, 'UTC') + toIntervalMillisecond("
            "multiIf(number = 0, -1, number = 1, 0, number = 2, 86399999, number = 3, 86400000, 60000 + number * 1000)) "
            "AS event_timestamp, multiIf(number < 5, map('asn','123','elapsed',if(number = 2, '90000','1000'), "
            "'ttl','30','ttfb','0.001','ottfb','500','ottlb','1000','cache','MISS'), "
            "number < 13, map('asn','123','elapsed','1000','ttl','30','ttfb','0.001','cache','HIT'), "
            "number < 24, map('asn','456','elapsed','5000'), map()) AS custom_fields FROM numbers(8192)"
        )
        core = f"{shared}, toDateTime('2026-11-24 00:01:00', 'UTC') AS bucket_start"
        db.query(
            f"CREATE VIEW performance_minute_dimensions AS SELECT {core}, "
            "if(number < 2, 'url', 'asn') AS dimension, ['/tail','/steady','123','456'][number + 1] AS value, "
            "if(number % 2 = 0, 9, 11) AS latency_count, toFloat64(latency_count) AS w_latency_count, "
            "if(number % 2 = 0, 1000., 5000.) AS latency_min_us, "
            "latency_min_us AS latency_max_us, latency_count * latency_min_us AS latency_sum_ms, "
            "toFloat64(latency_sum_ms) AS w_latency_sum_ms, "
            "latency_min_us AS latency_p50_ms, latency_min_us AS latency_p95_ms, latency_min_us AS latency_p99_ms, "
            "[latency_min_us] AS latency_sk_v, [latency_count] AS latency_sk_w, "
            "[toFloat64(latency_count)] AS latency_sk_wf, 2 AS semantic_version FROM numbers(4)"
        )
        db.query(
            f"CREATE VIEW performance_minute_summary AS SELECT {core}, 3 AS semantic_version, 9 AS component_count, "
            "toFloat64(9) AS w_component_count, 9 AS first_byte_count, toFloat64(9) AS w_first_byte_count, "
            "9 AS last_byte_count, toFloat64(9) AS w_last_byte_count, 8.5 AS edge_processing_sum_ms, "
            "8.5 AS w_edge_processing_sum_ms, 0.5 AS origin_wait_sum_ms, 0.5 AS w_origin_wait_sum_ms, "
            "0.5 AS origin_download_sum_ms, 0.5 AS w_origin_download_sum_ms, 0. AS client_download_sum_ms, "
            "0. AS w_client_download_sum_ms, 9 AS ttl_lt_60s, toFloat64(9) AS w_ttl_lt_60s, "
            "0 AS ttl_1m_1h, toFloat64(0) AS w_ttl_1m_1h, 0 AS ttl_1h_1d, toFloat64(0) AS w_ttl_1h_1d, "
            "0 AS ttl_gt_1d, toFloat64(0) AS w_ttl_gt_1d, 1 AS ttl_semantic_version"
        )
        db.query(
            f"CREATE VIEW request_aggregates AS SELECT {core}, 'ttl' AS dimension, '30' AS value, 9 AS request_count"
        )
        db.query(
            f"CREATE VIEW performance_scatter_samples AS SELECT {core}, 2 AS semantic_version, 0 AS sample_key, "
            "0.5 AS origin_ms, 0.5 AS edge_ms, 'MISS' AS cache"
        )
        db.query(
            "SET session_timezone='UTC', date_time_input_format='best_effort', max_threads=1, max_rows_to_read=512"
        )
        result = performance_aggregates(
            service,
            PerformanceRequest(sort_by="p99"),
            "2026-11-24T00:00:30.500Z",
            "2026-11-25T00:00:30.500Z",
            sections={"top_urls", "top_asns", "waterfall", "scatter"},
        )
        db.query("SET max_rows_to_read=0")
        ttl_result = performance_aggregates(
            service,
            PerformanceRequest(sort_by="p99"),
            "2026-11-24T00:00:30.500Z",
            "2026-11-25T00:00:30.500Z",
            sections={"ttl_dist"},
        )
    finally:
        db.close()
    assert [(r.url, r.requests, r.p99) for r in result.top_urls] == [("/tail", 11, 90), ("/steady", 11, 5)]
    assert [(r.asn, r.requests, r.p99) for r in result.top_asns] == [(123, 11, 90), (456, 11, 5)]
    assert result.waterfall.total_requests == 11 and result.waterfall.avg is not None
    assert result.waterfall.avg.origin_wait == pytest.approx(1.5 / 11)
    assert sum(r.count for r in ttl_result.ttl_dist) == 11
    assert result.scatter == []
    assert len(result.waterfall.timeseries) >= 1


def test_projection_ranks_and_reports_only_timed_requests() -> None:
    chdb = pytest.importorskip("chdb")
    client = _Client()
    _projection_percentile_rows(
        make_ch_test_service(client, "svc-timed", b""),
        marker="top_urls",
        dimension="url",
        start_time=None,
        end_time=None,
        sort_column="p99_ms",
        min_requests=5,
    )
    sql = client.calls[0][0]
    prefix, tail = sql.split("FROM performance_minute_dimensions WHERE ")
    source = """
        FROM (
            SELECT if(number = 0, '/sparse', '/timed') AS value, 20 AS requests,
                   number + 5 AS latency_count, toFloat64(latency_count) AS w_latency_count,
                   toFloat64(latency_count * 1000) AS latency_sum_ms, toFloat64(latency_sum_ms) AS w_latency_sum_ms,
                   1000 AS latency_min_us, 1000 AS latency_max_us, 2 AS semantic_version,
                   [1000] AS latency_sk_v, [latency_count] AS latency_sk_w,
                   [toFloat64(latency_count)] AS latency_sk_wf,
                   1000 AS latency_p50_ms, 1000 AS latency_p95_ms, 1000 AS latency_p99_ms
            FROM numbers(2)
        )) GROUP BY value
    """
    query = prefix + source + tail.split(" GROUP BY value ", 1)[1]
    query = query.replace("{dimensions_semantic_version:UInt8}", "2").replace("{limit:UInt32}", "20")
    rows = [json.loads(line) for line in str(chdb.query(query, "JSONEachRow")).splitlines()]
    assert [(row["value"], int(row["req_count"])) for row in rows] == [("/timed", 6)]


def test_performance_rankings_break_metric_ties_deterministically() -> None:
    client = _Client()
    service = make_ch_test_service(client, "svc-order", b"")
    _projection_percentile_rows(
        service,
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p99_ms",
        min_requests=5,
    )
    _projection_percentile_rows(
        service,
        marker="top_asns",
        dimension="asn",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p99_ms",
        min_requests=10,
    )
    _facts_percentile_rows(
        service,
        marker="top_asns",
        key_expr="custom_fields['asn']",
        where="service_id = {service_id:String}",
        params={"service_id": "svc-order"},
        sort_column="p99_ms",
        min_requests=10,
    )
    assert "max(latency_p" not in client.calls[0][0]
    assert "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, value ASC" in client.calls[0][0]
    assert (
        "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in client.calls[1][0]
    )
    assert (
        "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in client.calls[2][0]
    )


def test_performance_request_defaults_to_p50_descending() -> None:
    req = PerformanceRequest()
    assert req.sort_by == "p50"
    client = _Client()
    service = make_ch_test_service(client, "svc-default-p50", b"")
    performance_aggregates(
        service,
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"top_urls", "top_asns"},
    )
    sqls = [sql for sql, _ in client.calls]
    assert len(sqls) == 2
    url_sql = next(s for s in sqls if "/* perf:top_urls */" in s)
    asn_sql = next(s for s in sqls if "/* perf:top_asns */" in s)
    assert "ORDER BY p50_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, value ASC" in url_sql
    assert (
        "ORDER BY p50_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in asn_sql
    )


def test_performance_projection_falls_back_to_facts_when_legacy_dimension_rows_exist() -> None:
    legacy_client = _Client(
        [
            [
                {
                    "value": "/legacy",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.0,
                    "p95_ms": 80.0,
                    "p99_ms": 90.0,
                    "legacy_rows": 2,
                }
            ],
            [],
            [
                {
                    "value": "/recomputed",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.55,
                    "p95_ms": 80.12,
                    "p99_ms": 90.34,
                }
            ],
        ]
    )
    service = make_ch_test_service(legacy_client, "svc-legacy", b"")
    rows = _projection_percentile_rows(
        service,
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p50_ms",
        min_requests=5,
    )
    assert [r["value"] for r in rows] == ["/recomputed"]
    assert len(legacy_client.calls) == 3
    assert "/* perf:legacy_windows */" in legacy_client.calls[1][0]
    assert "/* perf:top_urls_fallback */" in legacy_client.calls[2][0]
    assert "FROM request_facts" in legacy_client.calls[2][0]

    clean_client = _Client(
        [
            [
                {
                    "value": "/clean",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.55,
                    "p95_ms": 80.12,
                    "p99_ms": 90.34,
                    "legacy_rows": 0,
                }
            ]
        ]
    )
    clean_rows = _projection_percentile_rows(
        make_ch_test_service(clean_client, "svc-clean", b""),
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p50_ms",
        min_requests=5,
    )
    assert [r["value"] for r in clean_rows] == ["/clean"]
    assert len(clean_client.calls) == 1


def test_dimension_row_records_semantic_version_and_min_max_us() -> None:
    proj = build_performance_projection_rows(
        (
            {
                "event_id": "e1",
                "timestamp": "2026-11-24T16:00:01Z",
                "url": "/a",
                "asn": 7922,
                "cache": "MISS",
                "elapsed": 100_000.0,
                "ttfb": 0.05,
            },
            {
                "event_id": "e2",
                "timestamp": "2026-11-24T16:00:02Z",
                "url": "/a",
                "asn": 7922,
                "cache": "HIT",
                "elapsed": 10_000_000.0,
                "ttfb": 0.01,
            },
        )
    )
    url_row = next(r for r in proj.dimension_rows if r["dimension"] == "url" and r["value"] == "/a")
    assert url_row["semantic_version"] == DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION
    assert url_row["latency_min_us"] == 100_000.0
    assert url_row["latency_max_us"] == 10_000_000.0


def test_chunk_cand_array_params_and_facts_batch_quantiles() -> None:
    from backend.high_scale.performance import (
        _cand_dim_value_clause,
        _chunk_cand_array_params,
        _facts_percentile_batch,
    )

    single = _chunk_cand_array_params({"url": ["/a", "/b"]}, max_bytes=128)
    assert single is not None
    single_names, single_params = single
    assert single_names == {"url": ["cands_url"]}
    assert _cand_dim_value_clause(
        "dimension", "value", {"url": ["/a", "/b"]}, use_array_params=True, chunk_names_by_dim=single_names
    ) == ("(dimension = 'url' AND value IN {cands_url:Array(String)})")
    assert single_params == {"cands_url": "['/a','/b']"}

    many = [f"/path/{i:04d}" for i in range(40)]
    chunked = _chunk_cand_array_params({"url": many}, max_bytes=128, max_chunks=16)
    assert chunked is not None
    chunk_names, chunk_params = chunked
    assert len(chunk_names["url"]) > 1
    assert all(len(v.encode("utf-8")) <= 128 for v in chunk_params.values())
    clause = _cand_dim_value_clause(
        "dimension", "value", {"url": many}, use_array_params=True, chunk_names_by_dim=chunk_names
    )
    assert "arrayConcat(" in clause
    assert all(f"{{{n}:Array(String)}}" in clause for n in chunk_names["url"])

    assert _chunk_cand_array_params({"url": ["/x" * 200]}, max_bytes=64) is None
    assert _chunk_cand_array_params({"url": many}, max_bytes=32, max_chunks=4) is None

    client = _Client()
    _facts_percentile_batch(
        make_ch_test_service(client, "svc-fq", b""),
        dimensions=["url", "asn"],
        where="service_id = {service_id:String}",
        params={"service_id": "svc-fq"},
        sort_column="p95_ms",
    )
    sql = client.calls[0][0]
    assert "quantiles(0.5, 0.95, 0.99)(elapsed_ms) AS _qs" in sql
    assert "quantile(" not in sql
    assert "round(_qs[1], 2) AS p50_ms" in sql
    assert "round(_qs[2], 2) AS p95_ms" in sql
    assert "round(_qs[3], 2) AS p99_ms" in sql
