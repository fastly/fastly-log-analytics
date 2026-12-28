from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale._common import RELATIVE_ERROR
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields, prepare_schema_sql
from backend.high_scale.capture import capture_masks
from backend.high_scale.origin import build_origin_projection_rows, origin_aggregates
from backend.models.analytics import OriginAggregatesRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

REPO_ROOT = Path(__file__).resolve().parents[2]
CORPUS_PATH = REPO_ROOT / "tests" / "contract" / "fixtures" / "origin_parity_corpus.json"
SQL_ROOT = REPO_ROOT / "backend" / "high_scale" / "sql"


def _load_corpus() -> dict[str, Any]:
    return json.loads(CORPUS_PATH.read_text(encoding="utf-8"))


def _sql_lit(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return str(value)


def _ch_map(mapping: dict[str, str]) -> str:
    return "map(" + ", ".join(f"{_sql_lit(k)}, {_sql_lit(v)}" for k, v in mapping.items()) + ")"


def _ch_array(values: list[Any], elem_type: str) -> str:
    return f"CAST([{', '.join(str(v) for v in values)}], 'Array({elem_type})')"


def _iso_to_ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def _run_chdb_origin(
    tmp_path: Path,
    rows: list[dict[str, Any]],
    *,
    service_id: str,
    req: OriginAggregatesRequest,
    sections: set[str] | None = None,
) -> dict[str, Any]:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")
        for fname in ("publication_schema.sql", "request_schema.sql", "origin_schema.sql"):
            ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
            for stmt in ddl.split(";"):
                lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
                cleaned = "\n".join(lines).strip()
                if cleaned:
                    db.query(cleaned)
        batch_id = str(uuid4())
        for domain in ("request", "origin_summary", "origin_dimensions"):
            db.query(
                "INSERT INTO high_scale_batch_publications VALUES ("
                f"{_sql_lit(batch_id)}, {_sql_lit(service_id)}, {_sql_lit(domain)}, "
                "'g1', 'dig', 1, 1, 1, 'visible', 1, now64(3))"
            )
        fact_values = []
        for idx, row in enumerate(rows):
            mask, _ = capture_masks(row)
            cf = _extract_custom_fields(row, masks=(mask, 0))
            ts_str = row["timestamp"].replace("T", " ").replace("Z", "")
            fact_values.append(
                f"({_sql_lit(service_id)}, {_sql_lit(str(uuid4()))}, "
                f"toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), "
                f"'obj', 'v1', {idx}, 't1', {_sql_lit(batch_id)}, 'visible', "
                f"'US', '198.51.100.1', {_sql_lit(row['url'])}, "
                f"CAST({_ch_map(cf)}, 'Map(String, String)'), CAST(map(), 'Map(String, String)'), {mask})"
            )
        db.query(
            "INSERT INTO request_facts (service_id, event_id, event_timestamp, ingest_timestamp, "
            "source_object_key, source_object_version, line_ordinal, transform_version, batch_id, "
            "publication_state, country, client_ip, url, custom_fields, cmcd, capture_v1) VALUES "
            + ", ".join(fact_values)
        )
        projection = build_origin_projection_rows(tuple(rows))
        summary_values = []
        for entry in projection.summary_rows:
            bucket_str = entry["bucket_start"].replace("T", " ").replace("+00:00", "")
            summary_values.append(
                f"({_sql_lit(service_id)}, toDateTime({_sql_lit(bucket_str)}, 'UTC'), "
                f"{entry['requests']}, {entry['misses']}, {entry['passes']}, "
                f"{entry['origin_5xx']}, {entry['status_count']}, {entry['origin_bytes']}, "
                f"{entry['latency_count']}, {entry['ttlb_count']}, {entry['overhead_count']}, "
                f"{entry['origin_bytes_count']}, "
                f"{_sql_lit(entry['latency_p50_us'])}, {_sql_lit(entry['latency_p75_us'])}, "
                f"{_sql_lit(entry['latency_p95_us'])}, {_sql_lit(entry['latency_p99_us'])}, "
                f"{_sql_lit(entry['ttlb_p50_us'])}, {_sql_lit(entry['ttlb_p95_us'])}, "
                f"{_sql_lit(entry['cdn_overhead_p50_us'])}, {_sql_lit(entry['origin_bytes_p50'])}, "
                f"{_ch_array(entry['latency_sk_v'], 'Float64')}, {_ch_array(entry['latency_sk_w'], 'UInt32')}, "
                f"{_ch_array(entry['ttlb_sk_v'], 'Float64')}, {_ch_array(entry['ttlb_sk_w'], 'UInt32')}, "
                f"{_ch_array(entry['overhead_sk_v'], 'Float64')}, {_ch_array(entry['overhead_sk_w'], 'UInt32')}, "
                f"{_ch_array(entry['origin_bytes_sk_v'], 'Float64')}, {_ch_array(entry['origin_bytes_sk_w'], 'UInt32')}, "
                f"{_sql_lit(batch_id)}, 'visible', {entry['capture_v1']}, {entry['semantic_version']})"
            )
        if summary_values:
            db.query(
                "INSERT INTO origin_minute_summary ("
                "service_id, bucket_start, requests, misses, passes, origin_5xx, status_count, origin_bytes, "
                "latency_count, ttlb_count, overhead_count, origin_bytes_count, "
                "latency_p50_us, latency_p75_us, latency_p95_us, latency_p99_us, "
                "ttlb_p50_us, ttlb_p95_us, cdn_overhead_p50_us, origin_bytes_p50, "
                "latency_sk_v, latency_sk_w, ttlb_sk_v, ttlb_sk_w, "
                "overhead_sk_v, overhead_sk_w, origin_bytes_sk_v, origin_bytes_sk_w, "
                "batch_id, publication_state, capture_v1, semantic_version"
                ") VALUES " + ", ".join(summary_values)
            )
        dim_values = []
        for entry in projection.dimension_rows:
            bucket_str = entry["bucket_start"].replace("T", " ").replace("+00:00", "")
            dim_values.append(
                f"({_sql_lit(service_id)}, toDateTime({_sql_lit(bucket_str)}, 'UTC'), "
                f"{_sql_lit(entry['dimension'])}, {_sql_lit(entry['value'])}, "
                f"{entry['requests']}, {entry['origin_5xx']}, {entry['origin_bytes']}, {entry['latency_count']}, "
                f"{_sql_lit(entry['latency_p50_us'])}, {_sql_lit(entry['latency_p95_us'])}, "
                f"{_sql_lit(entry['latency_p99_us'])}, "
                f"{_ch_array(entry['latency_sk_v'], 'Float64')}, {_ch_array(entry['latency_sk_w'], 'UInt32')}, "
                f"{_sql_lit(batch_id)}, 'visible', {entry['capture_v1']}, {entry['semantic_version']})"
            )
        if dim_values:
            db.query(
                "INSERT INTO origin_minute_dimensions ("
                "service_id, bucket_start, dimension, value, requests, origin_5xx, origin_bytes, latency_count, "
                "latency_p50_us, latency_p95_us, latency_p99_us, latency_sk_v, latency_sk_w, "
                "batch_id, publication_state, capture_v1, semantic_version"
                ") VALUES " + ", ".join(dim_values)
            )
        svc = make_ch_test_service(EmbeddedInsightClient(db), service_id, b"origin-parity-secret")
        return origin_aggregates(svc, req, req.start_time, req.end_time, sections=sections)
    finally:
        db.close()


def _base_req(corpus: dict[str, Any], *, end_time: str, **overrides: Any) -> OriginAggregatesRequest:
    kwargs: dict[str, Any] = {
        "start_time": corpus["start_time"],
        "end_time": end_time,
        "bucket_minutes": corpus["bucket_minutes"],
        "slow_urls_min_requests": corpus["slow_urls_min_requests"],
        "slow_urls_limit": 20,
        "timeseries_metric": "ttfb",
        "timeseries_percentile": "p95",
    }
    kwargs.update(overrides)
    return OriginAggregatesRequest(**kwargs)


def test_origin_facts_and_projection_exact_parity_with_golden_corpus(tmp_path: Path) -> None:
    corpus = _load_corpus()
    exp = corpus["expected_exact"]
    facts = _run_chdb_origin(
        tmp_path / "facts",
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
    )
    proj = _run_chdb_origin(
        tmp_path / "proj",
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["end_time"]),
    )

    assert facts["summary"]["_approx"] is False
    assert proj["summary"]["_approx"] is True

    # Counts, synthetic 204 filtering, unweighted sample_rate/sample_prob, and error rate match exactly.
    for result in (facts, proj):
        assert result["has_data"] is True
        summary = result["summary"]
        assert summary["has_data"] is True
        assert summary["total_misses"] == exp["summary"]["total_misses"]
        assert summary["total_passes"] == exp["summary"]["total_passes"]
        assert summary["origin_error_rate"] == pytest.approx(exp["summary"]["origin_error_rate"], abs=1e-12)
        assert round(summary["origin_error_rate"], 4) == exp["summary"]["origin_error_rate_rounded_4"]

        series = [
            {"bucket_ms": _iso_to_ms(pt["time"]), "miss_count": pt["miss_count"]}
            for pt in result["timeseries"]["series"]
        ]
        assert series == exp["timeseries_ttfb_5m"]

        assert [[row["url"], row["requests"]] for row in result["slow_urls"]["rows"]] == exp[
            "slow_urls_counts_and_order"
        ]

        status_map = {
            str(row["status"]): (row["count"], round(row["pct"], 2)) for row in result["status_codes"]["rows"]
        }
        assert status_map == {
            status: (entry["count"], entry["pct_rounded_2"]) for status, entry in exp["status_codes"].items()
        }

        assert result["path_breakdown"]["shielding_detected"] is exp["path_breakdown"]["shielding_detected"]
        assert {str(row["edge"]).lower(): row["requests"] for row in result["path_breakdown"]["rows"]} == exp[
            "path_breakdown"
        ]["requests_by_edge"]

        pop_map = {
            row["pop"]: {"requests": row["requests"], "elevated": row["elevated"]}
            for row in result["pop_latency"]["rows"]
        }
        assert pop_map == exp["pop_latency"]

        ip_map = {
            row["oip"]: {"requests": row["requests"], "error_pct": row["error_pct"]}
            for row in result["ip_health"]["rows"]
        }
        assert ip_map == exp["ip_health"]


def test_origin_facts_quantiles_match_documented_clickhouse_exact_estimator(tmp_path: Path) -> None:
    corpus = _load_corpus()
    want = corpus["expected_percentiles"]["high_scale_facts"]
    facts = _run_chdb_origin(
        tmp_path,
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
    )
    for key, expected in want["summary"].items():
        assert facts["summary"][key] == expected, key
    assert [pt["value"] for pt in facts["timeseries"]["series"]] == want["timeseries_ttfb_5m_p95_ms"]
    assert {
        str(row["edge"]).lower(): {"p50_ms": row["p50_ms"], "p95_ms": row["p95_ms"]}
        for row in facts["path_breakdown"]["rows"]
    } == want["path_breakdown"]
    assert {
        row["pop"]: {"p50_ms": row["p50_ms"], "p95_ms": row["p95_ms"]} for row in facts["pop_latency"]["rows"]
    } == want["pop_latency"]
    assert {
        row["oip"]: {"p50_ms": row["p50_ms"], "p95_ms": row["p95_ms"]} for row in facts["ip_health"]["rows"]
    } == want["ip_health"]


@pytest.mark.xfail(
    strict=True,
    reason=(
        "High-Scale origin.py uses ClickHouse quantilesExact (sorted[floor(n*q)]) while Cloud origin.ts uses "
        "DuckDB QUANTILE_CONT/MEDIAN (linear interpolation at (n-1)*q); e.g. summary ottfb_p95_ms 900.0 vs 834.5 "
        "and path_breakdown edge=true p95_ms 900.0 vs 408.75."
    ),
)
def test_origin_facts_quantiles_match_cloud_quantile_cont(tmp_path: Path) -> None:
    corpus = _load_corpus()
    cloud = corpus["expected_percentiles"]["cloud_quantile_cont"]
    facts = _run_chdb_origin(
        tmp_path,
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
    )
    for key, expected in cloud["summary"].items():
        assert round(facts["summary"][key], 2) == expected, key
    assert [round(pt["value"], 2) for pt in facts["timeseries"]["series"]] == cloud["timeseries_ttfb_5m_p95_ms"]
    for row in facts["path_breakdown"]["rows"]:
        leg = str(row["edge"]).lower()
        assert round(row["p50_ms"], 2) == cloud["path_breakdown"][leg]["p50_ms"]
        assert round(row["p95_ms"], 2) == cloud["path_breakdown"][leg]["p95_ms"]


@pytest.mark.xfail(
    strict=True,
    reason=(
        "origin.py projection uses quantilesExactWeightedArray (first weight >= n*q) while facts uses "
        "quantilesExact (sorted[floor(n*q)]); on integer n*q this exceeds _APPROX_NOTE's RELATIVE_ERROR (~0.99%) "
        "(e.g. /api/slow p50 219.02 vs 225.0 = -2.66%, pop SYD p50 893.27 vs 1000.0 = -10.67%)."
    ),
)
def test_origin_proj_quantiles_stay_within_documented_relative_error_of_facts(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path / "facts",
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
    )
    proj = _run_chdb_origin(
        tmp_path / "proj",
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["end_time"]),
    )
    facts_urls = {r["url"]: r for r in facts["slow_urls"]["rows"]}
    for row in proj["slow_urls"]["rows"]:
        assert row["p50_ms"] == pytest.approx(facts_urls[row["url"]]["p50_ms"], rel=RELATIVE_ERROR)
    facts_pops = {r["pop"]: r for r in facts["pop_latency"]["rows"]}
    for row in proj["pop_latency"]["rows"]:
        assert row["p50_ms"] == pytest.approx(facts_pops[row["pop"]]["p50_ms"], rel=RELATIVE_ERROR)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "backend/high_scale/origin.py:114,1032 only exclude oip == '', whereas Cloud "
        "frontend/lib/cloud-engine/origin.ts:505,1264 and origin-rollup.ts:77 also exclude oip == '-'."
    ),
)
def test_origin_ip_health_excludes_dash_oip_matching_cloud(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path,
        corpus["discrepancy_probes"]["oip_dash_rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
        sections={"ip_health"},
    )
    assert facts["ip_health"]["rows"] == []


@pytest.mark.xfail(
    strict=True,
    reason=(
        "backend/high_scale/origin.py:326,1013 filter obytes >= 0 (p50=100.0), whereas Cloud "
        "frontend/lib/cloud-engine/origin.ts:200,1126 and origin-residual.ts:165,213 include negative obytes (p50=-1.0)."
    ),
)
def test_origin_summary_obytes_p50_matches_cloud_negative_value_handling(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path,
        corpus["discrepancy_probes"]["negative_obytes_rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
        sections={"summary"},
    )
    assert facts["summary"]["obytes_p50"] == -1.0


@pytest.mark.xfail(
    strict=True,
    reason=(
        "backend/high_scale/origin.py:112,1111 exclude edge IS NULL from path_breakdown, whereas Cloud "
        "frontend/lib/cloud-engine/origin.ts:413,1219 and origin-rollup.ts:172 include an edge: null row."
    ),
)
def test_origin_path_breakdown_includes_null_edge_matching_cloud(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path,
        corpus["discrepancy_probes"]["null_edge_rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
        sections={"path_breakdown"},
    )
    assert [row["edge"] for row in facts["path_breakdown"]["rows"]] == [None]


@pytest.mark.xfail(
    strict=True,
    reason=(
        "backend/high_scale/origin.py:295 counts latency_us IS NOT NULL misses (2) even for metric='ttlb', "
        "whereas Cloud frontend/lib/cloud-engine/origin.ts:277,286 counts ottlb IS NOT NULL misses (1)."
    ),
)
def test_origin_timeseries_ttlb_miss_count_matches_cloud(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path,
        corpus["discrepancy_probes"]["ttlb_miss_count_rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"], timeseries_metric="ttlb"),
        sections={"timeseries"},
    )
    assert facts["timeseries"]["series"][0]["miss_count"] == 1


@pytest.mark.xfail(
    strict=True,
    reason=(
        "backend/high_scale/origin.py:911 sets top-level has_data solely from summary.has_data, "
        "whereas Cloud frontend/lib/cloud-engine/origin.ts:759-760 ORs has_data across all sections."
    ),
)
def test_origin_top_level_has_data_true_without_summary_section(tmp_path: Path) -> None:
    corpus = _load_corpus()
    facts = _run_chdb_origin(
        tmp_path,
        corpus["rows"],
        service_id=corpus["service_id"],
        req=_base_req(corpus, end_time=corpus["facts_end_time"]),
        sections={"status_codes"},
    )
    assert facts["status_codes"]["has_data"] is True
    assert facts["has_data"] is True


@pytest.mark.xfail(
    strict=True,
    reason=(
        "OriginAggregatesRequest.slow_urls_min_requests and backend/high_scale/origin.py:381,685 default to 10, "
        "whereas Cloud frontend/lib/cloud-engine/origin.ts:965,1084 and origin-rollup.ts:154 default to 50."
    ),
)
def test_origin_default_slow_urls_min_requests_matches_cloud() -> None:
    assert OriginAggregatesRequest().slow_urls_min_requests == 50
