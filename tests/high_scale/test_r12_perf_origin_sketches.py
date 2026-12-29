"""Round 12 regression and chDB parity tests for order-preserving Float64 sketch keys and exact top-dims pruning."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale import origin as hs_origin
from backend.high_scale import performance as hs_perf
from backend.high_scale._common import (
    _centroid,
    f64_key_to_val_expr,
    f64_order_key_expr,
    sketch,
)
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.capture import capture_mask
from backend.models.analytics import OriginAggregatesRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r12-perf"


@pytest.fixture(autouse=True)
def _clear_memos(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import fos_client

    monkeypatch.setattr(fos_client, "get_asn_names", lambda _service_id, _asns: {})
    hs_perf._perf_memo.cache.clear()
    hs_perf._perf_memo._telemetry_cache.clear()
    hs_origin._origin_memo.cache.clear()


class _RecordingClient:
    def __init__(self, handler: Any = None, *, real_ch: bool = False) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        if real_ch:
            self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        return self._handler(sql, bound) if self._handler is not None else []


class _RealEmbedded(EmbeddedInsightClient):
    def __init__(self, session: Any) -> None:
        super().__init__(session)
        self._http = SimpleNamespace(_transport=object())
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        return super().execute(sql, bound, settings=settings)


def _init_chdb(tmp_path: Path, *, analyzer: int = 1) -> Any:
    del tmp_path
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    db_name = f"perf_r12_{uuid4().hex[:12]}"
    db.query(f"CREATE DATABASE {db_name}")
    db.query(f"USE {db_name}")
    db.query(f"SET session_timezone='UTC', date_time_input_format='best_effort', enable_analyzer={analyzer}")
    for fname in ("publication_schema.sql", "request_schema.sql", "performance_schema.sql", "origin_schema.sql"):
        ddl = prepare_schema_sql((_SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for stmt in ddl.split(";"):
            lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
            cleaned = "\n".join(lines).strip()
            if cleaned:
                db.query(cleaned)
    return db


def _publish(db: Any, batch_id: str, ts: str, *domains: str) -> None:
    vals = ", ".join(
        f"('{batch_id}', '{_SVC}', '{dom}', '1', 'd', 1, 1, 1, 'visible', 1, toDateTime64('{ts}.000', 3, 'UTC'))"
        for dom in domains
    )
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        f"quorum_acked, publication_state, manifest_version, updated_at) VALUES {vals}"
    )


def _ch_arr_f64(xs: list[float]) -> str:
    return f"CAST([{', '.join(repr(float(x)) for x in xs)}], 'Array(Float64)')"


def _ch_arr_u32(xs: list[int]) -> str:
    return f"CAST([{', '.join(str(int(x)) for x in xs)}], 'Array(UInt32)')"


def _opt_f64(v: float | None) -> str:
    return "NULL" if v is None else repr(float(v))


def _unpruned_top_dims(
    client: _RealEmbedded,
    *,
    table: str,
    start: datetime,
    end: datetime,
    sort_column: str,
    edges: hs_perf._MinuteEdges | None = None,
) -> dict[str, list[dict[str, Any]]]:
    params: dict[str, Any] = {
        "service_id": _SVC,
        "start": start,
        "end": end,
        "limit": hs_perf._TOP_N,
    }
    if edges is not None:
        params.update(edges.params)
    stage_proj = (
        "SELECT dimension, value, latency_count AS raw_lat_cnt, "
        f"{hs_perf._gated_col_expr('latency_count', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{hs_perf._gated_col_expr('latency_sum_ms', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{hs_perf._gated_sk_wf_expr('latency', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum "
        f"FROM {table} PREWHERE service_id={{service_id:String}} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
        "AND dimension IN ('url', 'asn') "
        f"WHERE {hs_perf.visible_publication_fence_sql('performance_dimensions')}"
    )
    if edges is not None:
        req_table = hs_perf.request_facts_read_table()
        asn_key = hs_perf._asn_key_expr(req_table)
        edge_leg = (
            "SELECT out_dim AS dimension, out_val AS value, raw_cnt AS raw_lat_cnt, "
            "cnt AS g_lat_cnt, toNullable(sum_us) AS g_lat_sum, toNullable(min_us) AS latency_min_us, "
            "toNullable(max_us) AS latency_max_us, lat_m.1 AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
            "raw_cnt AS raw_sk_w_sum "
            "FROM ("
            "  SELECT multiIf(grouping(url_key) = 0, 'url', grouping(asn_key) = 0, 'asn', '') AS out_dim, "
            "  multiIf(grouping(url_key) = 0, url_key, grouping(asn_key) = 0, asn_key, '') AS out_val, "
            "  count() AS raw_cnt, sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, "
            "  min(us) AS min_us, max(us) AS max_us, "
            f"  sumMap([{hs_origin._raw_quantized_f64_key_expr('assumeNotNull(us)')}], [_sample_weight]) AS lat_m "
            f"  FROM (SELECT url AS url_key, {asn_key} AS asn_key, "
            f"  {hs_perf._sample_weight_expr(req_table)} AS _sample_weight, "
            f"  {hs_perf._elapsed_us_expr(req_table)} AS us FROM {req_table} WHERE {edges.where}) "
            "  WHERE us IS NOT NULL AND isFinite(us) "
            "  GROUP BY GROUPING SETS ((url_key), (asn_key)) "
            "  HAVING out_dim != '' AND out_val != ''"
            ")"
        )
        source = f"({stage_proj} UNION ALL {edge_leg})"
        bounds_cte = f"WITH CAST([{hs_perf.HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
    else:
        source = f"({stage_proj})"
        bounds_cte = ""
    min_reqs_expr = f"if(dimension = 'asn', {hs_perf._MIN_ASN_REQUESTS}, {hs_perf._MIN_URL_REQUESTS})"
    tie_expr = "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    p50_expr = hs_perf._hist_nearest_rank_q_us_sql("0.5", "q_arr[1]")
    p95_expr = hs_perf._hist_nearest_rank_q_us_sql("0.95", "q_arr[2]")
    p99_expr = hs_perf._hist_nearest_rank_q_us_sql("0.99", "q_arr[3]")
    sql = (
        f"{bounds_cte}"
        "SELECT dimension, value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT dimension, value, raw_req_count, req_count, sum_us, min_us, max_us, raw_total_w, "
        "  arraySum(lat_m.2) AS total_w, "
        f"  {hs_origin._weighted_map_quantiles_sql('lat_m', (0.5, 0.95, 0.99))} AS q_arr "
        "  FROM ("
        "    SELECT dimension, value, sum(raw_lat_cnt) AS raw_req_count, sum(g_lat_cnt) AS req_count, "
        "    sum(g_lat_sum) AS sum_us, min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "    sum(raw_sk_w_sum) AS raw_total_w, sumMap(latency_sk_k, latency_sk_wf) AS lat_m "
        f"    FROM {source} GROUP BY dimension, value HAVING req_count > {min_reqs_expr}"
        "  )"
        ") "
        f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
        "LIMIT {limit:UInt32} BY dimension"
    )
    rows = client.execute(sql, params)
    grouped: dict[str, list[dict[str, Any]]] = {"url": [], "asn": []}
    for row in rows:
        grouped[str(row["dimension"])].append(row)
    return grouped


def test_pure_projection_queries_omit_hist_bounds_and_use_f64_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    start = "2026-12-20T01:00:00Z"
    end = "2026-12-20T02:00:00Z"

    def _perf_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "perf:top_dims_candidates" in sql:
            return [
                {
                    "dimension": "url",
                    "value": "/a",
                    "req_count": 10.0,
                    "sum_us": 20_000.0,
                    "min_us": 1000.0,
                    "max_us": 3000.0,
                    "missing_bounds": 0,
                    "max_row_ub_us": 3000.0,
                    "min_row_lb_us": 1000.0,
                }
            ]
        return []

    perf_client = _RecordingClient(_perf_handler, real_ch=True)
    perf_svc = make_ch_test_service(perf_client, _SVC, b"")
    hs_perf._projection_percentile_batch(
        perf_svc,
        dimensions=["url", "asn"],
        start_time=start,
        end_time=end,
        sort_column="p50_ms",
        include_legacy=False,
    )
    assert len(perf_client.calls) == 2
    q1_sql, q2_sql = perf_client.calls[0][0], perf_client.calls[1][0]
    assert "perf:top_dims_candidates" in q1_sql
    assert "latency_sk_v" not in q1_sql
    assert "latency_sk_w" not in q1_sql
    assert "latency_sk_wf" not in q1_sql
    assert "_hist_bounds" not in q1_sql
    assert "perf:top_dims */" in q2_sql
    assert "_hist_bounds" not in q2_sql
    assert "reinterpretAsUInt64" in q2_sql
    assert "reinterpretAsFloat64" in q2_sql

    origin_client = _RecordingClient(real_ch=True)
    origin_svc = make_ch_test_service(origin_client, _SVC, b"")
    req_ts = OriginAggregatesRequest(bucket_minutes=5)
    hs_origin._origin_summary(origin_svc, start, end)
    hs_origin._summary_and_timeseries(origin_svc, req_ts, start, end)
    hs_origin._timeseries(origin_svc, req_ts, start, end)
    hs_origin._dimensions_batch_rows(
        origin_svc,
        dimensions=["url", "status", "pop", "oip"],
        start_time=start,
        end_time=end,
        min_requests=10,
        per_dim_limit=20,
    )
    hs_origin._slow_urls(origin_svc, req_ts, start, end)
    hs_origin._latency_dimension(origin_svc, marker="pop_latency", dimension="pop", start_time=start, end_time=end)
    assert len(origin_client.calls) == 6
    for sql, _ in origin_client.calls:
        assert "_hist_bounds" not in sql
        assert "reinterpretAsUInt64" in sql
        assert "reinterpretAsFloat64" in sql


def test_f64_order_key_roundtrip_ordering_and_cardinality_chdb(tmp_path: Path) -> None:
    db = _init_chdb(tmp_path / "f64-key")
    try:
        vals = [0.0, -0.0]
        for exp in range(-4, 12):
            for mult in (1.0, 1.03, 2.5, 7.1):
                x = mult * (10.0**exp)
                vals.append(_centroid(x))
                vals.append(_centroid(-x))
        uniq = sorted(set(0.0 if v == 0.0 else v for v in vals))
        client = _RealEmbedded(db)
        arr_sql = _ch_arr_f64(vals)
        k_expr = f64_order_key_expr("toFloat64(v)")
        rows = client.execute(
            f"SELECT v, {k_expr} AS k, {f64_key_to_val_expr(k_expr)} AS back "
            f"FROM (SELECT arrayJoin({arr_sql}) AS v) ORDER BY k ASC"
        )
        assert [float(r["back"]) for r in rows] == sorted(0.0 if v == 0.0 else v for v in vals)
        zero_keys = client.execute(f"SELECT {k_expr} AS k FROM (SELECT arrayJoin([-0.0, 0.0]) AS v)")
        assert zero_keys[0]["k"] == zero_keys[1]["k"]
        card = client.execute(
            f"SELECT length((sumMap(arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, xs), "
            f"arrayMap(_ -> 1.0, xs))).1) AS n FROM (SELECT {arr_sql} AS xs)"
        )[0]["n"]
        assert int(card) == len(uniq)
    finally:
        db.close()


@pytest.mark.parametrize("analyzer", [0, 1])
def test_perf_top_dims_pruning_parity_and_special_chars_chdb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    db = _init_chdb(tmp_path / f"perf-prune-a{analyzer}", analyzer=analyzer)
    try:
        start = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
        end = start + timedelta(minutes=10)
        bid = str(uuid4())
        ts0 = start.strftime("%Y-%m-%d %H:%M:%S")
        _publish(db, bid, ts0, "request", "performance_dimensions")

        rng = random.Random(20261228 + analyzer)
        values_sql: list[str] = []
        special_urls = [
            "/q/it's?a=1",
            "/b\\slash/path",
            "/ctrl/\nline\ttab",
            "/tail/ineligible",
        ]
        # 55 eligible URLs + 30 ASNs across mixed unweighted v2, unweighted v3, weighted v3, small n, and outliers.
        for idx in range(60):
            url = special_urls[idx] if idx < len(special_urls) else f"/u/{idx}"
            is_ineligible = url == "/tail/ineligible"
            rows_n = 1 if is_ineligible else rng.randint(1, 3)
            for m in range(rows_n):
                bkt = (start + timedelta(minutes=m)).strftime("%Y-%m-%d %H:%M:%S")
                if is_ineligible:
                    samples = [500_000.0, 500_000.0]
                    ver = 3
                    ws = [1.0, 1.0]
                elif idx < 22:
                    # Steady slow URLs (high lower bounds)
                    base = 80_000.0 + idx * 3_000.0
                    samples = [base + rng.uniform(0.0, 5_000.0) for _ in range(rng.choice([3, 7, 20, 101]))]
                    ver = rng.choice([2, 3])
                    ws = (
                        [1.0] * len(samples)
                        if ver == 2 or rng.random() < 0.7
                        else [rng.choice([1.0, 2.0, 4.0]) for _ in samples]
                    )
                elif idx == 25:
                    # Outlier spike on low-mean URL (tests Markov pruning)
                    samples = [1_000.0] * 19 + [500_000.0]
                    ver = 3
                    ws = [2.0] * len(samples)
                elif idx == 26:
                    # Zero and negative edge latencies (tests min_us < 0 guard)
                    samples = [-500.0, 0.0, 0.0, 100.0, 5_000.0, 90_000.0]
                    ver = 3
                    ws = [1.0] * len(samples)
                elif idx == 27:
                    # Missing min/max bounds (must never be pruned)
                    samples = [150_000.0] * 6
                    ver = 3
                    ws = [1.0] * len(samples)
                else:
                    n = rng.choice([2, 3, 4, 19, 20, 39, 99, 100, 101])
                    base = rng.uniform(500.0, 25_000.0)
                    samples = [base + rng.uniform(0.0, base * 0.5) for _ in range(n)]
                    ver = rng.choice([2, 3])
                    ws = (
                        [1.0] * len(samples)
                        if ver == 2 or rng.random() < 0.5
                        else [rng.choice([1.0, 2.0, 5.0]) for _ in samples]
                    )

                centroids: dict[float, tuple[int, float]] = {}
                for x, w in zip(samples, ws, strict=True):
                    c = _centroid(x)
                    prev_c, prev_w = centroids.get(c, (0, 0.0))
                    centroids[c] = (prev_c + 1, prev_w + w)
                sk_v = sorted(centroids)
                sk_w = [centroids[c][0] for c in sk_v]
                sk_wf = [centroids[c][1] for c in sk_v]
                p50, p95, p99 = hs_perf._percentiles(samples, (0.5, 0.95, 0.99))
                w_cnt = sum(ws)
                w_sum = sum(x * w for x, w in zip(samples, ws, strict=True))
                min_us = None if idx == 27 else min(samples)
                max_us = None if idx == 27 else max(samples)
                values_sql.append(
                    f"('{_SVC}', toDateTime('{bkt}', 'UTC'), 'url', {hs_perf._ch_string_literal(url)}, "
                    f"{len(samples)}, {len(samples)}, {sum(samples)!r}, {_opt_f64(p50)}, {_opt_f64(p95)}, {_opt_f64(p99)}, "
                    f"{_opt_f64(min_us)}, {_opt_f64(max_us)}, {_ch_arr_f64(sk_v)}, {_ch_arr_u32(sk_w)}, "
                    f"{ver}, toUUID('{bid}'), 'visible', {w_cnt!r}, {w_cnt!r}, {w_sum!r}, {_ch_arr_f64(sk_wf)})"
                )

        for a_idx in range(30):
            asn = str(64500 + a_idx)
            bkt = (start + timedelta(minutes=a_idx % 3)).strftime("%Y-%m-%d %H:%M:%S")
            base = 1000.0 + a_idx * 4_000.0
            samples = [base + rng.uniform(0.0, 2_000.0) for _ in range(12)]
            ver = 2 if a_idx % 2 == 0 else 3
            ws = [1.0] * len(samples) if ver == 2 else [rng.choice([1.0, 3.0]) for _ in samples]
            centroids = {}
            for x, w in zip(samples, ws, strict=True):
                c = _centroid(x)
                prev_c, prev_w = centroids.get(c, (0, 0.0))
                centroids[c] = (prev_c + 1, prev_w + w)
            sk_v = sorted(centroids)
            sk_w = [centroids[c][0] for c in sk_v]
            sk_wf = [centroids[c][1] for c in sk_v]
            p50, p95, p99 = hs_perf._percentiles(samples, (0.5, 0.95, 0.99))
            w_cnt = sum(ws)
            w_sum = sum(x * w for x, w in zip(samples, ws, strict=True))
            values_sql.append(
                f"('{_SVC}', toDateTime('{bkt}', 'UTC'), 'asn', '{asn}', "
                f"{len(samples)}, {len(samples)}, {sum(samples)!r}, {_opt_f64(p50)}, {_opt_f64(p95)}, {_opt_f64(p99)}, "
                f"{min(samples)!r}, {max(samples)!r}, {_ch_arr_f64(sk_v)}, {_ch_arr_u32(sk_w)}, "
                f"{ver}, toUUID('{bid}'), 'visible', {w_cnt!r}, {w_cnt!r}, {w_sum!r}, {_ch_arr_f64(sk_wf)})"
            )

        db.query(
            "INSERT INTO performance_minute_dimensions_v2 "
            "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state, "
            "w_requests, w_latency_count, w_latency_sum_ms, latency_sk_wf) "
            f"VALUES {', '.join(values_sql)}"
        )

        # Also add a clipped edge event touching one URL + one ASN.
        edge_ts = (start - timedelta(seconds=10)).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_timestamp, event_id, url, custom_fields, batch_id, publication_state) VALUES "
            f"('{_SVC}', toDateTime64('{edge_ts}', 3, 'UTC'), toUUID('{uuid4()}'), "
            f"{hs_perf._ch_string_literal(special_urls[0])}, map('asn', '64500', 'elapsed', '250000', 'sample_prob', '0.5'), "
            f"toUUID('{bid}'), 'visible')"
        )
        edges = hs_perf._MinuteEdges(
            "service_id={service_id:String} AND event_timestamp >= {edge_start:DateTime64(3)} "
            "AND event_timestamp < {start:DateTime64(3)}",
            {"edge_start": start - timedelta(seconds=30), "start": start},
        )

        client = _RealEmbedded(db)
        svc = make_ch_test_service(client, _SVC, b"")
        for use_edges in (None, edges):
            for sort_col in ("avg_ms", "p50_ms", "p95_ms", "p99_ms"):
                client.calls.clear()
                got = hs_perf._projection_percentile_batch(
                    svc,
                    dimensions=["url", "asn"],
                    start_time=start.isoformat(),
                    end_time=end.isoformat(),
                    sort_column=sort_col,
                    edges=use_edges,
                    include_legacy=False,
                )
                ref = _unpruned_top_dims(
                    client,
                    table="performance_minute_dimensions_v2",
                    start=start,
                    end=end,
                    sort_column=sort_col,
                    edges=use_edges,
                )
                assert got == ref, f"mismatch for sort={sort_col} edges={use_edges is not None}"
                q2_sql = next(sql for sql, _ in client.calls if "perf:top_dims */" in sql)
                assert "PREWHERE service_id={service_id:String}" in q2_sql
                assert "AND ((dimension = 'url' AND value IN (" in q2_sql
                if use_edges is None:
                    assert "_hist_bounds" not in q2_sql
                else:
                    assert "_hist_bounds" in q2_sql

        # Low candidate cap forces the unpruned query path without giant literal IN lists.
        monkeypatch.setattr(hs_perf, "_MAX_PREWHERE_CANDIDATES", 5)
        client.calls.clear()
        got_capped = hs_perf._projection_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            include_legacy=False,
        )
        ref_capped = _unpruned_top_dims(
            client,
            table="performance_minute_dimensions_v2",
            start=start,
            end=end,
            sort_column="p50_ms",
        )
        assert got_capped == ref_capped
        q2_capped = next(sql for sql, _ in client.calls if "perf:top_dims */" in sql)
        assert "value IN (" not in q2_capped
    finally:
        db.close()


def test_perf_top_dims_corrupt_sketch_triggers_unpruned_retry_chdb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    db = _init_chdb(tmp_path / "perf-retry")
    try:
        start = datetime(2026, 12, 28, 11, 0, tzinfo=UTC)
        end = start + timedelta(minutes=10)
        bid = str(uuid4())
        ts0 = start.strftime("%Y-%m-%d %H:%M:%S")
        _publish(db, bid, ts0, "performance_dimensions")
        rows_sql: list[str] = []
        # 20 slow URLs (lb=100ms, 2 corrupted so only 18 remain >= threshold) + 10 fast URLs (ub=10ms).
        for idx in range(30):
            url = f"/slow/{idx}" if idx < 20 else f"/fast/{idx}"
            val_us = 100_000.0 if idx < 20 else 10_000.0
            c = _centroid(val_us)
            if idx < 2:
                sk_v, sk_w, sk_wf = [c], [1], [1.0]
            else:
                sk_v, sk_w, sk_wf = [c], [6], [6.0]
            rows_sql.append(
                f"('{_SVC}', toDateTime('{ts0}', 'UTC'), 'url', '{url}', 6, 6, {6 * val_us!r}, "
                f"{val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, "
                f"{_ch_arr_f64(sk_v)}, {_ch_arr_u32(sk_w)}, 3, toUUID('{bid}'), 'visible', "
                f"6.0, 6.0, {6 * val_us!r}, {_ch_arr_f64(sk_wf)})"
            )
        db.query(
            "INSERT INTO performance_minute_dimensions_v2 "
            "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state, "
            "w_requests, w_latency_count, w_latency_sum_ms, latency_sk_wf) "
            f"VALUES {', '.join(rows_sql)}"
        )
        client = _RealEmbedded(db)
        svc = make_ch_test_service(client, _SVC, b"")
        got = hs_perf._projection_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            include_legacy=False,
        )
        ref = _unpruned_top_dims(
            client,
            table="performance_minute_dimensions_v2",
            start=start,
            end=end,
            sort_column="p50_ms",
        )
        assert got == ref
        assert sum(1 for sql, _ in client.calls if "perf:top_dims */" in sql) == 2
        q2_unweighted = next(sql for sql, _ in client.calls if "perf:top_dims */" in sql)
        assert "latency_sk_w " not in q2_unweighted
        assert "arraySum(latency_sk_w)" not in q2_unweighted
        assert "arraySum(latency_sk_wf)" in q2_unweighted
        assert len(got["url"]) == 20
        assert sum(1 for r in got["url"] if r["value"].startswith("/fast/")) == 2
        assert all(r["p50_ms"] is not None for r in got["url"])
    finally:
        db.close()


@pytest.mark.parametrize("analyzer", [0, 1])
def test_perf_top_dims_array_params_past_candidate_cap_and_special_chars(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    db = _init_chdb(tmp_path / f"perf-arr-a{analyzer}", analyzer=analyzer)
    try:
        start = datetime(2026, 12, 28, 13, 0, tzinfo=UTC)
        end = start + timedelta(minutes=10)
        bid = str(uuid4())
        ts0 = start.strftime("%Y-%m-%d %H:%M:%S")
        _publish(db, bid, ts0, "performance_dimensions")

        special = ["/q/it's?a=1", "/b\\slash/path", "/ctrl/\nline\ttab"]
        # 2,005 eligible URLs exceeds _MAX_PREWHERE_CANDIDATES=2000; typed Array(String) keeps pruning active.
        urls = [*special, *(f"/u/{i}" for i in range(2002))]
        rows_sql = []
        for idx, url in enumerate(urls):
            val_us = 90_000.0 if idx < 5 else 10_000.0
            c = _centroid(val_us)
            rows_sql.append(
                f"('{_SVC}', toDateTime('{ts0}', 'UTC'), 'url', {hs_perf._ch_string_literal(url)}, "
                f"6, 6, {6 * val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, "
                f"{_ch_arr_f64([c])}, {_ch_arr_u32([6])}, 3, toUUID('{bid}'), 'visible', "
                f"6.0, 6.0, {6 * val_us!r}, {_ch_arr_f64([6.0])})"
            )
        db.query(
            "INSERT INTO performance_minute_dimensions_v2 "
            "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state, "
            "w_requests, w_latency_count, w_latency_sum_ms, latency_sk_wf) "
            f"VALUES {', '.join(rows_sql)}"
        )

        import json

        class _ArrayReqEmbedded(_RealEmbedded):
            def __init__(self, session: Any) -> None:
                super().__init__(session)
                self.req_calls: list[dict[str, str]] = []
                self.rewritten: list[str] = []

            def rewrite_publication_fence(self, sql: str, _params: dict[str, Any] | None = None) -> str:
                self.rewritten.append(sql)
                return sql

            def _request(self, _op: str, *, data: dict[str, str], settings: Any = None) -> list[dict[str, Any]]:
                del settings
                self.req_calls.append(dict(data))
                bound = {k[6:]: v for k, v in data.items() if k.startswith("param_")}
                return json.loads(str(self.db.query(data["query"], "JSON", params=bound)))["data"]

        client = _ArrayReqEmbedded(db)
        svc = make_ch_test_service(client, _SVC, b"")
        got = hs_perf._projection_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            include_legacy=False,
        )
        ref = _unpruned_top_dims(
            client,
            table="performance_minute_dimensions_v2",
            start=start,
            end=end,
            sort_column="p50_ms",
        )
        assert got == ref
        assert len(client.req_calls) == 1
        form = client.req_calls[0]
        assert len(client.rewritten) == 1
        assert "{cands_url:Array(String)}" in form["query"]
        assert "param_cands_url" in form
        assert "/q/it\\'s?a=1" in form["param_cands_url"]
        assert "latency_sk_w " not in form["query"]
        assert "arraySum(latency_sk_w)" not in form["query"]
        # Oversized Array(String) falls back cleanly to unpruned execute().
        monkeypatch.setattr(hs_perf, "_MAX_CAND_ARRAY_PARAM_BYTES", 32)
        client.req_calls.clear()
        got_big = hs_perf._projection_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            include_legacy=False,
        )
        assert got_big == ref
        assert client.req_calls == []
    finally:
        db.close()


def test_origin_pure_and_hybrid_sketch_parity_chdb(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("FLA_ENABLE_REQUEST_FACTS_V2_READ", "0")
    db = _init_chdb(tmp_path / "origin-sk")
    try:
        start = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
        leg_start = start + timedelta(minutes=1)
        leg_end = start + timedelta(minutes=2)
        end = start + timedelta(minutes=3)
        bid = str(uuid4())
        ts0 = start.strftime("%Y-%m-%d %H:%M:%S")
        _publish(db, bid, ts0, "request", "origin_summary", "origin_dimensions")

        cap = capture_mask("ottfb", "ottlb", "elapsed", "obytes", "ost", "cache", "url", "pop", "edge", "oip")
        lat_vals = [1000.0, 2000.0, 5000.0, 20000.0, 90000.0]
        ttlb_vals = [2000.0, 4000.0, 8000.0, 25000.0, 95000.0]
        ovh_vals = [500.0, 1000.0, 1500.0, 2000.0, 3000.0]
        byt_vals = [100.0, 200.0, 500.0, 1000.0, 2000.0]
        lat_sk, ttlb_sk, ovh_sk, byt_sk = sketch(lat_vals), sketch(ttlb_vals), sketch(ovh_vals), sketch(byt_vals)
        db.query(
            "INSERT INTO origin_minute_summary "
            "(service_id, bucket_start, requests, misses, passes, origin_5xx, status_count, origin_bytes, "
            "latency_count, ttlb_count, overhead_count, origin_bytes_count, "
            "latency_sk_v, latency_sk_w, ttlb_sk_v, ttlb_sk_w, overhead_sk_v, overhead_sk_w, "
            "origin_bytes_sk_v, origin_bytes_sk_w, batch_id, publication_state, capture_v1, semantic_version, "
            "w_requests, w_misses, w_passes, w_origin_5xx, w_status_count, w_origin_bytes, "
            "w_latency_count, w_ttlb_count, w_overhead_count, w_origin_bytes_count, "
            "latency_sk_wf, ttlb_sk_wf, overhead_sk_wf, origin_bytes_sk_wf) VALUES "
            f"('{_SVC}', toDateTime('{ts0}', 'UTC'), 5, 4, 1, 1, 5, 3800, 5, 5, 5, 5, "
            f"{_ch_arr_f64(lat_sk[0])}, {_ch_arr_u32(lat_sk[1])}, "
            f"{_ch_arr_f64(ttlb_sk[0])}, {_ch_arr_u32(ttlb_sk[1])}, "
            f"{_ch_arr_f64(ovh_sk[0])}, {_ch_arr_u32(ovh_sk[1])}, "
            f"{_ch_arr_f64(byt_sk[0])}, {_ch_arr_u32(byt_sk[1])}, "
            f"toUUID('{bid}'), 'visible', {cap}, 3, "
            "5.0, 4.0, 1.0, 1.0, 5.0, 3800.0, 5.0, 5.0, 5.0, 5.0, "
            f"{_ch_arr_f64([float(w) for w in lat_sk[1]])}, "
            f"{_ch_arr_f64([float(w) for w in ttlb_sk[1]])}, "
            f"{_ch_arr_f64([float(w) for w in ovh_sk[1]])}, "
            f"{_ch_arr_f64([float(w) for w in byt_sk[1]])})"
        )
        db.query(
            "INSERT INTO origin_minute_dimensions "
            "(service_id, bucket_start, dimension, value, requests, origin_5xx, origin_bytes, latency_count, "
            "latency_sk_v, latency_sk_w, batch_id, publication_state, capture_v1, semantic_version, "
            "w_requests, w_origin_5xx, w_origin_bytes, w_latency_count, latency_sk_wf) VALUES "
            f"('{_SVC}', toDateTime('{ts0}', 'UTC'), '_capture', '', 0, 0, 0, 0, [], [], toUUID('{bid}'), 'visible', {cap}, 3, 0, 0, 0, 0, []), "
            f"('{_SVC}', toDateTime('{ts0}', 'UTC'), 'url', '/slow', 10, 1, 1000, 10, "
            f"{_ch_arr_f64(lat_sk[0])}, {_ch_arr_u32([w * 2 for w in lat_sk[1]])}, "
            f"toUUID('{bid}'), 'visible', {cap}, 3, 10.0, 1.0, 1000.0, 10.0, "
            f"{_ch_arr_f64([float(w * 2) for w in lat_sk[1]])})"
        )
        fact_ts = leg_start.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_timestamp, event_id, url, custom_fields, capture_v1, batch_id, publication_state) VALUES "
            f"('{_SVC}', toDateTime64('{fact_ts}', 3, 'UTC'), toUUID('{uuid4()}'), '/slow', "
            "map('cache', 'MISS', 'ottfb', '30000', 'ottlb', '40000', 'elapsed', '45000', 'obytes', '800', 'ost', '200'), "
            f"{cap}, toUUID('{bid}'), 'visible')"
        )

        client = _RealEmbedded(db)
        svc = make_ch_test_service(client, _SVC, b"")
        summary = hs_origin._origin_summary(svc, start.isoformat(), end.isoformat())
        assert summary["ottfb_p50_ms"] == pytest.approx(_centroid(5000.0) / 1000.0)
        assert summary["ottfb_p95_ms"] == pytest.approx(_centroid(90000.0) / 1000.0)
        assert "_hist_bounds" not in client.calls[-1][0]

        grouped, _ = hs_origin._dimensions_batch_rows(
            svc,
            dimensions=["url"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            min_requests=5,
            per_dim_limit=10,
        )
        assert [r["value"] for r in grouped["url"]] == ["/slow"]
        assert "_hist_bounds" not in client.calls[-1][0]

        # Hybrid path merges raw fact row quantized with the same log-grid centroid and UInt64 key.
        epoch_pairs = [(int(leg_start.timestamp()), int(leg_end.timestamp()))]
        sum_facts = hs_origin._legacy_facts_scope(
            svc, start.isoformat(), end.isoformat(), None, epoch_pairs, summary_only=True
        )
        hyb_summary = hs_origin._hybrid_summary(svc, start.isoformat(), end.isoformat(), sum_facts, epoch_pairs)
        assert hyb_summary["total_misses"] == 5
        dim_facts = hs_origin._legacy_facts_scope(svc, start.isoformat(), end.isoformat(), None, epoch_pairs)
        hyb_grouped, _ = hs_origin._dimensions_batch_rows(
            svc,
            dimensions=["url"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            min_requests=5,
            per_dim_limit=10,
            hybrid=(dim_facts, epoch_pairs),
        )
        assert int(round(float(hyb_grouped["url"][0]["requests"]))) == 11
    finally:
        db.close()


def test_weighted_map_quantiles_sql_hoists_array_sum_and_cumsum() -> None:
    expr = hs_origin._weighted_map_quantiles_sql("_m_latency", (0.5, 0.95, 0.99))
    assert expr.count("arraySum(") == 1
    assert expr.count("arrayCumSum(") == 1
