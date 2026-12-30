"""chDB parity and edge-case tests for exact top-K pruning in ``_hybrid_dim_percentile_batch``."""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale import performance as hs_perf
from backend.high_scale._common import (
    HIST_BOUNDS_SQL,
    _centroid,
    f64_order_key_expr,
    pk_range_or_expr,
    range_value,
    visible_publication_fence_sql,
)
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.origin import (
    _gated_col_expr,
    _gated_sk_wf_expr,
    _safe_float_expr,
    _sample_weight_expr,
    _sk_slot_expr,
    _sk_slot_keys_to_f64_keys_expr,
    _weighted_map_quantiles_sql,
)
from backend.high_scale.performance_hourly_rollup import _insert_hour_sql
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r49-hybrid"


class _RealEmbedded(EmbeddedInsightClient):
    def __init__(self, session: Any) -> None:
        super().__init__(session)
        self._http = SimpleNamespace(_transport=object())
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        return super().execute(sql, bound, settings=settings)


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


def _init_chdb(*, analyzer: int = 1) -> Any:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    db_name = f"perf_r49_{uuid4().hex[:12]}"
    db.query(f"CREATE DATABASE {db_name}")
    db.query(f"USE {db_name}")
    db.query(f"SET session_timezone='UTC', date_time_input_format='best_effort', enable_analyzer={analyzer}")
    for fname in ("publication_schema.sql", "request_schema.sql", "performance_schema.sql"):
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


def _arr_f64(xs: list[float]) -> str:
    return f"CAST([{', '.join(repr(float(x)) for x in xs)}], 'Array(Float64)')"


def _arr_u32(xs: list[int]) -> str:
    return f"CAST([{', '.join(str(int(x)) for x in xs)}], 'Array(UInt32)')"


def _unpruned_hybrid_ref(
    client: Any,
    *,
    table: str,
    start_time: str,
    end_time: str,
    sort_column: str,
    epoch_pairs: list[tuple[int, int]],
    edges: hs_perf._MinuteEdges | None = None,
    hourly_plan: hs_perf._PerfHourlyPlan | None = None,
) -> dict[str, list[dict[str, Any]]]:
    proj_where = visible_publication_fence_sql("performance_dimensions")
    proj_excl = pk_range_or_expr(epoch_pairs, column="bucket_start")
    facts_where, facts_params = hs_perf._hybrid_facts_where(_SVC, epoch_pairs, edges, table="request_facts")
    params: dict[str, Any] = {
        "service_id": _SVC,
        "start": range_value(start_time),
        "end": range_value(end_time),
        "dim_0": "url",
        "dim_1": "asn",
        "limit": hs_perf._TOP_N,
        **facts_params,
        **(edges.params if edges is not None else {}),
    }
    min_cols = (
        "dimension, value, latency_count AS raw_lat_cnt, "
        f"{_gated_col_expr('latency_count', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{_gated_col_expr('latency_sum_ms', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{_gated_sk_wf_expr('latency', hs_perf.DIMENSIONS_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum"
    )
    hourly_cols = (
        "dimension, value, raw_latency_count AS raw_lat_cnt, "
        "latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('_v')}, latency_sk_v) AS latency_sk_k, "
        "latency_sk_wf, raw_sk_w_sum"
    )
    if hourly_plan is not None:
        h_pre = (
            f"service_id={{service_id:String}} AND {hs_perf._perf_hourly_bounds_sql(hourly_plan.clean_pairs)} "
            "AND dimension IN ({dim_0:String}, {dim_1:String})"
        )
        m_pre = (
            f"service_id={{service_id:String}} AND {pk_range_or_expr(hourly_plan.minute_spans, column='bucket_start')} "
            "AND dimension IN ({dim_0:String}, {dim_1:String})"
        )
        proj_leg = hs_perf._perf_dim_union_sql(
            hourly_plan,
            perf_table=table,
            hourly_select=hourly_cols,
            minute_select=min_cols,
            hourly_prewhere=h_pre,
            minute_prewhere=m_pre,
            minute_fence=proj_where,
            extra_minute_where=f"NOT ({proj_excl})",
        )
    else:
        proj_leg = (
            f"SELECT {min_cols} FROM {table} "
            "PREWHERE service_id={service_id:String} AND bucket_start >= {start:DateTime64(3)} "
            "AND bucket_start < {end:DateTime64(3)} AND dimension IN ({dim_0:String}, {dim_1:String}) "
            f"WHERE {proj_where} AND NOT ({proj_excl})"
        )
    facts_leg = (
        "SELECT out_dim AS dimension, out_val AS value, raw_cnt AS raw_lat_cnt, cnt AS g_lat_cnt, "
        "toNullable(sum_us) AS g_lat_sum, toNullable(min_us) AS latency_min_us, "
        "toNullable(max_us) AS latency_max_us, "
        f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
        "raw_cnt AS raw_sk_w_sum "
        "FROM ("
        "  SELECT multiIf(grouping(asn_key) = 0, 'asn', grouping(url_key) = 0, 'url', '') AS out_dim, "
        "  multiIf(grouping(asn_key) = 0, asn_key, grouping(url_key) = 0, url_key, '') AS out_val, "
        "  count() AS raw_cnt, sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, "
        "  min(us) AS min_us, max(us) AS max_us, sumMap([mid_s], [_sample_weight]) AS lat_m "
        "  FROM ("
        f"    SELECT asn_key, url_key, _sample_weight, us, {_sk_slot_expr('us')} AS mid_s "
        "    FROM ("
        f"      SELECT asn_key, url_key, _sample_weight, raw_us, {_safe_float_expr('raw_us')} AS us "
        "      FROM ("
        f"        SELECT custom_fields['asn'] AS asn_key, url AS url_key, "
        f"        {_sample_weight_expr('request_facts')} AS _sample_weight, "
        "        toFloat64OrNull(custom_fields['elapsed']) AS raw_us "
        f"        FROM request_facts WHERE {facts_where}"
        "      ) WHERE raw_us IS NOT NULL AND isFinite(raw_us)"
        "    )"
        "  ) GROUP BY GROUPING SETS ((asn_key), (url_key)) HAVING out_dim != '' AND out_val != ''"
        ")"
    )
    p50_expr = hs_perf._hist_nearest_rank_q_us_sql("0.5", "q_arr[1]")
    p95_expr = hs_perf._hist_nearest_rank_q_us_sql("0.95", "q_arr[2]")
    p99_expr = hs_perf._hist_nearest_rank_q_us_sql("0.99", "q_arr[3]")
    min_reqs = f"if(dimension = 'asn', {hs_perf._MIN_ASN_REQUESTS}, {hs_perf._MIN_URL_REQUESTS})"
    tie_expr = "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    sql = (
        f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT dimension, value, req_count, round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT dimension, value, raw_req_count, req_count, sum_us, min_us, max_us, raw_total_w, "
        f"  arraySum(lat_m.2) AS total_w, {_weighted_map_quantiles_sql('lat_m', (0.5, 0.95, 0.99))} AS q_arr "
        "  FROM ("
        "    SELECT dimension, value, sum(raw_lat_cnt) AS raw_req_count, sum(g_lat_cnt) AS req_count, "
        "    sum(g_lat_sum) AS sum_us, min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "    sum(raw_sk_w_sum) AS raw_total_w, sumMap(latency_sk_k, latency_sk_wf) AS lat_m "
        f"    FROM ({proj_leg} UNION ALL {facts_leg}) GROUP BY dimension, value HAVING req_count > {min_reqs}"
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


def _proj_insert_sql(
    table: str,
    bid: str,
    ts_str: str,
    dim: str,
    val: str,
    lats: list[float],
    *,
    sem_ver: int = 3,
    weight: float = 1.0,
    drop_sum: bool = False,
) -> str:
    cents: dict[float, int] = {}
    for x in lats:
        c = _centroid(x)
        cents[c] = cents.get(c, 0) + 1
    sk_v = sorted(cents)
    sk_w = [cents[c] for c in sk_v]
    sk_wf = [float(w) * weight for w in sk_w]
    s_lats = sorted(lats)
    cnt = len(s_lats)
    s_us = sum(s_lats)
    sum_lit = "NULL" if drop_sum else repr(s_us)
    w_sum_lit = "NULL" if drop_sum else repr(s_us * weight)
    min_lit = repr(s_lats[0])
    max_lit = repr(s_lats[-1])
    p50 = repr(s_lats[(cnt - 1) // 2])
    p95 = repr(s_lats[int((cnt - 1) * 0.95)])
    p99 = repr(s_lats[int((cnt - 1) * 0.99)])
    if sem_ver < 3:
        w_req, w_cnt, w_sum, wf_arr = 0.0, 0.0, "NULL", _arr_f64([])
    else:
        w_req, w_cnt, w_sum, wf_arr = cnt * weight, cnt * weight, w_sum_lit, _arr_f64(sk_wf)
    return (
        f"('{_SVC}', toDateTime('{ts_str}', 'UTC'), '{dim}', {hs_perf._ch_string_literal(val)}, "
        f"{cnt}, {cnt}, {sum_lit}, {p50}, {p95}, {p99}, {min_lit}, {max_lit}, "
        f"{_arr_f64(sk_v)}, {_arr_u32(sk_w)}, {sem_ver}, toUUID('{bid}'), 'visible', "
        f"{w_req!r}, {w_cnt!r}, {w_sum}, {wf_arr})"
    )


def _insert_proj_rows(db: Any, table: str, values_sql: list[str]) -> None:
    if not values_sql:
        return
    db.query(
        f"INSERT INTO {table} ("
        "service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
        "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
        "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state, "
        "w_requests, w_latency_count, w_latency_sum_ms, latency_sk_wf"
        f") VALUES {', '.join(values_sql)}"
    )


def _insert_fact_rows(db: Any, rows_sql: list[str]) -> None:
    if not rows_sql:
        return
    db.query(
        "INSERT INTO request_facts "
        "(service_id, event_timestamp, event_id, url, custom_fields, batch_id, publication_state) "
        f"VALUES {', '.join(rows_sql)}"
    )


@pytest.mark.parametrize("analyzer", [0, 1])
def test_hybrid_batch_exact_parity_mixed_versions_hourly_edges_ties_and_spikes(
    monkeypatch: pytest.MonkeyPatch, analyzer: int
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    table = "performance_minute_dimensions_v2"
    db = _init_chdb(analyzer=analyzer)
    try:
        start = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
        end = start + timedelta(days=30)
        edge_lo = start - timedelta(seconds=30)
        m_leg1 = start + timedelta(days=1, hours=2, minutes=10)
        m_leg2 = start + timedelta(days=10, hours=3, minutes=20)
        hr_clean = start + timedelta(days=20, hours=4)
        m_v2 = start + timedelta(days=22, hours=5, minutes=1)
        m_v3w = start + timedelta(days=25, hours=6, minutes=2)
        m_v3u = start + timedelta(days=27, hours=7, minutes=3)
        bid = str(uuid4())
        _publish(db, bid, start.strftime("%Y-%m-%d %H:%M:%S"), "request", "performance_dimensions")

        rng = random.Random(19)
        epoch_pairs = [
            (int(m_leg1.timestamp()), int((m_leg1 + timedelta(minutes=1)).timestamp())),
            (int(m_leg2.timestamp()), int((m_leg2 + timedelta(minutes=1)).timestamp())),
        ]
        proj_vals: list[str] = []
        fact_vals: list[str] = []

        # Poison legacy v1 rows inside epoch_pairs (must be excluded by NOT proj_excl).
        for idx in range(10):
            ts_p = m_leg1.strftime("%Y-%m-%d %H:%M:%S")
            proj_vals.append(_proj_insert_sql(table, bid, ts_p, "url", f"/u/{idx}", [99_999_999.0] * 3, sem_ver=1))

        # 120 URLs and 60 ASNs covering ties at rank 20, missing sums, negative/zero/-0.0, special chars,
        # legacy-only, proj-only, hourly+minute+facts overlap, and 1% spikes on fast keys.
        special_urls = ["/tricky/it's", "/tricky/b\\s", "/tricky/n\nl\tt"]
        urls = [*special_urls, *(f"/u/{i}" for i in range(117))]
        for idx, url in enumerate(urls):
            if idx < 22:
                # Force exact ties at ranks 18..22.
                base = 500_000.0 if idx < 17 else 250_000.0
                lats = [base] * 10
            elif idx == 22:
                # Missing latency_sum_ms in projection -> must stay unpruned & exact.
                lats = [180_000.0] * 10
            elif idx == 23:
                # Zero, -0.0, and negative values.
                lats = [-500.0, -50.0, -0.0, 0.0, 10.0, 20.0, 30.0, 40.0, 50.0, 60.0]
            elif idx == 24:
                # Subnormal/tiny and huge finite values.
                lats = [1e-320, 1e-10, 0.5, 100.0, 1e6, 1e9, 1e12]
            else:
                base = 30_000.0 + (idx % 10) * 2_000.0
                lats = [base * rng.uniform(0.85, 1.15) for _ in range(12)]

            if idx < 20 or idx >= 60:
                proj_vals.append(
                    _proj_insert_sql(
                        table,
                        bid,
                        hr_clean.strftime("%Y-%m-%d %H:%M:%S"),
                        "url",
                        url,
                        lats,
                        sem_ver=3,
                    )
                )
            if idx % 3 == 0:
                proj_vals.append(
                    _proj_insert_sql(
                        table,
                        bid,
                        m_v2.strftime("%Y-%m-%d %H:%M:%S"),
                        "url",
                        url,
                        lats,
                        sem_ver=2,
                        drop_sum=(idx == 22),
                    )
                )
            elif idx % 3 == 1:
                proj_vals.append(
                    _proj_insert_sql(
                        table,
                        bid,
                        m_v3w.strftime("%Y-%m-%d %H:%M:%S"),
                        "url",
                        url,
                        lats,
                        sem_ver=3,
                        weight=2.0,
                    )
                )
            else:
                proj_vals.append(
                    _proj_insert_sql(
                        table,
                        bid,
                        m_v3u.strftime("%Y-%m-%d %H:%M:%S"),
                        "url",
                        url,
                        lats,
                        sem_ver=3,
                    )
                )
            if idx < 80:
                ts_f = m_leg1.strftime("%Y-%m-%d %H:%M:%S")
                for k in range(6):
                    # Inject a large spike on fast keys so Markov upper bound is stressed.
                    val = 15_000_000.0 if (idx >= 30 and k == 0) else lats[k % len(lats)]
                    asn = str(64500 + (idx % 60))
                    fact_vals.append(
                        f"('{_SVC}', toDateTime64('{ts_f}.{k:03d}', 3, 'UTC'), toUUID('{uuid4()}'), "
                        f"{hs_perf._ch_string_literal(url)}, map('asn', '{asn}', 'elapsed', '{val!r}'), "
                        f"toUUID('{bid}'), 'visible')"
                    )

        # Legacy-only URLs and ASNs (never in projection).
        for i in range(4):
            url_lo = f"/legacy-only/{i}"
            ts_f = m_leg2.strftime("%Y-%m-%d %H:%M:%S")
            for k in range(8):
                val = 450_000.0 if i == 0 else 15_000.0
                fact_vals.append(
                    f"('{_SVC}', toDateTime64('{ts_f}.{k:03d}', 3, 'UTC'), toUUID('{uuid4()}'), "
                    f"'{url_lo}', map('asn', '{65000 + i}', 'elapsed', '{val}'), toUUID('{bid}'), 'visible')"
                )
        # NULL, empty, NaN, Inf elapsed rows (must be ignored).
        for bad in ("", "NaN", "Inf", "-Inf", "abc"):
            ts_f = m_leg2.strftime("%Y-%m-%d %H:%M:%S")
            fact_vals.append(
                f"('{_SVC}', toDateTime64('{ts_f}.500', 3, 'UTC'), toUUID('{uuid4()}'), "
                f"'/legacy-only/0', map('asn', '65000', 'elapsed', '{bad}'), toUUID('{bid}'), 'visible')"
            )
        # Sub-minute edge slice row overlapping a candidate URL and ASN.
        ts_e = (start - timedelta(seconds=10)).strftime("%Y-%m-%d %H:%M:%S")
        fact_vals.append(
            f"('{_SVC}', toDateTime64('{ts_e}.123', 3, 'UTC'), toUUID('{uuid4()}'), "
            f"{hs_perf._ch_string_literal(special_urls[0])}, "
            "map('asn', '64500', 'elapsed', '600000', 'sample_prob', '0.5'), "
            f"toUUID('{bid}'), 'visible')"
        )
        # ASNs in projection (60 ASNs with ties near rank 20).
        for a_idx in range(60):
            asn = str(64500 + a_idx)
            base = 400_000.0 if a_idx < 18 else (220_000.0 if a_idx < 23 else 25_000.0 + a_idx * 500.0)
            lats = [base] * 12 if a_idx < 23 else [base * rng.uniform(0.9, 1.1) for _ in range(12)]
            proj_vals.append(
                _proj_insert_sql(
                    table,
                    bid,
                    hr_clean.strftime("%Y-%m-%d %H:%M:%S"),
                    "asn",
                    asn,
                    lats,
                    sem_ver=3,
                )
            )
            proj_vals.append(
                _proj_insert_sql(
                    table,
                    bid,
                    m_v3u.strftime("%Y-%m-%d %H:%M:%S"),
                    "asn",
                    asn,
                    lats,
                    sem_ver=3,
                )
            )
        _insert_proj_rows(db, table, proj_vals)
        _insert_fact_rows(db, fact_vals)

        # Build clean sealed hourly rollup for hr_clean.
        insert_sql = _insert_hour_sql(table, visible_publication_fence_sql("performance_dimensions"))
        arr_client = _ArrayReqEmbedded(db)
        from backend.core.clickhouse.params import _date_value

        db.query(
            insert_sql,
            "JSON",
            params={
                "service_id": _SVC,
                "generation": "1",
                "h_start": _date_value(hr_clean),
                "h_end": _date_value(hr_clean + timedelta(hours=1)),
            },
        )
        hr_ts = int(hr_clean.timestamp())
        start_ts = int(start.timestamp())
        end_ts = int(end.timestamp())
        hourly_plan = hs_perf._PerfHourlyPlan(
            clean_pairs=((hr_ts, 1),),
            minute_spans=((start_ts, hr_ts), (hr_ts + 3600, end_ts)),
        )
        edges = hs_perf._MinuteEdges(
            "service_id={service_id:String} AND event_timestamp >= {edge_start:DateTime64(3)} "
            "AND event_timestamp < {start:DateTime64(3)}",
            {"edge_start": edge_lo, "start": start},
        )

        # Exercise Array(String) param path (production ClickHouseClient path) AND inline CTE path.
        arr_svc = make_ch_test_service(arr_client, _SVC, b"")
        inline_client = _RealEmbedded(db)
        inline_svc = make_ch_test_service(inline_client, _SVC, b"")
        for use_edges in (None, edges):
            for use_plan in (None, hourly_plan):
                for sort_col in ("avg_ms", "p50_ms", "p95_ms", "p99_ms"):
                    arr_client.calls.clear()
                    arr_client.req_calls.clear()
                    arr_client.rewritten.clear()
                    got_arr = hs_perf._hybrid_dim_percentile_batch(
                        arr_svc,
                        dimensions=["url", "asn"],
                        start_time=start.isoformat(),
                        end_time=end.isoformat(),
                        sort_column=sort_col,
                        epoch_pairs=epoch_pairs,
                        edges=use_edges,
                        hourly_plan=use_plan,
                    )
                    ref = _unpruned_hybrid_ref(
                        inline_client,
                        table=table,
                        start_time=start.isoformat(),
                        end_time=end.isoformat(),
                        sort_column=sort_col,
                        epoch_pairs=epoch_pairs,
                        edges=use_edges,
                        hourly_plan=use_plan,
                    )
                    assert got_arr == ref, (
                        f"array_params mismatch an={analyzer} sort={sort_col} "
                        f"edges={use_edges is not None} hourly={use_plan is not None}"
                    )
                    assert len(arr_client.req_calls) == 1
                    assert len(arr_client.rewritten) == 1
                    form = arr_client.req_calls[0]
                    assert "{cands_url:Array(String)}" in form["query"]
                    assert "{cands_asn:Array(String)}" in form["query"]
                    assert "PREWHERE service_id={service_id:String}" in form["query"]
                    assert "eligible AS (" not in form["query"]

                    # Also verify inline CTE path (when special chars absent) and fallback to eligible_cte (with \n).
                    inline_client.calls.clear()
                    got_inline = hs_perf._hybrid_dim_percentile_batch(
                        inline_svc,
                        dimensions=["url", "asn"],
                        start_time=start.isoformat(),
                        end_time=end.isoformat(),
                        sort_column=sort_col,
                        epoch_pairs=epoch_pairs,
                        edges=use_edges,
                        hourly_plan=use_plan,
                    )
                    assert got_inline == ref

        # Verify oversized Array(String) falls back cleanly to inline / eligible_cte with exact parity.
        monkeypatch.setattr(hs_perf, "_MAX_CAND_ARRAY_PARAM_BYTES", 16)
        arr_client.req_calls.clear()
        got_fallback = hs_perf._hybrid_dim_percentile_batch(
            arr_svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
            edges=edges,
            hourly_plan=hourly_plan,
        )
        ref_fallback = _unpruned_hybrid_ref(
            inline_client,
            table=table,
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
            edges=edges,
            hourly_plan=hourly_plan,
        )
        assert got_fallback == ref_fallback
        assert arr_client.req_calls == []
    finally:
        db.close()


def test_hybrid_batch_corrupt_sketch_retries_only_affected_dim_and_skips_sk_w_when_v3_unweighted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    table = "performance_minute_dimensions_v2"
    db = _init_chdb(analyzer=1)
    try:
        start = datetime(2027, 1, 2, 0, 0, tzinfo=UTC)
        end = start + timedelta(days=5)
        m_leg = start + timedelta(hours=2)
        m_clean = start + timedelta(days=2)
        bid = str(uuid4())
        _publish(db, bid, start.strftime("%Y-%m-%d %H:%M:%S"), "request", "performance_dimensions")
        epoch_pairs = [(int(m_leg.timestamp()), int((m_leg + timedelta(minutes=1)).timestamp()))]

        proj_vals: list[str] = []
        # 20 slow URLs (2 with corrupt sketches so raw_total_w < raw_req_count -> NULL percentiles) + 10 fast URLs.
        for idx in range(30):
            url = f"/slow/{idx}" if idx < 20 else f"/fast/{idx}"
            val_us = 100_000.0 if idx < 20 else 10_000.0
            c = _centroid(val_us)
            sk_w, sk_wf = ([1], [1.0]) if idx < 2 else ([6], [6.0])
            proj_vals.append(
                f"('{_SVC}', toDateTime('{m_clean.strftime('%Y-%m-%d %H:%M:%S')}', 'UTC'), 'url', '{url}', "
                f"6, 6, {6 * val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, {val_us!r}, "
                f"{_arr_f64([c])}, {_arr_u32(sk_w)}, 3, toUUID('{bid}'), 'visible', "
                f"6.0, 6.0, {6 * val_us!r}, {_arr_f64(sk_wf)})"
            )
        # 25 clean unweighted v3 ASNs (no corruption -> must NOT be retried).
        for a_idx in range(25):
            asn = str(64500 + a_idx)
            val_us = 80_000.0 if a_idx < 20 else 5_000.0
            proj_vals.append(
                _proj_insert_sql(
                    table, bid, m_clean.strftime("%Y-%m-%d %H:%M:%S"), "asn", asn, [val_us] * 12, sem_ver=3
                )
            )
        _insert_proj_rows(db, table, proj_vals)
        # One harmless legacy fact row inside epoch_pairs.
        _insert_fact_rows(
            db,
            [
                f"('{_SVC}', toDateTime64('{m_leg.strftime('%Y-%m-%d %H:%M:%S')}.001', 3, 'UTC'), toUUID('{uuid4()}'), "
                f"'/fast/29', map('asn', '64524', 'elapsed', '10000'), toUUID('{bid}'), 'visible')"
            ],
        )

        client = _ArrayReqEmbedded(db)
        svc = make_ch_test_service(client, _SVC, b"")
        got = hs_perf._hybrid_dim_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            epoch_pairs=epoch_pairs,
        )
        ref = _unpruned_hybrid_ref(
            client,
            table=table,
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p50_ms",
            epoch_pairs=epoch_pairs,
        )
        assert got == ref
        assert len(client.req_calls) == 1
        q2_pruned = client.req_calls[0]["query"]
        assert "arraySum(latency_sk_w)" not in q2_pruned
        assert "arraySum(latency_sk_wf)" in q2_pruned
        # Retry executes only for 'url', not 'asn'.
        retry_calls = [sql for sql, _ in client.calls if "perf:top_dims_fallback" in sql]
        assert len(retry_calls) == 1
        assert "grouping(url_key)" in retry_calls[0]
        assert "grouping(asn_key)" not in retry_calls[0]
        assert len(got["url"]) == 20
        assert sum(1 for r in got["url"] if r["value"].startswith("/fast/")) == 2
        assert all(r["p50_ms"] is not None for r in got["url"])
    finally:
        db.close()
