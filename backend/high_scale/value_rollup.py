"""Minute rollup reader and histogram quantile helpers for ``value_minute_summary``."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from backend.core.clickhouse.constants import VALUE_SUMMARY_TABLE, request_aggregates_read_table
from backend.high_scale._common import visible_publication_fence_sql
from backend.utils.date_utils import ensure_utc, parse_iso_utc

if TYPE_CHECKING:
    from backend.core.request_telemetry import HighScaleSections
    from backend.high_scale.ingest_controller import HighScaleService

VALUE_SUMMARY_SEMANTIC_VERSION = 2
_VALUE_SUMMARY_MIN_SUPPORTED_VERSION = 1
logger = logging.getLogger(__name__)
MAX_GAP_SPANS = 16
MAX_GAP_MINUTES = 720
_HIST_BUCKETS = 672
_HIST_OFFSET = 256
_HIST_MAX_SLOT = 2047
_LN_600K = math.log(600_000.0)
_FLOAT_ROLLUP_KEYS = frozenset({"sum_hit_elapsed", "sum_miss_elapsed"})


def _gated_sum_sql(col: str, *, alias: str | None = None) -> str:
    target = alias or col
    if col in _FLOAT_ROLLUP_KEYS:
        return f"sum(if(semantic_version >= {VALUE_SUMMARY_SEMANTIC_VERSION}, w_{col}, {col})) AS {target}"
    return f"sum(if(semantic_version >= {VALUE_SUMMARY_SEMANTIC_VERSION}, w_{col}, toFloat64({col}))) AS {target}"


def split_minute_window(
    start_dt: datetime, end_dt: datetime
) -> tuple[datetime, datetime, tuple[tuple[datetime, datetime], ...]]:
    """Split ``[start_dt, end_dt)`` into whole interior UTC minutes and sub-minute boundary slices."""
    start_utc = ensure_utc(start_dt)
    end_utc = ensure_utc(end_dt)
    floor_start = start_utc.replace(second=0, microsecond=0)
    int_start = floor_start if floor_start == start_utc else floor_start + timedelta(minutes=1)
    int_end = end_utc.replace(second=0, microsecond=0)
    edges = tuple((lo, hi) for lo, hi in ((start_utc, int_start), (int_end, end_utc)) if lo < hi)
    return int_start, int_end, edges


def _merge_rollup_bucket_rows(
    interior_rows: Sequence[Mapping[str, Any]],
    edge_rows: Sequence[Mapping[str, Any]],
    wanted: set[str],
) -> list[dict[str, Any]]:
    if not edge_rows:
        return [dict(r) for r in interior_rows]
    merged: dict[datetime | str, dict[str, Any]] = {}
    order_keys: dict[datetime | str, tuple[int, str]] = {}
    for src_rows in (interior_rows, edge_rows):
        for row in src_rows:
            raw_bkt = row.get("bucket")
            b_dt = raw_bkt if isinstance(raw_bkt, datetime) else parse_iso_utc(str(raw_bkt or ""))
            key: datetime | str = ensure_utc(b_dt) if b_dt is not None else str(raw_bkt or "")
            acc = merged.get(key)
            if acc is None:
                acc = {"bucket": raw_bkt}
                if "performance" in wanted:
                    acc["elapsed_hist"] = {}
                merged[key] = acc
                order_keys[key] = (0, ensure_utc(b_dt).isoformat()) if b_dt is not None else (1, str(raw_bkt or ""))
            for col, val in row.items():
                if col == "bucket":
                    continue
                if col == "elapsed_hist":
                    acc["elapsed_hist"] = merge_elapsed_hist((acc, row))
                else:
                    acc[col] = float(acc.get(col) or 0.0) + float(val or 0.0)
    return [merged[k] for k in sorted(merged, key=order_keys.__getitem__)]


@dataclass(frozen=True)
class ValueRollupResult:
    buckets: list[dict[str, Any]]
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    gap_spans: tuple[tuple[datetime, datetime], ...] = ()
    approx: bool = False


def _parse_gap_spans(
    cov: Mapping[str, Any], int_start: datetime, int_end: datetime
) -> tuple[tuple[datetime, datetime], ...] | None:
    gap_minutes = int(cov.get("gap_minutes") or 0)
    if gap_minutes == 0:
        return ()
    window_minutes = int((int_end - int_start).total_seconds() // 60)
    if gap_minutes < 0 or gap_minutes > MAX_GAP_MINUTES or gap_minutes * 2 > window_minutes:
        return None
    raw_buckets = cov.get("gap_buckets")
    if not isinstance(raw_buckets, list) or len(raw_buckets) != gap_minutes:
        return None
    parsed: list[datetime] = []
    for raw in raw_buckets:
        if isinstance(raw, bool) or not isinstance(raw, int):
            return None
        dt = datetime.fromtimestamp(raw, UTC)
        if dt.second != 0 or dt.microsecond != 0 or not (int_start <= dt < int_end):
            return None
        parsed.append(dt)
    unique = sorted(set(parsed))
    if len(unique) != gap_minutes:
        return None
    one_min = timedelta(minutes=1)
    spans: list[tuple[datetime, datetime]] = []
    for dt in unique:
        if spans and spans[-1][1] == dt:
            spans[-1] = (spans[-1][0], dt + one_min)
        else:
            spans.append((dt, dt + one_min))
    if len(spans) > MAX_GAP_SPANS:
        return None
    return tuple(spans)


def _gap_exclude_sql(gap_spans: Sequence[tuple[datetime, datetime]]) -> str:
    if not gap_spans:
        return ""
    preds = [
        f"(bucket_start >= toDateTime('{lo:%Y-%m-%d %H:%M:%S}', 'UTC') "
        f"AND bucket_start < toDateTime('{hi:%Y-%m-%d %H:%M:%S}', 'UTC'))"
        for lo, hi in gap_spans
    ]
    return f" AND NOT {preds[0]}" if len(preds) == 1 else f" AND NOT ({' OR '.join(preds)})"


def log_hist_slot_u16(val: float) -> int | None:
    """Map latency in microseconds to the shared UInt16 log-histogram slot."""
    if not math.isfinite(val):
        return None
    if val <= 0.0:
        return 0
    raw_slot = math.floor((math.log(val / 100.0) / _LN_600K) * _HIST_BUCKETS)
    return max(1, min(_HIST_MAX_SLOT, raw_slot + _HIST_OFFSET))


def hist_slot_midpoint_us(slot: int) -> float:
    """Return the inverse geometric midpoint in microseconds for a log-histogram slot."""
    if slot <= 0:
        return 0.0
    return 100.0 * (600_000.0 ** ((slot - _HIST_OFFSET + 0.5) / _HIST_BUCKETS))


def merge_elapsed_hist(rows: Sequence[Mapping[str, Any]]) -> dict[int, float]:
    """Merge ``elapsed_hist`` maps returned from ClickHouse across rows."""
    merged: dict[int, float] = {}
    for row in rows:
        raw = row.get("elapsed_hist")
        if not isinstance(raw, Mapping):
            continue
        for raw_key, raw_cnt in raw.items():
            cnt = float(raw_cnt or 0.0)
            if cnt <= 0.0:
                continue
            slot = int(raw_key)
            merged[slot] = merged.get(slot, 0.0) + cnt
    return merged


def hist_percentiles_ms(hist: Mapping[int, int | float], quantiles: Sequence[float]) -> tuple[float | None, ...]:
    """Compute linear-interpolated percentiles in milliseconds from a slot-count map."""
    bins = sorted((int(slot), float(cnt)) for slot, cnt in hist.items() if float(cnt) > 0.0)
    if not bins:
        return tuple(None for _ in quantiles)
    total = sum(cnt for _, cnt in bins)
    cum_counts: list[float] = []
    running = 0.0
    for _, cnt in bins:
        running += cnt
        cum_counts.append(running)

    def _val_at(index: float) -> float:
        for (slot, _), cum in zip(bins, cum_counts, strict=True):
            if cum > index:
                return hist_slot_midpoint_us(slot) / 1000.0
        return hist_slot_midpoint_us(bins[-1][0]) / 1000.0

    out: list[float | None] = []
    for q in quantiles:
        pos = max(0.0, (total - 1.0) * q)
        lo, hi = math.floor(pos), math.ceil(pos)
        if lo == hi:
            out.append(_val_at(float(lo)))
        else:
            lo_val = _val_at(float(lo))
            hi_val = _val_at(float(hi))
            out.append(lo_val + (hi_val - lo_val) * (pos - lo))
    return tuple(out)


def _rollup_select_cols(query_bucket_sec: int, wanted: set[str]) -> list[str]:
    cols = [
        f"toDateTime(intDiv(toUInt32(bucket_start), {query_bucket_sec}) * {query_bucket_sec}, 'UTC') AS bucket",
        _gated_sum_sql("requests", alias="total"),
    ]
    if {"overview", "caching", "performance"} & wanted:
        cols.extend(
            [
                _gated_sum_sql("hit_cnt"),
                _gated_sum_sql("miss_cnt"),
                _gated_sum_sql("pass_cnt"),
                _gated_sum_sql("synth_cnt"),
            ]
        )
    if {"overview", "caching"} & wanted:
        cols.extend(
            [
                _gated_sum_sql("bandwidth_saved"),
                _gated_sum_sql("total_bytes"),
                _gated_sum_sql("origin_cnt"),
            ]
        )
    if "caching" in wanted:
        cols.extend(
            [
                _gated_sum_sql("shield_hit"),
                _gated_sum_sql("shield_cacheable"),
            ]
        )
    if {"overview", "security", "bots"} & wanted:
        cols.append(_gated_sum_sql("waf_sample_cnt"))
    if "overview" in wanted or "security" in wanted:
        cols.append(_gated_sum_sql("waf_blocked"))
    if {"overview", "performance"} & wanted:
        cols.extend(
            [
                _gated_sum_sql("sum_hit_elapsed"),
                _gated_sum_sql("cnt_hit_elapsed"),
                _gated_sum_sql("sum_miss_elapsed"),
                _gated_sum_sql("cnt_miss_elapsed"),
            ]
        )
    if "performance" in wanted:
        cols.append(
            f"sumMap(if(semantic_version >= {VALUE_SUMMARY_SEMANTIC_VERSION}, "
            "w_elapsed_hist, CAST(elapsed_hist, 'Map(UInt16, Float64)'))) AS elapsed_hist"
        )
    if "security" in wanted:
        cols.extend(
            [
                _gated_sum_sql("waf_inspected"),
                _gated_sum_sql("waf_logged"),
                _gated_sum_sql("waf_passed"),
            ]
        )
    if {"security", "bots"} & wanted:
        cols.append(_gated_sum_sql("waf_sig_cnt"))
    if "network" in wanted:
        cols.extend(
            [
                _gated_sum_sql("proto_sample_cnt"),
                _gated_sum_sql("http3_cnt"),
                _gated_sum_sql("h2_cnt"),
                _gated_sum_sql("h11_cnt"),
                _gated_sum_sql("tls_sample_cnt"),
                _gated_sum_sql("tls_cnt"),
                _gated_sum_sql("ipv6_cnt"),
                _gated_sum_sql("ipv6_sample_cnt"),
            ]
        )
    if "bots" in wanted:
        cols.extend(
            [
                _gated_sum_sql("bot_requests"),
                _gated_sum_sql("verified_bots"),
                _gated_sum_sql("ua_cnt"),
            ]
        )
    return cols


def query_value_rollup_buckets(
    service: HighScaleService,
    start_dt: datetime | None,
    end_dt: datetime | None,
    query_bucket_sec: int,
    wanted: set[str],
    *,
    trace: HighScaleSections | None = None,
    edge_query_fn: Callable[[tuple[tuple[datetime, datetime], ...]], list[dict[str, Any]]] | None = None,
) -> ValueRollupResult | None:
    """Return bucket rows and histogram percentiles from ``value_minute_summary``, or ``None`` to fall back."""
    if start_dt is None or end_dt is None:
        return None
    start_utc = ensure_utc(start_dt)
    end_utc = ensure_utc(end_dt)
    if start_utc >= end_utc:
        return None
    if query_bucket_sec < 60 or query_bucket_sec % 60 != 0:
        return None
    int_start, int_end, edges = split_minute_window(start_utc, end_utc)
    if edges and (edge_query_fn is None or int_start >= int_end):
        return None

    val_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('value_summary')} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    )
    agg_table = request_aggregates_read_table()
    agg_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    )
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start": int_start,
        "end": int_end,
        "sem_ver": VALUE_SUMMARY_SEMANTIC_VERSION,
    }
    gap_cond = "(has_agg = 1 AND (has_val = 0 OR val_reqs < agg_reqs)) OR bad_sem_ver != 0"
    cov_sql = (
        "/* value:rollup_coverage */ "
        "SELECT "
        "sum(val_rows) AS val_rows, "
        f"countIf(has_val = 1 AND NOT ({gap_cond})) AS covered_minutes, "
        f"countIf({gap_cond}) AS gap_minutes, "
        f"arraySort(groupArrayIf({MAX_GAP_MINUTES})("
        f"toUInt32(toUnixTimestamp(bucket_start)), {gap_cond})) AS gap_buckets "
        "FROM ("
        "SELECT bucket_start, max(has_val) AS has_val, max(has_agg) AS has_agg, "
        "sum(val_rows) AS val_rows, sum(bad_sem_ver) AS bad_sem_ver, "
        "sum(val_reqs) AS val_reqs, sum(agg_reqs) AS agg_reqs "
        "FROM ("
        "SELECT bucket_start, toUInt8(1) AS has_val, toUInt8(0) AS has_agg, "
        "count() AS val_rows, "
        f"countIf(semantic_version NOT IN ({_VALUE_SUMMARY_MIN_SUPPORTED_VERSION}, {{sem_ver:UInt8}})) AS bad_sem_ver, "
        "sum(requests) AS val_reqs, toUInt64(0) AS agg_reqs "
        f"FROM {VALUE_SUMMARY_TABLE} WHERE {val_where} GROUP BY bucket_start "
        "UNION ALL "
        "SELECT bucket_start, toUInt8(0) AS has_val, toUInt8(1) AS has_agg, "
        "toUInt64(0) AS val_rows, toUInt64(0) AS bad_sem_ver, "
        "toUInt64(0) AS val_reqs, sum(request_count) AS agg_reqs "
        f"FROM {agg_table} WHERE {agg_where} AND dimension = 'status' GROUP BY bucket_start"
        ") GROUP BY bucket_start)"
    )
    cov_rows = (
        trace.run(
            "value_rollup_coverage",
            lambda: service.client.execute(cov_sql, params),
            source="projection",
            activity="overhead",
        )
        if trace is not None
        else service.client.execute(cov_sql, params)
    )
    if not cov_rows:
        logger.info(
            "value_rollup service=%s reason=empty_coverage window=%s..%s gap_minutes=%s gap_spans=%s",
            service.service_id,
            int_start.isoformat(),
            int_end.isoformat(),
            None,
            [],
        )
        return None
    cov = cov_rows[0]
    val_rows = int(cov.get("val_rows") or 0)
    covered_minutes = int(cov.get("covered_minutes") or 0)
    gap_minutes = int(cov.get("gap_minutes") or 0)
    if val_rows <= 0 or covered_minutes <= 0:
        logger.info(
            "value_rollup service=%s reason=%s window=%s..%s val_rows=%d covered_minutes=%d gap_minutes=%d gap_spans=%s",
            service.service_id,
            "no_rollup_rows" if val_rows <= 0 else "no_covered_minutes",
            int_start.isoformat(),
            int_end.isoformat(),
            val_rows,
            covered_minutes,
            gap_minutes,
            [],
        )
        return None
    gap_spans = _parse_gap_spans(cov, int_start, int_end)
    if gap_spans is None or (gap_spans and edge_query_fn is None):
        logger.info(
            "value_rollup service=%s reason=%s window=%s..%s covered_minutes=%d gap_minutes=%d gap_spans=%s",
            service.service_id,
            "gap_limit_exceeded" if gap_spans is None else "missing_edge_query_fn",
            int_start.isoformat(),
            int_end.isoformat(),
            covered_minutes,
            gap_minutes,
            [[lo.isoformat(), hi.isoformat()] for lo, hi in (gap_spans or ())],
        )
        return None

    gap_exclude = _gap_exclude_sql(gap_spans)
    select_cols = _rollup_select_cols(query_bucket_sec, wanted)
    bucket_sql = (
        f"/* value:rollup_buckets */ SELECT {', '.join(select_cols)} "
        f"FROM {VALUE_SUMMARY_TABLE} WHERE {val_where}{gap_exclude} "
        "GROUP BY bucket ORDER BY bucket"
    )
    raw_spans = (*edges, *gap_spans)
    if raw_spans:
        if edge_query_fn is None:
            return None
        logger.info(
            "value_rollup service=%s reason=%s window=%s..%s gap_minutes=%d gap_spans=%s edge_spans=%s",
            service.service_id,
            "stitching_gaps" if gap_spans else "unaligned_edges",
            int_start.isoformat(),
            int_end.isoformat(),
            gap_minutes,
            [[lo.isoformat(), hi.isoformat()] for lo, hi in gap_spans],
            [[lo.isoformat(), hi.isoformat()] for lo, hi in edges],
        )
        if trace is not None:
            par = trace.run_parallel(
                [
                    ("combined_buckets", lambda: service.client.execute(bucket_sql, params)),
                    ("rollup_edges", lambda: edge_query_fn(raw_spans)),
                ],
                source=lambda key: "projection" if key == "combined_buckets" else "fact",
                max_workers=2,
                thread_name_prefix="hs-val-rb",
            )
            rows, edge_rows = par["combined_buckets"], par["rollup_edges"]
        else:
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-val-rb") as pool:
                rows_fut = pool.submit(service.client.execute, bucket_sql, params)
                edges_fut = pool.submit(edge_query_fn, raw_spans)
                rows, edge_rows = rows_fut.result(), edges_fut.result()
    else:
        rows = (
            trace.run(
                "combined_buckets",
                lambda: service.client.execute(bucket_sql, params),
                source="projection",
            )
            if trace is not None
            else service.client.execute(bucket_sql, params)
        )
        edge_rows = []
    if not rows:
        logger.info(
            "value_rollup service=%s reason=empty_rollup_buckets window=%s..%s gap_minutes=%d gap_spans=%s",
            service.service_id,
            int_start.isoformat(),
            int_end.isoformat(),
            gap_minutes,
            [[lo.isoformat(), hi.isoformat()] for lo, hi in gap_spans],
        )
        return None
    if edge_rows:
        rows = _merge_rollup_bucket_rows(rows, edge_rows, wanted)

    p50_ms: float | None = None
    p95_ms: float | None = None
    p99_ms: float | None = None
    if "performance" in wanted:
        merged_hist = merge_elapsed_hist(rows)
        p50_ms, p95_ms, p99_ms = hist_percentiles_ms(merged_hist, (0.50, 0.95, 0.99))

    clean_rows: list[dict[str, Any]] = []
    for row in rows:
        item = {k: v for k, v in row.items() if k != "elapsed_hist"} if "performance" in wanted else dict(row)
        if "overview" in wanted:
            item["threats_cnt"] = float(item.get("waf_blocked") or 0.0)
            if "security" not in wanted:
                item.pop("waf_blocked", None)
        if "network" in wanted:
            item["other_proto_cnt"] = (
                float(item.get("total") or 0.0)
                - float(item.get("http3_cnt") or 0.0)
                - float(item.get("h2_cnt") or 0.0)
                - float(item.get("h11_cnt") or 0.0)
            )
        clean_rows.append(item)
    return ValueRollupResult(
        buckets=clean_rows,
        p50_ms=p50_ms,
        p95_ms=p95_ms,
        p99_ms=p99_ms,
        gap_spans=gap_spans,
        approx=p99_ms is not None,
    )
