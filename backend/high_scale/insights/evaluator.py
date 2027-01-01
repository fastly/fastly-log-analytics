"""High-scale ClickHouse insight evaluation and cache-collapse detail endpoints."""

from __future__ import annotations

import contextvars
import inspect
import json
import logging
import math
import os
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import wait as _wait_futures
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

from backend.core.cache_state import ch_outcome_in
from backend.core.clickhouse import ClickHouseError
from backend.core.clickhouse.client import batch_delete_generation
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, current_workload, workload_scope
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    build_clickhouse_filters,
    clickhouse_string_literal,
    event_time_order,
    is_real_clickhouse_client,
    normalize_cache_bound,
    request_timestamp_sql,
    visible_fact_clauses,
    visible_publication_fence_sql,
)
from backend.high_scale._common import format_iso_utc_or_empty as _iso_or_empty
from backend.high_scale.aggregate_query import hourly_rollup_params, hourly_rollup_sql
from backend.high_scale.capture import captured_fields
from backend.high_scale.request_facts_v2_migration import url_is_probe_column_ready
from backend.models.analytics import CacheCollapseDetailResponse, InsightsResponse
from backend.repositories.insights import InsightDefinition, registry  # noqa: F401  (registers the detections)
from backend.repositories.insights.shaping import (
    AUTH_REGEX,
    BOT_UA_REGEX,
    COMPRESSIBLE_REGEX,
    PROBE_REGEX,
    build_error_insight_card,
    build_insight_card,
    build_insufficient_baseline_card,
    compute_available_history_hours,
    evaluate_insight_severity,
    resolve_clamp_cache_key,
    shape_cache_collapse_detail,
    shape_insight_card_from_rows,
)
from backend.repositories.insights.shaping import (
    clamp_insight_window as _window,
)
from backend.repositories.insights.shaping import (
    fingerprint_column as _fingerprint_column,
)
from backend.repositories.insights.shaping import (
    make_investigate_url_builder as _make_investigate_url,
)
from backend.repositories.utils.response_cache import client_cache_token, register_service_cache_invalidator
from backend.repositories.utils.response_shaping import (
    build_insight_asn_context,
    build_insights_envelope,
    select_insight_bucket_interval,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour, parse_iso_utc

from .batches import (
    _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES,
    DetectionBatch,
    _candidate_in_clause,
    _ip_candidate_in_clause,
    _json_array_wire_bytes,
    plan_execution,
)
from .rollup import (
    _WINDOW_AVG,
    ROLLUP_BASE_TABLE,
    ROLLUP_DETECTIONS,
    ROLLUP_SHAPES,
    ROLLUP_TABLE,
    baseline_hours_span,
    coverage_sql_for_spans,
    covered_span,
    covered_spans,
    error_spikes_mixed_window_qual_sql,
    error_spikes_mixed_window_sql,
    hour_totals,
    new_probe_urls_mixed_window_sql,
    repair_marker_hours_sql,
    rollup_base_sql,
    scoped_effective_rollup_from_sql,
)
from .settled_rollup import SettledHourMarker, read_settled_hours
from .sql_queries import (
    _LOW_AND_SLOW_CANDIDATE_LIMIT,
    COMPRESSION_SCAN_MAX_ROWS,
    INSIGHTS_BASELINE_MAX_ROWS,
    BaselineSamplePlan,
    Detection,
    _base_sql,
    _detection_for,
    _pk_range_or_expr,
    _sample_weight_sql,
    _uncovered_spans,
    apply_error_spikes_urls,
    baseline_sample_stride,
    beaconing_trailing_subwindow_s,
    build_baseline_sample_plan,
    build_pk_time_sample_clause,
    compression_snapshot_sql,
    crawler_disparity_bots_sql,
    crawler_disparity_candidates_sql,
    crawler_disparity_referral_matches_sql,
    crawler_disparity_referrals_sql,
    crawler_disparity_site_total_sql,
    ddos_detection_events_buckets_sql,
    error_spikes_window_qual_sql,
    error_spikes_window_sql,
    fused_fastly_error_and_rfd_sql,
    fused_sbv_and_shield_edge_only_baseline_sql,
    fused_sbv_and_shield_edge_only_window_sql,
    low_and_slow_candidates_sql,
    low_and_slow_ip_in_clause,
    low_and_slow_sql,
    new_probe_urls_prior_sql,
    new_probe_urls_window_sql,
    orphaned_deep_crawl_baseline_sql,
    orphaned_deep_crawl_window_sql,
    rewrite_materialized_cf,
    shield_has_rows_sql,
    split_visible_fact_clauses,
    stale_browser_version_ips_sql,
    trailing_subwindow_seconds,
    window_sample_stride,
)

logger = logging.getLogger(__name__)

_MAX_WORKERS = 2
_BACKGROUND_MAX_WORKERS = 2
_BACKGROUND_QUERY_MAX_THREADS = str(max(1, int(os.getenv("INSIGHTS_BG_MAX_THREADS", "3") or "3")))
_MAX_CONCURRENT_SCANS = max(1, int(os.getenv("INSIGHTS_MAX_CONCURRENT_SCANS", "2") or "2"))
_HEAVY_SCAN_SEMAPHORE = threading.BoundedSemaphore(_MAX_CONCURRENT_SCANS)
_INSIGHT_MARKER_RE = re.compile(r"^\s*/\*\s*insight:\w+\s*\*/\s*")
_MULTIPLEX_GROUPS: tuple[tuple[str, frozenset[str]], ...] = (
    (
        "group_fact_window",
        frozenset({"batch_window_url", "batch_beaconing", "vary_fragmentation", "impossible_distance"}),
    ),
    (
        "group_fact_baseline",
        frozenset(
            {
                "origin_ip_failure",
                "shield_path_degradation",
                "stale_browser_version",
                "fastly_error_spike",
                "low_and_slow",
                "residential_fingerprint_dispersion",
            }
        ),
    ),
    (
        "group_candidates",
        frozenset(
            {
                "batch_ip_outlier_candidates",
                "batch_ip_abuse_candidates",
                "batch_url_perf_candidates",
                "batch_origin_perf_candidates",
                "batch_network_asn_candidates",
                "batch_fingerprint_spread_candidates",
                "batch_latency_dim_window",
                "batch_window_url_candidates",
                "crawler_disparity_candidates",
            }
        ),
    ),
)
# Re-exported by the query_service compatibility facade.
_FIELD_SAMPLE_ROWS = 1000
_BASE_FIELDS = frozenset({"timestamp", "url", "country", "ip"})
_ASN_INSIGHT_MARKERS = ("asn", "metro")
_INSIGHTS_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=300)
_INSIGHTS_TELEMETRY_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=300)
# Results with error cards are kept briefly so retries and prewarms reuse the cards that did succeed.
_INSIGHTS_PARTIAL_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=60)
_INSIGHTS_HISTORY_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60)
# Finished hours of request rows, each with its request total: a different total means logs arrived late for it.
_INSIGHTS_HOUR_HISTORY_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=4096, ttl_seconds=24 * 3600)
_INSIGHTS_COVERAGE_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=900)
_INSIGHTS_HOUR_COVERAGE_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=4096, ttl_seconds=900)
_URL_IS_PROBE_READY_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=16, ttl_seconds=60)
_CacheRegistry.register("high_scale.insights._INSIGHTS_CACHE", _INSIGHTS_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_TELEMETRY_CACHE", _INSIGHTS_TELEMETRY_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_PARTIAL_CACHE", _INSIGHTS_PARTIAL_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_HISTORY_CACHE", _INSIGHTS_HISTORY_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_HOUR_HISTORY_CACHE", _INSIGHTS_HOUR_HISTORY_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_COVERAGE_CACHE", _INSIGHTS_COVERAGE_CACHE)
_CacheRegistry.register("high_scale.insights._INSIGHTS_HOUR_COVERAGE_CACHE", _INSIGHTS_HOUR_COVERAGE_CACHE)
_CacheRegistry.register("high_scale.insights._URL_IS_PROBE_READY_CACHE", _URL_IS_PROBE_READY_CACHE)


def _clear_service(service_id: str, *caches: BoundedTTLCache) -> int:
    return sum(
        int(cache.delete(key)) for cache in caches for key in cache.keys() if not service_id or key[0] == service_id
    )


def _invalidate_history(service_id: str) -> int:
    return _clear_service(service_id, _INSIGHTS_HISTORY_CACHE, _INSIGHTS_COVERAGE_CACHE, _INSIGHTS_HOUR_COVERAGE_CACHE)


def _invalidate_history_on_ingest(service_id: str) -> int:
    return _clear_service(service_id, _INSIGHTS_HISTORY_CACHE, _INSIGHTS_COVERAGE_CACHE)


def _invalidate_finished_hours(service_id: str) -> int:
    from backend.high_scale.postgres_control.insights_hour_cache import delete_insights_hour_history

    return _clear_service(
        service_id, _INSIGHTS_HOUR_HISTORY_CACHE, _INSIGHTS_HOUR_COVERAGE_CACHE
    ) + delete_insights_hour_history(service_id)


register_service_cache_invalidator(_invalidate_history_on_ingest)
# New logs arrive every few seconds; per-hour entries key on request totals or row counts and batch checksums.
register_service_cache_invalidator(_invalidate_finished_hours, on_ingest=False)
# One evaluation scans the whole baseline once per detection (minutes on a busy service), so page requests
# never run it themselves: they get the last result at once while a single background evaluation per
# request shape refreshes it, and a cold shape answers with pending cards after a short wait.
_STALE_MAX_SECONDS = 24 * 3600
_COLD_WAIT_SECONDS = 1.3
_META_WAIT_SECONDS = 0.4
# A failed scan is raised to the next page request only while it is this recent; after that, retry.
_FAILURE_REPLAY_SECONDS = 60.0
_REFRESH_TIMEOUT_COOLDOWN_SECONDS = _FAILURE_REPLAY_SECONDS
_INSIGHTS_LAST_RESULT: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=_STALE_MAX_SECONDS)
_INSIGHTS_REFRESH_FAILURES: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=_STALE_MAX_SECONDS)
_INSIGHTS_REFRESH_COOLDOWNS: BoundedTTLCache = BoundedTTLCache(maxsize=200, ttl_seconds=_STALE_MAX_SECONDS)
_CacheRegistry.register("high_scale.insights._INSIGHTS_LAST_RESULT", _INSIGHTS_LAST_RESULT)
_CacheRegistry.register("high_scale.insights._INSIGHTS_REFRESH_FAILURES", _INSIGHTS_REFRESH_FAILURES)
_CacheRegistry.register("high_scale.insights._INSIGHTS_REFRESH_COOLDOWNS", _INSIGHTS_REFRESH_COOLDOWNS)
# Shapes with no result yet (a page is waiting) get their own pool, so prewarms and stale refreshes
# queued in _REFRESH_POOL never hold them back.
_COLD_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-insights-cold")
_REFRESH_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-insights-refresh")
_JOBS_LOCK = threading.Lock()


@dataclass
class _Job:
    context: contextvars.Context
    run: Callable[[], None] = lambda: None
    started: float | None = None
    promoted: bool = False
    future: Future = field(default_factory=Future)
    meta_ready: threading.Event = field(default_factory=threading.Event)
    preview: dict[str, Any] | None = None


_INSIGHTS_JOBS: dict[tuple[Any, ...], _Job] = {}


def _severity(items: list[dict[str, Any]]) -> str:
    return evaluate_insight_severity(None, items)


def _use_materialized_cf(client: Any) -> bool:
    """Return True only when the ClickHouse client confirms materialized ``_cf_*`` columns are ready."""
    checker = getattr(client, "_has_materialized_cf_columns", None)
    if callable(checker):
        return bool(checker())
    return bool(getattr(client, "_enable_cf_rewrite_in_tests", False))


def _has_url_is_probe(client: Any, *, table: str) -> bool:
    """Cached, fail-closed check for ``request_facts_v2.url_is_probe`` readiness."""
    if table != REQUEST_FACTS_V2_TABLE or not is_real_clickhouse_client(client):
        return False
    cache_key = (client_cache_token(client), table)
    cached = _URL_IS_PROBE_READY_CACHE.get(cache_key)
    if cached is not None:
        return bool(cached)
    try:
        ready = url_is_probe_column_ready(client, table=table)
    except Exception:
        ready = False
    _URL_IS_PROBE_READY_CACHE[cache_key] = ready
    return ready


class _InsightsDeferredError(RuntimeError):
    """Raised internally when a background evaluation defers to active API requests."""


def _failure_message(exc: Exception) -> str:
    if isinstance(exc, (ClickHouseError, _InsightsDeferredError)):
        return str(exc)
    return type(exc).__name__


def _is_row_limit_overflow(exc: Exception) -> bool:
    if getattr(exc, "code", None) == 158 or getattr(exc, "ch_code", None) == 158:
        return True
    msg = str(exc).lower()
    return "too_many_rows" in msg or "max_rows_to_read" in msg or "code: 158" in msg


def _is_timeout_error(exc: Exception) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    if getattr(exc, "code", None) == 159 or getattr(exc, "ch_code", None) == 159:
        return True
    if getattr(exc, "status_code", None) == 408:
        return True
    reason = getattr(exc, "reason", None)
    if isinstance(reason, str) and "timeout" in reason.lower():
        return True
    msg = str(exc).lower()
    return "timeout" in msg or "timed out" in msg or "code: 159" in msg


def _timeout_exc_for_cards(exc: Exception) -> Exception:
    if isinstance(exc, TimeoutError):
        return exc
    msg = str(exc).lower()
    if isinstance(exc, ClickHouseError):
        if "timeout" in msg or "timed out" in msg:
            return exc
        return ClickHouseError(
            f"timeout ({exc.reason})",
            query_id=exc.query_id,
            status_code=exc.status_code,
            ch_code=exc.ch_code,
        )
    return TimeoutError(f"ClickHouse timeout ({type(exc).__name__})")


def _asn_context(service_id: str, rows: list[tuple[Any, ...]], insight_id: str) -> dict[str, Any]:
    if not rows or not any(marker in insight_id for marker in _ASN_INSIGHT_MARKERS):
        return {}
    return build_insight_asn_context(service_id, rows, insight_id, include_cbsa="metro" in insight_id)


def _rollup_multi_spans(
    history: dict[str, Any], coverage: list[dict[str, Any]], baseline_start: datetime, window_start: datetime
) -> dict[str, list[tuple[datetime, datetime]]]:
    """Per rollup shape, all contiguous clean hour runs its rows can replace."""
    hours = history.get("hours")
    if not hours or not coverage:
        return {}
    raw = hour_totals(zip(hours, history.get("hour_rows") or [], history.get("hour_checksums") or [], strict=True))
    by_shape: dict[str, list[tuple[object, object, object]]] = {}
    for row in coverage:
        count = row["covered_rows"] if "covered_rows" in row else row["row_count"]
        by_shape.setdefault(str(row["shape"]), []).append((row["hour"], count, row["batch_checksum"]))
    spans: dict[str, list[tuple[datetime, datetime]]] = {}
    for shape, rows in by_shape.items():
        if matched := covered_spans(baseline_start, window_start, raw, hour_totals(rows)):
            spans[shape] = matched
    return spans


def _split_settled_for_spans(
    spans: Sequence[tuple[datetime, datetime]],
    settled_verified: Mapping[int, SettledHourMarker],
) -> tuple[tuple[tuple[int, int], ...] | None, tuple[tuple[int, int], ...] | None]:
    if not spans or not settled_verified:
        return None, None
    settled_pairs: list[tuple[int, int]] = []
    unsettled_spans: list[tuple[int, int]] = []
    for sp_start, sp_end in spans:
        first_h = int(ceil_utc_hour(sp_start).timestamp())
        last_h = int(floor_utc_hour(sp_end).timestamp())
        for h in range(first_h, last_h, 3600):
            marker = settled_verified.get(h)
            if marker is not None and marker.generation > 0:
                settled_pairs.append((h, marker.generation))
            elif unsettled_spans and h == unsettled_spans[-1][1]:
                unsettled_spans[-1] = (unsettled_spans[-1][0], h + 3600)
            else:
                unsettled_spans.append((h, h + 3600))
    return (tuple(settled_pairs), tuple(unsettled_spans)) if settled_pairs else (None, None)


_CRAWLER_REF_MATCH_LIMIT = 2000


def _merge_sbv_sp_phases(
    sbv_w_rows: list[dict[str, Any]],
    sp_w_rows: list[dict[str, Any]],
    sbv_b_rows: list[dict[str, Any]],
    sp_b_rows: list[dict[str, Any]],
    *,
    baseline_hours: float,
    window_hours: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    b_hours = max(float(baseline_hours), 1.0)
    w_hours = float(window_hours)
    sbv_b_by_cv = {str(r["cv"]): float(r.get("b_reqs") or 0.0) for r in sbv_b_rows if r.get("cv")}
    sbv_out: list[dict[str, Any]] = []
    for r in sbv_w_rows:
        cv = str(r.get("cv") or "")
        if not cv:
            continue
        raw_w_reqs = r.get("w_reqs") or 0
        w_reqs = float(raw_w_reqs)
        expected = sbv_b_by_cv.get(cv, 0.0) / b_hours * w_hours
        if w_reqs > expected * 2.5:
            surge = w_reqs * 1.0 / max(expected, 1.0)
            sbv_out.append({"label": f"Chrome {cv}", "w_reqs": raw_w_reqs, "w_ips": 0, "surge_ratio": surge})
    sbv_out.sort(key=lambda r: float(r["surge_ratio"]), reverse=True)
    sbv_out = sbv_out[:10]

    sp_b_by_pop: dict[str, Any] = {}
    for r in sp_b_rows:
        if r.get("pop") is not None and r.get("b_p50") is not None:
            sp_b_by_pop[str(r["pop"])] = r["b_p50"]
    sp_out: list[dict[str, Any]] = []
    for r in sp_w_rows:
        if r.get("pop") is None or r.get("w_p50") is None:
            continue
        pop = str(r["pop"])
        raw_b_p50 = sp_b_by_pop.get(pop)
        if raw_b_p50 is None:
            continue
        w_p50 = float(r["w_p50"])
        b_p50 = float(raw_b_p50)
        if math.isnan(w_p50) or math.isnan(b_p50):
            continue
        if w_p50 > b_p50 * 1.5:
            sp_out.append(
                {
                    "edge_pop": pop,
                    "shield_pop": "Direct to Origin",
                    "w_p50": r["w_p50"],
                    "b_p50": raw_b_p50,
                    "w_cnt": r.get("w_cnt") or 0,
                }
            )
    sp_out.sort(
        key=lambda r: (
            float(r["b_p50"]) != 0.0,
            float(r["w_p50"]) / float(r["b_p50"]) if float(r["b_p50"]) != 0.0 else 0.0,
        ),
        reverse=True,
    )
    sp_out = sp_out[:20]
    return sbv_out, sp_out


def _format_duration_short(seconds: int) -> str:
    mins = max(1, round(seconds / 60))
    hours, rem_m = divmod(mins, 60)
    if hours and rem_m:
        return f"{hours}h {rem_m}m"
    if hours:
        return f"{hours}h"
    return f"{rem_m}m"


def _partial_window_meta(sub_s: int, span_s: int) -> tuple[str, dict[str, Any]]:
    note = (
        f"Partial coverage: scanned latest {_format_duration_short(sub_s)} "
        f"of {_format_duration_short(span_s)} window due to scan budget."
    )
    return note, {"_approx": True, "_approx_note": note, "sampling": {"weighted": False, "min_sample_prob": 1.0}}


def _apply_partial_window(
    cards: list[tuple[str, dict[str, Any]]],
    sub_s: int | None,
    span_s: int,
) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
    if sub_s is None:
        return cards, None
    note, meta = _partial_window_meta(sub_s, span_s)
    annotated: list[tuple[str, dict[str, Any]]] = []
    for cid, card in cards:
        if card.get("severity") == "error":
            annotated.append((cid, card))
            continue
        summary = str(card.get("summary") or "")
        updated = {
            **card,
            "summary": f"{summary} ({note})" if summary else note,
            "_approx": True,
            "_approx_note": note,
        }
        if not updated.get("items") and updated.get("severity") == "clean":
            updated["severity"] = "info"
        annotated.append((cid, updated))
    return annotated, meta


def _rollup_spans(
    history: dict[str, Any], coverage: list[dict[str, Any]], baseline_start: datetime, window_start: datetime
) -> dict[str, tuple[datetime, datetime]]:
    """Per rollup shape, the baseline hours its rows can replace (absent when none match the raw facts)."""
    hours = history.get("hours")
    if not hours or not coverage:
        return {}
    raw = hour_totals(zip(hours, history.get("hour_rows") or [], history.get("hour_checksums") or [], strict=True))
    by_shape: dict[str, list[tuple[object, object, object]]] = {}
    for row in coverage:
        count = row["covered_rows"] if "covered_rows" in row else row["row_count"]
        by_shape.setdefault(str(row["shape"]), []).append((row["hour"], count, row["batch_checksum"]))
    spans: dict[str, tuple[datetime, datetime]] = {}
    for shape, rows in by_shape.items():
        if span := covered_span(baseline_start, window_start, raw, hour_totals(rows)):
            spans[shape] = span
    return spans


def _requests_by_hour(
    service: HighScaleService,
    start: datetime,
    end: datetime,
    execute: Callable[[str, dict[str, Any]], list[dict[str, Any]]],
) -> dict[int, int] | None:
    """Published requests in each hour of [start, end), or None if they can't be read.

    Read this before the request rows. A batch's rows are published before its totals, so one published in between
    only makes its hour look changed next time, never unchanged.
    """
    try:
        totals_sql = hourly_rollup_sql(
            service.client,
            service.service_id,
            select="toUInt32(toUnixTimestamp(bucket_start)) AS hour, sum(request_count) AS requests",
            where="dimension='cache'",
            group_by="bucket_start",
        )
        params = {"service_id": service.service_id, **hourly_rollup_params(start, end)}
        rows = execute(f"/* insight:hour_requests */ {totals_sql}", params)
    except Exception as exc:
        logger.warning("insights hourly request totals unavailable for %s: %s", service.service_id, exc)
        return None
    return {int(row["hour"]): int(row["requests"]) for row in rows}


class _SettingsClientProxy:
    def __init__(
        self,
        client: Any,
        execute: Callable[[str, dict[str, Any], Mapping[str, str] | None], list[dict[str, Any]]],
    ) -> None:
        self._client = client
        self._execute = execute

    @property
    def _hs_cache_token(self) -> int:
        return client_cache_token(self._client)

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        return self._execute(sql, params or {}, settings)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def _hour_history_key(service_id: str, client_tok: int, del_gen: int, hour: int, table: str) -> tuple[Any, ...]:
    base = (service_id, client_tok, del_gen, hour)
    return (*base, ("rt", table)) if table == REQUEST_FACTS_V2_TABLE else base


_UINT64_MASK = (1 << 64) - 1


def _valid_minute_slices(entry: Mapping[str, Any], hour_epoch: int) -> list[dict[str, Any]] | None:
    """Validate per-minute slice stats for one completed hour; return None on any gap or mismatch."""
    raw = entry.get("minute_slices")
    if not isinstance(raw, list) or not raw:
        return None
    expected_rows = int(entry.get("row_count") or 0)
    expected_invalid = entry.get("invalid_status")
    seen_minutes: set[int] = set()
    total_rows = 0
    total_invalid = 0
    all_have_invalid = True
    validated: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, Mapping):
            return None
        try:
            m_ts = int(item["minute"])
            m_rows = int(item["row_count"])
            m_total = float(item["total"])
            m_cap = int(item["captured"])
            m_msk = int(item["insight_mask"])
        except (KeyError, TypeError, ValueError):
            return None
        if m_ts < hour_epoch or m_ts >= hour_epoch + 3600 or (m_ts % 60) != 0:
            return None
        if m_ts in seen_minutes or m_rows <= 0:
            return None
        raw_inv = item.get("invalid_status")
        try:
            m_inv = int(raw_inv) if raw_inv is not None else None
        except (TypeError, ValueError):
            return None
        if m_inv is not None and m_inv < 0:
            return None
        raw_prob = item.get("min_sample_prob")
        try:
            m_prob = float(raw_prob) if raw_prob is not None else 1.0
        except (TypeError, ValueError):
            return None
        seen_minutes.add(m_ts)
        total_rows += m_rows
        if m_inv is None:
            all_have_invalid = False
        else:
            total_invalid += m_inv
        validated.append(
            {
                "minute": m_ts,
                "row_count": m_rows,
                "total": m_total,
                "min_sample_prob": m_prob,
                "invalid_status": m_inv,
                "captured": m_cap,
                "insight_mask": m_msk,
                "earliest": item.get("earliest"),
            }
        )
    if total_rows != expected_rows:
        return None
    if expected_invalid is not None and all_have_invalid and total_invalid != int(expected_invalid):
        return None
    return validated


def _hour_coverage_key(
    service_id: str, client_tok: int, del_gen: int, hour: int, raw_count: int, raw_cs: str, table: str
) -> tuple[Any, ...]:
    base = (service_id, client_tok, del_gen, hour, raw_count, raw_cs)
    return (*base, ("rt", table)) if table == REQUEST_FACTS_V2_TABLE else base


def _with_read_table_key(base_key: tuple[Any, ...], table: str) -> tuple[Any, ...]:
    return (*base_key, ("rt", table)) if table == REQUEST_FACTS_V2_TABLE else base_key


def _evaluate(
    service: HighScaleService,
    window_hours: float,
    baseline_hours: float,
    clamp_start: str | None,
    clamp_end: str | None,
    mask_ips: bool,
    filter_clause: str,
    filter_params: dict[str, Any],
    enabled_fields: frozenset[str],
    on_meta: Callable[[dict[str, Any]], None] | None = None,
    *,
    max_workers: int = _MAX_WORKERS,
    query_settings: Mapping[str, str] | None = None,
    bypass_history_cache: bool = False,
    should_defer: Callable[[], bool] | None = None,
) -> tuple[dict[str, Any], bool]:
    """Run every detection once; returns the envelope and whether any card is an error card.

    Settings decide which cards are available. History proves their actual inputs before dispatch.
    """
    trace = HighScaleSections(service.service_id, "insights")
    accepts_settings = "settings" in inspect.signature(service.client.execute).parameters
    default_exec_settings: dict[str, str] = {}

    def _exec(sql: str, q_params: dict[str, Any], settings: Mapping[str, str] | None = None) -> list[dict[str, Any]]:
        merged_settings = {**default_exec_settings, **(query_settings or {}), **(settings or {})}
        with _HEAVY_SCAN_SEMAPHORE:
            if accepts_settings and merged_settings:
                return service.client.execute(sql, q_params, settings=merged_settings)
            return service.client.execute(sql, q_params)

    from backend import config as svcconfig

    try:
        _svc_cfg = svcconfig.load_config(service.service_id)
    except RuntimeError:
        _svc_cfg = None

    use_cf = _use_materialized_cf(service.client)
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    is_real_ch = is_real_clickhouse_client(service.client)
    if is_real_ch and accepts_settings:
        # Stale idx_publication_state blocks ClickHouse 26.9 query_condition_cache writes; WHERE still filters visibility.
        default_exec_settings["ignore_data_skipping_indices"] = "idx_publication_state"
    skip_shield_path = svcconfig.is_edge_only(_svc_cfg)
    if not skip_shield_path and is_real_ch and not os.getenv("PYTEST_CURRENT_TEST"):
        from backend.high_scale.network import _SHIELD_ACTIVE_CACHE

        shield_cache_key: tuple[Any, ...] = (
            (service.service_id, client_cache_token(service.client), table)
            if is_v2
            else (service.service_id, client_cache_token(service.client))
        )
        skip_shield_path = _SHIELD_ACTIVE_CACHE.get(shield_cache_key) is False
    baseline_start, window_start, now = _window(window_hours, baseline_hours, clamp_start, clamp_end)
    est_window_rows: float | None = None
    row_sample_stride = 1
    if is_real_ch:
        from backend.high_scale.network import _hs_estimated_window_rows, _network_row_count_stride

        est_client = (
            _SettingsClientProxy(service.client, _exec) if accepts_settings and query_settings else service.client
        )
        est_window_rows = _hs_estimated_window_rows(
            est_client, service.service_id, window_start, now, query_aggregates=True
        )
        if est_window_rows is not None:
            row_sample_stride = _network_row_count_stride(est_window_rows)
    scope = " AND ".join(visible_fact_clauses("request", table=table))
    if filter_clause:
        scope = f"{scope} AND ({filter_clause})"
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "baseline_start": baseline_start,
        "window_start": window_start,
        "window_end": now,
        "window_hours": window_hours,
        "baseline_hours": baseline_hours,
        "probe_regex": PROBE_REGEX,
        "compress_regex": COMPRESSIBLE_REGEX,
        "auth_regex": AUTH_REGEX,
        "bot_ua_regex": BOT_UA_REGEX,
        **filter_params,
    }
    in_range = "event_timestamp >= {baseline_start:DateTime64(3)} AND event_timestamp < {window_end:DateTime64(3)}"
    sample_prob = (
        "if(isNull(`_cf_sample_prob`), 1.0, "
        "if(isFinite(`_cf_sample_prob`) AND `_cf_sample_prob` > 0 AND `_cf_sample_prob` <= 1, `_cf_sample_prob`, 1.0))"
        if is_v2
        else (
            "if(custom_fields['sample_prob'] = '', 1.0, "
            "if(isFinite(toFloat64OrNull(custom_fields['sample_prob']) AS _raw_sp) "
            "AND _raw_sp > 0 AND _raw_sp <= 1, _raw_sp, 1.0))"
        )
    )
    # The rollup has no per-request columns, so a filtered evaluation always reads raw facts.
    use_rollup = not filter_clause
    del_gen = batch_delete_generation()
    client_tok = client_cache_token(service.client)
    b_ts = int(baseline_start.timestamp())
    w_ts = int(window_start.timestamp())
    e_ts = int(now.timestamp()) + (1 if now.microsecond else 0)
    first_full_h = ((b_ts + 3599 + bool(baseline_start.microsecond)) // 3600) * 3600
    first_req_h = (b_ts // 3600) * 3600
    last_full_h_end = (e_ts // 3600) * 3600
    w_split_h = (w_ts // 3600) * 3600 if (w_ts % 3600) != 0 or window_start.microsecond else None
    w_split_minute_aligned = w_split_h is not None and (w_ts % 60) == 0 and window_start.microsecond == 0
    cached_hour_entries: dict[int, dict[str, Any]] = {}
    validated_split_slices: dict[int, list[dict[str, Any]]] = {}
    missing_completed_hours: set[int] = set()
    hour_requests: dict[int, int] | None = None
    if use_rollup and first_full_h < last_full_h_end:
        hour_requests = _requests_by_hour(
            service, datetime.fromtimestamp(first_req_h, UTC), datetime.fromtimestamp(last_full_h_end, UTC), _exec
        )
    baseline_hour_counts: dict[int, int] | None = (
        {h: int(hour_requests.get(h, 0)) for h in range(first_req_h, last_full_h_end, 3600)}
        if hour_requests is not None
        else None
    )
    raw_b_stride = baseline_sample_stride(baseline_hours)
    baseline_sample_plan: BaselineSamplePlan | None = (
        build_baseline_sample_plan(
            baseline_start,
            window_start,
            raw_b_stride,
            hour_counts=baseline_hour_counts,
            max_rows=INSIGHTS_BASELINE_MAX_ROWS,
        )
        if raw_b_stride > 1
        else None
    )
    ip_outlier_window_sample_plan: BaselineSamplePlan | None = None
    if window_hours >= 24.0 and row_sample_stride >= 50 and baseline_hour_counts is not None:
        first_w_h = (w_ts // 3600) * 3600
        comp_vals = [baseline_hour_counts.get(h, 0) for h in range(first_w_h, last_full_h_end, 3600)]
        if sum(comp_vals) > 0:
            w_hour_counts = dict(baseline_hour_counts)
            if last_full_h_end < e_ts:
                mean_h = int(sum(comp_vals) / len(comp_vals))
                prev_h = w_hour_counts.get(last_full_h_end - 3600, 0)
                w_hour_counts[last_full_h_end] = max(prev_h, mean_h)
            ip_outlier_window_sample_plan = build_baseline_sample_plan(
                window_start,
                now,
                window_sample_stride(window_hours),
                hour_counts=w_hour_counts,
                max_rows=INSIGHTS_BASELINE_MAX_ROWS,
            )
    span_sample_plans: dict[tuple[tuple[datetime, datetime], ...], BaselineSamplePlan] = {}

    def _baseline_plan_for_spans(spans: Sequence[tuple[datetime, datetime]] | None) -> BaselineSamplePlan | None:
        if raw_b_stride <= 1 or not spans:
            return baseline_sample_plan
        key = tuple(spans)
        cached_plan = span_sample_plans.get(key)
        if cached_plan is None:
            cached_plan = build_baseline_sample_plan(
                baseline_start,
                window_start,
                raw_b_stride,
                hour_counts=baseline_hour_counts,
                rollup_span=key[0] if len(key) == 1 else None,
                rollup_spans=key if len(key) > 1 else None,
                max_rows=INSIGHTS_BASELINE_MAX_ROWS,
            )
            span_sample_plans[key] = cached_plan
        return cached_plan

    def _accept_cached_hour(h: int, entry: dict[str, Any] | None) -> bool:
        if entry is None or hour_requests is None or entry.get("requests") != hour_requests.get(h, 0):
            return False
        if h == w_split_h and not entry.get("empty"):
            slices = _valid_minute_slices(entry, h)
            if slices is None:
                return False
            validated_split_slices[h] = slices
        return True

    if use_rollup and first_full_h < last_full_h_end:
        if not bypass_history_cache and hour_requests is not None:
            pg_miss_hours: list[int] = []
            for h in range(first_full_h, last_full_h_end, 3600):
                if h == w_split_h and not w_split_minute_aligned:
                    continue
                cached_h = _INSIGHTS_HOUR_HISTORY_CACHE.get(
                    _hour_history_key(service.service_id, client_tok, del_gen, h, table)
                )
                if _accept_cached_hour(h, cached_h):
                    cached_hour_entries[h] = cached_h  # type: ignore[assignment]
                else:
                    pg_miss_hours.append(h)
            if is_real_ch and pg_miss_hours:
                from backend.high_scale.postgres_control.insights_hour_cache import load_insights_hour_history

                pg_entries = load_insights_hour_history(service.service_id, del_gen, table, pg_miss_hours)
                for h in pg_miss_hours:
                    pg_h = pg_entries.get(h)
                    if _accept_cached_hour(h, pg_h):
                        cached_hour_entries[h] = pg_h  # type: ignore[assignment]
                        _INSIGHTS_HOUR_HISTORY_CACHE[
                            _hour_history_key(service.service_id, client_tok, del_gen, h, table)
                        ] = pg_h  # type: ignore[assignment]
                    else:
                        missing_completed_hours.add(h)
            else:
                missing_completed_hours.update(pg_miss_hours)
        else:
            for h in range(first_full_h, last_full_h_end, 3600):
                if h == w_split_h and not w_split_minute_aligned:
                    continue
                missing_completed_hours.add(h)

    if use_rollup and cached_hour_entries:
        uncached_spans: list[tuple[int, int]] = []
        cursor = b_ts
        for h in sorted(cached_hour_entries):
            if h > cursor:
                uncached_spans.append((cursor, h))
            cursor = max(cursor, h + 3600)
        if cursor < e_ts:
            uncached_spans.append((cursor, e_ts))
        if uncached_spans:
            clauses = []
            for lo_ts, hi_ts in uncached_spans:
                lo_expr = "{baseline_start:DateTime64(3)}" if lo_ts == b_ts else f"toDateTime({lo_ts}, 'UTC')"
                hi_expr = "{window_end:DateTime64(3)}" if hi_ts == e_ts else f"toDateTime({hi_ts}, 'UTC')"
                clauses.append(f"(event_timestamp >= {lo_expr} AND event_timestamp < {hi_expr})")
            in_range_expr = f"({' OR '.join(clauses)})" if len(clauses) > 1 else clauses[0]
        else:
            in_range_expr = in_range
    else:
        in_range_expr = in_range

    insight_mask = (
        "`_cf__fla_insight_capture_v1`" if is_v2 else "toUInt32OrZero(custom_fields['_fla_insight_capture_v1'])"
    )
    bad_status = (
        "(isNull(`_cf_status`) OR `_cf_status` <= 0) AS _bad_st "
        if is_v2
        else "(isNull(toInt32OrNull(custom_fields['status']) AS _st) OR _st <= 0) AS _bad_st "
    )
    history_floor = parse_iso_utc(clamp_start)
    if use_rollup:
        # Per-hour row counts and batch checksums let the rollup replace exactly the hours it matches.
        history_sql = (
            "/* insight:history */ SELECT minOrNull(h_earliest) AS earliest, sum(h_win_total) AS window_total, "
            "min(h_min_prob) AS min_sample_prob, "
            "groupBitAnd(h_captured) AS captured, groupArray(h_captured) AS hour_captured, "
            "groupBitAndIf(h_win_captured, h_win_total > 0) AS window_captured, "
            "groupBitAnd(h_mask) AS insight_mask, groupArray(h_mask) AS hour_masks, "
            "groupBitAndIf(h_win_mask, h_win_total > 0) AS window_mask, "
            "sum(h_win_invalid_status) AS window_invalid_status, "
            "sum(h_invalid_status - h_win_invalid_status) AS baseline_invalid_status, "
            "groupArray(hour) AS hours, groupArray(h_rows) AS hour_rows, "
            "groupArray(h_checksum) AS hour_checksums, "
            "groupArray(h_earliest) AS hour_earliest, "
            "groupArray(h_total) AS hour_totals, "
            "groupArray(h_min_prob) AS hour_min_probs, "
            "groupArray(h_invalid_status) AS hour_invalid_status FROM ("
            "SELECT toUInt32(toUnixTimestamp(hour_bucket)) AS hour, "
            "min(event_timestamp) AS h_earliest, sum(_w) AS h_total, sumIf(_w, _in_w) AS h_win_total, "
            "min(_sp) AS h_min_prob, count() AS h_rows, "
            "sum(cityHash64(batch_id)) AS h_checksum, "
            "countIf(_bad_st) AS h_invalid_status, countIf(_bad_st AND _in_w) AS h_win_invalid_status, "
            "groupBitAnd(capture_v1) AS h_captured, "
            "groupBitAndIf(capture_v1, _in_w) AS h_win_captured, "
            "groupBitAnd(_imask) AS h_mask, "
            "groupBitAndIf(_imask, _in_w) AS h_win_mask FROM ("
            "SELECT toStartOfHour(event_timestamp) AS hour_bucket, event_timestamp, batch_id, capture_v1, "
            "event_timestamp >= {window_start:DateTime64(3)} AS _in_w, "
            f"{sample_prob} AS _sp, "
            "if(_sp = 1.0, 1.0, 1.0 / _sp) AS _w, "
            f"{insight_mask} AS _imask, "
            f"{bad_status}"
            f"FROM {table} PREWHERE {scope} AND {in_range_expr}"
            ") GROUP BY hour_bucket)"
        )
    else:
        history_sql = (
            "/* insight:history */ SELECT minOrNull(event_timestamp) AS earliest, "
            "sumIf(if(_sp = 1.0, 1.0, 1.0 / _sp), _in_w) AS window_total, "
            "min(_sp) AS min_sample_prob, "
            "groupBitAnd(capture_v1) AS captured, "
            "groupBitAndIf(capture_v1, _in_w) AS window_captured, "
            "groupBitAnd(_imask) AS insight_mask, "
            "groupBitAndIf(_imask, _in_w) AS window_mask, "
            "countIf(_bad_st AND _in_w) AS window_invalid_status, "
            "countIf(_bad_st AND NOT _in_w) AS baseline_invalid_status "
            "FROM ("
            "SELECT event_timestamp, capture_v1, "
            "event_timestamp >= {window_start:DateTime64(3)} AS _in_w, "
            f"{sample_prob} AS _sp, "
            f"{insight_mask} AS _imask, "
            f"{bad_status}"
            f"FROM {table} PREWHERE {scope} AND {in_range}"
            ")"
        )
    history_sql = rewrite_materialized_cf(history_sql, params, use_cf=use_cf, table=table)
    hist_settings: Mapping[str, str] | None = (
        {"optimize_aggregation_in_order": "1", **(query_settings or {})}
        if (
            is_real_ch
            and not os.getenv("PYTEST_CURRENT_TEST")
            and "settings" in inspect.signature(service.client.execute).parameters
        )
        else None
    )

    def _run_history_query() -> list[dict[str, Any]]:
        if hist_settings is not None:
            return service.client.execute(history_sql, params, settings=hist_settings)
        return _exec(history_sql, params)

    def _fetch_minute_slices(split_h: int, whole_hour: Mapping[str, Any]) -> list[dict[str, Any]] | None:
        slice_sql = (
            "/* insight:history_minute_slices */ SELECT "
            "toUInt32(toUnixTimestamp(minute_bucket)) AS minute, "
            "min(b_earliest) AS m_earliest, "
            "sum(b_total) AS m_total, "
            "min(b_min_prob) AS m_min_prob, "
            "sum(b_rows) AS m_rows, "
            "sum(cityHash64(batch_id) * b_rows) AS m_checksum, "
            "sum(b_invalid_status) AS m_invalid_status, "
            "groupBitAnd(b_captured) AS m_captured, "
            "groupBitAnd(b_mask) AS m_mask FROM ("
            "SELECT toStartOfMinute(event_timestamp) AS minute_bucket, batch_id, "
            "min(event_timestamp) AS b_earliest, "
            "sum(_w) AS b_total, "
            "min(_sp) AS b_min_prob, "
            "count() AS b_rows, "
            "countIf(_bad_st) AS b_invalid_status, "
            "groupBitAnd(capture_v1) AS b_captured, "
            "groupBitAnd(_imask) AS b_mask FROM ("
            "SELECT event_timestamp, batch_id, capture_v1, "
            f"{sample_prob} AS _sp, "
            "if(_sp = 1.0, 1.0, 1.0 / _sp) AS _w, "
            f"{insight_mask} AS _imask, "
            f"{bad_status}"
            f"FROM {table} PREWHERE {scope} "
            f"AND event_timestamp >= toDateTime({split_h}, 'UTC') "
            f"AND event_timestamp < toDateTime({split_h + 3600}, 'UTC')"
            ") GROUP BY minute_bucket, batch_id) GROUP BY minute_bucket ORDER BY minute"
        )
        slice_sql = rewrite_materialized_cf(slice_sql, params, use_cf=use_cf, table=table)
        try:
            raw_rows = (
                service.client.execute(slice_sql, params, settings=hist_settings)
                if hist_settings is not None
                else _exec(slice_sql, params)
            )
        except Exception as exc:
            logger.warning("insights minute slices unavailable for %s hour=%s: %s", service.service_id, split_h, exc)
            return None
        if not raw_rows:
            return None
        expected_rows = int(whole_hour["row_count"])
        expected_cs = int(whole_hour["batch_checksum"]) & _UINT64_MASK
        seen_rows = 0
        seen_cs = 0
        built: list[dict[str, Any]] = []
        for item in raw_rows:
            m_rows = int(item.get("m_rows") or 0)
            if m_rows <= 0:
                continue
            seen_rows += m_rows
            seen_cs = (seen_cs + int(item.get("m_checksum") or 0)) & _UINT64_MASK
            m_dt = _parse_dt(item.get("m_earliest"))
            raw_inv = item.get("m_invalid_status")
            raw_prob = item.get("m_min_prob")
            built.append(
                {
                    "minute": int(item["minute"]),
                    "row_count": m_rows,
                    "total": float(item.get("m_total") or 0.0),
                    "min_sample_prob": float(raw_prob) if raw_prob is not None else 1.0,
                    "invalid_status": int(raw_inv) if raw_inv is not None else None,
                    "captured": int(item.get("m_captured") or 0),
                    "insight_mask": int(item.get("m_mask") or 0),
                    "earliest": m_dt.isoformat() if m_dt is not None else None,
                }
            )
        if seen_rows != expected_rows or seen_cs != expected_cs:
            logger.warning(
                "insights minute slices mismatch for %s hour=%s rows=%d/%d checksum=%d/%d",
                service.service_id,
                split_h,
                seen_rows,
                expected_rows,
                seen_cs,
                expected_cs,
            )
            return None
        return _valid_minute_slices(
            {
                "row_count": expected_rows,
                "invalid_status": whole_hour.get("invalid_status"),
                "minute_slices": built,
            },
            split_h,
        )

    def _check_has_prior() -> bool:
        if history_floor is not None and history_floor >= baseline_start:
            return False
        full_hour_end = floor_utc_hour(baseline_start)
        full_hour_start = ceil_utc_hour(history_floor) if history_floor is not None else None
        has_full_hours = full_hour_start is None or full_hour_start < full_hour_end
        # Treat the rollup as a fast positive short-circuit only: pre-backfill or un-aggregated hours can be empty
        # there while request_facts still holds visible prior rows.
        if use_rollup and has_full_hours:
            agg_table = request_aggregates_read_table()
            agg_fence = visible_publication_fence_sql("request_aggregate")
            agg_params: dict[str, Any] = {
                "service_id": service.service_id,
                "prior_full_end": full_hour_end,
            }
            agg_where = (
                "service_id={service_id:String} AND dimension='cache' AND bucket_start < {prior_full_end:DateTime64(3)}"
            )
            if full_hour_start is not None:
                agg_params["prior_full_start"] = full_hour_start
                agg_where += " AND bucket_start >= {prior_full_start:DateTime64(3)}"
            agg_sql = (
                f"/* insight:history_prior */ SELECT 1 AS found FROM {agg_table} "
                f"WHERE {agg_where} AND {agg_fence} "
                "ORDER BY bucket_start DESC LIMIT 1"
            )
            try:
                if _exec(agg_sql, agg_params):
                    return True
            except Exception as exc:
                logger.warning("insights prior rollup check unavailable for %s: %s", service.service_id, exc)

        prior_params = dict(params)
        prior_scope = f"{scope} AND event_timestamp < {{baseline_start:DateTime64(3)}}"
        if history_floor is not None:
            prior_params["history_floor"] = history_floor
            prior_scope += " AND event_timestamp >= {history_floor:DateTime64(3)}"
        prior_sql = (
            f"/* insight:history_prior */ SELECT 1 AS found FROM {table} "
            f"WHERE {prior_scope} ORDER BY {event_time_order('DESC')} LIMIT 1"
        )
        prior_sql = rewrite_materialized_cf(prior_sql, prior_params, use_cf=use_cf, table=table)
        return bool(_exec(prior_sql, prior_params))

    def _parse_dt(val: Any) -> datetime | None:
        if isinstance(val, datetime):
            return val.replace(tzinfo=UTC) if val.tzinfo is None else val.astimezone(UTC)
        if isinstance(val, str) and val.strip():
            try:
                dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
                return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
            except ValueError:
                return None
        return None

    def _merge_hour_history(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not use_rollup or not rows:
            return rows
        row = rows[0]
        if "hour_totals" not in row:
            return rows
        raw_hours = row.get("hours") or []
        raw_rows = row.get("hour_rows") or []
        raw_checksums = row.get("hour_checksums") or []
        raw_earliest = row.get("hour_earliest") or []
        raw_totals = row.get("hour_totals") or []
        raw_probs = row.get("hour_min_probs") or []
        raw_invalid = row.get("hour_invalid_status") or []
        raw_captured = row.get("hour_captured") or []
        raw_masks = row.get("hour_masks") or []
        returned_by_h: dict[int, dict[str, Any]] = {}
        for idx, h_val in enumerate(raw_hours):
            h_int = int(h_val)
            returned_by_h[h_int] = {
                "empty": False,
                "row_count": int(raw_rows[idx]) if idx < len(raw_rows) else 0,
                "batch_checksum": raw_checksums[idx] if idx < len(raw_checksums) else "0",
                "earliest": raw_earliest[idx] if idx < len(raw_earliest) else None,
                "hour_total": float(raw_totals[idx]) if idx < len(raw_totals) else 0.0,
                "min_sample_prob": float(raw_probs[idx])
                if idx < len(raw_probs) and raw_probs[idx] is not None
                else 1.0,
                "invalid_status": int(raw_invalid[idx]) if idx < len(raw_invalid) else None,
                "captured": int(raw_captured[idx] or 0) if idx < len(raw_captured) else 0,
                "insight_mask": int(raw_masks[idx] or 0) if idx < len(raw_masks) else 0,
            }
        if hour_requests is not None and missing_completed_hours:
            fresh_hour_entries: dict[int, dict[str, Any]] = {}
            for h in missing_completed_hours:
                raw_h = returned_by_h.get(h)
                entry = {**(raw_h if raw_h is not None else {"empty": True}), "requests": hour_requests.get(h, 0)}
                if (
                    h == w_split_h
                    and w_split_minute_aligned
                    and raw_h is not None
                    and int(raw_h.get("row_count") or 0) > 0
                ):
                    slices = _fetch_minute_slices(h, raw_h)
                    if slices is not None:
                        entry["minute_slices"] = slices
                _INSIGHTS_HOUR_HISTORY_CACHE[_hour_history_key(service.service_id, client_tok, del_gen, h, table)] = (
                    entry
                )
                fresh_hour_entries[h] = entry
            if is_real_ch:
                from backend.high_scale.postgres_control.insights_hour_cache import store_insights_hour_history

                store_insights_hour_history(service.service_id, del_gen, table, fresh_hour_entries)
        if not cached_hour_entries:
            return rows
        combined_hours: dict[int, tuple[int, Any, Any]] = {
            h_int: (int(info["row_count"]), info["batch_checksum"], None) for h_int, info in returned_by_h.items()
        }
        earliest_val = row.get("earliest") if combined_hours else None
        earliest_dt = _parse_dt(earliest_val)
        window_total_val = float(row.get("window_total") or 0.0)
        min_prob_val = float(row.get("min_sample_prob") or 1.0)
        window_invalid = row.get("window_invalid_status")
        baseline_invalid = row.get("baseline_invalid_status")
        captured = int(row.get("captured") or 0)
        window_captured = int(row.get("window_captured") or 0)
        range_mask = int(row.get("insight_mask") or 0)
        window_mask = int(row.get("window_mask") or 0)
        for h, cached_h in cached_hour_entries.items():
            if h in returned_by_h or cached_h.get("empty"):
                continue
            hour_mask = int(cached_h.get("captured") or 0)
            hour_insight_mask = int(cached_h.get("insight_mask") or 0)
            if combined_hours:
                captured &= hour_mask
                range_mask &= hour_insight_mask
            else:
                captured, range_mask = hour_mask, hour_insight_mask
            combined_hours[h] = (
                int(cached_h["row_count"]),
                cached_h["batch_checksum"],
                cached_h.get("coverage_shapes_sig"),
            )
            cand_dt = _parse_dt(cached_h.get("earliest"))
            if cand_dt is not None and (earliest_dt is None or cand_dt < earliest_dt):
                earliest_dt = cand_dt
                earliest_val = cached_h.get("earliest")
            if h == w_split_h:
                slices = validated_split_slices[h]
                has_w_rows = False
                w_slice_total = 0.0
                w_slice_win_invalid: int | None = 0
                w_slice_base_invalid: int | None = 0
                w_slice_captured = 0
                w_slice_mask = 0
                for sl in slices:
                    m_ts = int(sl["minute"])
                    m_inv = sl["invalid_status"]
                    if m_ts >= w_ts:
                        w_slice_total += float(sl["total"])
                        w_slice_win_invalid = (
                            w_slice_win_invalid + int(m_inv)
                            if w_slice_win_invalid is not None and m_inv is not None
                            else None
                        )
                        if int(sl["row_count"]) > 0:
                            m_cap = int(sl["captured"])
                            m_msk = int(sl["insight_mask"])
                            if has_w_rows:
                                w_slice_captured &= m_cap
                                w_slice_mask &= m_msk
                            else:
                                w_slice_captured, w_slice_mask = m_cap, m_msk
                                has_w_rows = True
                    else:
                        w_slice_base_invalid = (
                            w_slice_base_invalid + int(m_inv)
                            if w_slice_base_invalid is not None and m_inv is not None
                            else None
                        )
                if has_w_rows:
                    if window_total_val:
                        window_captured &= w_slice_captured
                        window_mask &= w_slice_mask
                    else:
                        window_captured, window_mask = w_slice_captured, w_slice_mask
                    window_total_val += w_slice_total
                window_invalid = (
                    int(window_invalid) + w_slice_win_invalid
                    if window_invalid is not None and w_slice_win_invalid is not None
                    else None
                )
                baseline_invalid = (
                    int(baseline_invalid) + w_slice_base_invalid
                    if baseline_invalid is not None and w_slice_base_invalid is not None
                    else None
                )
            elif h >= w_ts:
                if window_total_val:
                    window_captured &= hour_mask
                    window_mask &= hour_insight_mask
                else:
                    window_captured, window_mask = hour_mask, hour_insight_mask
                window_total_val += float(cached_h.get("hour_total") or 0.0)
                window_invalid = (
                    int(window_invalid) + int(cached_h["invalid_status"])
                    if window_invalid is not None and cached_h.get("invalid_status") is not None
                    else None
                )
            else:
                baseline_invalid = (
                    int(baseline_invalid) + int(cached_h["invalid_status"])
                    if baseline_invalid is not None and cached_h.get("invalid_status") is not None
                    else None
                )
            prob_c = float(cached_h.get("min_sample_prob") or 1.0)
            if prob_c < min_prob_val:
                min_prob_val = prob_c
        sorted_hs = sorted(combined_hours)
        return [
            {
                "earliest": earliest_val,
                "has_prior": row.get("has_prior"),
                "window_total": window_total_val,
                "min_sample_prob": min_prob_val,
                "window_invalid_status": window_invalid,
                "baseline_invalid_status": baseline_invalid,
                "captured": captured,
                "window_captured": window_captured,
                "insight_mask": range_mask,
                "window_mask": window_mask,
                "hours": sorted_hs,
                "hour_rows": [combined_hours[h][0] for h in sorted_hs],
                "hour_checksums": [combined_hours[h][1] for h in sorted_hs],
                "hour_sigs": [combined_hours[h][2] for h in sorted_hs],
            }
        ]

    coverage_start, coverage_end = baseline_hours_span(baseline_start, window_start)
    w_cov_start, w_cov_end = baseline_hours_span(window_start, now)
    coverage_params = {**params, "coverage_start": coverage_start, "coverage_end": coverage_end}

    cov_max_threads = (
        (query_settings or {}).get("max_threads") or _BACKGROUND_QUERY_MAX_THREADS
        if current_workload() == BACKGROUND_WORKLOAD
        else "6"
    )
    cov_settings: Mapping[str, str] | None = (
        {**(query_settings or {}), "max_threads": cov_max_threads, "optimize_aggregation_in_order": "1"}
        if (
            (accepts_settings or (is_real_ch and not os.getenv("PYTEST_CURRENT_TEST")))
            and "settings" in inspect.signature(service.client.execute).parameters
        )
        else None
    )

    def _contiguous_hour_spans(hours_list: list[int]) -> list[tuple[int, int]]:
        spans: list[tuple[int, int]] = []
        for h in sorted(hours_list):
            if spans and h == spans[-1][1]:
                spans[-1] = (spans[-1][0], h + 3600)
            else:
                spans.append((h, h + 3600))
        return spans

    def _coverage_plans(
        cov_spans: Sequence[tuple[int, int]],
        uncached_hours: list[int],
        min_span: datetime,
        max_span: datetime,
    ) -> list[tuple[Sequence[tuple[int, int]], str, bool]]:
        marker_sql = repair_marker_hours_sql(cov_spans)
        marker_params = {
            "service_id": service.service_id,
            "min_span": min_span,
            "max_span": max_span,
        }
        try:
            marker_rows = _exec(marker_sql, marker_params)
        except Exception as exc:
            logger.warning(
                "insights rollup repair marker check unavailable for %s: %s; falling back to %s",
                service.service_id,
                exc,
                ROLLUP_TABLE,
            )
            return [(cov_spans, ROLLUP_TABLE, False)]
        marker_hours: set[int] = set()
        for row in marker_rows:
            raw_hour = row.get("hour")
            if raw_hour is None:
                logger.warning(
                    "insights rollup repair marker check returned unexpected row for %s; using scoped effective",
                    service.service_id,
                )
                return [(cov_spans, ROLLUP_TABLE, True)]
            try:
                marker_hours.add(int(str(raw_hour)))
            except (TypeError, ValueError):
                logger.warning(
                    "insights rollup repair marker check returned invalid hour for %s; using scoped effective",
                    service.service_id,
                )
                return [(cov_spans, ROLLUP_TABLE, True)]
        if not marker_hours:
            return [(cov_spans, ROLLUP_BASE_TABLE, False)]
        clean_hours = [h for h in uncached_hours if h not in marker_hours]
        marked_hours = [h for h in uncached_hours if h in marker_hours]
        plans: list[tuple[Sequence[tuple[int, int]], str, bool]] = []
        if clean_hours:
            plans.append((_contiguous_hour_spans(clean_hours), ROLLUP_BASE_TABLE, False))
        if marked_hours:
            plans.append((_contiguous_hour_spans(marked_hours), ROLLUP_TABLE, True))
        return plans or [(cov_spans, ROLLUP_BASE_TABLE, False)]

    def read_coverage(
        cache_key: tuple[Any, ...] | None,
        *,
        cov_spans: Sequence[tuple[int, int]],
        cov_params: dict[str, Any],
        cached_rows: list[dict[str, Any]],
        uncached_hours: list[int],
        hour_rows_map: dict[int, int],
        hour_cs_map: dict[int, str],
        hour_sig_map: dict[int, str | None],
        is_real_ch: bool,
        marker: str = "/* insight:rollup_coverage */",
    ) -> list[dict[str, Any]]:
        plans = _coverage_plans(cov_spans, uncached_hours, cov_params["coverage_start"], cov_params["coverage_end"])
        rows: list[dict[str, Any]] = []
        for sub_spans, cov_table, scoped_effective in plans:
            cov_sql = coverage_sql_for_spans(sub_spans, table=cov_table, scoped_effective=scoped_effective)
            if marker != "/* insight:rollup_coverage */":
                cov_sql = cov_sql.replace("/* insight:rollup_coverage */", marker, 1)
            sub_params = (
                cov_params
                if len(plans) == 1
                else {
                    **cov_params,
                    "coverage_start": datetime.fromtimestamp(sub_spans[0][0], UTC),
                    "coverage_end": datetime.fromtimestamp(sub_spans[-1][1], UTC),
                }
            )
            try:
                part_rows = (
                    service.client.execute(cov_sql, sub_params, settings=cov_settings)
                    if cov_settings is not None
                    else _exec(cov_sql, sub_params)
                )
            except Exception as exc:
                logger.warning("insights rollup coverage unavailable for %s: %s", service.service_id, exc)
                return []
            rows.extend(part_rows)
        by_hour: dict[int, list[dict[str, Any]]] = {}
        for row in rows:
            by_hour.setdefault(int(str(row["hour"])), []).append(row)
        expected_shapes = set(ROLLUP_SHAPES)
        coverage_shapes_sig = ",".join(sorted(expected_shapes))
        for h in uncached_hours:
            h_rows = by_hour.get(h, [])
            raw_count = hour_rows_map.get(h, 0)
            raw_cs = hour_cs_map.get(h, "0")
            if raw_count == 0 and not h_rows:
                _INSIGHTS_HOUR_COVERAGE_CACHE[
                    _hour_coverage_key(service.service_id, client_tok, del_gen, h, raw_count, raw_cs, table)
                ] = []
                continue
            matched_shapes: set[str] = set()
            for r in h_rows:
                cnt = int(str(r["covered_rows"] if "covered_rows" in r else r["row_count"]))
                cs = int(str(r["batch_checksum"]))
                if cnt == raw_count and cs == int(raw_cs):
                    matched_shapes.add(str(r["shape"]))
            if matched_shapes == expected_shapes:
                _INSIGHTS_HOUR_COVERAGE_CACHE[
                    _hour_coverage_key(service.service_id, client_tok, del_gen, h, raw_count, raw_cs, table)
                ] = h_rows
                if (
                    is_real_ch
                    and raw_count > 0
                    and hour_sig_map.get(h) != coverage_shapes_sig
                    and not bypass_history_cache
                ):
                    from backend.high_scale.postgres_control.insights_hour_cache import store_coverage_shapes_sig

                    store_coverage_shapes_sig(
                        service.service_id, del_gen, table, h, raw_count, raw_cs, coverage_shapes_sig
                    )
        combined = [*cached_rows, *rows]
        if cache_key is not None:
            _INSIGHTS_COVERAGE_CACHE[cache_key] = combined
        return combined

    # Pending cards need only history; the coverage read finishes behind them.
    history_cache_key = _with_read_table_key(
        (
            service.service_id,
            client_tok,
            del_gen,
            use_rollup,
            filter_clause,
            tuple(sorted((k, str(v)) for k, v in filter_params.items())),
            history_floor,
            baseline_start,
            window_start,
            now,
        ),
        table,
    )
    cached_history = None if bypass_history_cache else _INSIGHTS_HISTORY_CACHE.get(history_cache_key)
    meta_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-insights-meta")
    fut_coverage = None
    cached_coverage: list[dict[str, Any]] | None = None
    fut_window_coverage = None
    cached_window_coverage: list[dict[str, Any]] | None = None
    try:
        fut_history = (
            trace.submit(meta_pool, "history", _run_history_query, source="fact") if cached_history is None else None
        )
        if fut_history is not None:
            history = _merge_hour_history(fut_history.result())
        else:
            history = cached_history or []
        earliest = history[0].get("earliest") if history else None
        window_total = round(float(history[0].get("window_total") or 0)) if history else 0
        min_sample_prob = float(history[0].get("min_sample_prob") or 1.0) if history else 1.0
        sampling_meta = (
            {
                "_approx": True,
                "_approx_note": "Request counts are inverse-probability estimates from sample_prob.",
                "sampling": {"weighted": True, "min_sample_prob": min_sample_prob},
            }
            if min_sample_prob < 1.0
            else {}
        )
        first = _parse_dt(earliest)
        history_hours = 0.0
        if first and first < window_start:
            if first > baseline_start:
                cached_prior = history[0].get("has_prior")
                has_prior = bool(int(cached_prior)) if cached_prior is not None else _check_has_prior()
                if cached_prior is None:
                    history = [{**history[0], "has_prior": int(has_prior)}, *history[1:]]
                start = baseline_start if has_prior else first
            else:
                start = baseline_start
            history_hours = compute_available_history_hours(window_start, start)
        if fut_history is not None or (history and cached_history is not None and history is not cached_history):
            _INSIGHTS_HISTORY_CACHE[history_cache_key] = history
        enabled_early = set(enabled_fields)
        # Only check window-hour rollup coverage when a window-rollup batch can run;
        # keep it separate so live window checksum churn never busts the baseline coverage cache.
        window_rollup_eligible = (
            bool(
                {
                    "cache",
                    "transport",
                    "ost",
                    "p_type",
                    "method",
                    "c_type",
                    "country",
                    "asn",
                    "ua",
                    "referer",
                    "waf_sig",
                }
                & enabled_early
            )
            or {"url", "status"} <= enabled_early
            or {"url", "cache"} <= enabled_early
        )
        settled_verified: dict[int, SettledHourMarker] = {}
        if use_rollup and history and history[0].get("hours") and history_hours >= baseline_hours:
            hour_rows_map = {
                int(h): int(rc)
                for h, rc in zip(history[0].get("hours") or [], history[0].get("hour_rows") or [], strict=False)
            }
            hour_cs_map = {
                int(h): str(cs)
                for h, cs in zip(history[0].get("hours") or [], history[0].get("hour_checksums") or [], strict=False)
            }
            hour_sig_map = {
                int(h): sig
                for h, sig in zip(history[0].get("hours") or [], history[0].get("hour_sigs") or [], strict=False)
            }
            coverage_shapes_sig = ",".join(sorted(ROLLUP_SHAPES))
            check_baseline_cov = coverage_start < coverage_end
            check_window_cov = window_rollup_eligible and w_cov_start < w_cov_end
            if check_baseline_cov or check_window_cov:
                s_start = (
                    min(coverage_start, w_cov_start)
                    if check_baseline_cov and check_window_cov
                    else (coverage_start if check_baseline_cov else w_cov_start)
                )
                s_end = (
                    max(coverage_end, w_cov_end)
                    if check_baseline_cov and check_window_cov
                    else (coverage_end if check_baseline_cov else w_cov_end)
                )
                settled_client = (
                    _SettingsClientProxy(service.client, _exec)
                    if accepts_settings and query_settings
                    else service.client
                )
                raw_settled = read_settled_hours(settled_client, service.service_id, s_start, s_end)
                for h, info in raw_settled.items():
                    raw_count = hour_rows_map.get(h, 0)
                    raw_cs = int(hour_cs_map.get(h, "0")) & _UINT64_MASK
                    if info.source_rows == raw_count and (info.batch_checksum & _UINT64_MASK) == raw_cs:
                        settled_verified[h] = info

            def _settled_cov_rows(h: int) -> list[dict[str, Any]]:
                info = settled_verified[h]
                return [
                    {
                        "shape": shape,
                        "hour": h,
                        "covered_rows": info.source_rows,
                        "batch_checksum": info.batch_checksum,
                    }
                    for shape in ROLLUP_SHAPES
                ]

            def _cached_cov_entry(h: int) -> list[dict[str, Any]] | None:
                if bypass_history_cache:
                    return None
                raw_count = hour_rows_map.get(h, 0)
                raw_cs = hour_cs_map.get(h, "0")
                key = _hour_coverage_key(service.service_id, client_tok, del_gen, h, raw_count, raw_cs, table)
                cached_entry = _INSIGHTS_HOUR_COVERAGE_CACHE.get(key)
                if cached_entry is not None:
                    return cached_entry
                if is_real_ch and raw_count > 0 and hour_sig_map.get(h) == coverage_shapes_sig:
                    hydrated = [
                        {
                            "shape": shape,
                            "hour": h,
                            "covered_rows": raw_count,
                            "batch_checksum": int(raw_cs),
                        }
                        for shape in ROLLUP_SHAPES
                    ]
                    _INSIGHTS_HOUR_COVERAGE_CACHE[key] = hydrated
                    return hydrated
                return None

            if check_baseline_cov:
                cov_start_ts = int(coverage_start.timestamp())
                cov_end_ts = int(coverage_end.timestamp())
                cov_pairs = tuple(sorted((h, hour_cs_map[h]) for h in hour_cs_map if cov_start_ts <= h < cov_end_ts))
                coverage_cache_key = _with_read_table_key(
                    (
                        service.service_id,
                        client_tok,
                        del_gen,
                        cov_start_ts,
                        cov_end_ts,
                        cov_pairs,
                    ),
                    table,
                )
                cached_coverage = None if bypass_history_cache else _INSIGHTS_COVERAGE_CACHE.get(coverage_cache_key)
                if cached_coverage is None:
                    cached_cov_rows: list[dict[str, Any]] = []
                    uncached_cov_hours: list[int] = []
                    for h in range(cov_start_ts, cov_end_ts, 3600):
                        if h in settled_verified:
                            cached_cov_rows.extend(_settled_cov_rows(h))
                            continue
                        h_entry = _cached_cov_entry(h)
                        if h_entry is not None:
                            cached_cov_rows.extend(h_entry)
                        else:
                            uncached_cov_hours.append(h)
                    if not uncached_cov_hours:
                        cached_coverage = cached_cov_rows
                        _INSIGHTS_COVERAGE_CACHE[coverage_cache_key] = cached_coverage
                    else:
                        uncached_spans = _contiguous_hour_spans(uncached_cov_hours)
                        cov_query_params = {
                            **coverage_params,
                            "coverage_start": datetime.fromtimestamp(uncached_spans[0][0], UTC),
                            "coverage_end": datetime.fromtimestamp(uncached_spans[-1][1], UTC),
                        }
                        fut_coverage = trace.submit(
                            meta_pool,
                            "rollup_coverage",
                            lambda: read_coverage(
                                coverage_cache_key,
                                cov_spans=uncached_spans,
                                cov_params=cov_query_params,
                                cached_rows=cached_cov_rows,
                                uncached_hours=uncached_cov_hours,
                                hour_rows_map=hour_rows_map,
                                hour_cs_map=hour_cs_map,
                                hour_sig_map=hour_sig_map,
                                is_real_ch=is_real_ch,
                            ),
                            source="projection",
                        )
            if check_window_cov:
                w_cov_start_ts = int(w_cov_start.timestamp())
                w_cov_end_ts = int(w_cov_end.timestamp())
                cached_w_cov_rows: list[dict[str, Any]] = []
                uncached_w_cov_hours: list[int] = []
                for h in range(w_cov_start_ts, w_cov_end_ts, 3600):
                    if h in settled_verified:
                        cached_w_cov_rows.extend(_settled_cov_rows(h))
                        continue
                    h_entry = _cached_cov_entry(h)
                    if h_entry is not None:
                        cached_w_cov_rows.extend(h_entry)
                    else:
                        uncached_w_cov_hours.append(h)
                if not uncached_w_cov_hours:
                    cached_window_coverage = cached_w_cov_rows
                else:
                    w_uncached_spans = _contiguous_hour_spans(uncached_w_cov_hours)
                    w_cov_query_params = {
                        **coverage_params,
                        "coverage_start": datetime.fromtimestamp(w_uncached_spans[0][0], UTC),
                        "coverage_end": datetime.fromtimestamp(w_uncached_spans[-1][1], UTC),
                    }
                    fut_window_coverage = trace.submit(
                        meta_pool,
                        "rollup_window_coverage",
                        lambda: read_coverage(
                            None,
                            cov_spans=w_uncached_spans,
                            cov_params=w_cov_query_params,
                            cached_rows=cached_w_cov_rows,
                            uncached_hours=uncached_w_cov_hours,
                            hour_rows_map=hour_rows_map,
                            hour_cs_map=hour_cs_map,
                            hour_sig_map=hour_sig_map,
                            is_real_ch=is_real_ch,
                            marker="/* insight:rollup_window_coverage */",
                        ),
                        source="projection",
                    )
    finally:
        meta_pool.shutdown(wait=False)
    proof = history[0] if history else {}
    captured = captured_fields(int(proof.get("captured") or 0), int(proof.get("insight_mask") or 0))
    window_captured = captured | captured_fields(
        int(proof.get("window_captured") or 0), int(proof.get("window_mask") or 0)
    )
    if not first or first >= window_start:
        captured = set()
    enabled_set = set(enabled_fields)

    def _inputs(evidence: set[str]) -> set[str]:
        if "ja4" not in evidence and "ja3" in enabled_set & evidence:
            return enabled_set - {"ja4"}
        return enabled_set

    range_inputs = _inputs(captured)
    window_inputs = _inputs(window_captured)

    def _recipe_inputs(insight_id: str) -> set[str]:
        return window_inputs if insight_id in {"repeated_patterns_fp", "impossible_distance"} else range_inputs

    make_investigate_url = _make_investigate_url(service.service_id, window_start, now)

    def _shape(definition: InsightDefinition, rows: list[tuple[Any, ...]]) -> dict[str, Any]:
        if definition.id == "region_latency" and "ottfb" not in window_captured & enabled_set:
            rows = [(*row[:5], None) for row in rows]
        return shape_insight_card_from_rows(
            definition,
            rows,
            service_id=service.service_id,
            window_hours=window_hours,
            baseline_hours=baseline_hours,
            fp_col=_fingerprint_column(_recipe_inputs(definition.id)) or "ja3",
            actual_cols=sorted(enabled_set),
            mask_ips=mask_ips,
            investigate_url_builder=make_investigate_url,
        )

    @dataclass
    class _QueryUnit:
        key: str
        sql: str
        query_params: dict[str, Any]
        source: Literal["fact", "mixed"]
        finish: Callable[[list[dict[str, Any]]], list[tuple[str, dict[str, Any]]]]
        on_error: Callable[[Exception], list[tuple[str, dict[str, Any]]]]
        run_fn: Callable[[], list[tuple[str, dict[str, Any]]]] | None = None
        run_fn_with_meta: Callable[[], tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]] | None = None
        finish_with_meta: (
            Callable[[list[dict[str, Any]]], tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]] | None
        ) = None
        settings: Mapping[str, str] | None = None
        cand_key: str | None = None
        cand_sql: str = ""
        cand_source: Literal["fact", "mixed"] = "fact"
        fusion_spec: dict[str, Any] | None = None

    def _error_card(definition: InsightDefinition, msg: str) -> tuple[str, dict[str, Any]]:
        return (
            definition.id,
            build_error_insight_card(
                definition.id,
                definition.title,
                str(definition.category),
                msg,
                description=definition.description,
            ),
        )

    def _compression_sample_plan(*, force_sample: bool = False) -> tuple[list[tuple[int, int]], str, int]:
        """Choose PK range windows bounded by populated hour counts so bursts stay under scan limits."""
        target_rows = max(1, int(COMPRESSION_SCAN_MAX_ROWS * 0.4))
        raw_hours = proof.get("hours") or []
        raw_hour_rows = proof.get("hour_rows") or []
        if raw_hours and raw_hour_rows:
            b_ts = int(baseline_start.timestamp())
            w_ts = int(window_start.timestamp())
            e_ts = int(now.timestamp()) + (1 if now.microsecond else 0)
            populated = [
                (int(h), int(r))
                for h, r in zip(raw_hours, raw_hour_rows, strict=False)
                if int(r) > 0 and max(int(h), b_ts) < min(int(h) + 3600, e_ts)
            ]
            total_rows = sum(r for _, r in populated)
            if not force_sample and total_rows <= COMPRESSION_SCAN_MAX_ROWS:
                return [], "", 1
            if populated:
                baseline_hrs = [(h, r) for h, r in populated if h < w_ts]
                window_hrs = [(h, r) for h, r in populated if h + 3600 > w_ts]

                def _pick_up_to(items: list[tuple[int, int]], limit: int) -> list[tuple[int, int]]:
                    if len(items) <= limit or limit <= 0:
                        return items
                    if limit == 1:
                        return [items[-1]]
                    return [items[round(i * (len(items) - 1) / (limit - 1))] for i in range(limit)]

                # Keep both periods represented within the 16-range PK filter cap.
                max_slices = 16
                if baseline_hrs and window_hrs:
                    w_quota = min(len(window_hrs), max(1, round(max_slices * len(window_hrs) / len(populated))))
                    b_quota = min(len(baseline_hrs), max(1, max_slices - w_quota))
                    selected = sorted(
                        {*_pick_up_to(baseline_hrs, b_quota), *_pick_up_to(window_hrs, w_quota)},
                        key=lambda item: item[0],
                    )
                else:
                    selected = _pick_up_to(populated, max_slices)
                selected_rows = sum(r for _, r in selected)
                per_slice_budget = max(1, target_rows // len(selected))
                slices: list[tuple[int, int]] = []
                for idx, (h, r) in enumerate(selected):
                    lo = max(h, b_ts)
                    hi = min(h + 3600, e_ts)
                    span_s = hi - lo
                    if span_s <= 0:
                        continue
                    if r <= per_slice_budget:
                        slices.append((lo, hi))
                    else:
                        # Shrink slices proportionally inside dense hours so bursts stay below LIMIT and max_rows_to_read.
                        dur_s = max(1, int(span_s * (per_slice_budget / r)))
                        slack = span_s - dur_s
                        # Pin the latest populated hour's slice to its end so the live trailing edge stays covered.
                        offset = (
                            slack if idx == len(selected) - 1 else (((idx * 13) % 24) * slack // 24) if slack > 0 else 0
                        )
                        slices.append((lo + offset, lo + offset + dur_s))
                if slices:
                    eff_stride = max(2, math.ceil(total_rows / target_rows))
                    return slices, f" AND {_pk_range_or_expr(slices)}", eff_stride if selected_rows > 0 else 1
        eff_baseline_hours = min(baseline_hours, history_hours) if history_hours > 0 else 0.0
        est_span_factor = (window_hours + eff_baseline_hours) / window_hours if window_hours > 0 else 1.0
        total_est_rows = sum(int(r) for r in raw_hour_rows) or max(round(window_total * est_span_factor), 0)
        stride = (
            max(2, math.ceil(total_est_rows / target_rows))
            if (force_sample or total_est_rows > COMPRESSION_SCAN_MAX_ROWS)
            else 1
        )
        clause = (
            build_pk_time_sample_clause(
                b_stride=stride,
                w_stride=stride,
                baseline_start=baseline_start,
                window_start=window_start,
                window_end=now,
            )
            if stride > 1
            else ""
        )
        return [], clause, stride

    url_is_probe_ready_val: bool | None = None

    def _url_is_probe_ready() -> bool:
        nonlocal url_is_probe_ready_val
        if url_is_probe_ready_val is None:
            url_is_probe_ready_val = _has_url_is_probe(service.client, table=table)
        return url_is_probe_ready_val

    def _estimate_uncovered_window_rows(
        w_spans_val: Sequence[tuple[datetime, datetime]] | None,
    ) -> float | None:
        if not w_spans_val:
            return None
        w_ts = int(window_start.timestamp())
        e_ts = int(now.timestamp()) + (1 if now.microsecond else 0)
        spans = _uncovered_spans(w_ts, e_ts, None, exclude_spans=w_spans_val)
        uncovered_s = sum(hi - lo for lo, hi in spans)
        if uncovered_s <= 0:
            return 0.0
        raw_hours = proof.get("hours") or []
        raw_hour_rows = proof.get("hour_rows") or []
        if raw_hours and raw_hour_rows:
            total = 0.0
            for h_raw, r_raw in zip(raw_hours, raw_hour_rows, strict=False):
                h_lo = int(h_raw)
                h_hi = h_lo + 3600
                r_cnt = float(r_raw or 0)
                for s_lo, s_hi in spans:
                    ov = min(h_hi, s_hi) - max(h_lo, s_lo)
                    if ov > 0:
                        total += r_cnt * (ov / 3600.0)
            return total
        if est_window_rows is not None and e_ts > w_ts:
            return float(est_window_rows) * (uncovered_s / float(e_ts - w_ts))
        return None

    def _prepare_standalone(definition: InsightDefinition, detection: Detection) -> _QueryUnit:
        if definition.id == "payload_compression_regression":
            comp_slices, compression_sample_clause, compression_stride = _compression_sample_plan()

            def _compression_not_evaluated(
                summary: str, reason: str = "source_coverage"
            ) -> list[tuple[str, dict[str, Any]]]:
                card = build_insight_card(
                    definition.id,
                    definition.title,
                    definition.description,
                    str(definition.category),
                    "info",
                    summary,
                    [],
                ) | {"not_evaluated": {"reason": reason}}
                return [(definition.id, card)]

            def _compression_approx_note(stride: int, *, forced: bool) -> str:
                reason_text = (
                    "physical scan exceeds the bounded fact-scan budget"
                    if forced
                    else f"range exceeds {COMPRESSION_SCAN_MAX_ROWS:,} requests"
                )
                return f"Compression rates estimated from a ~1/{stride} time-block sample ({reason_text})."

            def _finish_compression(
                raw_rows: list[dict[str, Any]],
                *,
                stride: int = compression_stride,
                forced: bool = False,
            ) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
                proof_row = next((row for row in raw_rows if row.get("proof") == 1), None)
                reason = "source_coverage"
                if proof_row is None or int(proof_row["scanned"]) > COMPRESSION_SCAN_MAX_ROWS:
                    summary = "Not evaluated: complete compression coverage exceeds the bounded fact-scan budget."
                elif int(proof_row["missing_encoding"]):
                    summary = (
                        "Not evaluated: response Content-Encoding capture is missing or not verifiable for this range."
                    )
                elif int(proof_row["invalid_values"]):
                    summary = "Not evaluated: response status or size values are missing, invalid, or not verifiable."
                    reason = "value_coverage"
                elif proof_row["invalid_sampling"]:
                    summary = "Not evaluated: sampling weights or weighted totals are not finite for this range."
                    reason = "sampling"
                else:
                    minimum = float(proof_row.get("min_sample_prob") or 1.0)
                    unit_sampling: dict[str, Any] | None = None
                    sample_note = _compression_approx_note(stride, forced=forced) if stride > 1 else ""
                    if minimum < 1 or stride > 1:
                        notes: list[str] = []
                        if minimum < 1:
                            notes.append("Request counts are inverse-probability estimates from sample_prob.")
                        if sample_note:
                            notes.append(sample_note)
                        unit_sampling = {
                            "_approx": True,
                            "_approx_note": " ".join(notes),
                            "sampling": {
                                "weighted": minimum < 1,
                                "min_sample_prob": minimum,
                                **({"time_sample_stride": stride} if stride > 1 else {}),
                            },
                        }
                    rows = [
                        (row["url"], row["w_rate"], row["b_rate"], row["w_total"], row["b_total"])
                        for row in raw_rows
                        if row.get("proof") == 0
                    ]
                    card = _shape(definition, rows)
                    if sample_note:
                        card["_approx"] = True
                        card["_approx_note"] = sample_note
                    return [(definition.id, card)], unit_sampling
                return _compression_not_evaluated(summary, reason), None

            def _on_compression_error(exc: Exception) -> list[tuple[str, dict[str, Any]]]:
                if _is_row_limit_overflow(exc):
                    return _compression_not_evaluated(
                        "Not evaluated: complete compression coverage exceeds the bounded fact-scan budget."
                    )
                return [_error_card(definition, _failure_message(exc))]

            read_limit = int((query_settings or {}).get("max_rows_to_read", "0"))
            if read_limit <= 0:
                read_limit = COMPRESSION_SCAN_MAX_ROWS * 2
            effective_read_limit = min(read_limit, COMPRESSION_SCAN_MAX_ROWS * 2)
            comp_settings = {
                "max_rows_to_read": str(effective_read_limit),
                "read_overflow_mode": "throw",
                "result_overflow_mode": "throw",
            }
            initial_sql = rewrite_materialized_cf(
                compression_snapshot_sql(scope, sample_clause=compression_sample_clause, table=table),
                params,
                use_cf=use_cf,
                table=table,
            )

            def _shrink_slices(current: list[tuple[int, int]], scale: float) -> list[tuple[int, int]]:
                out: list[tuple[int, int]] = []
                last_idx = len(current) - 1
                for idx, (lo, hi) in enumerate(current):
                    span_s = hi - lo
                    if span_s <= 1:
                        out.append((lo, hi))
                        continue
                    new_dur = max(1, min(span_s - 1, int(span_s * scale)))
                    if idx == last_idx:
                        out.append((hi - new_dur, hi))
                    else:
                        mid = (lo + hi) // 2
                        new_lo = max(lo, mid - new_dur // 2)
                        out.append((new_lo, min(hi, new_lo + new_dur)))
                return out

            def _explain_estimate_rows(est_sql: str) -> int | None:
                try:
                    est_rows = trace.run(
                        "compression_estimate",
                        lambda: _exec(f"/* insight:compression_estimate */ EXPLAIN ESTIMATE {est_sql}", params),
                        source="fact",
                    )
                except ClickHouseError as exc:
                    logger.warning("compression EXPLAIN ESTIMATE unavailable for %s: %s", service.service_id, exc)
                    return None
                if not est_rows or not any("rows" in r for r in est_rows):
                    return None
                return sum(int(r.get("rows") or 0) for r in est_rows)

            def _run_compression() -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
                # Visible hour_rows omit pending batches and publication-fence scans; size slices from MergeTree estimates.
                pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
                hbp_est = 0
                hbp_match = re.search(r"batch_id\s+IN\s*\((SELECT\b.*)\)\s*$", batch_fence)
                if hbp_match and "high_scale_batch_publications" in batch_fence:
                    hbp_est_opt = _explain_estimate_rows(hbp_match.group(1))
                    if hbp_est_opt is not None:
                        hbp_est = hbp_est_opt
                        if hbp_est >= effective_read_limit:
                            return (
                                _compression_not_evaluated(
                                    "Not evaluated: complete compression coverage exceeds the bounded fact-scan budget."
                                ),
                                None,
                            )
                safe_total_limit = max(1, int(effective_read_limit * 0.85))
                safe_rf_limit = max(0, safe_total_limit - hbp_est)
                target_rf_rows = max(1, min(int(COMPRESSION_SCAN_MAX_ROWS * 0.4), int(safe_rf_limit * 0.6)))
                cur_slices = list(comp_slices)
                cur_clause = compression_sample_clause
                cur_stride = compression_stride
                cur_forced = False
                rf_est: int | None = None
                for attempt in range(5):
                    rf_est = _explain_estimate_rows(
                        f"SELECT 1 FROM {table} PREWHERE {pk_scope} "
                        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
                        f"AND event_timestamp < {{window_end:DateTime64(3)}}{cur_clause}"
                    )
                    if rf_est is None or rf_est + hbp_est <= safe_total_limit or attempt == 4:
                        break
                    if cur_stride <= 1:
                        cur_slices, cur_clause, cur_stride = _compression_sample_plan(force_sample=True)
                        cur_forced = True
                        continue
                    scale = min(0.75, target_rf_rows / rf_est)
                    if cur_slices:
                        if all(hi - lo <= 1 for lo, hi in cur_slices):
                            break
                        prev_span = sum(hi - lo for lo, hi in cur_slices)
                        cur_slices = _shrink_slices(cur_slices, scale)
                        new_span = sum(hi - lo for lo, hi in cur_slices)
                        cur_clause = f" AND {_pk_range_or_expr(cur_slices)}"
                        if new_span > 0 and prev_span > new_span:
                            cur_stride = max(cur_stride + 1, math.ceil(cur_stride * (prev_span / new_span)))
                    else:
                        next_stride = max(cur_stride + 1, math.ceil(cur_stride / max(scale, 0.1)))
                        next_clause = build_pk_time_sample_clause(
                            b_stride=next_stride,
                            w_stride=next_stride,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            window_end=now,
                        )
                        if next_clause == cur_clause:
                            break
                        cur_stride = next_stride
                        cur_clause = next_clause
                if rf_est is not None and rf_est + hbp_est >= effective_read_limit:
                    return (
                        _compression_not_evaluated(
                            "Not evaluated: complete compression coverage exceeds the bounded fact-scan budget."
                        ),
                        None,
                    )
                final_sql = rewrite_materialized_cf(
                    compression_snapshot_sql(scope, sample_clause=cur_clause, table=table),
                    params,
                    use_cf=use_cf,
                    table=table,
                )
                try:
                    raw_rows = trace.run(
                        "compression_snapshot",
                        lambda: _exec(final_sql, params, comp_settings),
                        source="fact",
                    )
                except Exception as exc:
                    return _on_compression_error(exc), None
                return _finish_compression(raw_rows, stride=cur_stride, forced=cur_forced)

            return _QueryUnit(
                key="compression_snapshot",
                sql=initial_sql,
                query_params=params,
                source="fact",
                finish=lambda raw_rows: _finish_compression(raw_rows)[0],
                finish_with_meta=_finish_compression,
                run_fn_with_meta=_run_compression if is_real_ch else None,
                on_error=_on_compression_error,
                settings=comp_settings,
            )
        shape = ROLLUP_DETECTIONS.get(definition.id)
        b_spans = rollup_multi_spans.get(shape, []) if shape else []
        w_spans = window_rollup_multi_spans.get(shape, []) if shape else []
        span = (b_spans[0][0], b_spans[-1][1]) if b_spans else None
        w_span = (w_spans[0][0], w_spans[-1][1]) if w_spans else None

        if w_spans and (filter_clause or detection.window_only or _WINDOW_AVG.search(detection.sql)):
            w_spans = []
            w_span = None

        query_params = params
        source: Literal["fact", "mixed"] = "fact"
        probe_col_ready = _url_is_probe_ready() if definition.id in ("low_and_slow", "new_probe_urls") else False
        standalone_partial_sub_s: int | None = None
        window_span_s = int(now.timestamp()) - int(window_start.timestamp())
        b_settled: Sequence[tuple[int, int]] | None = None
        b_unsettled: Sequence[tuple[int, int]] | None = None
        w_settled: Sequence[tuple[int, int]] | None = None
        w_unsettled: Sequence[tuple[int, int]] | None = None
        uncovered_w_rows: float | None = None
        unsampled_real_ch = False
        eff_row_stride = 1
        is_row_sample_exact = False

        fusion_spec: dict[str, Any] | None = None

        if shape and (b_spans or w_spans):
            row_sampled_rollup_ids = {
                "error_spikes",
                "new_probe_urls",
                "referer_monoculture",
                "ua_monoculture",
                "waf_signal_spikes",
            }
            b_settled, b_unsettled = _split_settled_for_spans(b_spans, settled_verified)
            w_settled, w_unsettled = _split_settled_for_spans(w_spans, settled_verified)
            uncovered_w_rows = _estimate_uncovered_window_rows(w_spans)
            sql = rollup_base_sql(
                detection,
                definition.id,
                shape,
                row_sample_stride=row_sample_stride if definition.id in row_sampled_rollup_ids else 1,
                window_start=window_start,
                window_end=now,
                table=table,
                has_url_is_probe=probe_col_ready,
                rollup_span=span,
                rollup_spans=b_spans if len(b_spans) > 1 else None,
                window_rollup_span=w_span,
                window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                settled_hours=b_settled,
                unsettled_spans=b_unsettled,
                window_settled_hours=w_settled,
                window_unsettled_spans=w_unsettled,
                uncovered_window_rows=uncovered_w_rows,
            )
            query_params = {**params}
            if span:
                query_params.update({"rollup_start": span[0], "rollup_end": span[1]})
            if w_span:
                query_params.update({"w_rollup_start": w_span[0], "w_rollup_end": w_span[1]})
            source = "mixed"
        else:
            unsampled_real_ch = (
                is_real_ch and not os.getenv("PYTEST_CURRENT_TEST") and bool(history) and not sampling_meta
            )
            row_sampled_ids = {
                "impossible_distance",
                "shield_path_degradation",
                "crawler_disparity",
                "low_and_slow",
                "error_spikes",
                "new_probe_urls",
                "origin_ip_failure",
                "stale_browser_version",
                "orphaned_deep_crawl",
            }
            if definition.id == "orphaned_deep_crawl" and "referer" in captured:
                # Every row in window+baseline has capture_v1 referer bit set; skip eager custom_fields map read.
                detection = replace(
                    detection,
                    row_filter=(
                        "startsWith(url, '/') AND countSubstrings(url, '/') >= 3 AND position(url, '.') = 0 "
                        "AND ((referer = '' AND bitAnd(capture_v1, 32768) != 0) OR referer = '-')"
                    ),
                )
            eff_row_stride = row_sample_stride if definition.id in row_sampled_ids else 1
            if definition.id in ("low_and_slow", "orphaned_deep_crawl") and eff_row_stride > 1:
                standalone_partial_sub_s = trailing_subwindow_seconds(window_span_s, est_window_rows, min_seconds=1200)
            is_row_sample_exact = (
                est_window_rows is not None
                and row_sample_stride == 1
                and window_hours <= 24.0
                and definition.id in row_sampled_ids
            )
            shield_edge_only = False
            if definition.id == "shield_path_degradation" and is_real_ch and not skip_shield_path:
                shield_probe_sql = shield_has_rows_sql(
                    use_cf=use_cf,
                    params=query_params,
                    baseline_hours=baseline_hours,
                    window_hours=window_hours,
                    baseline_start=baseline_start,
                    window_start=window_start,
                    window_end=now,
                    row_sample_stride=eff_row_stride,
                    row_sample_exact=is_row_sample_exact,
                    table=table,
                    baseline_sample_plan=baseline_sample_plan,
                )
                probe_rows = trace.run(
                    "shield_has_rows",
                    lambda: _exec(shield_probe_sql, query_params),
                    source="fact",
                )
                shield_edge_only = int((probe_rows[0] if probe_rows else {}).get("has_shield") or 0) == 0
            sbv_defer_ips = definition.id == "stale_browser_version" and is_real_ch
            if definition.id in ("fastly_error_spike", "residential_fingerprint_dispersion"):
                fusion_spec = {
                    "pair": ("fastly_error_spike", "residential_fingerprint_dispersion"),
                    "key": ("fe_rfd", table, use_cf, filter_clause, not unsampled_real_ch, unsampled_real_ch),
                    "kwargs": {
                        "use_cf": use_cf,
                        "filter_clause": filter_clause,
                        "weight_counts": not unsampled_real_ch,
                        "constant_sample_weight": unsampled_real_ch,
                        "table": table,
                    },
                }
            elif (
                (definition.id == "stale_browser_version" and sbv_defer_ips)
                or (definition.id == "shield_path_degradation" and shield_edge_only)
                or definition.id == "origin_ip_failure"
            ):
                fusion_spec = {
                    "pair": ("stale_browser_version", "shield_path_degradation"),
                    "optional": ("origin_ip_failure",),
                    "key": (
                        "sbv_sp",
                        table,
                        use_cf,
                        filter_clause,
                        not unsampled_real_ch,
                        unsampled_real_ch,
                        baseline_hours,
                        window_hours,
                        baseline_start,
                        window_start,
                        now,
                        eff_row_stride,
                        is_row_sample_exact,
                        baseline_sample_plan,
                    ),
                    "kwargs": {
                        "use_cf": use_cf,
                        "filter_clause": filter_clause,
                        "baseline_hours": baseline_hours,
                        "window_hours": window_hours,
                        "baseline_start": baseline_start,
                        "window_start": window_start,
                        "window_end": now,
                        "weight_counts": not unsampled_real_ch,
                        "constant_sample_weight": unsampled_real_ch,
                        "row_sample_stride": eff_row_stride,
                        "row_sample_exact": is_row_sample_exact,
                        "table": table,
                        "baseline_sample_plan": baseline_sample_plan,
                    },
                }
            sql = _base_sql(
                detection,
                definition.id,
                baseline_hours=baseline_hours,
                window_hours=window_hours,
                baseline_start=baseline_start,
                window_start=window_start,
                window_end=now,
                weight_counts=(not unsampled_real_ch),
                constant_sample_weight=unsampled_real_ch,
                row_sample_stride=eff_row_stride,
                row_sample_exact=is_row_sample_exact,
                table=table,
                has_url_is_probe=probe_col_ready,
                baseline_sample_plan=baseline_sample_plan,
                est_window_rows=est_window_rows,
                edge_only=shield_edge_only,
                include_ips=not sbv_defer_ips,
            )
        if filter_clause:
            sql = sql.replace(
                "AND event_timestamp < {window_end:DateTime64(3)}",
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND ({filter_clause})",
            )
        sql = rewrite_materialized_cf(sql, query_params, use_cf=use_cf, table=table)

        def _finish(raw_rows: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
            try:
                return [(definition.id, _shape(definition, [tuple(row.values()) for row in raw_rows]))]
            except Exception as exc:
                return [_error_card(definition, _failure_message(exc))]

        def _apply_filter(raw_sql: str) -> str:
            if not filter_clause:
                return raw_sql
            return raw_sql.replace(
                "AND event_timestamp < {window_end:DateTime64(3)}",
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND ({filter_clause})",
            )

        def _url_in_sql(urls: list[str], prefix: str, out_params: dict[str, Any]) -> str:
            if len(urls) <= 256:
                lit = f"({', '.join(clickhouse_string_literal(u) for u in urls)})"
                if len(lit.encode("utf-8")) <= 16_384:
                    return lit
            return _candidate_in_clause("__URL__", urls, prefix, out_params).removeprefix("__URL__ IN ")

        if definition.id == "new_probe_urls" and source in ("fact", "mixed"):
            if source == "mixed" and shape and w_spans:
                probe_win_sql = rewrite_materialized_cf(
                    new_probe_urls_mixed_window_sql(
                        detection,
                        shape,
                        row_sample_stride=row_sample_stride,
                        window_start=window_start,
                        window_end=now,
                        table=table,
                        has_url_is_probe=probe_col_ready,
                        window_rollup_span=w_span,
                        window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                        window_settled_hours=w_settled,
                        window_unsettled_spans=w_unsettled,
                        uncovered_window_rows=uncovered_w_rows,
                    ),
                    query_params,
                    use_cf=use_cf,
                    table=table,
                )
            else:
                probe_win_sql = rewrite_materialized_cf(
                    _apply_filter(
                        new_probe_urls_window_sql(
                            window_start=window_start,
                            window_end=now,
                            row_sample_stride=row_sample_stride,
                            table=table,
                            has_url_is_probe=probe_col_ready,
                        )
                    ),
                    query_params,
                    use_cf=use_cf,
                    table=table,
                )

            def _run_new_probe_urls() -> list[tuple[str, dict[str, Any]]]:
                try:
                    win_rows = trace.run(
                        "new_probe_urls_window",
                        lambda: _exec(probe_win_sql, query_params),
                        source="mixed" if (source == "mixed" and w_spans) else "fact",
                    )
                    cand_urls = sorted({str(r.get("url") or "") for r in win_rows if r.get("url")})
                    if not cand_urls:
                        return _finish([])
                    prior_params: dict[str, Any] = {}
                    cand_in_sql = _url_in_sql(cand_urls, "cand_probe_url", prior_params)
                    prior_merged = {**query_params, **prior_params}
                    prior_sql = rewrite_materialized_cf(
                        _apply_filter(
                            new_probe_urls_prior_sql(
                                cand_in_sql,
                                table=table,
                                has_url_is_probe=probe_col_ready,
                            )
                        ),
                        prior_merged,
                        use_cf=use_cf,
                        table=table,
                    )
                    prior_rows = trace.run(
                        "new_probe_urls_prior",
                        lambda: _exec(prior_sql, prior_merged),
                        source="fact",
                    )
                    seen_urls = {str(r.get("url") or "") for r in prior_rows if r.get("url")}
                    new_urls = [u for u in cand_urls if u not in seen_urls]
                    if not new_urls:
                        return _finish([])
                    base_params: dict[str, Any] = {}
                    new_in_sql = _url_in_sql(new_urls, "new_probe_url", base_params)
                    base_sql = re.sub(
                        r"probe_w_urls AS \(.*?\),\s*base AS \(",
                        "base AS (",
                        sql,
                        count=1,
                        flags=re.DOTALL,
                    ).replace("url IN (SELECT url FROM probe_w_urls)", f"url IN {new_in_sql}")
                    base_merged = {**query_params, **base_params}
                    raw_rows = trace.run(definition.id, lambda: _exec(base_sql, base_merged), source=source)
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))]
                return _finish(raw_rows)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn=_run_new_probe_urls,
            )

        if definition.id == "error_spikes" and source in ("fact", "mixed"):
            if source == "mixed" and shape and w_spans:
                err_win_sql = rewrite_materialized_cf(
                    error_spikes_mixed_window_sql(
                        shape,
                        row_sample_stride=row_sample_stride,
                        window_start=window_start,
                        window_end=now,
                        table=table,
                        window_rollup_span=w_span,
                        window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                        window_settled_hours=w_settled,
                        window_unsettled_spans=w_unsettled,
                        uncovered_window_rows=uncovered_w_rows,
                    ),
                    query_params,
                    use_cf=use_cf,
                    table=table,
                )
            else:
                err_win_sql = rewrite_materialized_cf(
                    _apply_filter(
                        error_spikes_window_sql(
                            window_hours=0.0 if source == "mixed" else window_hours,
                            window_start=window_start,
                            window_end=now,
                            row_sample_stride=row_sample_stride,
                            row_sample_exact=True if source == "mixed" else is_row_sample_exact,
                            table=table,
                        )
                    ),
                    query_params,
                    use_cf=use_cf,
                    table=table,
                )

            def _run_error_spikes() -> list[tuple[str, dict[str, Any]]]:
                try:
                    win_rows = trace.run(
                        "error_spikes_window",
                        lambda: _exec(err_win_sql, query_params),
                        source="mixed" if (source == "mixed" and w_spans) else "fact",
                    )
                    err_urls = sorted({str(r["url"]) for r in win_rows if r.get("url") is not None})
                    if not err_urls:
                        return _finish([])
                    if _json_array_wire_bytes(err_urls) > _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES:
                        raw_rows = trace.run(definition.id, lambda: _exec(sql, query_params), source=source)
                        return _finish(raw_rows)
                    qual_params: dict[str, Any] = {}
                    err_in_sql = _url_in_sql(err_urls, "err_spike_url", qual_params)
                    qual_merged = {**query_params, **qual_params}
                    if source == "mixed" and shape:
                        err_qual_sql = rewrite_materialized_cf(
                            error_spikes_mixed_window_qual_sql(
                                shape,
                                err_in_sql,
                                row_sample_stride=row_sample_stride,
                                window_start=window_start,
                                window_end=now,
                                filter_clause=filter_clause,
                                table=table,
                                window_rollup_span=w_span,
                                window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                                window_settled_hours=w_settled,
                                window_unsettled_spans=w_unsettled,
                                uncovered_window_rows=uncovered_w_rows,
                            ),
                            qual_merged,
                            use_cf=use_cf,
                            table=table,
                        )
                    else:
                        err_qual_sql = rewrite_materialized_cf(
                            error_spikes_window_qual_sql(
                                err_in_sql,
                                window_hours=window_hours,
                                window_start=window_start,
                                window_end=now,
                                row_sample_stride=eff_row_stride,
                                row_sample_exact=is_row_sample_exact,
                                filter_clause=filter_clause,
                                table=table,
                            ),
                            qual_merged,
                            use_cf=use_cf,
                            table=table,
                        )
                    qual_rows = trace.run(
                        "error_spikes_window_qual",
                        lambda: _exec(err_qual_sql, qual_merged),
                        source="mixed" if (source == "mixed" and w_spans) else "fact",
                    )
                    qual_urls = sorted({str(r["url"]) for r in qual_rows if r.get("url") is not None})
                    if not qual_urls:
                        return _finish([])
                    base_params: dict[str, Any] = {}
                    qual_in_sql = _url_in_sql(qual_urls, "err_spike_url", base_params)
                    base_merged = {**query_params, **base_params}
                    if source == "fact":
                        base_sql = apply_error_spikes_urls(sql, qual_in_sql, len(qual_urls))
                    elif shape:
                        base_sql = rewrite_materialized_cf(
                            _apply_filter(
                                rollup_base_sql(
                                    detection,
                                    definition.id,
                                    shape,
                                    row_sample_stride=row_sample_stride,
                                    window_start=window_start,
                                    window_end=now,
                                    table=table,
                                    has_url_is_probe=probe_col_ready,
                                    rollup_span=span,
                                    rollup_spans=b_spans if len(b_spans) > 1 else None,
                                    window_rollup_span=w_span,
                                    window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                                    settled_hours=b_settled,
                                    unsettled_spans=b_unsettled,
                                    window_settled_hours=w_settled,
                                    window_unsettled_spans=w_unsettled,
                                    uncovered_window_rows=uncovered_w_rows,
                                    url_in_sql=qual_in_sql,
                                )
                            ),
                            base_merged,
                            use_cf=use_cf,
                            table=table,
                        )
                    else:
                        base_sql = sql
                    raw_rows = trace.run(definition.id, lambda: _exec(base_sql, base_merged), source=source)
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))]
                return _finish(raw_rows)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn=_run_error_spikes,
            )

        if definition.id == "orphaned_deep_crawl" and source == "fact":
            od_win_sql = rewrite_materialized_cf(
                orphaned_deep_crawl_window_sql(
                    detection,
                    window_start=window_start,
                    window_end=now,
                    weight_counts=(not unsampled_real_ch),
                    constant_sample_weight=unsampled_real_ch,
                    row_sample_stride=eff_row_stride,
                    est_window_rows=est_window_rows,
                    filter_clause=filter_clause,
                    table=table,
                ),
                query_params,
                use_cf=use_cf,
                table=table,
            )
            od_weighted = not unsampled_real_ch

            def _run_orphaned_deep_crawl() -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
                try:
                    win_rows = trace.run(
                        "orphaned_deep_crawl_window",
                        lambda: _exec(od_win_sql, query_params),
                        source="fact",
                    )
                    qual_ips = sorted({str(r["ip"]) for r in win_rows if r.get("ip") is not None})
                    if not qual_ips:
                        return _finish([]), None
                    ip_params: dict[str, Any] = {}
                    ip_in_sql = _ip_candidate_in_clause(qual_ips, "cand_od_ip", ip_params, is_v2=is_v2)
                    base_merged = {**query_params, **ip_params}
                    od_base_sql = rewrite_materialized_cf(
                        orphaned_deep_crawl_baseline_sql(
                            detection,
                            ip_in_sql,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            weight_counts=od_weighted,
                            constant_sample_weight=unsampled_real_ch,
                            baseline_sample_plan=baseline_sample_plan,
                            filter_clause=filter_clause,
                            table=table,
                        ),
                        base_merged,
                        use_cf=use_cf,
                        table=table,
                    )
                    base_rows = trace.run(
                        definition.id,
                        lambda: _exec(od_base_sql, base_merged),
                        source="fact",
                    )
                    base_by_ip = {
                        str(r["ip"]): float(r.get("b_reqs") or 0) for r in base_rows if r.get("ip") is not None
                    }
                    raw_rows: list[dict[str, Any]] = []
                    for r in win_rows:
                        ip_val = str(r["ip"]) if r.get("ip") is not None else ""
                        w_reqs = float(r.get("w_reqs") or 0)
                        w_distinct = int(r.get("w_distinct_urls") or 0)
                        b_reqs = base_by_ip.get(ip_val, 0.0)
                        raw_rows.append(
                            {
                                "label": ip_val,
                                "w_reqs": w_reqs if od_weighted else int(round(w_reqs)),
                                "w_distinct_urls": w_distinct,
                                "b_reqs": b_reqs if od_weighted else int(round(b_reqs)),
                                "requests_per_url": w_reqs * 1.0 / max(float(w_distinct), 1.0),
                                "surge_ratio": w_reqs
                                * 1.0
                                / max(b_reqs / max(baseline_hours, 1.0) * window_hours, 1.0),
                            }
                        )
                    raw_rows.sort(key=lambda r: float(r["w_reqs"]), reverse=True)
                    raw_rows = raw_rows[:15]
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))], None
                return _apply_partial_window(_finish(raw_rows), standalone_partial_sub_s, window_span_s)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn_with_meta=_run_orphaned_deep_crawl,
            )

        if definition.id == "ddos_detection_events" and not (shape and span):
            buckets_sql = rewrite_materialized_cf(
                _apply_filter(ddos_detection_events_buckets_sql(table=table)),
                query_params,
                use_cf=use_cf,
                table=table,
            )

            def _run_ddos() -> list[tuple[str, dict[str, Any]]]:
                try:
                    bucket_rows = trace.run(
                        "ddos_detection_events_buckets",
                        lambda: _exec(buckets_sql, query_params),
                        source="fact",
                    )
                    if not bucket_rows:
                        return _finish([])
                    epochs = sorted(
                        {int(str(r["bucket_epoch"])) for r in bucket_rows if r.get("bucket_epoch") is not None}
                    )
                    if not epochs:
                        return _finish([])
                    spans: list[tuple[int, int]] = []
                    for ep in epochs:
                        if spans and ep <= spans[-1][1]:
                            spans[-1] = (spans[-1][0], max(spans[-1][1], ep + 300))
                        else:
                            spans.append((ep, ep + 300))
                    count_sql = (
                        sql.replace(
                            "AND event_timestamp < {window_end:DateTime64(3)}",
                            f"AND event_timestamp < {{window_end:DateTime64(3)}} AND {_pk_range_or_expr(spans)}",
                            1,
                        )
                        if len(spans) <= 64
                        else sql
                    )
                    raw_rows = trace.run(definition.id, lambda: _exec(count_sql, query_params), source=source)
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))]
                return _finish(raw_rows)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn=_run_ddos,
            )

        if definition.id == "low_and_slow" and not (shape and span) and is_v2 and probe_col_ready:
            ls_cand_sql = rewrite_materialized_cf(
                _apply_filter(
                    low_and_slow_candidates_sql(
                        row_sample_stride=row_sample_stride,
                        weight_counts=(not unsampled_real_ch),
                        constant_sample_weight=unsampled_real_ch,
                        table=table,
                        has_url_is_probe=probe_col_ready,
                        window_start=window_start,
                        window_end=now,
                        est_window_rows=est_window_rows,
                    )
                ),
                query_params,
                use_cf=use_cf,
                table=table,
            )

            def _run_low_and_slow() -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
                used_partial = standalone_partial_sub_s is not None
                try:
                    cand_rows = trace.run(
                        "low_and_slow_candidates",
                        lambda: _exec(ls_cand_sql, query_params),
                        source="fact",
                    )
                    if not cand_rows:
                        return _apply_partial_window(
                            _finish([]), standalone_partial_sub_s if used_partial else None, window_span_s
                        )
                    if len(cand_rows) > _LOW_AND_SLOW_CANDIDATE_LIMIT:
                        raw_rows = trace.run(definition.id, lambda: _exec(sql, query_params), source=source)
                    else:
                        cand_ips = sorted({str(r.get("ip") or "") for r in cand_rows if r.get("ip")})
                        if not cand_ips:
                            return _apply_partial_window(
                                _finish([]), standalone_partial_sub_s if used_partial else None, window_span_s
                            )
                        ip_params: dict[str, Any] = {}
                        ip_in_sql = low_and_slow_ip_in_clause(cand_ips, "cand_ls_ip", ip_params, is_v2=is_v2)
                        phase2_params = {**query_params, **ip_params}
                        phase2_sql = rewrite_materialized_cf(
                            _apply_filter(
                                low_and_slow_sql(
                                    ip_in_sql,
                                    row_sample_stride=row_sample_stride,
                                    weight_counts=(not unsampled_real_ch),
                                    constant_sample_weight=unsampled_real_ch,
                                    table=table,
                                    has_url_is_probe=probe_col_ready,
                                    window_start=window_start,
                                    window_end=now,
                                    est_window_rows=est_window_rows,
                                )
                            ),
                            phase2_params,
                            use_cf=use_cf,
                            table=table,
                        )
                        raw_rows = trace.run(definition.id, lambda: _exec(phase2_sql, phase2_params), source=source)
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))], None
                cards = _finish(raw_rows)
                return _apply_partial_window(cards, standalone_partial_sub_s if used_partial else None, window_span_s)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn_with_meta=_run_low_and_slow,
            )

        if definition.id == "crawler_disparity" and not (shape and span):
            cand_sql = rewrite_materialized_cf(
                _apply_filter(
                    crawler_disparity_candidates_sql(
                        window_hours=window_hours,
                        window_start=window_start,
                        window_end=now,
                        weight_counts=(not unsampled_real_ch),
                        constant_sample_weight=unsampled_real_ch,
                        row_sample_stride=row_sample_stride,
                        row_sample_exact=is_row_sample_exact,
                        table=table,
                    )
                ),
                query_params,
                use_cf=use_cf,
                table=table,
            )
            site_total_sql = rewrite_materialized_cf(
                _apply_filter(
                    crawler_disparity_site_total_sql(
                        window_hours=window_hours,
                        window_start=window_start,
                        window_end=now,
                        row_sample_stride=row_sample_stride,
                        row_sample_exact=is_row_sample_exact,
                        table=table,
                        baseline_sample_plan=baseline_sample_plan,
                    )
                ),
                query_params,
                use_cf=use_cf,
                table=table,
            )

            def _arr_sql(values: list[str], prefix: str, out_params: dict[str, Any]) -> str:
                if len(values) <= 64:
                    return f"[{', '.join(clickhouse_string_literal(v) for v in values)}]"
                return _candidate_in_clause("__ARR__", values, prefix, out_params).removeprefix("__ARR__ IN ")

            def _run_crawler() -> list[tuple[str, dict[str, Any]]]:
                try:
                    cand_rows = _take_prefetched_or_run(
                        "crawler_disparity_candidates",
                        lambda: _exec(cand_sql, query_params),
                        source="fact",
                    )
                    cand_stems = sorted({str(r.get("bot_stem") or "") for r in cand_rows if r.get("bot_stem")})
                    if not cand_stems:
                        return _finish([])
                    bot_params: dict[str, Any] = {}
                    if len(cand_stems) <= 64:
                        bot_in_sql = f"bot_stem IN ({', '.join(clickhouse_string_literal(s) for s in cand_stems)})"
                    else:
                        bot_in_sql = _candidate_in_clause("bot_stem", cand_stems, "cand_bot", bot_params)
                    bots_merged = {**query_params, **bot_params}
                    bots_sql = rewrite_materialized_cf(
                        _apply_filter(
                            crawler_disparity_bots_sql(
                                bot_in_sql,
                                baseline_hours=baseline_hours,
                                window_hours=window_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                window_end=now,
                                weight_counts=(not unsampled_real_ch),
                                constant_sample_weight=unsampled_real_ch,
                                row_sample_stride=row_sample_stride,
                                row_sample_exact=is_row_sample_exact,
                                table=table,
                                baseline_sample_plan=baseline_sample_plan,
                            )
                        ),
                        bots_merged,
                        use_cf=use_cf,
                        table=table,
                    )
                    bot_rows = trace.run(
                        "crawler_disparity_bots",
                        lambda: _exec(bots_sql, bots_merged),
                        source="fact",
                    )
                    if not bot_rows:
                        return _finish([])

                    def _ref_args(
                        target_bots: list[dict[str, Any]],
                        prefix: str,
                        out_params: dict[str, Any],
                    ) -> dict[str, Any]:
                        ordered_bots = [str(r.get("bot_stem") or "") for r in target_bots]
                        ordered_cons = [re.sub(r"[aeiou]", "", s) for s in ordered_bots]
                        ordered_doms = [str(r.get("ua_dom") or "") for r in target_bots]
                        doms_non_empty = sorted({d for d in ordered_doms if d})
                        cons_ge3 = sorted({c for c in ordered_cons if len(c) >= 3})
                        bots_ge3 = sorted({s for s in ordered_bots if len(s) >= 3})
                        max_len_k = "max_bot_len" if prefix == "cand_ref" else f"{prefix}_max_len"
                        concat_k = "concat_bots" if prefix == "cand_ref" else f"{prefix}_concat"
                        if bots_ge3:
                            out_params[max_len_k] = max(len(s.encode("utf-8")) for s in bots_ge3)
                            out_params[concat_k] = "\x00".join(bots_ge3)
                        return {
                            "cand_bots_arr": _arr_sql(ordered_bots, f"{prefix}_bot", out_params),
                            "cand_cons_arr": _arr_sql(ordered_cons, f"{prefix}_cons", out_params),
                            "cand_doms_arr": _arr_sql(ordered_doms, f"{prefix}_dom", out_params),
                            "cand_doms_non_empty_arr": (
                                _arr_sql(doms_non_empty, f"{prefix}_dom_ne", out_params) if doms_non_empty else None
                            ),
                            "cand_cons_ge3_arr": (
                                _arr_sql(cons_ge3, f"{prefix}_cons3", out_params) if cons_ge3 else None
                            ),
                            "cand_bots_ge3_arr": (
                                _arr_sql(bots_ge3, f"{prefix}_bot3", out_params) if bots_ge3 else None
                            ),
                            "cand_bots_ge3_max_len_sql": f"{{{max_len_k}:UInt32}}" if bots_ge3 else None,
                            "cand_bots_ge3_concat_sql": f"{{{concat_k}:String}}" if bots_ge3 else None,
                        }

                    def _run_referral_phase(
                        target_bots: list[dict[str, Any]],
                        prefix: str,
                        phase: Literal["window", "baseline"],
                        trace_key: str,
                    ) -> list[dict[str, Any]]:
                        ref_params: dict[str, Any] = {}
                        ref_args = _ref_args(target_bots, prefix, ref_params)
                        ref_base_params = {**query_params, **ref_params}
                        matches_sql = rewrite_materialized_cf(
                            crawler_disparity_referral_matches_sql(
                                **ref_args,
                                baseline_hours=baseline_hours,
                                window_hours=window_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                window_end=now,
                                row_sample_stride=row_sample_stride,
                                row_sample_exact=is_row_sample_exact,
                                table=table,
                                baseline_sample_plan=baseline_sample_plan,
                                phase=phase,
                                filter_clause=filter_clause,
                                limit=_CRAWLER_REF_MATCH_LIMIT + 1,
                            ),
                            ref_base_params,
                            use_cf=use_cf,
                            table=table,
                        )
                        match_rows = trace.run(
                            f"{trace_key}_matches",
                            lambda: _exec(matches_sql, ref_base_params),
                            source="fact",
                        )
                        match_refs = sorted(
                            {str(r["val"]) for r in match_rows if r.get("_k") == "ref" and r.get("val") is not None}
                        )
                        match_uas = sorted(
                            {str(r["val"]) for r in match_rows if r.get("_k") == "ua" and r.get("val") is not None}
                        )
                        if not match_refs and not match_uas:
                            return []
                        overflow = (
                            len(match_refs) > _CRAWLER_REF_MATCH_LIMIT
                            or len(match_uas) > _CRAWLER_REF_MATCH_LIMIT
                            or (_json_array_wire_bytes(match_refs) + _json_array_wire_bytes(match_uas))
                            > _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
                        )
                        match_params: dict[str, Any] = {}
                        if overflow:
                            match_refs_sql = None
                            match_uas_sql = None
                        else:
                            match_refs_sql = (
                                _url_in_sql(match_refs, f"{prefix}_mref", match_params) if match_refs else None
                            )
                            match_uas_sql = _url_in_sql(match_uas, f"{prefix}_mua", match_params) if match_uas else None
                        ref_merged = {**ref_base_params, **match_params}
                        refs_sql = rewrite_materialized_cf(
                            crawler_disparity_referrals_sql(
                                **ref_args,
                                baseline_hours=baseline_hours,
                                window_hours=window_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                window_end=now,
                                row_sample_stride=row_sample_stride,
                                row_sample_exact=is_row_sample_exact,
                                table=table,
                                baseline_sample_plan=baseline_sample_plan,
                                phase=phase,
                                match_refs_sql=match_refs_sql,
                                match_uas_sql=match_uas_sql,
                                filter_clause=filter_clause,
                            ),
                            ref_merged,
                            use_cf=use_cf,
                            table=table,
                        )
                        return trace.run(
                            trace_key,
                            lambda: _exec(refs_sql, ref_merged),
                            source="fact",
                        )

                    w_ref_rows = _run_referral_phase(bot_rows, "cand_ref", "window", "crawler_disparity_referrals")
                    w_ref_by_bot = {str(r.get("bot_stem") or ""): int(r.get("w_referrals") or 0) for r in w_ref_rows}
                    candidates_top: list[tuple[dict[str, Any], dict[str, Any]]] = []
                    for bot_row in bot_rows:
                        stem = str(bot_row.get("bot_stem") or "")
                        w_crawls = float(bot_row.get("w_crawls") or 0)
                        if w_crawls < 50:
                            continue
                        b_crawls = float(bot_row.get("b_crawls") or 0)
                        w_bytes = float(bot_row.get("w_bytes") or 0)
                        b_bytes = float(bot_row.get("b_bytes") or 0)
                        w_refs = w_ref_by_bot.get(stem, 0)
                        crawls_per_ref = w_crawls / max(w_refs, 1)
                        bytes_per_ref = w_bytes / max(w_refs, 1)
                        if w_refs == 0 or crawls_per_ref >= 100.0 or bytes_per_ref >= 1048576.0:
                            candidates_top.append(
                                (
                                    bot_row,
                                    {
                                        "label": bot_row.get("raw_tok") or "",
                                        "w_crawls": w_crawls,
                                        "w_referrals": w_refs,
                                        "w_bytes": w_bytes,
                                        "crawls_per_referral": crawls_per_ref,
                                        "baseline_crawls_per_referral": b_crawls,
                                        "bytes_per_referral": bytes_per_ref,
                                        "baseline_bytes_per_referral": b_bytes,
                                        "bandwidth_share_pct": 0.0,
                                    },
                                )
                            )
                    candidates_top.sort(
                        key=lambda pair: (
                            float(pair[1]["crawls_per_referral"]),
                            float(pair[1]["w_bytes"]),
                        ),
                        reverse=True,
                    )
                    candidates_top = candidates_top[:10]
                    raw_rows: list[dict[str, Any]] = []
                    if candidates_top:
                        b_ref_by_bot: dict[str, int] = {}
                        if baseline_hours > 0:
                            top_bots = [bot_row for bot_row, _ in candidates_top]
                            b_ref_rows = _run_referral_phase(
                                top_bots, "cand_ref_b", "baseline", "crawler_disparity_referrals_baseline"
                            )
                            b_ref_by_bot = {
                                str(r.get("bot_stem") or ""): int(r.get("b_referrals") or 0) for r in b_ref_rows
                            }
                        total_rows = trace.run(
                            "crawler_disparity_site_totals",
                            lambda: _exec(site_total_sql, query_params),
                            source="fact",
                        )
                        site_resp_total = max(int((total_rows[0].get("site_resp_total") if total_rows else 0) or 0), 1)
                        for bot_row, row in candidates_top:
                            stem = str(bot_row.get("bot_stem") or "")
                            b_refs = b_ref_by_bot.get(stem, 0)
                            b_crawls = float(bot_row.get("b_crawls") or 0)
                            b_bytes = float(bot_row.get("b_bytes") or 0)
                            raw_rows.append(
                                {
                                    **row,
                                    "baseline_crawls_per_referral": b_crawls / max(b_refs, 1),
                                    "baseline_bytes_per_referral": b_bytes / max(b_refs, 1),
                                    "bandwidth_share_pct": round(
                                        float(row.get("w_bytes") or 0) * 100.0 / site_resp_total, 2
                                    ),
                                }
                            )
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))]
                return _finish(raw_rows)

            return _QueryUnit(
                key=definition.id,
                sql=sql,
                query_params=query_params,
                source=source,
                finish=_finish,
                on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
                run_fn=_run_crawler,
                cand_key="crawler_disparity_candidates",
                cand_sql=cand_sql,
                cand_source="fact",
            )

        sbv_two_phase_finish: Callable[[list[dict[str, Any]]], list[tuple[str, dict[str, Any]]]] | None = None
        if definition.id == "stale_browser_version" and is_real_ch and not (shape and span):
            sbv_eff_stride = row_sample_stride
            sbv_exact = est_window_rows is not None and row_sample_stride == 1 and window_hours <= 24.0

            def _finish_sbv(raw_rows: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
                if not raw_rows:
                    return _finish(raw_rows)
                cvs = sorted(
                    {
                        cv
                        for r in raw_rows
                        if (cv := str(r.get("label") or "").removeprefix("Chrome ").strip()).isdigit()
                    }
                )
                if not cvs:
                    return _finish(raw_rows)
                try:
                    ip_sql = rewrite_materialized_cf(
                        _apply_filter(
                            stale_browser_version_ips_sql(
                                cvs,
                                use_cf=use_cf,
                                params=query_params,
                                window_hours=window_hours,
                                window_start=window_start,
                                window_end=now,
                                row_sample_stride=sbv_eff_stride,
                                row_sample_exact=sbv_exact,
                                table=table,
                            )
                        ),
                        query_params,
                        use_cf=use_cf,
                        table=table,
                    )
                    ip_rows = trace.run(
                        "stale_browser_version_ips",
                        lambda: _exec(ip_sql, query_params),
                        source="fact",
                    )
                except Exception as exc:
                    return [_error_card(definition, _failure_message(exc))]
                ips_by_cv = {str(r.get("cv") or ""): int(r.get("w_ips") or 0) for r in ip_rows}
                merged_rows = [
                    {
                        **r,
                        "w_ips": ips_by_cv.get(str(r.get("label") or "").removeprefix("Chrome ").strip(), 0),
                    }
                    for r in raw_rows
                ]
                return _finish(merged_rows)

            sbv_two_phase_finish = _finish_sbv

        return _QueryUnit(
            key=definition.id,
            sql=sql,
            query_params=query_params,
            source=source,
            finish=sbv_two_phase_finish or _finish,
            finish_with_meta=(
                (lambda raw_rows: _apply_partial_window(_finish(raw_rows), standalone_partial_sub_s, window_span_s))
                if standalone_partial_sub_s is not None
                else None
            ),
            on_error=lambda exc: [_error_card(definition, _failure_message(exc))],
            fusion_spec=fusion_spec,
        )

    def _prepare_batch(batch: DetectionBatch, members: list[tuple[InsightDefinition, Detection]]) -> _QueryUnit:
        active_ids = {definition.id for definition, _ in members}
        b_spans = rollup_multi_spans.get(batch.rollup_shape, []) if batch.rollup_shape else []
        span = (b_spans[0][0], b_spans[-1][1]) if b_spans else None
        inputs = window_inputs if batch.window_only else range_inputs
        build_kwargs: dict[str, Any] = {"present": inputs, "rollup_span": span, "filter_clause": filter_clause}
        build_params = inspect.signature(batch.build_sql).parameters
        w_spans = (
            window_rollup_multi_spans.get(batch.rollup_shape, [])
            if (batch.rollup_shape and "window_rollup_span" in build_params)
            else []
        )
        w_span = (w_spans[0][0], w_spans[-1][1]) if w_spans else None
        batch_b_plan = _baseline_plan_for_spans(b_spans) if (batch.rollup_shape and b_spans) else baseline_sample_plan
        b_settled, b_unsettled = (
            _split_settled_for_spans(b_spans, settled_verified) if batch.rollup_shape else (None, None)
        )
        w_settled, w_unsettled = _split_settled_for_spans(w_spans, settled_verified)
        for kw_name, kw_val in (
            ("baseline_hours", baseline_hours),
            ("window_hours", window_hours),
            ("baseline_start", baseline_start),
            ("window_start", window_start),
            ("window_end", now),
            ("row_sample_stride", row_sample_stride),
            ("rollup_spans", b_spans if len(b_spans) > 1 else None),
            ("window_rollup_span", w_span),
            ("window_rollup_spans", w_spans if len(w_spans) > 1 else None),
            ("settled_hours", b_settled),
            ("unsettled_spans", b_unsettled),
            ("window_settled_hours", w_settled),
            ("window_unsettled_spans", w_unsettled),
            ("baseline_sample_plan", batch_b_plan),
            ("window_sample_plan", ip_outlier_window_sample_plan if batch.name == "ip_outlier" else None),
            ("uncovered_window_rows", _estimate_uncovered_window_rows(w_spans)),
            ("est_window_rows", est_window_rows),
        ):
            if kw_name in build_params:
                build_kwargs[kw_name] = kw_val
        extra_rollup_params: dict[str, Any] = {}
        if batch.rollup_shape and span:
            extra_rollup_params["rollup_start"], extra_rollup_params["rollup_end"] = span
        if w_span is not None:
            extra_rollup_params["w_rollup_start"], extra_rollup_params["w_rollup_end"] = w_span
        query_params = {**params, **extra_rollup_params} if extra_rollup_params else params
        window_span_s = int(now.timestamp()) - int(window_start.timestamp())
        batch_partial_sub_s: int | None = None
        if batch.name == "ip_abuse" and window_sample_stride(window_hours) == 1:
            batch_partial_sub_s = trailing_subwindow_seconds(window_span_s, est_window_rows, min_seconds=600)
        elif batch.name == "beaconing" and row_sample_stride > 1:
            batch_partial_sub_s = beaconing_trailing_subwindow_s(window_span_s, row_sample_stride, est_window_rows)

        def _on_error(exc: Exception) -> list[tuple[str, dict[str, Any]]]:
            msg = _failure_message(exc)
            return [_error_card(definition, msg) for definition, _ in members]

        def _finish(raw_rows: list[dict[str, Any]]) -> list[tuple[str, dict[str, Any]]]:
            try:
                per_detector = batch.extract_rows(
                    raw_rows, active_ids, window_hours=window_hours, baseline_hours=baseline_hours
                )
            except Exception as exc:
                return _on_error(exc)
            out: list[tuple[str, dict[str, Any]]] = []
            for definition, _ in members:
                try:
                    out.append((definition.id, _shape(definition, per_detector.get(definition.id, []))))
                except Exception as exc:
                    out.append(_error_card(definition, _failure_message(exc)))
            return out

        def _finish_batch_with_meta(
            raw_rows: list[dict[str, Any]],
        ) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
            return _apply_partial_window(_finish(raw_rows), batch_partial_sub_s, window_span_s)

        if batch.build_candidates_sql is not None:
            cand_kwargs: dict[str, Any] = {
                "present": inputs,
                "rollup_span": span,
                "filter_clause": filter_clause,
            }
            cand_params_sig = inspect.signature(batch.build_candidates_sql).parameters
            for kw_name, kw_val in (
                ("window_hours", window_hours),
                ("window_start", window_start),
                ("window_end", now),
                ("row_sample_stride", row_sample_stride),
                ("est_window_rows", est_window_rows),
                ("window_sample_plan", ip_outlier_window_sample_plan if batch.name == "ip_outlier" else None),
            ):
                if kw_name in cand_params_sig:
                    cand_kwargs[kw_name] = kw_val
            cand_sql = rewrite_materialized_cf(
                batch.build_candidates_sql(active_ids, **cand_kwargs),
                params,
                use_cf=use_cf,
                table=table,
            )
            cand_key = f"batch_{batch.name}_candidates"

            def _run_with_candidates() -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
                try:
                    cand_rows = _take_prefetched_or_run(
                        cand_key,
                        lambda: _exec(cand_sql, params),
                        source="fact",
                    )
                    parsed = batch.parse_candidates(active_ids, cand_rows) if batch.parse_candidates else None
                    if parsed is None:
                        return _finish_batch_with_meta([])
                    if batch.name == "window_url" and ("tl_urls" in parsed or "img_urls" in parsed):
                        from .batches import _merge_window_url_phase2

                        tl_urls = parsed.get("tl_urls")
                        img_urls = parsed.get("img_urls")
                        if tl_urls == [] and img_urls == []:
                            return _finish(_merge_window_url_phase2(cand_rows, [])), None
                        wu_params: dict[str, Any] = {}
                        wu_sql, wu_src = batch.build_sql(
                            active_ids,
                            **build_kwargs,
                            candidates=parsed,
                            candidate_params=wu_params,
                        )
                        wu_merged = {**query_params, **wu_params}
                        wu_sql = rewrite_materialized_cf(wu_sql, wu_merged, use_cf=use_cf, table=table)
                        wu_rows = trace.run("batch_window_url", lambda: _exec(wu_sql, wu_merged), source=wu_src)
                        return _finish(_merge_window_url_phase2(cand_rows, wu_rows)), None
                    if (
                        batch.name == "fingerprint_spread"
                        and any("w_ips" in r for r in cand_rows)
                        and parsed.get("fp") is not None
                        and parsed.get("cipher") is not None
                    ):
                        from .batches import (
                            _build_fingerprint_spread_baseline,
                            _merge_fingerprint_spread_phase2,
                        )

                        fp_b_spec = _build_fingerprint_spread_baseline(
                            active_ids,
                            cand_rows,
                            parsed,
                            present=inputs,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        if fp_b_spec is None:
                            return _finish(_merge_fingerprint_spread_phase2(active_ids, cand_rows, [], parsed)), None
                        fp_b_sql, fp_b_params = fp_b_spec
                        fp_b_merged = {**query_params, **fp_b_params}
                        fp_b_sql = rewrite_materialized_cf(fp_b_sql, fp_b_merged, use_cf=use_cf, table=table)
                        fp_b_rows = trace.run(
                            "batch_fingerprint_spread_baseline",
                            lambda: _exec(fp_b_sql, fp_b_merged),
                            source="fact",
                        )
                        return _finish(_merge_fingerprint_spread_phase2(active_ids, cand_rows, fp_b_rows, parsed)), None
                    if (
                        batch.name == "ip_outlier"
                        and window_start is not None
                        and baseline_hours > 0
                        and (parsed.get("ip") is None or (parsed.get("ip") is not None and "rs_ips" in parsed))
                    ):
                        from .batches import (
                            _build_ip_outlier_baseline,
                            _build_ip_outlier_finalists,
                            _build_ip_outlier_overflow_baseline,
                            _ip_outlier_finalists,
                            _merge_ip_outlier_phase3,
                        )

                        if parsed.get("ip") is None:
                            ov_sql, ov_src = _build_ip_outlier_overflow_baseline(
                                active_ids,
                                filter_clause=filter_clause,
                                baseline_hours=baseline_hours,
                                window_hours=window_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                window_end=now,
                                row_sample_stride=row_sample_stride,
                                baseline_sample_plan=baseline_sample_plan,
                                window_sample_plan=ip_outlier_window_sample_plan,
                            )
                            ov_sql = rewrite_materialized_cf(ov_sql, query_params, use_cf=use_cf, table=table)
                            base_rows = trace.run(
                                "batch_ip_outlier_overflow_baseline",
                                lambda: _exec(ov_sql, query_params),
                                source=ov_src,
                            )
                            if not base_rows:
                                return _finish([]), None
                            io_win_rows = [{**r, "k": r.get("ip")} for r in base_rows]
                        else:
                            base_spec = _build_ip_outlier_baseline(
                                active_ids,
                                cand_rows,
                                filter_clause=filter_clause,
                                baseline_hours=baseline_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                baseline_sample_plan=baseline_sample_plan,
                            )
                            if base_spec is None:
                                return _finish([]), None
                            base_sql, base_cand_params = base_spec
                            base_merged = {**query_params, **base_cand_params}
                            base_sql = rewrite_materialized_cf(base_sql, base_merged, use_cf=use_cf, table=table)
                            base_rows = trace.run(
                                "batch_ip_outlier_baseline",
                                lambda: _exec(base_sql, base_merged),
                                source="fact",
                            )
                            io_win_rows = cand_rows
                        rs_fin, ca_fin = _ip_outlier_finalists(active_ids, io_win_rows, base_rows)
                        if not rs_fin and not ca_fin:
                            return _finish([]), None
                        fin_spec = _build_ip_outlier_finalists(
                            rs_fin,
                            ca_fin,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        if fin_spec is None:
                            return _finish([]), None
                        fin_sql, fin_cand_params = fin_spec
                        fin_merged = {**query_params, **fin_cand_params}
                        fin_sql = rewrite_materialized_cf(fin_sql, fin_merged, use_cf=use_cf, table=table)
                        fin_rows = trace.run(
                            "batch_ip_outlier_finalists",
                            lambda: _exec(fin_sql, fin_merged),
                            source="fact",
                        )
                        return _finish(_merge_ip_outlier_phase3(io_win_rows, fin_rows, rs_fin, ca_fin)), None
                    if (
                        batch.name == "url_perf"
                        and any("l_w_p95" in r and "l_w_total" in r for r in cand_rows)
                        and isinstance(parsed.get("url"), list)
                        and window_start is not None
                        and baseline_hours > 0
                    ):
                        from .batches import _build_url_perf_baseline, _merge_url_perf_phase2

                        url_b_spec = _build_url_perf_baseline(
                            active_ids,
                            parsed,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        if url_b_spec is None:
                            return _finish([]), None
                        url_b_sql, url_b_params = url_b_spec
                        url_b_merged = {**query_params, **url_b_params}
                        url_b_sql = rewrite_materialized_cf(url_b_sql, url_b_merged, use_cf=use_cf, table=table)
                        url_b_rows = trace.run(
                            "batch_url_perf_baseline",
                            lambda: _exec(url_b_sql, url_b_merged),
                            source="fact",
                        )
                        return _finish(_merge_url_perf_phase2(cand_rows, url_b_rows)), None
                    if (
                        batch.name == "network_asn"
                        and any("w_total" in r for r in cand_rows)
                        and window_start is not None
                        and baseline_hours > 0
                    ):
                        from .batches import (
                            _build_network_asn_finalists,
                            _build_network_asn_phase2_specs,
                            _merge_network_asn_phase2,
                            _network_asn_finalists,
                        )

                        phase2_specs, overflow_ids = _build_network_asn_phase2_specs(
                            active_ids,
                            cand_rows,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        base_by_det: dict[str, list[dict[str, Any]]] = {}
                        nasn_tags = {
                            "combined": "batch_network_asn_baseline",
                            "network_asn_health": "batch_network_asn_nah_baseline",
                            "asn_metro_performance": "batch_network_asn_amp_baseline",
                            "metro_delivery_degradation": "batch_network_asn_mdd_baseline",
                        }
                        for det_id, (b_sql, b_params) in phase2_specs.items():
                            b_merged = {**query_params, **b_params}
                            b_sql = rewrite_materialized_cf(b_sql, b_merged, use_cf=use_cf, table=table)
                            base_by_det[det_id] = trace.run(
                                nasn_tags[det_id], lambda: _exec(b_sql, b_merged), source="fact"
                            )
                        amp_fin, mdd_fin = _network_asn_finalists(base_by_det)
                        if amp_fin or mdd_fin:
                            fin_spec = _build_network_asn_finalists(
                                amp_fin,
                                mdd_fin,
                                filter_clause=filter_clause,
                                baseline_hours=baseline_hours,
                                baseline_start=baseline_start,
                                window_start=window_start,
                                baseline_sample_plan=baseline_sample_plan,
                            )
                            if fin_spec is not None:
                                fin_sql, fin_params = fin_spec
                                fin_merged = {**query_params, **fin_params}
                                fin_sql = rewrite_materialized_cf(fin_sql, fin_merged, use_cf=use_cf, table=table)
                                fin_rows = trace.run(
                                    "batch_network_asn_finalists",
                                    lambda: _exec(fin_sql, fin_merged),
                                    source="fact",
                                )
                                base_by_det = {
                                    "network_asn_health": (
                                        [r for r in base_by_det.get("combined", []) if int(r.get("d") or 0) == 0]
                                        + base_by_det.get("network_asn_health", [])
                                    ),
                                    "combined": fin_rows,
                                }
                        merged_rows = _merge_network_asn_phase2(cand_rows, base_by_det)
                        if overflow_ids:
                            ov_params: dict[str, Any] = {}
                            ov_sql, ov_src = batch.build_sql(
                                overflow_ids,
                                **build_kwargs,
                                candidates=parsed,
                                candidate_params=ov_params,
                            )
                            ov_merged = {**query_params, **ov_params}
                            ov_sql = rewrite_materialized_cf(ov_sql, ov_merged, use_cf=use_cf, table=table)
                            merged_rows.extend(
                                trace.run("batch_network_asn", lambda: _exec(ov_sql, ov_merged), source=ov_src)
                            )
                        return _finish(merged_rows), None
                    cand_params: dict[str, Any] = {}
                    extra_build_kwargs: dict[str, Any] = {}
                    parsed_ips = parsed.get("ip")
                    parsed_active = parsed.get("active")
                    if (
                        batch.name == "ip_abuse"
                        and is_real_ch
                        and is_v2
                        and window_sample_stride(window_hours) > 1
                        and isinstance(parsed_ips, list)
                        and parsed_ips
                        and isinstance(parsed_active, list)
                        and window_start is not None
                        and "verified_active" in build_params
                    ):
                        probe_dets = active_ids & {"content_discovery", "credential_enumeration"}
                        if probe_dets:
                            from .batches import _build_ip_abuse_active_probe

                            probe_spec = _build_ip_abuse_active_probe(
                                probe_dets, parsed_ips, filter_clause=filter_clause
                            )
                            if probe_spec is not None:
                                probe_sql, probe_params = probe_spec
                                probe_merged = {**query_params, **probe_params}
                                probe_sql = rewrite_materialized_cf(probe_sql, probe_merged, use_cf=use_cf, table=table)
                                probe_rows = trace.run(
                                    "batch_ip_abuse_active_probe",
                                    lambda: _exec(probe_sql, probe_merged),
                                    source="fact",
                                )
                                if probe_rows:
                                    probed = probe_rows[0]
                                    flag_by_det = {
                                        "content_discovery": ("c_cd", "cd_ips"),
                                        "credential_enumeration": ("c_ce", "ce_ips"),
                                    }
                                    verified = {
                                        det
                                        for det in active_ids
                                        if det not in probe_dets or int(probed.get(flag_by_det[det][0]) or 0) > 0
                                    }
                                    extra_build_kwargs["verified_active"] = verified
                                    if "verified_det_ips" in build_params:
                                        verified_det_ips = {
                                            det: [str(ip) for ip in raw_ips if ip]
                                            for det in probe_dets
                                            if isinstance((raw_ips := probed.get(flag_by_det[det][1])), list)
                                            and raw_ips
                                        }
                                        if verified_det_ips:
                                            extra_build_kwargs["verified_det_ips"] = verified_det_ips
                    built_sql, built_source = batch.build_sql(
                        active_ids,
                        **build_kwargs,
                        **extra_build_kwargs,
                        candidates=parsed,
                        candidate_params=cand_params,
                    )
                    merged_params = {**query_params, **cand_params}
                    built_sql = rewrite_materialized_cf(built_sql, merged_params, use_cf=use_cf, table=table)
                    raw_rows = trace.run(
                        f"batch_{batch.name}", lambda: _exec(built_sql, merged_params), source=built_source
                    )
                    if raw_rows and batch.name == "origin_perf" and "origin_latency_spike" in active_ids:
                        overall_row = next((r for r in raw_rows if int(r.get("g_url") or 0) == 1), None)
                        if overall_row is not None:
                            o_w = overall_row.get("w_p95")
                            o_b = overall_row.get("b_p95")
                            if o_w is not None and o_b is not None and float(o_w) > float(o_b) * 2:
                                from .batches import _build_origin_perf_urls

                                u_sql, u_src = _build_origin_perf_urls(
                                    filter_clause=filter_clause,
                                    window_hours=window_hours,
                                    window_start=window_start,
                                    window_end=now,
                                    row_sample_stride=row_sample_stride,
                                )
                                u_sql = rewrite_materialized_cf(u_sql, query_params, use_cf=use_cf, table=table)
                                url_rows = trace.run(
                                    "batch_origin_perf_urls",
                                    lambda: _exec(u_sql, query_params),
                                    source=u_src,
                                )
                                raw_rows = [*raw_rows, *url_rows]
                    if (
                        raw_rows
                        and batch.name == "ip_abuse"
                        and any(int(r.get("od_w_legacy_rows") or 0) > 0 for r in raw_rows)
                    ):
                        from .batches import _build_ip_abuse_legacy_referer

                        leg_w_spec = _build_ip_abuse_legacy_referer(raw_rows, filter_clause=filter_clause)
                        if leg_w_spec is not None:
                            leg_w_sql, leg_w_params = leg_w_spec
                            leg_w_merged = {**query_params, **leg_w_params}
                            leg_w_sql = rewrite_materialized_cf(leg_w_sql, leg_w_merged, use_cf=use_cf, table=table)
                            leg_w_rows = trace.run(
                                "batch_ip_abuse_legacy_referer",
                                lambda: _exec(leg_w_sql, leg_w_merged),
                                source="fact",
                            )
                            by_ip_leg_w = {str(r.get("ip") or ""): r for r in (leg_w_rows or [])}
                            raw_rows = [
                                {
                                    **w,
                                    "od_w_reqs": int(by_ip_leg_w[str(w.get("ip") or "")].get("od_w_reqs") or 0),
                                    "od_w_distinct": int(by_ip_leg_w[str(w.get("ip") or "")].get("od_w_distinct") or 0),
                                    "od_w_legacy_rows": 0,
                                }
                                if int(w.get("od_w_legacy_rows") or 0) > 0 and str(w.get("ip") or "") in by_ip_leg_w
                                else {**w, "od_w_legacy_rows": 0}
                                if int(w.get("od_w_legacy_rows") or 0) > 0
                                else w
                                for w in raw_rows
                            ]
                    if (
                        raw_rows
                        and batch.build_baseline_sql is not None
                        and bool(parsed.get("ip"))
                        and window_start is not None
                    ):
                        base_spec = batch.build_baseline_sql(
                            active_ids,
                            raw_rows,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        if base_spec is not None:
                            base_sql, base_cand_params = base_spec
                            base_merged = {**query_params, **base_cand_params}
                            base_sql = rewrite_materialized_cf(base_sql, base_merged, use_cf=use_cf, table=table)
                            base_rows = trace.run(
                                f"batch_{batch.name}_baseline",
                                lambda: _exec(base_sql, base_merged),
                                source="fact",
                            )
                            if base_rows:
                                by_ip = {str(r.get("ip") or ""): r for r in base_rows}
                                raw_rows = [{**w, **by_ip.get(str(w.get("ip") or ""), {})} for w in raw_rows]
                    if (
                        raw_rows
                        and batch.name == "ip_abuse"
                        and any(int(r.get("od_b_legacy_rows") or 0) > 0 for r in raw_rows)
                    ):
                        from .batches import _build_ip_abuse_baseline_legacy_referer

                        leg_b_spec = _build_ip_abuse_baseline_legacy_referer(
                            raw_rows,
                            filter_clause=filter_clause,
                            baseline_hours=baseline_hours,
                            baseline_start=baseline_start,
                            window_start=window_start,
                            baseline_sample_plan=baseline_sample_plan,
                        )
                        if leg_b_spec is not None:
                            leg_b_sql, leg_b_params = leg_b_spec
                            leg_b_merged = {**query_params, **leg_b_params}
                            leg_b_sql = rewrite_materialized_cf(leg_b_sql, leg_b_merged, use_cf=use_cf, table=table)
                            leg_b_rows = trace.run(
                                "batch_ip_abuse_baseline_legacy_referer",
                                lambda: _exec(leg_b_sql, leg_b_merged),
                                source="fact",
                            )
                            by_ip_leg_b = {
                                str(r.get("ip") or ""): int(r.get("od_b_legacy_confirmed") or 0)
                                for r in (leg_b_rows or [])
                            }
                            raw_rows = [
                                {
                                    **w,
                                    "od_b_reqs": int(w.get("od_b_reqs") or 0)
                                    + by_ip_leg_b.get(str(w.get("ip") or ""), 0),
                                    "od_b_legacy_rows": 0,
                                }
                                if int(w.get("od_b_legacy_rows") or 0) > 0
                                else w
                                for w in raw_rows
                            ]
                except Exception as exc:
                    return _on_error(exc), None
                return _finish_batch_with_meta(raw_rows)

            if cand_key in (
                "batch_url_perf_candidates",
                "batch_latency_dim_window",
                "batch_ip_outlier_candidates",
                "batch_ip_abuse_candidates",
            ):
                cand_active_ids[cand_key] = set(active_ids)
            return _QueryUnit(
                key=f"batch_{batch.name}",
                sql="",
                query_params=query_params,
                source="fact",
                finish=_finish,
                finish_with_meta=_finish_batch_with_meta if batch_partial_sub_s is not None else None,
                on_error=_on_error,
                run_fn_with_meta=_run_with_candidates,
                cand_key=cand_key,
                cand_sql=cand_sql,
                cand_source="fact",
            )

        if batch.name == "latency_dim":
            from .batches import (
                _build_latency_dim_baseline,
                _build_latency_dim_window,
                _build_region_latency_ottfb,
                _merge_latency_dim_phase2,
            )

            lat_win_sql, lat_win_source = _build_latency_dim_window(
                active_ids,
                filter_clause=filter_clause,
                window_hours=window_hours,
                window_start=window_start,
                window_end=now,
                row_sample_stride=row_sample_stride,
            )
            lat_win_sql = rewrite_materialized_cf(lat_win_sql, query_params, use_cf=use_cf, table=table)

            def _run_latency_dim() -> list[tuple[str, dict[str, Any]]]:
                try:
                    win_rows = _take_prefetched_or_run(
                        "batch_latency_dim_window",
                        lambda: _exec(lat_win_sql, query_params),
                        source=lat_win_source,
                    )
                    if not win_rows:
                        return _finish([])
                    raw_rows: list[dict[str, Any]] = []
                    base_spec, overflow_ids = _build_latency_dim_baseline(
                        active_ids,
                        win_rows,
                        filter_clause=filter_clause,
                        baseline_hours=baseline_hours,
                        baseline_start=baseline_start,
                        window_start=window_start,
                        baseline_sample_plan=baseline_sample_plan,
                    )
                    if base_spec is not None:
                        base_sql, base_params = base_spec
                        base_merged = {**query_params, **base_params}
                        base_sql = rewrite_materialized_cf(base_sql, base_merged, use_cf=use_cf, table=table)
                        base_rows = trace.run(
                            "batch_latency_dim_baseline",
                            lambda: _exec(base_sql, base_merged),
                            source="fact",
                        )
                        raw_rows.extend(_merge_latency_dim_phase2(win_rows, base_rows))
                    if overflow_ids:
                        ov_sql, ov_source = batch.build_sql(overflow_ids, **build_kwargs)
                        ov_sql = rewrite_materialized_cf(ov_sql, query_params, use_cf=use_cf, table=table)
                        raw_rows.extend(
                            trace.run(
                                "batch_latency_dim",
                                lambda: _exec(ov_sql, query_params),
                                source=ov_source,
                            )
                        )
                    if raw_rows and "region_latency" in active_ids and "ottfb" in window_captured & enabled_set:
                        regressed = [
                            str(row[0])
                            for row in batch.extract_rows(
                                raw_rows,
                                {"region_latency"},
                                window_hours=window_hours,
                                baseline_hours=baseline_hours,
                            ).get("region_latency", [])
                        ]
                        ottfb_spec = _build_region_latency_ottfb(
                            regressed,
                            filter_clause=filter_clause,
                            window_hours=window_hours,
                            window_start=window_start,
                            window_end=now,
                            row_sample_stride=row_sample_stride,
                        )
                        if ottfb_spec is not None:
                            ottfb_sql, ottfb_params = ottfb_spec
                            ottfb_merged = {**query_params, **ottfb_params}
                            ottfb_sql = rewrite_materialized_cf(ottfb_sql, ottfb_merged, use_cf=use_cf, table=table)
                            ottfb_rows = trace.run(
                                "region_latency_ottfb",
                                lambda: _exec(ottfb_sql, ottfb_merged),
                                source="fact",
                            )
                            ottfb_by_reg = {
                                str(r.get("server_region") or ""): r.get("ottfb_p95")
                                for r in ottfb_rows
                                if r.get("server_region")
                            }
                            raw_rows = [
                                {**r, "ottfb_p95": ottfb_by_reg.get(str(r.get("server_region") or ""))}
                                if int(r.get("g_reg") or 0) == 0 and str(r.get("server_region") or "") in ottfb_by_reg
                                else r
                                for r in raw_rows
                            ]
                except Exception as exc:
                    return _on_error(exc)
                return _finish(raw_rows)

            cand_active_ids["batch_latency_dim_window"] = set(active_ids)
            return _QueryUnit(
                key="batch_latency_dim",
                sql=lat_win_sql,
                query_params=query_params,
                source=lat_win_source,
                finish=_finish,
                on_error=_on_error,
                run_fn=_run_latency_dim,
                cand_key="batch_latency_dim_window",
                cand_sql=lat_win_sql,
                cand_source=lat_win_source,
            )

        if batch.name == "url_cache" and window_start is not None and baseline_start is not None:
            from .batches import (
                _build_url_cache_baseline,
                _build_url_cache_window,
                _merge_url_cache_phase2,
            )

            uc_win_sql, uc_win_source = _build_url_cache_window(
                active_ids,
                filter_clause=filter_clause,
                window_hours=window_hours,
                window_start=window_start,
                window_end=now,
                row_sample_stride=row_sample_stride,
                window_rollup_span=w_span,
                window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                window_settled_hours=w_settled,
                window_unsettled_spans=w_unsettled,
                uncovered_window_rows=build_kwargs.get("uncovered_window_rows"),
            )
            uc_win_sql = rewrite_materialized_cf(uc_win_sql, query_params, use_cf=use_cf, table=table)

            def _run_url_cache() -> list[tuple[str, dict[str, Any]]]:
                try:
                    win_rows = trace.run(
                        "batch_url_cache_window",
                        lambda: _exec(uc_win_sql, query_params),
                        source=uc_win_source,
                    )
                    if not win_rows:
                        return _finish([])
                    base_spec, overflow = _build_url_cache_baseline(
                        active_ids,
                        win_rows,
                        rollup_span=span,
                        filter_clause=filter_clause,
                        baseline_hours=baseline_hours,
                        baseline_start=baseline_start,
                        window_start=window_start,
                        rollup_spans=b_spans if len(b_spans) > 1 else None,
                        settled_hours=b_settled,
                        unsettled_spans=b_unsettled,
                        baseline_sample_plan=batch_b_plan,
                    )
                    if overflow:
                        fb_sql, fb_source = batch.build_sql(active_ids, **build_kwargs)
                        fb_sql = rewrite_materialized_cf(fb_sql, query_params, use_cf=use_cf, table=table)
                        return _finish(
                            trace.run("batch_url_cache", lambda: _exec(fb_sql, query_params), source=fb_source)
                        )
                    if base_spec is None:
                        return _finish([])
                    base_sql, base_params, base_source = base_spec
                    base_merged = {**query_params, **base_params}
                    base_sql = rewrite_materialized_cf(base_sql, base_merged, use_cf=use_cf, table=table)
                    base_rows = trace.run(
                        "batch_url_cache_baseline",
                        lambda: _exec(base_sql, base_merged),
                        source=base_source,
                    )
                    return _finish(_merge_url_cache_phase2(active_ids, win_rows, base_rows))
                except Exception as exc:
                    return _on_error(exc)

            return _QueryUnit(
                key="batch_url_cache",
                sql=uc_win_sql,
                query_params=query_params,
                source=uc_win_source,
                finish=_finish,
                on_error=_on_error,
                run_fn=_run_url_cache,
            )

        if batch.name == "geo" and window_start is not None and baseline_start is not None:
            from .batches import (
                _build_geo_baseline,
                _build_geo_window,
                _merge_geo_phase2,
            )

            geo_win_sql, geo_win_source = _build_geo_window(
                active_ids,
                filter_clause=filter_clause,
                window_hours=window_hours,
                window_start=window_start,
                window_end=now,
                row_sample_stride=row_sample_stride,
                window_rollup_span=w_span,
                window_rollup_spans=w_spans if len(w_spans) > 1 else None,
                window_settled_hours=w_settled,
                window_unsettled_spans=w_unsettled,
                uncovered_window_rows=build_kwargs.get("uncovered_window_rows"),
            )
            geo_win_sql = rewrite_materialized_cf(geo_win_sql, query_params, use_cf=use_cf, table=table)

            def _run_geo() -> list[tuple[str, dict[str, Any]]]:
                try:
                    win_rows = trace.run(
                        "batch_geo_window",
                        lambda: _exec(geo_win_sql, query_params),
                        source=geo_win_source,
                    )
                    if not win_rows:
                        return _finish([])
                    base_spec, overflow = _build_geo_baseline(
                        active_ids,
                        win_rows,
                        rollup_span=span,
                        filter_clause=filter_clause,
                        baseline_hours=baseline_hours,
                        baseline_start=baseline_start,
                        window_start=window_start,
                        rollup_spans=b_spans if len(b_spans) > 1 else None,
                        settled_hours=b_settled,
                        unsettled_spans=b_unsettled,
                        baseline_sample_plan=batch_b_plan,
                    )
                    if overflow:
                        fb_sql, fb_source = batch.build_sql(active_ids, **build_kwargs)
                        fb_sql = rewrite_materialized_cf(fb_sql, query_params, use_cf=use_cf, table=table)
                        return _finish(trace.run("batch_geo", lambda: _exec(fb_sql, query_params), source=fb_source))
                    base_rows: list[dict[str, Any]] = []
                    if base_spec is not None:
                        base_sql, base_params, base_source = base_spec
                        base_merged = {**query_params, **base_params}
                        base_sql = rewrite_materialized_cf(base_sql, base_merged, use_cf=use_cf, table=table)
                        base_rows = trace.run(
                            "batch_geo_baseline",
                            lambda: _exec(base_sql, base_merged),
                            source=base_source,
                        )
                    return _finish(
                        _merge_geo_phase2(
                            active_ids,
                            win_rows,
                            base_rows,
                            window_hours=window_hours,
                            baseline_hours=baseline_hours,
                        )
                    )
                except Exception as exc:
                    return _on_error(exc)

            return _QueryUnit(
                key="batch_geo",
                sql=geo_win_sql,
                query_params=query_params,
                source=geo_win_source,
                finish=_finish,
                on_error=_on_error,
                run_fn=_run_geo,
            )

        sql, source = batch.build_sql(active_ids, **build_kwargs)
        sql = rewrite_materialized_cf(sql, query_params, use_cf=use_cf, table=table)
        return _QueryUnit(
            key=f"batch_{batch.name}",
            sql=sql,
            query_params=query_params,
            source=source,
            finish=_finish,
            finish_with_meta=_finish_batch_with_meta if batch_partial_sub_s is not None else None,
            on_error=_on_error,
        )

    def _merge_sampling_meta(unit_sampling: dict[str, Any] | None) -> None:
        if not unit_sampling:
            return
        minimum = float((unit_sampling.get("sampling") or {}).get("min_sample_prob") or 1.0)
        existing_sampling = sampling_meta.get("sampling")
        existing_min = (
            float(existing_sampling.get("min_sample_prob") or 1.0) if isinstance(existing_sampling, Mapping) else 1.0
        )
        merged_min = min(minimum, existing_min)
        notes: list[str] = []
        if merged_min < 1.0:
            notes.append("Request counts are inverse-probability estimates from sample_prob.")
        for candidate_note in (sampling_meta.get("_approx_note"), unit_sampling.get("_approx_note")):
            if (
                isinstance(candidate_note, str)
                and candidate_note
                and candidate_note != "Request counts are inverse-probability estimates from sample_prob."
                and candidate_note not in notes
            ):
                notes.append(candidate_note)
        sampling_meta.update(
            _approx=True,
            _approx_note=" ".join(notes),
            sampling={"weighted": merged_min < 1.0, "min_sample_prob": merged_min},
        )

    def _finish_unit(
        unit: _QueryUnit, raw_rows: list[dict[str, Any]]
    ) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
        if unit.finish_with_meta is not None:
            return unit.finish_with_meta(raw_rows)
        return unit.finish(raw_rows), None

    def _run_unit(unit: _QueryUnit) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
        if should_defer is not None and should_defer():
            return unit.on_error(_InsightsDeferredError("Deferred: active API requests in flight")), None
        if unit.run_fn_with_meta is not None:
            return unit.run_fn_with_meta()
        if unit.run_fn is not None:
            return unit.run_fn(), None
        try:
            raw_rows = trace.run(
                unit.key, lambda: _exec(unit.sql, unit.query_params, unit.settings), source=unit.source
            )
        except Exception as exc:
            return unit.on_error(exc), None
        return _finish_unit(unit, raw_rows)

    def _combine_sampling(base: dict[str, Any] | None, extra: dict[str, Any] | None) -> dict[str, Any] | None:
        if extra is None:
            return base
        if base is None:
            return extra
        b_min = float((base.get("sampling") or {}).get("min_sample_prob") or 1.0)
        e_min = float((extra.get("sampling") or {}).get("min_sample_prob") or 1.0)
        merged_min = min(b_min, e_min)
        notes: list[str] = []
        if merged_min < 1.0:
            notes.append("Request counts are inverse-probability estimates from sample_prob.")
        for note in (base.get("_approx_note"), extra.get("_approx_note")):
            if (
                isinstance(note, str)
                and note
                and note != "Request counts are inverse-probability estimates from sample_prob."
                and note not in notes
            ):
                notes.append(note)
        return {
            "_approx": True,
            "_approx_note": " ".join(notes),
            "sampling": {"weighted": merged_min < 1.0, "min_sample_prob": merged_min},
        }

    def _has_compatible_mux_params(unit: _QueryUnit) -> bool:
        for k, v in unit.query_params.items():
            if k in ("rollup_start", "rollup_end", "w_rollup_start", "w_rollup_end"):
                continue
            if k not in params or params[k] != v:
                return False
        return True

    def _run_group(
        group_name: str, group_units: list[_QueryUnit]
    ) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, Any] | None]:
        if len(group_units) == 1:
            return _run_unit(group_units[0])
        if should_defer is not None and should_defer():
            out_deferred: list[tuple[str, dict[str, Any]]] = []
            for unit in group_units:
                out_deferred.extend(unit.on_error(_InsightsDeferredError("Deferred: active API requests in flight")))
            return out_deferred, None
        direct_units: list[_QueryUnit] = []
        mux_units: list[_QueryUnit] = []
        if group_name.startswith("group_rollup_") and not all(unit.source == "mixed" for unit in group_units):
            direct_units = list(group_units)
        else:
            for unit in group_units:
                if (
                    unit.run_fn is not None
                    or unit.run_fn_with_meta is not None
                    or bool(unit.settings)
                    or not unit.sql
                    or not _has_compatible_mux_params(unit)
                ):
                    direct_units.append(unit)
                else:
                    mux_units.append(unit)
        out: list[tuple[str, dict[str, Any]]] = []
        group_sampling: dict[str, Any] | None = None
        if len(mux_units) == 1:
            direct_units.append(mux_units.pop())
        if mux_units:
            combined_params = dict(params)
            branches: list[str] = []
            fused_by_key: dict[tuple[Any, ...], list[_QueryUnit]] = {}
            if group_name == "group_fact_baseline":
                for unit in mux_units:
                    if unit.fusion_spec is not None:
                        fused_by_key.setdefault(unit.fusion_spec["key"], []).append(unit)
            fused_members: dict[str, tuple[tuple[Any, ...], _QueryUnit, bool]] = {}
            for fkey, bucket in fused_by_key.items():
                pair = set(bucket[0].fusion_spec["pair"])  # type: ignore[index]
                optional = set(bucket[0].fusion_spec.get("optional") or ())  # type: ignore[union-attr]
                by_key_unit = {u.key: u for u in bucket}
                if pair <= set(by_key_unit):
                    lead = by_key_unit[next(iter(pair))]
                    matched_keys = pair | (optional & set(by_key_unit))
                    include_oip = "origin_ip_failure" in matched_keys
                    for mk in matched_keys:
                        fused_members[mk] = (fkey, lead, include_oip)
            emitted_fused: set[tuple[Any, ...]] = set()
            sbv_sp_lead: tuple[_QueryUnit, bool] | None = None
            for idx, unit in enumerate(mux_units):
                if unit.key in fused_members:
                    fkey, lead, include_oip = fused_members[unit.key]
                    if fkey in emitted_fused:
                        continue
                    emitted_fused.add(fkey)
                    spec = lead.fusion_spec
                    if spec is None:
                        raise RuntimeError(f"missing fusion_spec for {lead.key}")
                    if fkey[0] == "fe_rfd":
                        fused_sql = fused_fastly_error_and_rfd_sql(params=combined_params, **spec["kwargs"])
                    else:
                        sbv_sp_lead = (lead, include_oip)
                        fused_sql = fused_sbv_and_shield_edge_only_window_sql(
                            params=combined_params, include_oip=include_oip, **spec["kwargs"]
                        )
                    branches.append(f"SELECT _q, _r FROM ({fused_sql})")
                    continue
                branch_sql = _INSIGHT_MARKER_RE.sub("", unit.sql, count=1).strip()
                for pname in ("rollup_start", "rollup_end", "w_rollup_start", "w_rollup_end"):
                    if pname in unit.query_params:
                        aliased = f"{pname}_{idx}"
                        branch_sql = branch_sql.replace(f"{{{pname}:", f"{{{aliased}:")
                        combined_params[aliased] = unit.query_params[pname]
                branches.append(f"SELECT '{unit.key}' AS _q, formatRow('JSONEachRow', *) AS _r FROM ({branch_sql})")
            combined_sql = f"/* insight:{group_name} */ " + " UNION ALL ".join(branches)
            group_source: Literal["fact", "mixed"] = (
                "mixed" if any(unit.source == "mixed" for unit in mux_units) else "fact"
            )
            try:
                raw_rows = trace.run(group_name, lambda: _exec(combined_sql, combined_params), source=group_source)
                by_key: dict[str, list[dict[str, Any]]] = {}
                for row in raw_rows:
                    tag = str(row.get("_q") or "")
                    raw_json = row.get("_r")
                    decoded = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
                    if isinstance(decoded, dict):
                        by_key.setdefault(tag, []).append(decoded)
            except Exception:
                for unit in mux_units:
                    unit_cards, unit_sampling = _run_unit(unit)
                    out.extend(unit_cards)
                    group_sampling = _combine_sampling(group_sampling, unit_sampling)
            else:
                sbv_sp_fallback_keys: set[str] = set()
                if sbv_sp_lead is not None:
                    lead, include_oip = sbv_sp_lead
                    spec = lead.fusion_spec
                    if spec is None:
                        raise RuntimeError(f"missing fusion_spec for {lead.key}")
                    kw = spec["kwargs"]
                    if include_oip and "origin_ip_failure" in by_key:
                        by_key["origin_ip_failure"].sort(key=lambda r: float(r.get("error_pct") or 0.0), reverse=True)
                    sbv_w_rows = by_key.get("_sbv_w", [])
                    sp_w_rows = by_key.get("_sp_w", [])
                    qual_cvs = sorted({str(r["cv"]) for r in sbv_w_rows if r.get("cv")})
                    qual_pops = sorted({str(r["pop"]) for r in sp_w_rows if r.get("pop") is not None})
                    if qual_cvs or qual_pops:
                        b_params = dict(params)
                        b_sql = fused_sbv_and_shield_edge_only_baseline_sql(
                            qual_cvs,
                            qual_pops,
                            use_cf=kw["use_cf"],
                            params=b_params,
                            filter_clause=kw["filter_clause"],
                            baseline_hours=kw["baseline_hours"],
                            baseline_start=kw["baseline_start"],
                            window_start=kw["window_start"],
                            weight_counts=kw["weight_counts"],
                            constant_sample_weight=kw["constant_sample_weight"],
                            table=kw["table"],
                            baseline_sample_plan=kw["baseline_sample_plan"],
                        )
                        if b_sql is not None:
                            try:
                                b_raw = trace.run(
                                    "fused_sbv_and_shield_baseline",
                                    lambda: _exec(b_sql, b_params),
                                    source="fact",
                                )
                                b_by_key: dict[str, list[dict[str, Any]]] = {}
                                for row in b_raw:
                                    tag = str(row.get("_q") or "")
                                    raw_json = row.get("_r")
                                    decoded = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
                                    if isinstance(decoded, dict):
                                        b_by_key.setdefault(tag, []).append(decoded)
                                sbv_merged, sp_merged = _merge_sbv_sp_phases(
                                    sbv_w_rows,
                                    sp_w_rows,
                                    b_by_key.get("_sbv_b", []),
                                    b_by_key.get("_sp_b", []),
                                    baseline_hours=kw["baseline_hours"],
                                    window_hours=kw["window_hours"],
                                )
                                by_key["stale_browser_version"] = sbv_merged
                                by_key["shield_path_degradation"] = sp_merged
                            except Exception:
                                sbv_sp_fallback_keys = {"stale_browser_version", "shield_path_degradation"}
                    else:
                        by_key["stale_browser_version"] = []
                        by_key["shield_path_degradation"] = []
                for unit in mux_units:
                    if unit.key in sbv_sp_fallback_keys:
                        unit_cards, unit_sampling = _run_unit(unit)
                    else:
                        unit_cards, unit_sampling = _finish_unit(unit, by_key.get(unit.key, []))
                    out.extend(unit_cards)
                    group_sampling = _combine_sampling(group_sampling, unit_sampling)
        for unit in direct_units:
            unit_cards, unit_sampling = _run_unit(unit)
            out.extend(unit_cards)
            group_sampling = _combine_sampling(group_sampling, unit_sampling)
        return out, group_sampling

    def _insufficient_history(definition: InsightDefinition) -> dict[str, Any]:
        card = build_insufficient_baseline_card(
            definition.id,
            definition.title,
            definition.description,
            str(definition.category),
            baseline_hours,
            history_hours,
        )
        if history_hours == 0:
            card["not_evaluated"] = {"reason": "source_coverage"}
        return card

    candidates: list[tuple[InsightDefinition, Detection]] = []
    for definition in registry.get_all():
        detection = _detection_for(definition.id, _recipe_inputs(definition.id))
        if detection is not None and all(column in enabled_fields for column in definition.required_fields):
            candidates.append((definition, detection))
    if on_meta is not None:
        pending_cards = [
            _insufficient_history(definition)
            if not detection.window_only and history_hours < baseline_hours
            else build_insight_card(
                insight_id=definition.id,
                title=definition.title,
                description=definition.description,
                category=str(definition.category),
                severity="info",
                summary="Evaluating in the background; results appear when the scan finishes.",
                items=[],
            )
            | {"placeholder": True}
            for definition, detection in candidates
        ]
        on_meta(
            build_insights_envelope(
                pending_cards,
                window_start=window_start.isoformat(),
                window_end=now.isoformat(),
                baseline_start=baseline_start.isoformat(),
                baseline_end=window_start.isoformat(),
                computed_at="",
                window_hours=window_hours,
                baseline_hours=baseline_hours,
                window_total_requests=window_total,
                pending=True,
                estimates={"approximate": [definition.id for definition, _ in candidates]} if sampling_meta else None,
                **sampling_meta,
            )
        )
    cards_by_id: dict[str, dict[str, Any]] = {}
    eligible: list[tuple[InsightDefinition, Detection]] = []

    def _status_complete(period: str) -> bool:
        value = history[0].get(f"{period}_invalid_status") if history else None
        return value is not None and int(value) == 0

    def _sources_complete(definition: InsightDefinition, detection: Detection) -> bool:
        # sec, signal and chrome_version derive from timestamp, waf_sig and ua respectively.
        required = set(definition.required_fields).union(detection.columns)
        required.difference_update({"timestamp", "sec", "signal", "chrome_version", "status"})
        if definition.id == "region_latency":
            required.discard("ottfb")
        evidence = window_captured if detection.window_only else captured
        return window_total > 0 and required <= enabled_set and required <= evidence

    for definition, detection in candidates:
        if not detection.window_only and history_hours < baseline_hours:
            cards_by_id[definition.id] = _insufficient_history(definition)
        elif not _sources_complete(definition, detection):
            period = "window" if detection.window_only else "window and baseline"
            cards_by_id[definition.id] = build_insight_card(
                definition.id,
                definition.title,
                definition.description,
                str(definition.category),
                "info",
                f"Not evaluated: required fields were not verifiably captured throughout the {period}.",
                [],
            ) | {"not_evaluated": {"reason": "source_coverage"}}
        elif skip_shield_path and definition.id == "shield_path_degradation":
            cards_by_id[definition.id] = _shape(definition, [])
        elif (
            definition.id != "payload_compression_regression"
            and "status" in definition.required_fields
            and (not _status_complete("window") or (not detection.window_only and not _status_complete("baseline")))
        ):
            cards_by_id[definition.id] = build_insight_card(
                definition.id,
                definition.title,
                definition.description,
                str(definition.category),
                "info",
                "Not evaluated: response status values are missing, invalid, or not verifiable for this range.",
                [],
            ) | {"not_evaluated": {"reason": "value_coverage"}}
        else:
            eligible.append((definition, detection))
    batches, standalone = plan_execution(eligible, range_inputs)

    def _group_name_for(unit_key: str) -> str:
        for name, members in _MULTIPLEX_GROUPS:
            if unit_key in members:
                return name
        return unit_key

    rollup_dependent_groups: set[str] = set()
    for batch, _ in batches:
        if batch.rollup_shape is not None:
            rollup_dependent_groups.add(_group_name_for(f"batch_{batch.name}"))
    for definition, _ in standalone:
        if definition.id in ROLLUP_DETECTIONS:
            rollup_dependent_groups.add(_group_name_for(definition.id))

    prefetched_cands: dict[str, list[dict[str, Any]] | Exception] = {}
    cand_active_ids: dict[str, set[str]] = {}

    def _take_prefetched_or_run(
        key: str,
        fn: Callable[[], list[dict[str, Any]]],
        *,
        source: Literal["fact", "mixed"],
    ) -> list[dict[str, Any]]:
        if key in prefetched_cands:
            val = prefetched_cands.pop(key)
            if isinstance(val, Exception):
                raise val
            return val
        return trace.run(key, fn, source=source)

    def _prefetch_candidate_groups(grouped: Mapping[str, list[_QueryUnit]]) -> None:
        by_group: dict[str, list[_QueryUnit]] = {}
        for units in grouped.values():
            for unit in units:
                if unit.cand_key and unit.cand_sql:
                    gname = _group_name_for(unit.cand_key)
                    if gname != unit.cand_key:
                        by_group.setdefault(gname, []).append(unit)
        for gname, c_units in by_group.items():
            if len(c_units) < 2:
                continue
            if should_defer is not None and should_defer():
                exc = _InsightsDeferredError("Deferred: active API requests in flight")
                for unit in c_units:
                    if unit.cand_key:
                        prefetched_cands[unit.cand_key] = exc
                continue
            lat_unit = next((u for u in c_units if u.cand_key == "batch_latency_dim_window"), None)
            url_unit = next((u for u in c_units if u.cand_key == "batch_url_perf_candidates"), None)
            fused_lat_url_sql = ""
            if (
                lat_unit is not None
                and url_unit is not None
                and _has_compatible_mux_params(lat_unit)
                and _has_compatible_mux_params(url_unit)
                and "batch_latency_dim_window" in cand_active_ids
                and "batch_url_perf_candidates" in cand_active_ids
            ):
                from .batches import _build_latency_and_url_perf_candidates_fused

                fused_lat_url_sql = rewrite_materialized_cf(
                    _build_latency_and_url_perf_candidates_fused(
                        cand_active_ids["batch_latency_dim_window"],
                        cand_active_ids["batch_url_perf_candidates"],
                        filter_clause=filter_clause,
                        window_hours=window_hours,
                        window_start=window_start,
                        window_end=now,
                        row_sample_stride=row_sample_stride,
                    ),
                    params,
                    use_cf=use_cf,
                    table=table,
                )
            io_unit = next((u for u in c_units if u.cand_key == "batch_ip_outlier_candidates"), None)
            ia_unit = next((u for u in c_units if u.cand_key == "batch_ip_abuse_candidates"), None)
            fused_io_ia_sql = ""
            if (
                is_v2
                and io_unit is not None
                and ia_unit is not None
                and _has_compatible_mux_params(io_unit)
                and _has_compatible_mux_params(ia_unit)
                and cand_active_ids.get("batch_ip_outlier_candidates")
                and cand_active_ids.get("batch_ip_abuse_candidates")
            ):
                from .batches import _build_ip_outlier_and_abuse_candidates_fused

                fused_io_ia_sql = rewrite_materialized_cf(
                    _build_ip_outlier_and_abuse_candidates_fused(
                        cand_active_ids["batch_ip_outlier_candidates"],
                        cand_active_ids["batch_ip_abuse_candidates"],
                        filter_clause=filter_clause,
                        window_hours=window_hours,
                        window_start=window_start,
                        window_end=now,
                        row_sample_stride=row_sample_stride,
                        window_sample_plan=ip_outlier_window_sample_plan,
                        table=table,
                    ),
                    params,
                    use_cf=use_cf,
                    table=table,
                )
            branches: list[str] = []
            if fused_lat_url_sql:
                branches.append(fused_lat_url_sql)
            if fused_io_ia_sql:
                branches.append(fused_io_ia_sql)
            for unit in c_units:
                if fused_lat_url_sql and unit.cand_key in ("batch_latency_dim_window", "batch_url_perf_candidates"):
                    continue
                if fused_io_ia_sql and unit.cand_key in ("batch_ip_outlier_candidates", "batch_ip_abuse_candidates"):
                    continue
                branches.append(
                    f"SELECT '{unit.cand_key}' AS _q, formatRow('JSONEachRow', *) AS _r "
                    f"FROM ({_INSIGHT_MARKER_RE.sub('', unit.cand_sql, count=1).strip()})"
                )
            combined_sql = f"/* insight:{gname} */ " + " UNION ALL ".join(branches)
            try:
                raw_rows = trace.run(gname, lambda: _exec(combined_sql, params), source="fact")
                by_key: dict[str, list[dict[str, Any]]] = {unit.cand_key: [] for unit in c_units if unit.cand_key}
                for row in raw_rows:
                    tag = str(row.get("_q") or "")
                    if tag not in by_key:
                        continue
                    raw_json = row.get("_r")
                    decoded = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
                    if isinstance(decoded, dict):
                        by_key[tag].append(decoded)
                prefetched_cands.update(by_key)
            except Exception as exc:
                if _is_timeout_error(exc):
                    timeout_exc = _timeout_exc_for_cards(exc)
                    for unit in c_units:
                        if unit.cand_key:
                            prefetched_cands[unit.cand_key] = timeout_exc
                    continue
                # Leave prefetched_cands empty so each unit retries its candidate scan individually for isolation.
                continue

    rollup_multi_spans: dict[str, list[tuple[datetime, datetime]]] = {}
    window_rollup_multi_spans: dict[str, list[tuple[datetime, datetime]]] = {}
    early_grouped: dict[str, list[_QueryUnit]] = {}
    deferred_batches: list[tuple[DetectionBatch, list[tuple[InsightDefinition, Detection]]]] = []
    deferred_standalone: list[tuple[InsightDefinition, Detection]] = []
    for batch, members in batches:
        gname = _group_name_for(f"batch_{batch.name}")
        if gname in rollup_dependent_groups:
            deferred_batches.append((batch, members))
        else:
            early_grouped.setdefault(gname, []).append(_prepare_batch(batch, members))
    for definition, detection in standalone:
        gname = _group_name_for(definition.id)
        if gname in rollup_dependent_groups:
            deferred_standalone.append((definition, detection))
        else:
            early_grouped.setdefault(gname, []).append(_prepare_standalone(definition, detection))

    with ThreadPoolExecutor(max_workers=max(1, max_workers), thread_name_prefix="hs-insights") as pool:
        pool.submit(contextvars.copy_context().run, _prefetch_candidate_groups, early_grouped).result()
        early_futures = [
            pool.submit(contextvars.copy_context().run, partial(_run_group, g, u)) for g, u in early_grouped.items()
        ]
        coverage = fut_coverage.result() if fut_coverage is not None else (cached_coverage or [])
        window_coverage = (
            fut_window_coverage.result() if fut_window_coverage is not None else (cached_window_coverage or [])
        )
        rollup_multi_spans = _rollup_multi_spans(history[0] if history else {}, coverage, baseline_start, window_start)
        window_rollup_multi_spans = _rollup_multi_spans(
            history[0] if history else {}, window_coverage, window_start, now
        )
        for future in early_futures:
            group_cards, group_sampling = future.result()
            for insight_id, card in group_cards:
                cards_by_id[insight_id] = card
            _merge_sampling_meta(group_sampling)

        deferred_grouped: dict[str, list[_QueryUnit]] = {}
        for batch, members in deferred_batches:
            gname = _group_name_for(f"batch_{batch.name}")
            deferred_grouped.setdefault(gname, []).append(_prepare_batch(batch, members))
        for definition, detection in deferred_standalone:
            gname = _group_name_for(definition.id)
            deferred_grouped.setdefault(gname, []).append(_prepare_standalone(definition, detection))
        deferred_futures = []
        for g, u in deferred_grouped.items():
            if g.startswith("group_rollup_") and not all(unit.source == "mixed" for unit in u):
                for unit in u:
                    deferred_futures.append(pool.submit(contextvars.copy_context().run, partial(_run_unit, unit)))
            else:
                deferred_futures.append(pool.submit(contextvars.copy_context().run, partial(_run_group, g, u)))

        for future in deferred_futures:
            group_cards, group_sampling = future.result()
            for insight_id, card in group_cards:
                cards_by_id[insight_id] = card
            _merge_sampling_meta(group_sampling)
    cards = [cards_by_id[definition.id] for definition, _ in candidates]
    computed_at = now.isoformat()
    payload = build_insights_envelope(
        cards,
        window_start=window_start.isoformat(),
        window_end=computed_at,
        baseline_start=baseline_start.isoformat(),
        baseline_end=window_start.isoformat(),
        computed_at=computed_at,
        window_hours=window_hours,
        baseline_hours=baseline_hours,
        window_total_requests=window_total,
        estimates={"approximate": [definition.id for definition, _ in eligible]} if sampling_meta else None,
        **sampling_meta,
    )
    return payload, any(c.get("severity") == "error" for c in cards)


def _preserve_prior_non_error_cards(cache_key: tuple[Any, ...], payload: dict[str, Any]) -> dict[str, Any]:
    if (prior := _INSIGHTS_LAST_RESULT.get(cache_key)) is None:
        return payload
    prior_cards = {
        c["id"]: c
        for c in prior[0].get("insights", [])
        if isinstance(c, dict) and c.get("id") and c.get("severity") != "error"
    }
    if not prior_cards:
        return payload
    kept: list[str] = []
    merged_cards = []
    for card in payload.get("insights", []):
        if (
            isinstance(card, dict)
            and card.get("severity") == "error"
            and (prev := prior_cards.get(card.get("id"))) is not None
        ):
            kept.append(str(card.get("id")))
            merged_cards.append(prev)
        else:
            merged_cards.append(card)
    if not kept:
        return payload
    logger.warning("Preserving prior non-error insights cards after background failure: %s", kept)
    return {**payload, "insights": merged_cards}


def _has_timeout_error_card(payload: dict[str, Any]) -> bool:
    for card in payload.get("insights", []):
        if isinstance(card, dict) and card.get("severity") == "error":
            summary = str(card.get("summary") or "").lower()
            if "timeout" in summary or "timed out" in summary:
                return True
    return False


def _store(
    cache_key: tuple[Any, ...],
    payload: dict[str, Any],
    partial: bool,
    queries: list[Any],
    *,
    timed_out: bool = False,
) -> None:
    cached_queries = [{**q, "is_cached": True} if isinstance(q, dict) else q for q in queries]
    if partial:
        _INSIGHTS_PARTIAL_CACHE[cache_key] = (payload, cached_queries)
        if timed_out:
            _INSIGHTS_REFRESH_COOLDOWNS[cache_key] = time.monotonic()
    else:
        _INSIGHTS_CACHE[cache_key] = payload
        _INSIGHTS_TELEMETRY_CACHE[cache_key] = cached_queries
        _INSIGHTS_PARTIAL_CACHE.pop(cache_key, None)
        _INSIGHTS_REFRESH_COOLDOWNS.pop(cache_key, None)
    _INSIGHTS_LAST_RESULT[cache_key] = (payload, cached_queries, time.monotonic())
    _INSIGHTS_REFRESH_FAILURES.pop(cache_key, None)


def _start_or_join(
    cache_key: tuple[Any, ...],
    evaluate: Callable[..., tuple[dict[str, Any], bool]],
    *,
    interactive: bool,
    workload: str | None = None,
) -> _Job:
    """Return the evaluation for ``cache_key``, starting one in the background if none runs.

    ``interactive`` (a page waiting on a shape with no result) queues it on the cold pool; a job still
    queued on the refresh pool is also queued there, and whichever thread picks it up first runs it.
    Its queries run in ``workload``, by default the caller's, so a page that takes over a prewarm gets a page's share.
    """
    from backend.utils.telemetry import clear_queries, get_queries

    job = _Job(context=contextvars.copy_context())

    def publish(preview: dict[str, Any]) -> None:
        job.preview = preview
        job.meta_ready.set()

    def refresh() -> None:
        with _JOBS_LOCK:
            if job.started is not None:
                return
            job.started = time.monotonic()
        clear_queries()
        try:
            payload, partial = evaluate(on_meta=publish)
            queries = list(get_queries())
            timed_out = partial and _has_timeout_error_card(payload)
            if partial and current_workload() == BACKGROUND_WORKLOAD:
                payload = _preserve_prior_non_error_cards(cache_key, payload)
            if timed_out:
                _store(cache_key, payload, partial, queries, timed_out=True)
            else:
                _store(cache_key, payload, partial, queries)
            job.future.set_result((payload, queries))
        except BaseException as exc:
            _INSIGHTS_REFRESH_FAILURES[cache_key] = (exc, time.monotonic())
            job.future.set_exception(exc)
        finally:
            job.meta_ready.set()
            with _JOBS_LOCK:
                if _INSIGHTS_JOBS.get(cache_key) is job:
                    del _INSIGHTS_JOBS[cache_key]

    job.run = refresh
    with _JOBS_LOCK:
        existing = _INSIGHTS_JOBS.get(cache_key)
        if existing is None:
            _INSIGHTS_JOBS[cache_key] = job
            created = True
        elif interactive and existing.started is None and not existing.promoted:
            existing.promoted = True
            job, created = existing, False
        else:
            return existing
    run = workload_scope(workload or current_workload())(job.run)
    try:
        (_COLD_POOL if interactive else _REFRESH_POOL).submit(job.context.copy().run, run)
    except BaseException:
        if created:
            with _JOBS_LOCK:
                _INSIGHTS_JOBS.pop(cache_key, None)
        raise
    return job


def _job_result(cache_key: tuple[Any, ...], job: _Job) -> InsightsResponse:
    try:
        payload, queries = job.future.result()
    except BaseException:
        _INSIGHTS_REFRESH_FAILURES.pop(cache_key, None)
        raise
    return InsightsResponse.with_telemetry(
        **payload, debug_queries=[q.copy() if isinstance(q, dict) else q for q in queries]
    )


def insights_endpoint(
    service: HighScaleService,
    req: Any,
    clamp_start: str | None,
    clamp_end: str | None,
    mask_ips: bool = False,
    clamp_cache_key: str | None = None,
    force_refresh: bool = False,
    keep_finished_hours: bool = False,
    should_defer: Callable[[], bool] | None = None,
) -> InsightsResponse:
    """The Insights cards for a window, from the last evaluation or a new one.

    ``force_refresh`` always evaluates again and reads every request row again, unless ``keep_finished_hours``
    lets it reuse the hours whose request total has not changed.
    """
    from backend.utils.telemetry import get_queries

    window_hours = float(req.window_size_hrs)
    baseline_hours = float(req.baseline_hours)
    table = request_facts_read_table()
    req_filters = getattr(req, "filters", None)
    filter_clause, filter_params = (
        build_clickhouse_filters(req_filters, service_id=service.service_id, table=table) if req_filters else ("", {})
    )
    requested_end = getattr(req, "clamp_end", None) or getattr(req, "end_time", None)
    # Keep rolling analyst windows shared with prewarmers, but never merge explicit cutoffs.
    key_clamp = (
        (clamp_cache_key, normalize_cache_bound(clamp_start), normalize_cache_bound(clamp_end))
        if requested_end or (clamp_cache_key is None and (clamp_start or clamp_end))
        else resolve_clamp_cache_key(clamp_start, clamp_end, clamp_cache_key)
    )
    from backend import config as svcconfig

    enabled_fields = frozenset(svcconfig.active_log_field_ids(svcconfig.load_config(service.service_id) or {}))
    cache_key = _with_read_table_key(
        (
            service.service_id,
            id(service.client),
            window_hours,
            baseline_hours,
            key_clamp,
            int(mask_ips),
            filter_clause,
            tuple(sorted((k, str(v)) for k, v in filter_params.items())),
            tuple(sorted(enabled_fields)),
        ),
        table,
    )
    from backend.high_scale.ingest_controller import HighScaleService

    def evaluate(
        on_meta: Callable[[dict[str, Any]], None] | None = None,
        *,
        max_workers: int = _MAX_WORKERS,
        query_settings: Mapping[str, str] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        return _evaluate(
            service,
            window_hours,
            baseline_hours,
            clamp_start,
            clamp_end,
            mask_ips,
            filter_clause,
            filter_params,
            enabled_fields,
            on_meta,
            max_workers=max_workers,
            query_settings=query_settings,
            bypass_history_cache=force_refresh and not keep_finished_hours,
            should_defer=should_defer,
        )

    def evaluate_bg(on_meta: Callable[[dict[str, Any]], None] | None = None) -> tuple[dict[str, Any], bool]:
        return evaluate(
            on_meta,
            max_workers=_BACKGROUND_MAX_WORKERS,
            query_settings={"max_threads": _BACKGROUND_QUERY_MAX_THREADS},
        )

    if not isinstance(service, HighScaleService):
        get_queries()
        payload, _ = evaluate_bg() if force_refresh else evaluate()
        return InsightsResponse.with_telemetry(**payload)
    if force_refresh:
        return _job_result(cache_key, _start_or_join(cache_key, evaluate_bg, interactive=False))

    cached = _INSIGHTS_CACHE.get(cache_key)
    cached_telemetry = _INSIGHTS_TELEMETRY_CACHE.get(cache_key)
    if cached is None and (partial := _INSIGHTS_PARTIAL_CACHE.get(cache_key)) is not None:
        cached, cached_telemetry = partial
    if cached is not None:
        cached_queries = [q.copy() if isinstance(q, dict) else q for q in (cached_telemetry or [])]
        return InsightsResponse.with_telemetry(
            **cached, is_cached=True, cache_age_seconds=0, debug_queries=cached_queries
        )
    if (last := _INSIGHTS_LAST_RESULT.get(cache_key)) is not None:
        payload, last_queries, stored_at = last
        failure, failed_at = _INSIGHTS_REFRESH_FAILURES.get(cache_key) or (None, 0.0)
        cooldown_at = _INSIGHTS_REFRESH_COOLDOWNS.get(cache_key)
        now_mono = time.monotonic()
        in_cooldown = (failure is not None and (now_mono - failed_at) < _REFRESH_TIMEOUT_COOLDOWN_SECONDS) or (
            cooldown_at is not None and (now_mono - cooldown_at) < _REFRESH_TIMEOUT_COOLDOWN_SECONDS
        )
        if not in_cooldown:
            _start_or_join(cache_key, evaluate_bg, interactive=False, workload=BACKGROUND_WORKLOAD)
        return InsightsResponse.with_telemetry(
            **payload,
            is_cached=True,
            cache_age_seconds=int(now_mono - stored_at),
            refreshing=not in_cooldown,
            refresh_error=_failure_message(failure) if isinstance(failure, Exception) else None,
            debug_queries=[q.copy() if isinstance(q, dict) else q for q in last_queries],
        )
    if (failed := _INSIGHTS_REFRESH_FAILURES.pop(cache_key, None)) is not None:
        failure, failed_at = failed
        if time.monotonic() - failed_at < _FAILURE_REPLAY_SECONDS:
            raise failure
    job = _start_or_join(cache_key, evaluate, interactive=True)
    # The wait counts from when the scan starts, not from when it was queued.
    began = job.started if job.started is not None else time.monotonic()
    _wait_futures([job.future], timeout=max(0.0, began + _COLD_WAIT_SECONDS - time.monotonic()))
    if job.future.done():
        return _job_result(cache_key, job)
    if job.started is not None:
        job.meta_ready.wait(max(0.0, job.started + _COLD_WAIT_SECONDS + _META_WAIT_SECONDS - time.monotonic()))
        if job.future.done():
            return _job_result(cache_key, job)
    if job.preview is not None:
        return InsightsResponse.with_telemetry(**job.preview)
    # Queued, or still reading history and fields: no detections are known yet.
    baseline_start, window_start, now = _window(window_hours, baseline_hours, clamp_start, clamp_end)
    return InsightsResponse.with_telemetry(
        **build_insights_envelope(
            [],
            window_start=window_start.isoformat(),
            window_end=now.isoformat(),
            baseline_start=baseline_start.isoformat(),
            baseline_end=window_start.isoformat(),
            computed_at="",
            window_hours=window_hours,
            baseline_hours=baseline_hours,
            pending=True,
        )
    )


compute_clickhouse_insights = insights_endpoint


def _bucket_interval(total_hours: float) -> str:
    return select_insight_bucket_interval(total_hours, clickhouse=True)


def _contiguous_hour_spans_sec(hours: Sequence[int]) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    for h in sorted(hours):
        if spans and h == spans[-1][1]:
            spans[-1] = (spans[-1][0], h + 3600)
        else:
            spans.append((h, h + 3600))
    return spans


def _uncovered_hour_clauses(
    scan_start_ts: int, window_end_ts: int, covered_spans: Sequence[tuple[int, int]]
) -> list[str]:
    clauses: list[str] = []
    cursor = scan_start_ts
    for lo, hi in covered_spans:
        if lo > cursor:
            clauses.append(
                f"(event_timestamp >= toDateTime({cursor}, 'UTC') AND event_timestamp < toDateTime({lo}, 'UTC'))"
            )
        cursor = max(cursor, hi)
    if cursor < window_end_ts:
        clauses.append(f"event_timestamp >= toDateTime({cursor}, 'UTC')")
    return clauses


def _cache_collapse_covered_hours(
    service: HighScaleService, baseline_start: datetime, now: datetime
) -> tuple[list[int], dict[int, SettledHourMarker]]:
    if not is_real_clickhouse_client(service.client):
        return [], {}
    first_full_h = int(ceil_utc_hour(baseline_start).timestamp())
    last_full_h = int(floor_utc_hour(now).timestamp())
    if first_full_h >= last_full_h:
        return [], {}
    del_gen = batch_delete_generation()
    client_tok = client_cache_token(service.client)
    table = request_facts_read_table()
    candidates: dict[int, dict[str, Any]] = {}
    pg_miss_hours: list[int] = []
    from_pg: set[int] = set()
    for h in range(first_full_h, last_full_h, 3600):
        cached_h = _INSIGHTS_HOUR_HISTORY_CACHE.get(
            _hour_history_key(service.service_id, client_tok, del_gen, h, table)
        )
        if cached_h is not None:
            candidates[h] = cached_h
        else:
            pg_miss_hours.append(h)
    if pg_miss_hours:
        from backend.high_scale.postgres_control.insights_hour_cache import load_insights_hour_history

        pg_entries = load_insights_hour_history(service.service_id, del_gen, table, pg_miss_hours)
        for h, pg_h in pg_entries.items():
            candidates[h] = pg_h
            from_pg.add(h)
    if not candidates:
        return [], {}
    min_h = min(candidates)
    max_h = max(candidates) + 3600
    hour_requests = _requests_by_hour(
        service,
        datetime.fromtimestamp(min_h, UTC),
        datetime.fromtimestamp(max_h, UTC),
        service.client.execute,
    )
    if hour_requests is None:
        return [], {}
    verified_candidates: dict[int, dict[str, Any]] = {}
    for h, cached_h in sorted(candidates.items()):
        if cached_h.get("requests") != hour_requests.get(h, 0):
            continue
        if h in from_pg:
            _INSIGHTS_HOUR_HISTORY_CACHE[_hour_history_key(service.service_id, client_tok, del_gen, h, table)] = (
                cached_h
            )
        verified_candidates[h] = cached_h
    if not verified_candidates:
        return [], {}
    non_empty_hours = [h for h, entry in verified_candidates.items() if not entry.get("empty")]
    settled_verified: dict[int, SettledHourMarker] = {}
    if non_empty_hours:
        raw_settled = read_settled_hours(
            service.client,
            service.service_id,
            datetime.fromtimestamp(min(non_empty_hours), UTC),
            datetime.fromtimestamp(max(non_empty_hours) + 3600, UTC),
        )
        for h, info in raw_settled.items():
            entry = verified_candidates.get(h)
            if entry is None or entry.get("empty"):
                continue
            raw_count = int(entry.get("row_count") or 0)
            entry_cs = int(str(entry.get("batch_checksum") or "0")) & _UINT64_MASK
            if info.source_rows == raw_count and (info.batch_checksum & _UINT64_MASK) == entry_cs:
                settled_verified[h] = info
    coverage_shapes_sig = ",".join(sorted(ROLLUP_SHAPES))
    covered: list[int] = []
    for h, cached_h in sorted(verified_candidates.items()):
        if cached_h.get("empty"):
            covered.append(h)
            continue
        if h in settled_verified:
            covered.append(h)
            continue
        raw_count = int(cached_h.get("row_count") or 0)
        raw_cs = cached_h.get("batch_checksum") or "0"
        cov_key = _hour_coverage_key(service.service_id, client_tok, del_gen, h, raw_count, raw_cs, table)
        h_rows = _INSIGHTS_HOUR_COVERAGE_CACHE.get(cov_key)
        if h_rows is None:
            if raw_count > 0 and cached_h.get("coverage_shapes_sig") == coverage_shapes_sig:
                h_rows = [
                    {
                        "shape": shape,
                        "hour": h,
                        "covered_rows": raw_count,
                        "batch_checksum": int(raw_cs),
                    }
                    for shape in ROLLUP_SHAPES
                ]
                _INSIGHTS_HOUR_COVERAGE_CACHE[cov_key] = h_rows
            else:
                continue
        if raw_count == 0 and not h_rows:
            covered.append(h)
            continue
        if any(
            str(r.get("shape")) == "url_cache"
            and int(str(r["covered_rows"] if "covered_rows" in r else r["row_count"])) == raw_count
            and int(str(r["batch_checksum"])) == int(str(raw_cs))
            for r in h_rows
        ):
            covered.append(h)
    return covered, settled_verified


def _settled_args_for_hours(
    hours: Sequence[int],
    settled_verified: Mapping[int, SettledHourMarker],
) -> tuple[tuple[tuple[int, int], ...] | None, tuple[tuple[int, int], ...] | None]:
    if not settled_verified:
        return None, None
    s_pairs = tuple((h, settled_verified[h].generation) for h in sorted(hours) if h in settled_verified)
    if not s_pairs:
        return None, None
    u_hours = [h for h in hours if h not in settled_verified]
    u_spans = tuple(_contiguous_hour_spans_sec(u_hours))
    return s_pairs, u_spans


def cache_collapse_detail_endpoint(
    service: HighScaleService, req: Any, clamp_start: str | None, clamp_end: str | None, mask_ips: bool = False
) -> CacheCollapseDetailResponse:
    """Hit/miss timeline, disposition breakdown and recent misses for one URL, as on the standard path."""
    window_hours = float(req.window_size_hrs)
    baseline_hours = float(req.baseline_hours)
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    req_ts_sql = request_timestamp_sql(table)
    baseline_start, window_start, now = _window(window_hours, baseline_hours, clamp_start, clamp_end)
    scan_start = baseline_start.replace(microsecond=0)
    fact_scope = " AND ".join(visible_fact_clauses("request", table=table))
    clauses = [
        fact_scope,
        "url = {url:String}",
        "event_timestamp >= {scan_start:DateTime64(3)}",
        "event_timestamp < {window_end:DateTime64(3)}",
    ]
    if baseline_start.microsecond:
        clauses.append(f"{req_ts_sql} >= {{baseline_start:DateTime64(3)}}")
    if now.microsecond:
        clauses.append(f"{req_ts_sql} < {{window_end:DateTime64(3)}}")
    scope = " AND ".join(clauses)
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "url": req.url,
        "baseline_start": baseline_start,
        "scan_start": scan_start,
        "window_start": window_start,
        "window_end": now,
    }
    use_cf = _use_materialized_cf(service.client)
    cache = "custom_fields['cache']"
    sample_w = _sample_weight_sql(table)
    hit, miss, passed = ch_outcome_in(cache, "hit"), ch_outcome_in(cache, "miss"), ch_outcome_in(cache, "pass")
    r_hit, r_miss, r_pass = (
        ch_outcome_in("cf_cache", "hit"),
        ch_outcome_in("cf_cache", "miss"),
        ch_outcome_in("cf_cache", "pass"),
    )
    window_timestamp = req_ts_sql if window_start.microsecond else "event_timestamp"
    is_w = f"{window_timestamp} >= {{window_start:DateTime64(3)}}"
    is_b = f"{window_timestamp} < {{window_start:DateTime64(3)}}"
    covered_hours, settled_verified = _cache_collapse_covered_hours(service, baseline_start, now)
    scan_start_ts = int(scan_start.timestamp())
    window_end_ts = int(now.timestamp()) + (1 if now.microsecond else 0)

    w_floor = int(floor_utc_hour(window_start).timestamp())
    w_ceil = int(ceil_utc_hour(window_start).timestamp())
    rate_hours = [h for h in covered_hours if h + 3600 <= w_floor or h >= w_ceil]
    if rate_hours:
        rate_spans = _contiguous_hour_spans_sec(rate_hours)
        rate_settled, rate_unsettled = _settled_args_for_hours(rate_hours, settled_verified)
        params["rate_rollup_start"] = datetime.fromtimestamp(rate_spans[0][0], UTC)
        params["rate_rollup_end"] = datetime.fromtimestamp(rate_spans[-1][1], UTC)
        rate_extra_prewhere = (
            f" AND {_pk_range_or_expr(rate_spans, column='bucket_start')}"
            if len(rate_spans) > 1 and not rate_settled
            else ""
        )
        rate_from = scoped_effective_rollup_from_sql(
            "url_cache",
            "rate_rollup_start",
            "rate_rollup_end",
            columns=("bucket_start", "url", "cf_cache", "request_count"),
            extra_prewhere=rate_extra_prewhere,
            settled_hours=rate_settled,
            unsettled_spans=rate_unsettled,
        )
        rollup_rates_sql = (
            "SELECT "
            f"sumIf(request_count, bucket_start >= {{window_start:DateTime64(3)}} AND {r_hit}) AS w_hits, "
            f"sumIf(request_count, bucket_start >= {{window_start:DateTime64(3)}} AND {r_miss}) AS w_miss, "
            f"sumIf(request_count, bucket_start >= {{window_start:DateTime64(3)}} AND {r_pass}) AS w_pass, "
            "sumIf(request_count, bucket_start >= {window_start:DateTime64(3)}) AS w_total, "
            f"sumIf(request_count, bucket_start < {{window_start:DateTime64(3)}} AND {r_hit}) AS b_hits, "
            f"sumIf(request_count, bucket_start < {{window_start:DateTime64(3)}} AND {r_miss}) AS b_miss, "
            f"sumIf(request_count, bucket_start < {{window_start:DateTime64(3)}} AND {r_pass}) AS b_pass, "
            "sumIf(request_count, bucket_start < {window_start:DateTime64(3)}) AS b_total "
            f"FROM {rate_from} WHERE url = {{url:String}}"
        )
        uncovered_rate_clauses = _uncovered_hour_clauses(scan_start_ts, window_end_ts, rate_spans)
        if uncovered_rate_clauses:
            raw_rates_sql = rewrite_materialized_cf(
                "SELECT "
                f"sumIf({sample_w}, {is_w} AND {hit}) AS w_hits, sumIf({sample_w}, {is_w} AND {miss}) AS w_miss, "
                f"sumIf({sample_w}, {is_w} AND {passed}) AS w_pass, sumIf({sample_w}, {is_w}) AS w_total, "
                f"sumIf({sample_w}, {is_b} AND {hit}) AS b_hits, sumIf({sample_w}, {is_b} AND {miss}) AS b_miss, "
                f"sumIf({sample_w}, {is_b} AND {passed}) AS b_pass, sumIf({sample_w}, {is_b}) AS b_total "
                f"FROM {table} PREWHERE {scope} AND ({' OR '.join(uncovered_rate_clauses)})",
                params,
                use_cf=use_cf,
                table=table,
            )
            rates_body = f"{rollup_rates_sql} UNION ALL {raw_rates_sql}"
        else:
            rates_body = rollup_rates_sql
        rates_sql = (
            "/* insight:cache_collapse_rates */ SELECT "
            "sum(w_hits) AS w_hits, sum(w_miss) AS w_miss, sum(w_pass) AS w_pass, sum(w_total) AS w_total, "
            "sum(b_hits) AS b_hits, sum(b_miss) AS b_miss, sum(b_pass) AS b_pass, sum(b_total) AS b_total "
            f"FROM ({rates_body})"
        )
    else:
        rates_sql = rewrite_materialized_cf(
            "/* insight:cache_collapse_rates */ SELECT "
            f"sumIf({sample_w}, {is_w} AND {hit}) AS w_hits, sumIf({sample_w}, {is_w} AND {miss}) AS w_miss, "
            f"sumIf({sample_w}, {is_w} AND {passed}) AS w_pass, sumIf({sample_w}, {is_w}) AS w_total, "
            f"sumIf({sample_w}, {is_b} AND {hit}) AS b_hits, sumIf({sample_w}, {is_b} AND {miss}) AS b_miss, "
            f"sumIf({sample_w}, {is_b} AND {passed}) AS b_pass, sumIf({sample_w}, {is_b}) AS b_total "
            f"FROM {table} PREWHERE {scope}",
            params,
            use_cf=use_cf,
            table=table,
        )

    total_hours = window_hours + baseline_hours
    bucket_interval = _bucket_interval(total_hours)
    # Only use the hourly rollup when timeline buckets are >= 1 hour; <= 48h uses 1m/5m/15m buckets.
    if covered_hours and total_hours > 48:
        tl_spans = _contiguous_hour_spans_sec(covered_hours)
        tl_settled, tl_unsettled = _settled_args_for_hours(covered_hours, settled_verified)
        params["tl_rollup_start"] = datetime.fromtimestamp(tl_spans[0][0], UTC)
        params["tl_rollup_end"] = datetime.fromtimestamp(tl_spans[-1][1], UTC)
        tl_extra_prewhere = (
            f" AND {_pk_range_or_expr(tl_spans, column='bucket_start')}" if len(tl_spans) > 1 and not tl_settled else ""
        )
        tl_from = scoped_effective_rollup_from_sql(
            "url_cache",
            "tl_rollup_start",
            "tl_rollup_end",
            columns=("bucket_start", "url", "cf_cache", "request_count"),
            extra_prewhere=tl_extra_prewhere,
            settled_hours=tl_settled,
            unsettled_spans=tl_unsettled,
        )
        rollup_tl_sql = (
            f"SELECT toStartOfInterval(bucket_start, {bucket_interval}) AS bucket, "
            f"sum(request_count) AS total_requests, sumIf(request_count, {r_hit}) AS real_hits, "
            f"sumIf(request_count, {r_miss}) AS misses "
            f"FROM {tl_from} WHERE url = {{url:String}} GROUP BY bucket"
        )
        uncovered_tl_clauses = _uncovered_hour_clauses(scan_start_ts, window_end_ts, tl_spans)
        if uncovered_tl_clauses:
            raw_tl_sql = rewrite_materialized_cf(
                f"SELECT toStartOfInterval(event_timestamp, {bucket_interval}) AS bucket, "
                f"sum({sample_w}) AS total_requests, sumIf({sample_w}, {hit}) AS real_hits, "
                f"sumIf({sample_w}, {miss}) AS misses "
                f"FROM {table} PREWHERE {scope} AND ({' OR '.join(uncovered_tl_clauses)}) GROUP BY bucket",
                params,
                use_cf=use_cf,
                table=table,
            )
            tl_body = f"{rollup_tl_sql} UNION ALL {raw_tl_sql}"
        else:
            tl_body = rollup_tl_sql
        timeline_sql = (
            "/* insight:cache_collapse_timeline */ SELECT bucket, "
            "sum(total_requests) AS total_requests, sum(real_hits) AS real_hits, sum(misses) AS misses "
            f"FROM ({tl_body}) GROUP BY bucket ORDER BY bucket ASC"
        )
    else:
        timeline_sql = rewrite_materialized_cf(
            "/* insight:cache_collapse_timeline */ SELECT "
            f"toStartOfInterval(event_timestamp, {bucket_interval}) AS bucket, "
            f"sum({sample_w}) AS total_requests, sumIf({sample_w}, {hit}) AS real_hits, "
            f"sumIf({sample_w}, {miss}) AS misses "
            f"FROM {table} PREWHERE {scope} GROUP BY bucket ORDER BY bucket ASC",
            params,
            use_cf=use_cf,
            table=table,
        )
    ip_select = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip" if is_v2 else "client_ip AS ip"
    status_select = "toInt32(`_cf_status`) AS status" if is_v2 else "toInt32OrNull(custom_fields['status']) AS status"
    miss_sql = rewrite_materialized_cf(
        f"/* insight:cache_collapse_misses */ SELECT {req_ts_sql} AS timestamp, "
        f"{cache} AS cache, custom_fields['pop'] AS pop, {ip_select}, {status_select} "
        f"FROM {table} PREWHERE {scope} WHERE {miss} ORDER BY timestamp DESC LIMIT 50",
        params,
        use_cf=use_cf,
        table=table,
    )
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="hs-cache-collapse") as pool:
        fut_rates = pool.submit(contextvars.copy_context().run, service.client.execute, rates_sql, params)
        fut_timeline = pool.submit(contextvars.copy_context().run, service.client.execute, timeline_sql, params)
        fut_misses = pool.submit(contextvars.copy_context().run, service.client.execute, miss_sql, params)
        rates_row = fut_rates.result()[0]
        timeline_rows = fut_timeline.result()
        miss_rows = fut_misses.result()
    rates = tuple(
        int(round(float(rates_row[key] or 0)))
        for key in ("w_hits", "w_miss", "w_pass", "w_total", "b_hits", "b_miss", "b_pass", "b_total")
    )
    rounded_timeline = [
        {
            **row,
            "total_requests": int(round(float(row.get("total_requests") or 0))),
            "real_hits": int(round(float(row.get("real_hits") or 0))),
            "misses": int(round(float(row.get("misses") or 0))),
        }
        if isinstance(row, Mapping)
        else (
            row[0],
            int(round(float(row[1] or 0))),
            int(round(float(row[2] or 0))),
            int(round(float(row[3] or 0))),
        )
        for row in timeline_rows
    ]
    return CacheCollapseDetailResponse.with_telemetry(
        **shape_cache_collapse_detail(
            req.url,
            rates,  # type: ignore[arg-type]
            rounded_timeline,
            miss_rows,
            mask_ips=mask_ips,
            include_has_data=True,
            iso_formatter=_iso_or_empty,
        )
    )
