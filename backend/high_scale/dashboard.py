"""High-scale dashboard header metrics, time series, and panel aggregates."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import batched
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from backend.core.cache_state import ch_outcome_in, ch_ratio, ch_ratio_predicates
from backend.core.catalog import VALID_NAME_RE, get_hs_dashboard_bucket_groups
from backend.core.clickhouse import ClickHouseError
from backend.core.clickhouse.client import batch_delete_generation, has_non_publication_subquery
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_STRING_CF_KEYS,
    REQUEST_FACTS_V2_TABLE,
    ROLLUP_HOUR_DIMENSIONS,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.fos_client import search_matching_asn_ints
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    _BOOLEAN_DIMENSIONS,
    _FIELD_DIMENSIONS,
    _INT_CARD_FIELDS,
    _ROUNDED_INT_DIMENSIONS,
    _UNSUPPORTED,
    _VCL_ENUM_DECODE_MAP,
    _VIRTUAL_CSV_COLUMNS,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    _column,
    clickhouse_string_literal,
    coerce_dashboard_card_value,
    event_time_order,
    is_plain_request_dimension,
    is_real_clickhouse_client,
    normalize_cache_bound,
    normalize_request_dimension_values,
    request_filter_clauses,
    unpublished_batch_fence_sql,
    v2_typed_cf_string_expr,
    visible_fact_clauses,
    visible_publication_fence_sql,
)
from backend.high_scale._common import (
    range_value as _range_value,
)
from backend.high_scale.aggregate_query import (
    _CLEAN_PAIRS_REF,
    _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE,
    _CLIENT_IP_PIGEONHOLE_MAX_CANDIDATES,
    _CLIENT_IP_PIGEONHOLE_SEED,
    _PLAN_UNSET,
    AggregateRequest,
    AggregateResponse,
    _aggregate_response,
    _hourly_edge_time_clause,
    _hourly_rollup_plan_cte,
    _hourly_rollup_v2_sql,
    _HourlyRollupPlan,
    _is_clickhouse_timeout,
    _resolve_hourly_rollup_plan,
    can_use_hourly_rollup,
    hourly_rollup_params,
    hourly_rollup_sql,
    query_clickhouse_aggregate,
    query_clickhouse_aggregates_batch,
)
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.capture import capture_mask
from backend.models.analytics import (
    AggregatesRequest,
    FieldValuesRequest,
)
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.repositories.utils.response_shaping import (
    chart_interval_seconds,
    enrich_asn_rows,
    normalize_chart_interval,
)
from backend.utils.countries import COUNTRY_MAP
from backend.utils.pop_utils import _STATIC_POP_GEO_FALLBACK, get_pop_location_map

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_DASHBOARD_BUCKET_GROUPS = get_hs_dashboard_bucket_groups()


import concurrent.futures
import contextvars
import copy
import logging
import math
import os
import threading
from functools import partial

from backend.models.analytics import (
    AggregatesResponse,
    FieldAggregate,
    FieldTopEntry,
    FieldValuesResponse,
    MapPoint,
    TimeSeriesPoint,
)
from backend.models.common import ResponseCacheObservation
from backend.repositories.utils.response_cache import cache_result, coalesce
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry, SWRTTLCache
from backend.utils.date_utils import ensure_utc, parse_iso_utc, safe_iso

logger = logging.getLogger(__name__)

_HS_DASHBOARD_CACHE_TTL = float(os.getenv("HS_DASHBOARD_CACHE_TTL_SECONDS", "60"))
_dashboard_memo = ResponseMemo(ttl=_HS_DASHBOARD_CACHE_TTL, maxsize=128, prewarmer=False, invalidate_on_ingest=False)
CacheRegistry.register("hs_dashboard_aggregates_memo", _dashboard_memo.cache)

_HS_HEADER_METRICS_CACHE_TTL = float(os.getenv("HS_HEADER_METRICS_CACHE_TTL_SECONDS", "15"))
_HS_HEADER_METRICS_STALE_TTL = float(os.getenv("HS_HEADER_METRICS_STALE_TTL_SECONDS", "600"))
_header_metrics_cache: SWRTTLCache[tuple[str, int], dict[str, Any]] = SWRTTLCache(
    maxsize=128,
    ttl_seconds=_HS_HEADER_METRICS_CACHE_TTL,
    stale_ttl_seconds=_HS_HEADER_METRICS_STALE_TTL,
)
CacheRegistry.register("hs_header_metrics_cache", _header_metrics_cache)

_header_metrics_lock = threading.Lock()
_header_metrics_refreshing: set[tuple[str, int]] = set()
_HEADER_METRICS_SWR_ENABLED = True
_FORCE_SWR_IN_TESTS = False

_REQUEST_AGG_WEIGHT = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
_RUM_ERROR_AGG_WEIGHT = "if(w_error_count > 0, w_error_count, toFloat64(error_count))"
_SAMPLE_PROB = "toFloat64OrNull(nullIf(custom_fields['sample_prob'], ''))"
_REQUEST_WEIGHT = (
    f"ifNull(if(isNotNull({_SAMPLE_PROB}) AND isFinite({_SAMPLE_PROB}) "
    f"AND {_SAMPLE_PROB} > 0 AND {_SAMPLE_PROB} <= 1, 1.0 / {_SAMPLE_PROB}, 1.0), 1.0)"
)
_IPW_APPROX_NOTE = "Request counts are inverse-probability estimates from sample_prob."


def _header_tables() -> dict[str, str]:
    return {
        "request": request_facts_read_table(),
        "rum_vitals": "rum_vitals_facts",
        "rum_errors": "rum_error_facts",
    }


def _sample_prob_expr(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    return "`_cf_sample_prob`" if target == REQUEST_FACTS_V2_TABLE else _SAMPLE_PROB


def _request_weight_expr(table: str | None = None) -> str:
    prob = _sample_prob_expr(table)
    return f"ifNull(if(isNotNull({prob}) AND isFinite({prob}) AND {prob} > 0 AND {prob} <= 1, 1.0 / {prob}, 1.0), 1.0)"


def _min_sample_prob_expr(table: str | None = None) -> str:
    prob = _sample_prob_expr(table)
    return f"minIf({prob}, isNotNull({prob}) AND isFinite({prob}) AND {prob} > 0 AND {prob} < 1)"


def _weighted_count(condition: str | None = None, *, table: str | None = None) -> str:
    weight = _request_weight_expr(table)
    aggregate = f"sumIf({weight}, {condition})" if condition else f"sum({weight})"
    return f"toUInt64(round({aggregate}))"


def _normalize_extent_iso(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return ensure_utc(value).isoformat()
    raw = str(value).strip()
    if not raw:
        return None
    try:
        parsed = parse_iso_utc(raw)
        return parsed.isoformat() if parsed is not None else raw
    except ValueError:
        return raw


def _watermark_extent(value: datetime | None) -> str | None:
    return ensure_utc(value).isoformat() if isinstance(value, datetime) else None


def _parse_extent_row(row: Mapping[str, Any] | None) -> tuple[int, str | None, str | None]:
    if not row:
        return 0, None, None
    total_rows = int(row.get("total_rows") or 0)
    if total_rows == 0:
        return 0, None, None
    return (
        total_rows,
        _normalize_extent_iso(row.get("earliest_log_at")),
        _normalize_extent_iso(row.get("latest_log_at")),
    )


@dataclass(frozen=True)
class _ExtentSource:
    label: str
    table: str
    domain: str
    count_expr: str = "count()"
    ts_col: str = "event_timestamp"


def _unpublished_predicate(client: Any, source_id: str, domain: str, domain_param: str) -> str:
    if is_real_clickhouse_client(client) and callable(getattr(client, "unpublished_batch_clause", None)):
        if (clause := client.unpublished_batch_clause(source_id, domain, domain_param)) is not None:
            return clause
    return unpublished_batch_fence_sql(domain_param)


def _every_row_extent(src: _ExtentSource) -> str:
    """The service's row count and first and last event, without scanning system.parts."""
    in_order_asc = event_time_order("ASC") if src.ts_col == "event_timestamp" else f"{src.ts_col} ASC"
    in_order_desc = event_time_order("DESC") if src.ts_col == "event_timestamp" else f"{src.ts_col} DESC"
    own = f"FROM {src.table} WHERE service_id={{service_id:String}}"
    return (
        f"(SELECT count() {own}) AS total_rows, "
        f"(SELECT {src.ts_col} {own} ORDER BY {in_order_asc} LIMIT 1) AS earliest_log_at, "
        f"(SELECT {src.ts_col} {own} ORDER BY {in_order_desc} LIMIT 1) AS latest_log_at"
    )


_STALE_UNPUBLISHED_DIRECT_THRESHOLD = 25
# Stay well below ClickHouse Poco's 128 KiB HTML form field limit (39 bytes per UUID literal).
_STALE_UNPUBLISHED_ARRAY_CHUNK_SIZE = 2000
# Concatenate multiple <= 2,000-UUID form fields in SQL to avoid saturating the
# bloom_filter(0.01) index across repeated scans while keeping query/form sizes bounded.
_STALE_UNPUBLISHED_MAX_CHUNKS_PER_QUERY = 16
_ACTIVE_UNPUBLISHED_LITERAL_LIMIT = 250
# Keys include (token, source_id, table, delete_gen, batch_id, version), so a long TTL avoids
# re-scanning immutable abandoned batches every 5 minutes while still invalidating on retries/deletes.
_stale_unpublished_extents: BoundedTTLCache[tuple[int, str, str, int, str, int], tuple[int, str | None, str | None]] = (
    BoundedTTLCache(maxsize=32768, ttl_seconds=86400.0)
)
CacheRegistry.register("high_scale.dashboard._stale_unpublished_extents", _stale_unpublished_extents)
# Striped single-flight locks prevent concurrent cold-cache callers from duplicating full-table stale scans.
_stale_unpublished_locks = tuple(threading.Lock() for _ in range(64))

_YYYYMMDD_RE = re.compile(r"^\d{8}$")
# Keys are (client_token, table, partition, service_id, delete_gen); values are (part_set_sig, raw_row_count).
_partition_row_counts: BoundedTTLCache[tuple[int, str, str, str, int], tuple[str, int]] = BoundedTTLCache(
    maxsize=16384, ttl_seconds=86400.0
)
CacheRegistry.register("high_scale.dashboard._partition_row_counts", _partition_row_counts)
_partition_count_locks = tuple(threading.Lock() for _ in range(64))


def _fetch_partition_signatures(client: Any, tables: Sequence[str], *, tag: str) -> dict[str, dict[str, str]]:
    unique_tables = sorted(set(tables))
    if not unique_tables:
        return {}
    tbl_params = {f"pt_{i}": tbl for i, tbl in enumerate(unique_tables)}
    tbl_in = ", ".join(f"{{{k}:String}}" for k in tbl_params)
    try:
        rows = (
            client.execute(
                f"/* {tag}:parts */ "
                "SELECT table, partition, count() AS part_count, sum(rows) AS total_part_rows, "
                "toUInt64(max(toUnixTimestamp(modification_time))) AS max_mod, "
                "groupBitXor(cityHash64(name, rows, toUnixTimestamp(modification_time))) AS parts_sig "
                "FROM system.parts "
                f"WHERE database = currentDatabase() AND table IN ({tbl_in}) AND active = 1 "
                "GROUP BY table, partition",
                tbl_params,
            )
            or []
        )
    except Exception:
        return {}
    by_table: dict[str, dict[str, str]] = {}
    invalid_tables: set[str] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        tbl = str(row.get("table") or "")
        part = str(row.get("partition") or "")
        if not tbl or tbl in invalid_tables:
            continue
        if not _YYYYMMDD_RE.fullmatch(part):
            invalid_tables.add(tbl)
            by_table.pop(tbl, None)
            continue
        sig = (
            f"{int(row.get('part_count') or 0)}:{int(row.get('total_part_rows') or 0)}:"
            f"{int(row.get('max_mod') or 0)}:{int(row.get('parts_sig') or 0)}"
        )
        by_table.setdefault(tbl, {})[part] = sig
    return by_table


def _partitioned_total_rows(
    client: Any,
    source_id: str,
    src: _ExtentSource,
    part_sigs: Mapping[str, str],
    *,
    today_utc: str,
    tag: str,
) -> int:
    token = client_cache_token(client)
    delete_gen = batch_delete_generation()
    closed_parts = sorted(p for p in part_sigs if p < today_utc)
    open_parts = sorted(p for p in part_sigs if p >= today_utc)
    total = 0
    uncached_closed: list[str] = []
    for part in closed_parts:
        hit = _partition_row_counts.get((token, src.table, part, source_id, delete_gen))
        if hit is not None and hit[0] == part_sigs[part]:
            total += hit[1]
        else:
            uncached_closed.append(part)
    if uncached_closed or open_parts:
        lock_key = (token, source_id, src.table, delete_gen)
        with _partition_count_locks[hash(lock_key) % len(_partition_count_locks)]:
            still_closed: list[str] = []
            for part in uncached_closed:
                hit = _partition_row_counts.get((token, src.table, part, source_id, delete_gen))
                if hit is not None and hit[0] == part_sigs[part]:
                    total += hit[1]
                else:
                    still_closed.append(part)
            to_scan = sorted([*still_closed, *open_parts])
            if to_scan:
                part_in = ", ".join(f"'{p}'" for p in to_scan)
                rows = (
                    client.execute(
                        f"/* {tag}:parts_count:{src.label} */ "
                        "SELECT _partition_id AS partition_id, count() AS total_rows "
                        f"FROM {src.table} "
                        f"WHERE service_id={{service_id:String}} AND _partition_id IN ({part_in}) "
                        "GROUP BY _partition_id",
                        {"service_id": source_id},
                    )
                    or []
                )
                counts: dict[str, int] = {
                    str(r.get("partition_id") or ""): int(r.get("total_rows") or 0)
                    for r in rows
                    if isinstance(r, Mapping)
                }
                for part in still_closed:
                    cnt = counts.get(part, 0)
                    _partition_row_counts[(token, src.table, part, source_id, delete_gen)] = (part_sigs[part], cnt)
                    total += cnt
                for part in open_parts:
                    total += counts.get(part, 0)
    return total


def _cached_row_extent(src: _ExtentSource, total_rows: int) -> str:
    in_order_asc = event_time_order("ASC") if src.ts_col == "event_timestamp" else f"{src.ts_col} ASC"
    in_order_desc = event_time_order("DESC") if src.ts_col == "event_timestamp" else f"{src.ts_col} DESC"
    own = f"FROM {src.table} WHERE service_id={{service_id:String}}"
    return (
        f"toUInt64({int(total_rows)}) AS total_rows, "
        f"(SELECT {src.ts_col} {own} ORDER BY {in_order_asc} LIMIT 1) AS earliest_log_at, "
        f"(SELECT {src.ts_col} {own} ORDER BY {in_order_desc} LIMIT 1) AS latest_log_at"
    )


def _fetch_non_visible_batches(
    client: Any, source_id: str, domains: Sequence[str]
) -> dict[str, dict[str, tuple[int, bool]]] | None:
    if not domains:
        return {}
    shared_fn = getattr(client, "get_non_visible_batches", None)
    if callable(shared_fn):
        return shared_fn(source_id, domains)
    stale_s = max(300, int(getattr(client, "_pub_fence_stale_s", 300)))
    dom_params = {f"nv_dom_{i}": dom for i, dom in enumerate(sorted(set(domains)))}
    dom_in = ", ".join(f"{{{k}:String}}" for k in dom_params)
    try:
        rows = (
            client.execute(
                "SELECT domain, batch_id, manifest_version AS latest_version, "
                f"toUInt8(updated_at < now() - INTERVAL {stale_s} SECOND) AS is_stale "
                "FROM high_scale_batch_publications FINAL "
                f"WHERE service_id={{service_id:String}} AND domain IN ({dom_in}) "
                "AND publication_state != 'visible'",
                {"service_id": source_id, **dom_params},
            )
            or []
        )
    except Exception:
        return None
    by_domain: dict[str, dict[str, tuple[int, bool]]] = {dom: {} for dom in domains}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        dom = str(row.get("domain") or "")
        raw_bid = str(row.get("batch_id") or "")
        if dom not in by_domain:
            continue
        try:
            bid = str(UUID(raw_bid))
        except ValueError:
            continue
        version = int(row.get("latest_version") or 0)
        is_stale = int(row.get("is_stale") or 0) == 1
        prev = by_domain[dom].get(bid)
        if prev is None:
            by_domain[dom][bid] = (version, is_stale)
        else:
            by_domain[dom][bid] = (max(prev[0], version), prev[1] and is_stale)
    return by_domain


def _source_extents_with_cached_stale(
    client: Any,
    source_id: str,
    sources: Sequence[_ExtentSource],
    non_visible: Mapping[str, Mapping[str, tuple[int, bool]]],
    *,
    tag: str,
) -> dict[str, tuple[int, str | None, str | None]]:
    params: dict[str, Any] = {"service_id": source_id}
    selects: list[str] = []
    token = client_cache_token(client)
    delete_gen = batch_delete_generation()
    cached_hidden: dict[str, list[tuple[int, str | None, str | None]]] = {}
    uncached_stale_by_label: dict[str, tuple[_ExtentSource, list[tuple[str, int]]]] = {}
    part_sigs_by_table = _fetch_partition_signatures(
        client,
        [src.table for src in sources if src.ts_col == "event_timestamp"],
        tag=tag,
    )
    today_utc = datetime.now(UTC).strftime("%Y%m%d")
    zero_labels: set[str] = set()
    for idx, src in enumerate(sources):
        params[f"domain_{idx}"] = src.domain
        cols = (
            f"{src.count_expr} AS total_rows, min({src.ts_col}) AS earliest_log_at, "
            f"max({src.ts_col}) AS latest_log_at FROM {src.table} WHERE service_id={{service_id:String}}"
        )
        has_pub_state = src.table != REQUEST_FACTS_V2_TABLE
        pub_vis = "publication_state = 'visible' AND " if has_pub_state else ""
        if src.ts_col == "event_timestamp" and (table_sigs := part_sigs_by_table.get(src.table)):
            part_total = _partitioned_total_rows(client, source_id, src, table_sigs, today_utc=today_utc, tag=tag)
            if part_total <= 0:
                cached_hidden[src.label] = []
                zero_labels.add(src.label)
                continue
            selects.append(f"SELECT '{src.label}' AS domain, 'all' AS part, {_cached_row_extent(src, part_total)}")
        else:
            selects.append(f"SELECT '{src.label}' AS domain, 'all' AS part, {_every_row_extent(src)}")
        if has_pub_state:
            selects.append(
                f"SELECT '{src.label}' AS domain, 'pending' AS part, {cols} AND publication_state != 'visible'"
            )
        cached_parts: list[tuple[int, str | None, str | None]] = []
        uncached_stale: list[tuple[str, int]] = []
        active_ids: list[str] = []
        stale_versions: dict[str, int] = {}
        for bid, (version, is_stale) in non_visible.get(src.domain, {}).items():
            if is_stale:
                cache_key = (token, source_id, src.table, delete_gen, bid, version)
                hit = _stale_unpublished_extents.get(cache_key)
                if hit is not None:
                    cached_parts.append(hit)
                else:
                    stale_versions[bid] = version
            else:
                active_ids.append(bid)
        if stale_versions:
            known_empty_fn = getattr(client, "known_empty_stale_batches", None)
            known_empty = known_empty_fn(source_id, src.domain, stale_versions) if callable(known_empty_fn) else set()
            for bid, version in stale_versions.items():
                if bid in known_empty:
                    empty_extent: tuple[int, str | None, str | None] = (0, None, None)
                    _stale_unpublished_extents[(token, source_id, src.table, delete_gen, bid, version)] = empty_extent
                    cached_parts.append(empty_extent)
                else:
                    uncached_stale.append((bid, version))
        cached_hidden[src.label] = cached_parts
        if uncached_stale:
            uncached_stale_by_label[src.label] = (src, uncached_stale)
        if active_ids:
            if len(active_ids) <= _ACTIVE_UNPUBLISHED_LITERAL_LIMIT:
                literals = ", ".join(f"toUUID('{bid}')" for bid in sorted(active_ids))
                active_pred = f"batch_id IN ({literals})"
            else:
                active_pred = unpublished_batch_fence_sql(f"domain_{idx}")
            selects.append(f"SELECT '{src.label}' AS domain, 'unpublished' AS part, {cols} AND {pub_vis}{active_pred}")
    rows = client.execute(f"/* {tag} */ " + " UNION ALL ".join(selects), params) if selects else []
    by_part = {
        (str(row.get("domain")), str(row.get("part"))): row
        for row in rows
        if isinstance(row, Mapping) and row.get("domain")
    }
    for label in zero_labels:
        by_part[(label, "all")] = {"domain": label, "part": "all", "total_rows": 0}
    for label, (src, stale_entries) in uncached_stale_by_label.items():
        has_pub_state = src.table != REQUEST_FACTS_V2_TABLE
        pub_vis = "publication_state = 'visible' AND " if has_pub_state else ""
        lock_key = (token, source_id, src.table, delete_gen)
        with _stale_unpublished_locks[hash(lock_key) % len(_stale_unpublished_locks)]:
            still_uncached: list[tuple[str, int]] = []
            for bid, version in stale_entries:
                hit = _stale_unpublished_extents.get((token, source_id, src.table, delete_gen, bid, version))
                if hit is not None:
                    cached_hidden[label].append(hit)
                else:
                    still_uncached.append((bid, version))
            if not still_uncached:
                continue
            ordered_stale = sorted(still_uncached)
            stale_rows: list[Mapping[str, Any]] = []
            request_fn = getattr(client, "_request", None)
            if len(ordered_stale) > _STALE_UNPUBLISHED_DIRECT_THRESHOLD and callable(request_fn):
                from backend.core.clickhouse.params import _parameter

                encoded_service_id = _parameter(source_id)
                chunks = [
                    ordered_stale[start : start + _STALE_UNPUBLISHED_ARRAY_CHUNK_SIZE]
                    for start in range(0, len(ordered_stale), _STALE_UNPUBLISHED_ARRAY_CHUNK_SIZE)
                ]
                for group in batched(chunks, _STALE_UNPUBLISHED_MAX_CHUNKS_PER_QUERY):
                    param_data: dict[str, str] = {"param_service_id": encoded_service_id}
                    if len(group) == 1:
                        in_expr = "{batch_ids:Array(UUID)}"
                        param_data["param_batch_ids"] = "[" + ",".join(f"'{bid}'" for bid, _ in group[0]) + "]"
                    else:
                        placeholders: list[str] = []
                        for idx, chunk in enumerate(group):
                            name = f"b{idx}"
                            placeholders.append(f"{{{name}:Array(UUID)}}")
                            param_data[f"param_{name}"] = "[" + ",".join(f"'{bid}'" for bid, _ in chunk) + "]"
                        in_expr = f"arrayConcat({', '.join(placeholders)})"
                    query = (
                        f"/* {tag}:stale:{label} */ "
                        f"SELECT toString(batch_id) AS batch_id_str, count() AS total_rows, "
                        f"min({src.ts_col}) AS earliest_log_at, max({src.ts_col}) AS latest_log_at "
                        f"FROM {src.table} "
                        f"PREWHERE service_id={{service_id:String}} AND {pub_vis}batch_id IN {in_expr} "
                        "GROUP BY batch_id"
                    )
                    stale_rows.extend(
                        request_fn(
                            "execute",
                            data={"query": query, **param_data},
                            settings={"max_execution_time": "120"},
                        )
                        or []
                    )
            else:
                stale_params: dict[str, Any] = {"service_id": source_id}
                for start in range(0, len(ordered_stale), _STALE_UNPUBLISHED_ARRAY_CHUNK_SIZE):
                    chunk = ordered_stale[start : start + _STALE_UNPUBLISHED_ARRAY_CHUNK_SIZE]
                    literals = ", ".join(f"toUUID('{bid}')" for bid, _ in chunk)
                    stale_rows.extend(
                        client.execute(
                            f"/* {tag}:stale:{label} */ "
                            f"SELECT toString(batch_id) AS batch_id_str, count() AS total_rows, "
                            f"min({src.ts_col}) AS earliest_log_at, max({src.ts_col}) AS latest_log_at "
                            f"FROM {src.table} "
                            f"PREWHERE service_id={{service_id:String}} AND {pub_vis}batch_id IN ({literals}) "
                            "GROUP BY batch_id",
                            stale_params,
                        )
                        or []
                    )
            found_stale: dict[str, tuple[int, str | None, str | None]] = {
                str(r.get("batch_id_str") or ""): _parse_extent_row(r) for r in stale_rows if isinstance(r, Mapping)
            }
            for bid, version in still_uncached:
                extent = found_stale.get(bid, (0, None, None))
                _stale_unpublished_extents[(token, source_id, src.table, delete_gen, bid, version)] = extent
                cached_hidden[label].append(extent)

    out: dict[str, tuple[int, str | None, str | None]] = {}
    for idx, src in enumerate(sources):
        total, earliest, latest = _parse_extent_row(by_part.get((src.label, "all")))
        hidden = [
            _parse_extent_row(by_part.get((src.label, "pending"))),
            _parse_extent_row(by_part.get((src.label, "unpublished"))),
            *cached_hidden[src.label],
        ]
        total -= sum(part[0] for part in hidden)
        if total <= 0:
            out[src.label] = (0, None, None)
            continue
        if any(_iso_at_or_past(part[1], earliest, earlier=True) for part in hidden):
            earliest = _published_edge(client, src, params, f"domain_{idx}", "ASC")
        elif earliest is None:
            earliest = _far_edge(client, src, params, f"domain_{idx}", "ASC")
        if any(_iso_at_or_past(part[2], latest, earlier=False) for part in hidden):
            latest = _published_edge(client, src, params, f"domain_{idx}", "DESC")
        elif latest is None:
            latest = _far_edge(client, src, params, f"domain_{idx}", "DESC")
        out[src.label] = (total, earliest, latest)
    return out


def _source_extents(
    client: Any, source_id: str, sources: Sequence[_ExtentSource], *, tag: str
) -> dict[str, tuple[int, str | None, str | None]]:
    """Published extents as every row minus rows of unpublished batches, so no fence scans all ``batch_id``s."""
    if (
        is_real_clickhouse_client(client)
        and not hasattr(client, "responses")
        and all(src.count_expr == "count()" for src in sources)
        and (non_visible := _fetch_non_visible_batches(client, source_id, [src.domain for src in sources])) is not None
    ):
        return _source_extents_with_cached_stale(client, source_id, sources, non_visible, tag=tag)
    params: dict[str, Any] = {"service_id": source_id}
    selects: list[str] = []
    for idx, src in enumerate(sources):
        params[f"domain_{idx}"] = src.domain
        unpublished_pred = _unpublished_predicate(client, source_id, src.domain, f"domain_{idx}")
        cols = (
            f"{src.count_expr} AS total_rows, min({src.ts_col}) AS earliest_log_at, "
            f"max({src.ts_col}) AS latest_log_at FROM {src.table} WHERE service_id={{service_id:String}}"
        )
        every_row = _every_row_extent(src) if src.count_expr == "count()" else cols
        has_pub_state = src.table != REQUEST_FACTS_V2_TABLE
        selects.append(f"SELECT '{src.label}' AS domain, 'all' AS part, {every_row}")
        if has_pub_state:
            selects.append(
                f"SELECT '{src.label}' AS domain, 'pending' AS part, {cols} AND publication_state != 'visible'"
            )
            selects.append(
                f"SELECT '{src.label}' AS domain, 'unpublished' AS part, {cols} "
                f"AND publication_state = 'visible' AND {unpublished_pred}"
            )
        else:
            selects.append(f"SELECT '{src.label}' AS domain, 'unpublished' AS part, {cols} AND {unpublished_pred}")
    rows = client.execute(f"/* {tag} */ " + " UNION ALL ".join(selects), params)
    by_part = {
        (str(row.get("domain")), str(row.get("part"))): row
        for row in rows
        if isinstance(row, Mapping) and row.get("domain")
    }
    out: dict[str, tuple[int, str | None, str | None]] = {}
    for idx, src in enumerate(sources):
        all_row = by_part.get((src.label, "all"))
        if src.count_expr == "count()":
            total, earliest, latest = _parse_extent_row(all_row)
            hidden = [_parse_extent_row(by_part.get((src.label, part))) for part in ("pending", "unpublished")]
            total -= sum(part[0] for part in hidden)
        else:
            all_f = float(all_row.get("total_rows") or 0.0) if all_row else 0.0
            earliest = _normalize_extent_iso(all_row.get("earliest_log_at")) if all_row and all_f > 0 else None
            latest = _normalize_extent_iso(all_row.get("latest_log_at")) if all_row and all_f > 0 else None
            hidden = []
            hidden_sum = 0.0
            for part in ("pending", "unpublished"):
                prow = by_part.get((src.label, part))
                pf = float(prow.get("total_rows") or 0.0) if prow else 0.0
                hidden_sum += pf
                hidden.append(
                    (
                        int(round(pf)),
                        _normalize_extent_iso(prow.get("earliest_log_at")) if prow and pf > 0 else None,
                        _normalize_extent_iso(prow.get("latest_log_at")) if prow and pf > 0 else None,
                    )
                )
            total = int(round(all_f - hidden_sum))
        if total <= 0:
            out[src.label] = (0, None, None)
            continue
        if any(_iso_at_or_past(part[1], earliest, earlier=True) for part in hidden):
            earliest = _published_edge(client, src, params, f"domain_{idx}", "ASC")
        elif earliest is None:
            earliest = _far_edge(client, src, params, f"domain_{idx}", "ASC")
        if any(_iso_at_or_past(part[2], latest, earlier=False) for part in hidden):
            latest = _published_edge(client, src, params, f"domain_{idx}", "DESC")
        elif latest is None:
            latest = _far_edge(client, src, params, f"domain_{idx}", "DESC")
        out[src.label] = (total, earliest, latest)
    return out


def _iso_at_or_past(hidden: str | None, edge: str | None, *, earlier: bool) -> bool:
    if hidden is None or edge is None:
        return False
    h, e = datetime.fromisoformat(hidden), datetime.fromisoformat(edge)
    return h <= e if earlier else h >= e


def _published_edge(
    client: Any, src: _ExtentSource, params: dict[str, Any], param: str, order: Literal["ASC", "DESC"]
) -> str | None:
    unpublished_pred = _unpublished_predicate(client, str(params["service_id"]), src.domain, param)
    in_order = event_time_order(order) if src.ts_col == "event_timestamp" else f"{src.ts_col} {order}"
    pub_filter = "AND publication_state = 'visible' " if src.table != REQUEST_FACTS_V2_TABLE else ""
    rows = client.execute(
        f"SELECT {src.ts_col} AS edge FROM {src.table} WHERE service_id={{service_id:String}} "
        f"{pub_filter}AND NOT ({unpublished_pred}) "
        f"ORDER BY {in_order} LIMIT 1",
        params,
    )
    return _normalize_extent_iso(rows[0].get("edge")) if rows else None


# The header refreshes every few seconds, and finding an end this far from the table's reads all the service's times.
_far_edges: BoundedTTLCache[tuple[int, str, str, str, str], str] = BoundedTTLCache(maxsize=512, ttl_seconds=600.0)
CacheRegistry.register("high_scale.dashboard._far_edges", _far_edges)


def _far_edge(
    client: Any, src: _ExtentSource, params: dict[str, Any], param: str, order: Literal["ASC", "DESC"]
) -> str | None:
    """An end of a service that started later than the table's first hour or has been quiet for its last one."""
    key = (client_cache_token(client), str(params["service_id"]), src.label, src.table, order)
    if (known := _far_edges.get(key)) is not None:
        return known
    edge = _published_edge(client, src, params, param, order)
    if edge is not None:
        _far_edges[key] = edge
    return edge


def _query_source_extents(
    client: Any,
    source_id: str,
    table_name: str,
    *,
    domain: str,
    count_expr: str = "count()",
    ts_col: str = "event_timestamp",
) -> tuple[int, str | None, str | None]:
    src = _ExtentSource(domain, table_name, domain, count_expr, ts_col)
    return _source_extents(client, source_id, [src], tag=f"hs_dashboard:extent:{domain}")[domain]


def _query_all_source_extents(
    client: Any,
    source_id: str,
    *,
    include_rum: bool = True,
) -> dict[str, tuple[int, str | None, str | None]]:
    header_tables = _header_tables()
    tables = header_tables if include_rum else {"request": header_tables["request"]}
    sources = [_ExtentSource(domain, table, domain) for domain, table in tables.items()]
    if hasattr(client, "responses"):
        return _source_extents(client, source_id, sources, tag="hs_dashboard:header_metrics:all")
    flight_key = (
        f"hs_header_extents:{client_cache_token(client)}:{source_id}:"
        f"{int(include_rum)}:{','.join(f'{d}={t}' for d, t in sorted(tables.items()))}"
    )
    extents, _ = coalesce(
        flight_key,
        lambda: _source_extents(client, source_id, sources, tag="hs_dashboard:header_metrics:all"),
    )
    return dict(extents)


def _compute_header_metrics(service: HighScaleService, *, use_pool: bool) -> dict[str, Any]:
    from backend import config as svcconfig

    try:
        cfg = svcconfig.load_config(service.service_id)
    except Exception:
        cfg = None
    rum_enabled = True if cfg is None else svcconfig.is_rum_enabled(cfg)
    header_tables = _header_tables()
    tables = header_tables if rum_enabled else {"request": header_tables["request"]}

    totals: dict[str, int] = {"request": 0, "rum_vitals": 0, "rum_errors": 0}
    earliest: dict[str, str | None] = {"request": None, "rum_vitals": None, "rum_errors": None}
    latest: dict[str, str | None] = {"request": None, "rum_vitals": None, "rum_errors": None}
    if use_pool:
        extents = _query_all_source_extents(service.client, service.service_id, include_rum=rum_enabled)
        for domain in tables:
            totals[domain], earliest[domain], latest[domain] = extents[domain]
    else:
        for domain, table in tables.items():
            totals[domain], earliest[domain], latest[domain] = _query_source_extents(
                service.client, service.service_id, table, domain=domain
            )

    if rum_enabled and totals.get("rum_errors", 0) == 0:
        agg_total, agg_earliest, agg_latest = _query_source_extents(
            service.client,
            service.service_id,
            "rum_error_aggregates",
            domain="rum_errors_aggregate",
            count_expr=f"sum({_RUM_ERROR_AGG_WEIGHT})",
            ts_col="bucket_start",
        )
        if agg_total > 0:
            totals["rum_errors"] = agg_total
            earliest["rum_errors"] = agg_earliest
            latest["rum_errors"] = agg_latest

    rum_total = totals["rum_vitals"] + totals["rum_errors"]
    rum_earliest_values = [earliest["rum_vitals"], earliest["rum_errors"]]
    rum_latest_values = [latest["rum_vitals"], latest["rum_errors"]]
    rum_earliest = min((value for value in rum_earliest_values if value is not None), default=None)
    rum_latest = max((value for value in rum_latest_values if value is not None), default=None)
    request_total = totals["request"]
    request_earliest = earliest["request"]
    request_latest = latest["request"]

    req_sync: str | None = None
    rum_sync: str | None = None
    try:
        from backend.core.metadata.usage_log import latest_cron_per_task

        latest_crons = latest_cron_per_task(service.service_id)
        req_sync = max(
            (
                str(latest_crons[t]["started_at"])
                for t in ("log_discovery", "commit", "ledger_sweep")
                if t in latest_crons and latest_crons[t].get("started_at")
            ),
            default=None,
        )
        rum_sync = max(
            (
                str(latest_crons[t]["started_at"])
                for t in ("rum_discovery", "rum_sync", "ledger_rum_sweep")
                if t in latest_crons and latest_crons[t].get("started_at")
            ),
            default=None,
        )
    except Exception:
        pass

    try:
        from backend.core.metadata.base import get_con

        con = get_con(service.service_id)
        cursor_rows = con.execute(
            "SELECT domain, MAX(updated_at) FROM high_scale_source_cursors WHERE service_id = ? GROUP BY domain",
            (service.service_id,),
        ).fetchall()
        for dom, updated_at in cursor_rows:
            ts_iso = _normalize_extent_iso(updated_at)
            if not ts_iso:
                continue
            if dom == "request":
                req_sync = max(req_sync, ts_iso) if req_sync else ts_iso
            elif str(dom).startswith("rum"):
                rum_sync = max(rum_sync, ts_iso) if rum_sync else ts_iso
    except Exception:
        pass

    return {
        "request": {
            "earliest_log_at": request_earliest,
            "latest_log_at": request_latest,
            "total_rows": request_total,
            "last_sync_at": req_sync,
        },
        "rum": {
            "earliest_log_at": rum_earliest,
            "latest_log_at": rum_latest,
            "total_rows": rum_total,
            "last_sync_at": rum_sync,
        },
        "earliest_log_at": request_earliest,
        "latest_log_at": request_latest,
        "local_rows": request_total + rum_total,
    }


def header_metrics(service: HighScaleService) -> dict[str, Any]:
    """Return visible ClickHouse row counts and event-time extents for the header."""
    cache_key = (service.service_id, client_cache_token(service.client))
    use_cache = not hasattr(service.client, "responses")
    if use_cache and (cached := _header_metrics_cache.get(cache_key)) is not None:
        return copy.deepcopy(cached)

    swr_active = _HEADER_METRICS_SWR_ENABLED and (not os.getenv("PYTEST_CURRENT_TEST") or _FORCE_SWR_IN_TESTS)
    if use_cache and swr_active and (stale := _header_metrics_cache.get_stale(cache_key)) is not None:
        with _header_metrics_lock:
            already_refreshing = cache_key in _header_metrics_refreshing
            if not already_refreshing:
                _header_metrics_refreshing.add(cache_key)
        if not already_refreshing:

            def _refresh() -> None:
                def _run() -> None:
                    try:
                        fresh = _compute_header_metrics(service, use_pool=True)
                        _header_metrics_cache.set(cache_key, copy.deepcopy(fresh))
                    except Exception:
                        logger.debug(
                            "Background header_metrics refresh failed for %s",
                            service.service_id,
                            exc_info=True,
                        )
                    finally:
                        try:
                            from backend.core.metadata import pg_pool

                            pg_pool.release_thread_connection()
                        except Exception:
                            pass
                        with _header_metrics_lock:
                            _header_metrics_refreshing.discard(cache_key)

                contextvars.Context().run(_run)

            threading.Thread(
                target=_refresh,
                name=f"hs-header-metrics-{service.service_id}",
                daemon=True,
            ).start()
        return copy.deepcopy(stale)

    if not use_cache:
        return _compute_header_metrics(service, use_pool=False)

    def _compute_and_store() -> dict[str, Any]:
        if (inner := _header_metrics_cache.get(cache_key)) is not None:
            return copy.deepcopy(inner)
        fresh = _compute_header_metrics(service, use_pool=True)
        _header_metrics_cache.set(cache_key, copy.deepcopy(fresh))
        return fresh

    result, is_leader = coalesce(f"hs_header_metrics:{cache_key}", _compute_and_store)
    return result if is_leader else copy.deepcopy(result)


def _aggregate(
    service: HighScaleService,
    *,
    start_time: str | None,
    end_time: str | None,
    dimension: str,
    watermark,
    limit: int = 10,
):
    start = _range_value(start_time)
    end = _range_value(end_time)
    return query_clickhouse_aggregate(
        service.client,
        AggregateRequest(service_id=service.service_id, domain="request", start=start, end=end, dimension=dimension),
        watermark=watermark,
        limit=limit,
    )


_normalize_chart_interval = normalize_chart_interval


def _coarsen_1s_interval(norm_interval: str, start: datetime | None, end: datetime | None) -> str:
    if norm_interval == "1 second" and start is not None and end is not None:
        span = end - start
        if span >= timedelta(hours=24):
            return "1 hour"
        if span > timedelta(hours=6):
            return "1 minute"
    return norm_interval


# Cache state is always logged; URL is optional and status can be null.
_REQUEST_COUNT_DIMENSION = "cache"


_ROLLUP_CHART_METRICS = frozenset({"5xx", "4xx", "hit_rate"})


def _agg_chart_metric_time_series(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    norm_interval: str,
    metric: str,
    *,
    edge_slices: Sequence[tuple[datetime, datetime]] = (),
    table: str | None = None,
    hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET,
) -> list[TimeSeriesPoint]:
    start = _range_value(start_time)
    end = _range_value(end_time)
    agg_table = request_aggregates_read_table()
    agg_fence = visible_publication_fence_sql("request_aggregate", client=service.client, service_id=service.service_id)
    bucket_seconds = chart_interval_seconds(norm_interval, default=60)
    dimension = "cache" if metric == "hit_rate" else "status"
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "bucket_seconds": bucket_seconds,
        "metric_dimension": dimension,
    }
    if metric == "hit_rate":
        num_pred, den_pred = ch_ratio_predicates("hit_ratio", "value")
        agg_select = f"sumIf({_REQUEST_AGG_WEIGHT}, {num_pred}) AS num, sumIf({_REQUEST_AGG_WEIGHT}, {den_pred}) AS den"
    elif metric == "5xx":
        agg_select = (
            f"sumIf({_REQUEST_AGG_WEIGHT}, toInt32OrZero(value) >= 500 AND toInt32OrZero(value) <= 599) AS num, "
            "toFloat64(0) AS den"
        )
    else:
        agg_select = (
            f"sumIf({_REQUEST_AGG_WEIGHT}, toInt32OrZero(value) >= 400 AND toInt32OrZero(value) <= 499) AS num, "
            "toFloat64(0) AS den"
        )

    clauses = [
        "service_id={service_id:String}",
        "dimension={metric_dimension:String}",
        agg_fence,
    ]
    if start is not None:
        clauses.append("bucket_start >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        clauses.append("bucket_start < {end:DateTime64(3)}")
        params["end"] = end

    rows: list[dict[str, Any]] = []
    hourly_bounds = (
        can_use_hourly_rollup(service.client, "request", start, end)
        if bucket_seconds >= 3600 and bucket_seconds % 3600 == 0
        else None
    )
    if hourly_bounds is not None and start is not None and end is not None:
        h_start, h_end = hourly_bounds
        start_utc = start.astimezone(UTC)
        end_utc = end.astimezone(UTC)
        h_params = {**params, **hourly_rollup_params(h_start, h_end)}
        edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
        plan = (
            _resolve_hourly_rollup_plan(service.client, service.service_id, h_start, h_end)
            if hourly_plan is _PLAN_UNSET
            else hourly_plan
        )
        cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
        union_sql = (
            _hourly_rollup_v2_sql(
                select=f"bucket_start, {agg_select}",
                where="dimension={metric_dimension:String}",
                group_by="bucket_start",
                plan=plan,
                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
            if plan is not None
            else hourly_rollup_sql(
                service.client,
                service.service_id,
                select=f"bucket_start, {agg_select}",
                where="dimension={metric_dimension:String}",
                group_by="bucket_start",
            )
        )
        if edge_clause is not None:
            union_sql += (
                f" UNION ALL SELECT bucket_start, {agg_select} FROM {agg_table} "
                "WHERE service_id={service_id:String} AND dimension={metric_dimension:String} "
                f"AND {edge_clause} AND {agg_fence} GROUP BY bucket_start"
            )
        try:
            rows = list(
                service.client.execute(
                    f"{cte_prefix}SELECT toStartOfInterval(bucket_start, INTERVAL {{bucket_seconds:UInt32}} SECOND) AS chart_bucket, "
                    f"sum(num) AS num, sum(den) AS den FROM ({union_sql}) "
                    "GROUP BY chart_bucket ORDER BY chart_bucket",
                    h_params,
                )
                or []
            )
        except Exception as exc:
            if _is_clickhouse_timeout(exc):
                raise
            rows = []
    if not rows:
        rows = list(
            service.client.execute(
                "SELECT toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND) AS chart_bucket, "
                f"{agg_select} FROM {agg_table} WHERE {' AND '.join(clauses)} "
                "GROUP BY chart_bucket ORDER BY chart_bucket",
                params,
            )
            or []
        )

    merged: dict[str, list[float]] = {}
    canonical: dict[str, str] = {}
    for r in rows:
        ts_str = safe_iso(r["chart_bucket"]) or str(r["chart_bucket"])
        parsed = parse_iso_utc(ts_str)
        key = parsed.isoformat() if parsed is not None else ts_str
        acc = merged.setdefault(key, [0.0, 0.0])
        acc[0] += float(r.get("num") or 0.0)
        acc[1] += float(r.get("den") or 0.0)
        canonical.setdefault(key, ts_str)

    if edge_slices and (interval_sql := _interval_sql_expr(norm_interval)) is not None:
        target = request_facts_read_table() if table is None else table
        is_v2 = target == REQUEST_FACTS_V2_TABLE
        edge_params: dict[str, Any] = {"service_id": service.service_id}
        edge_time_sql = _edge_time_clause(edge_slices, edge_params)
        edge_fence = visible_publication_fence_sql(
            "request", client=service.client, service_id=service.service_id, table=target
        )
        edge_weight = _request_weight_expr(target)
        if metric == "hit_rate":
            e_num_pred, e_den_pred = ch_ratio_predicates("hit_ratio", _CACHE)
            edge_sel = f"sumIf({edge_weight}, {e_num_pred}) AS num, sumIf({edge_weight}, {e_den_pred}) AS den"
        elif metric == "5xx":
            status_cond = (
                "`_cf_status` >= 500 AND `_cf_status` <= 599"
                if is_v2
                else "custom_fields['status'] >= '500' AND custom_fields['status'] <= '599'"
            )
            edge_sel = f"sumIf({edge_weight}, {status_cond}) AS num, toFloat64(0) AS den"
        else:
            status_cond = (
                "`_cf_status` >= 400 AND `_cf_status` <= 499"
                if is_v2
                else "custom_fields['status'] >= '400' AND custom_fields['status'] <= '499'"
            )
            edge_sel = f"sumIf({edge_weight}, {status_cond}) AS num, toFloat64(0) AS den"
        edge_rows = service.client.execute(
            f"SELECT {interval_sql} AS chart_bucket, {edge_sel} FROM {target} "
            f"WHERE service_id={{service_id:String}} AND {edge_fence} AND {edge_time_sql} "
            "GROUP BY chart_bucket ORDER BY chart_bucket",
            edge_params,
        )
        for r in edge_rows or []:
            ts_str = safe_iso(r["chart_bucket"]) or str(r["chart_bucket"])
            parsed = parse_iso_utc(ts_str)
            key = parsed.isoformat() if parsed is not None else ts_str
            acc = merged.setdefault(key, [0.0, 0.0])
            acc[0] += float(r.get("num") or 0.0)
            acc[1] += float(r.get("den") or 0.0)
            canonical.setdefault(key, ts_str)

    points: list[TimeSeriesPoint] = []
    for key in sorted(merged):
        num, den = merged[key]
        if metric == "hit_rate":
            if den <= 0.0:
                continue
            points.append(TimeSeriesPoint(time=canonical[key], value=round(num * 100.0 / den, 2)))
        else:
            points.append(TimeSeriesPoint(time=canonical[key], value=num))
    return points


def _time_series(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    chart_interval: str,
    *,
    hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET,
) -> list[TimeSeriesPoint]:
    start = _range_value(start_time)
    end = _range_value(end_time)
    clauses = [
        "service_id={service_id:String}",
        "dimension={count_dimension:String}",
        visible_publication_fence_sql("request_aggregate"),
    ]
    interval_norm = _normalize_chart_interval(chart_interval, default="1 minute")
    bucket_seconds = chart_interval_seconds(interval_norm, default=60)
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "bucket_seconds": bucket_seconds,
        "count_dimension": _REQUEST_COUNT_DIMENSION,
    }
    if start is not None:
        clauses.append("bucket_start >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        clauses.append("bucket_start < {end:DateTime64(3)}")
        params["end"] = end
    rows: list[dict[str, Any]] = []
    agg_table = request_aggregates_read_table()
    hourly_bounds = (
        can_use_hourly_rollup(service.client, "request", start, end)
        if bucket_seconds >= 3600 and bucket_seconds % 3600 == 0
        else None
    )
    if hourly_bounds is not None and start is not None and end is not None:
        h_start, h_end = hourly_bounds
        start_utc = start.astimezone(UTC)
        end_utc = end.astimezone(UTC)
        h_params = {**params, **hourly_rollup_params(h_start, h_end)}
        edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
        plan = (
            _resolve_hourly_rollup_plan(service.client, service.service_id, h_start, h_end)
            if hourly_plan is _PLAN_UNSET
            else hourly_plan
        )
        cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
        union_sql = (
            _hourly_rollup_v2_sql(
                select=f"bucket_start, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                where="dimension={count_dimension:String}",
                group_by="bucket_start",
                plan=plan,
                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
            if plan is not None
            else hourly_rollup_sql(
                service.client,
                service.service_id,
                select=f"bucket_start, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                where="dimension={count_dimension:String}",
                group_by="bucket_start",
            )
        )
        if edge_clause is not None:
            union_sql += (
                f" UNION ALL SELECT bucket_start, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt FROM {agg_table} "
                "WHERE service_id={service_id:String} AND dimension={count_dimension:String} "
                f"AND {edge_clause} AND {visible_publication_fence_sql('request_aggregate')} "
                "GROUP BY bucket_start"
            )
        try:
            rows = service.client.execute(
                f"{cte_prefix}SELECT toStartOfInterval(bucket_start, INTERVAL {{bucket_seconds:UInt32}} SECOND) AS chart_bucket, "
                f"sum(agg_cnt) AS value FROM ({union_sql}) "
                "GROUP BY chart_bucket ORDER BY chart_bucket",
                h_params,
            )
        except Exception as exc:
            if _is_clickhouse_timeout(exc):
                raise
            rows = []
    if not rows:
        rows = service.client.execute(
            "SELECT toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND) AS chart_bucket, "
            f"sum({_REQUEST_AGG_WEIGHT}) AS value "
            f"FROM {agg_table} "
            f"WHERE {' AND '.join(clauses)} "
            "GROUP BY chart_bucket ORDER BY chart_bucket",
            params,
        )
    return [
        TimeSeriesPoint(time=safe_iso(row["chart_bucket"]) or str(row["chart_bucket"]), value=float(row["value"]))
        for row in rows
    ]


def _panels(req: AggregatesRequest) -> tuple[bool, bool, bool]:
    """``(time_series, map_data, top_n)`` gates, derived exactly as the standard router derives them."""
    if req.sections:
        sections = set(req.sections)
        return "core" in sections, "core" in sections, "topten" in sections
    return req.include_time_series is not False, req.include_map_data is not False, True


def _field_sql_column(field: str, *, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    col_name = _FIELD_DIMENSIONS.get(field)
    if col_name is None:
        if VALID_NAME_RE.fullmatch(field) and field not in _UNSUPPORTED:
            if target == REQUEST_FACTS_V2_TABLE and (typed_expr := v2_typed_cf_string_expr(field)) is not None:
                return typed_expr
            if field in _ROUNDED_INT_DIMENSIONS:
                return (
                    f"if(toFloat64OrNull(custom_fields['{field}']) IS NULL, '', "
                    f"toString(toInt64(round(toFloat64OrNull(custom_fields['{field}'])))))"
                )
            return f"custom_fields['{field}']"
        raise ValueError(f"unsupported dashboard card field for high-scale: {field}")
    if col_name in {"client_ip", "country", "url", "cmcd", "custom_fields"}:
        if col_name == "client_ip" and target == REQUEST_FACTS_V2_TABLE:
            return REQUEST_FACTS_V2_CLIENT_IP_SQL
        return col_name
    if target == REQUEST_FACTS_V2_TABLE and (typed_expr := v2_typed_cf_string_expr(col_name)) is not None:
        return typed_expr
    if col_name in _ROUNDED_INT_DIMENSIONS:
        return (
            f"if(toFloat64OrNull(custom_fields['{col_name}']) IS NULL, '', "
            f"toString(toInt64(round(toFloat64OrNull(custom_fields['{col_name}'])))))"
        )
    return f"custom_fields['{col_name}']"


_MERGE_CARD_FIELDS: frozenset[str] = (
    _ROUNDED_INT_DIMENSIONS
    | _BOOLEAN_DIMENSIONS
    | frozenset(_VCL_ENUM_DECODE_MAP)
    | _INT_CARD_FIELDS
    | frozenset({"conn_requests"})
)
_EXPANDED_AGG_LIMITS: dict[str, int] = {
    **{f: 64 for f in _MERGE_CARD_FIELDS},
    **{f: 500 for f in _ROUNDED_INT_DIMENSIONS},
    **{f: 16 for f in _BOOLEAN_DIMENSIONS},
    **{f: 32 for f in _VCL_ENUM_DECODE_MAP},
    "p_desc": 64,
    "conn_requests": 250,
    "waf_resp": 32,
    **{vfield: 100 for vfield in _VIRTUAL_CSV_COLUMNS},
    **{backing: 200 for backing in _VIRTUAL_CSV_COLUMNS.values()},
}


def _shape_card_aggregate(
    field: str,
    raw_entries: Iterable[tuple[Any, Any]],
    raw_total: int,
    *,
    limit: int = 10,
    subtract_sentinels_from_total: bool = True,
) -> tuple[list[dict[str, Any]], int]:
    """Normalize, merge, and type-coerce Top-10 card entries, dropping empty/null sentinels."""
    merged: dict[str, int] = {}
    dropped_count = 0
    for raw_val, raw_cnt in raw_entries:
        cnt = max(0, int(raw_cnt or 0))
        norm_vals = normalize_request_dimension_values(field, raw_val)
        if not norm_vals:
            dropped_count += cnt
            continue
        for nv in norm_vals:
            merged[nv] = merged.get(nv, 0) + cnt
    effective_total = max(0, int(raw_total) - (dropped_count if subtract_sentinels_from_total else 0))
    ranked = sorted(merged.items(), key=lambda item: (-item[1], item[0]))[:limit]
    rows: list[dict[str, Any]] = [
        {"value": coerce_dashboard_card_value(field, val), "count": cnt} for val, cnt in ranked
    ]
    return rows, effective_total


def _enrich_asn_card_entries(rows: list[dict[str, Any]], service_id: str) -> list[dict[str, Any]]:
    if not rows:
        return rows
    try:
        enrich_asn_rows(rows, service_id, asn_key="value")
    except Exception:
        pass
    return rows


def _matches_asn_search(row: Mapping[str, Any], matched_asns: set[int], needle: str) -> bool:
    val = row.get("value")
    if val is None:
        return False
    val_str = str(val).lower()
    if needle in val_str or needle in f"as{val_str}":
        return True
    try:
        return int(val) in matched_asns
    except (TypeError, ValueError):
        return False


def _matching_country_codes(search: str) -> list[str]:
    needle = search.strip().lower()
    if not needle:
        return []
    return sorted(code for code, name in COUNTRY_MAP.items() if needle in code.lower() or needle in name.lower())


def _matching_pop_codes(search: str) -> list[str]:
    needle = search.strip().lower()
    if not needle:
        return []
    merged: dict[str, tuple[str, str, str]] = dict(_STATIC_POP_GEO_FALLBACK)
    try:
        for code, loc in get_pop_location_map().items():
            merged.setdefault(
                code.upper(),
                (str(loc.get("city") or ""), str(loc.get("region") or ""), str(loc.get("country") or "")),
            )
    except Exception as exc:
        logger.debug("POP location map lookup skipped during search: %s", type(exc).__name__)
    matched: set[str] = set()
    for code, (city, region, country) in merged.items():
        cc = country.strip().upper()
        country_name = COUNTRY_MAP.get(cc, "").lower()
        country_abbr = "usa" if cc == "US" else ("uk" if cc in {"GB", "UK"} else cc.lower())
        if (
            needle in code.lower()
            or needle in city.lower()
            or needle in region.lower()
            or needle in country.lower()
            or needle in country_abbr
            or (country_name and needle in country_name)
        ):
            matched.add(code.upper())
    return sorted(matched)


def _waf_sig_ind_from_raw_rows(
    raw_entries: Iterable[tuple[Any, Any]], field_key: str = "waf_sig_ind"
) -> tuple[list[tuple[str, int]], int]:
    counts: dict[str, int] = {}
    total = 0
    for raw_val, raw_cnt in raw_entries:
        cnt = max(0, int(raw_cnt or 0))
        for tok in normalize_request_dimension_values(field_key, raw_val):
            counts[tok] = counts.get(tok, 0) + cnt
            total += cnt
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return ranked, total


def _fields_to_fetch(req: AggregatesRequest, want_map: bool, want_top_n: bool) -> tuple[list[str], list[str]]:
    """``(card_fields, fields_to_query)``; the map is the country card's top values, so it may need an extra field."""
    requested_fields = list(_FIELD_DIMENSIONS) if req.fields is None else req.fields
    card_fields = [
        field
        for field in requested_fields
        if field in _FIELD_DIMENSIONS
        or field in _VIRTUAL_CSV_COLUMNS
        or (VALID_NAME_RE.fullmatch(field) and field not in _UNSUPPORTED)
    ]
    top_fields = card_fields if want_top_n else []
    to_query = list(top_fields)
    if want_map and "country" not in to_query:
        to_query.append("country")
    return top_fields, to_query


_CACHE = "custom_fields['cache']"
_STATIC_METRIC_SQL: dict[str, str] = {
    "5xx": "countIf(custom_fields['status'] >= '500' AND custom_fields['status'] <= '599')",
    "4xx": "countIf(custom_fields['status'] >= '400' AND custom_fields['status'] <= '499')",
    "hit_rate": f"round({ch_ratio('hit_ratio', _CACHE, scale=100.0)}, 2)",
    "p50_latency": (
        "round(ifNull(quantileExactOrNullIf(0.5)("
        "toFloat64OrNull(custom_fields['elapsed']), toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL"
        "), 0.0) / 1000.0, 2)"
    ),
    "p95_latency": (
        "round(ifNull(quantileExactOrNullIf(0.95)("
        "toFloat64OrNull(custom_fields['elapsed']), toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL"
        "), 0.0) / 1000.0, 2)"
    ),
    "p99_latency": (
        "round(ifNull(quantileExactOrNullIf(0.99)("
        "toFloat64OrNull(custom_fields['elapsed']), toFloat64OrNull(custom_fields['elapsed']) IS NOT NULL"
        "), 0.0) / 1000.0, 2)"
    ),
    "ttfb": (
        "round(quantileExactOrNullIf(0.95)("
        "coalesce(toFloat64OrNull(custom_fields['ottfb']) / 1000.0, toFloat64OrNull(custom_fields['ttfb']) * 1000.0), "
        "toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL OR toFloat64OrNull(custom_fields['ttfb']) IS NOT NULL"
        "), 2)"
    ),
    "ttfb_ms": (
        "round(quantileExactOrNullIf(0.5)("
        "toFloat64OrNull(custom_fields['ttfb']) * 1000.0, toFloat64OrNull(custom_fields['ttfb']) IS NOT NULL"
        "), 2)"
    ),
    "req_size": (
        "round(quantileExactOrNullIf(0.5)("
        "toFloat64OrNull(custom_fields['req_bytes']) + toFloat64OrNull(custom_fields['req_header_bytes']), "
        "toFloat64OrNull(custom_fields['req_bytes']) IS NOT NULL AND toFloat64OrNull(custom_fields['req_header_bytes']) IS NOT NULL"
        "), 2)"
    ),
}


_STATIC_METRIC_SQL_V2: dict[str, str] = {
    "5xx": "countIf(`_cf_status` >= 500 AND `_cf_status` <= 599)",
    "4xx": "countIf(`_cf_status` >= 400 AND `_cf_status` <= 499)",
    "hit_rate": f"round({ch_ratio('hit_ratio', _CACHE, scale=100.0)}, 2)",
    "p50_latency": (
        "round(ifNull(quantileExactOrNullIf(0.5)(toFloat64(`_cf_elapsed`), `_cf_elapsed` IS NOT NULL), 0.0) / 1000.0, 2)"
    ),
    "p95_latency": (
        "round(ifNull(quantileExactOrNullIf(0.95)("
        "toFloat64(`_cf_elapsed`), `_cf_elapsed` IS NOT NULL), 0.0) / 1000.0, 2)"
    ),
    "p99_latency": (
        "round(ifNull(quantileExactOrNullIf(0.99)("
        "toFloat64(`_cf_elapsed`), `_cf_elapsed` IS NOT NULL), 0.0) / 1000.0, 2)"
    ),
    "ttfb": (
        "round(quantileExactOrNullIf(0.95)("
        "coalesce(toFloat64(`_cf_ottfb`) / 1000.0, `_cf_ttfb` * 1000.0), "
        "`_cf_ottfb` IS NOT NULL OR `_cf_ttfb` IS NOT NULL), 2)"
    ),
    "ttfb_ms": "round(quantileExactOrNullIf(0.5)(`_cf_ttfb` * 1000.0, `_cf_ttfb` IS NOT NULL), 2)",
    "req_size": (
        "round(quantileExactOrNullIf(0.5)("
        "toFloat64(`_cf_req_bytes`) + toFloat64(`_cf_req_header_bytes`), "
        "`_cf_req_bytes` IS NOT NULL AND `_cf_req_header_bytes` IS NOT NULL), 2)"
    ),
}


def _facts_time_series_exprs(
    norm_interval: str, metric: str, *, is_real_ch: bool = False, table: str | None = None
) -> tuple[str, str]:
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    interval_sql = "toStartOfMinute(event_timestamp)"
    if norm_interval == "1 second":
        interval_sql = "toStartOfSecond(event_timestamp)"
    elif norm_interval == "5 minutes":
        interval_sql = "toStartOfFiveMinutes(event_timestamp)"
    elif norm_interval == "1 hour":
        interval_sql = "toStartOfInterval(event_timestamp, INTERVAL 1 hour)"
    elif norm_interval == "1 day":
        interval_sql = "toStartOfDay(event_timestamp)"

    if metric == "throughput":
        bucket_seconds = max(1, chart_interval_seconds(norm_interval, default=60))
        resp_bytes_expr = (
            "ifNull(toFloat64(`_cf_resp_bytes`), 0.0)"
            if is_v2
            else "coalesce(toFloat64OrZero(custom_fields['resp_bytes']), 0.0)"
        )
        metric_sql = f"round(sumIf({resp_bytes_expr}, {ch_outcome_in(_CACHE, 'hit')}) / {bucket_seconds}, 2)"
    else:
        metric_map = _STATIC_METRIC_SQL_V2 if is_v2 else _STATIC_METRIC_SQL
        metric_sql = metric_map.get(metric, "count()")
        if is_real_ch:
            metric_sql = metric_sql.replace("quantileExactOrNullIf", "quantileTDigestOrNullIf")
    if metric in ("ttfb", "ttfb_ms", "req_size"):
        required = capture_mask("req_bytes", "req_header_bytes") if metric == "req_size" else capture_mask("ttfb")
        metric_sql = f"if(bitAnd(groupBitAnd(capture_v1), {required}) = {required}, {metric_sql}, NULL)"
    return interval_sql, metric_sql


def _facts_time_series(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    norm_interval: str,
    metric: str,
    where_clause: str,
    params: dict[str, Any],
    *,
    table: str | None = None,
) -> list[TimeSeriesPoint]:
    target = request_facts_read_table() if table is None else table
    interval_sql, metric_sql = _facts_time_series_exprs(
        norm_interval, metric, is_real_ch=is_real_clickhouse_client(service.client), table=target
    )
    ts_rows = service.client.execute(
        f"SELECT {interval_sql} AS bucket_start, {metric_sql} AS value FROM {target} "
        f"WHERE {where_clause} GROUP BY bucket_start ORDER BY bucket_start",
        params,
    )
    return [
        TimeSeriesPoint(
            time=safe_iso(r["bucket_start"]) or str(r["bucket_start"]),
            value=float(r["value"]),
        )
        for r in ts_rows
        if r.get("value") is not None
    ]


def _facts_time_series_with_count(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    norm_interval: str,
    metric: str,
    where_clause: str,
    params: dict[str, Any],
    *,
    weighted: bool = False,
    table: str | None = None,
) -> tuple[list[TimeSeriesPoint], int]:
    target = request_facts_read_table() if table is None else table
    interval_sql, metric_sql = _facts_time_series_exprs(
        norm_interval, metric, is_real_ch=is_real_clickhouse_client(service.client), table=target
    )
    if weighted and metric == "requests":
        metric_sql = _weighted_count(table=target)
    bucket_count = _weighted_count(table=target) if weighted else "count()"
    ts_rows = service.client.execute(
        f"SELECT {interval_sql} AS bucket_start, {metric_sql} AS value, {bucket_count} AS _bucket_cnt FROM {target} "
        f"WHERE {where_clause} GROUP BY bucket_start ORDER BY bucket_start",
        params,
    )
    total_cnt = sum(int(r.get("_bucket_cnt") or r.get("value") or 0) for r in ts_rows)
    return (
        [
            TimeSeriesPoint(
                time=safe_iso(r["bucket_start"]) or str(r["bucket_start"]),
                value=float(r["value"]),
            )
            for r in ts_rows
            if r.get("value") is not None
        ],
        total_cnt,
    )


_CUSTOM_CARD_BATCH_SIZE = 8
_LOW_CARD_EDGE_FIELDS: frozenset[str] = frozenset(
    {
        "backend",
        "cache",
        "c_speed",
        "c_type",
        "cc_flags",
        "content_type",
        "country",
        "ddos_detected",
        "edge",
        "fastly_error",
        "is_ipv6",
        "method",
        "p_desc",
        "p_type",
        "pop",
        "proto",
        "req_is_range",
        "resp_header_content_encoding",
        "resp_vary",
        "server_region",
        "status",
        "tls",
        "transport",
        "vcl_generation",
        "waf",
        "waf_resp",
    }
)


def _unpack_edge_map(val: Any) -> list[tuple[str, int]]:
    pairs: Iterable[tuple[Any, Any]]
    if isinstance(val, Mapping):
        pairs = val.items()
    elif isinstance(val, (list, tuple)) and len(val) == 2 and isinstance(val[0], (list, tuple)):
        pairs = zip(val[0], val[1], strict=False)
    else:
        return []
    out: list[tuple[str, int]] = []
    for k, v in pairs:
        if v is None:
            continue
        key = str(k)
        if key == "":
            continue
        out.append((key, int(round(v)) if isinstance(v, float) else int(v)))
    return out


def _exact_card_sql(
    fields: Sequence[str],
    where: str,
    *,
    limit: int,
    prewhere: bool,
    weighted: bool = False,
    include_bots: bool = False,
    include_totals: bool = False,
    virtual_fields: Sequence[tuple[str, str]] = (),
    table: str | None = None,
    prewhere_sql: str | None = None,
) -> str:
    target = request_facts_read_table() if table is None else table
    carry_weight = (
        (", `_cf_sample_prob`" if target == REQUEST_FACTS_V2_TABLE else ", custom_fields") if weighted else ""
    )
    if virtual_fields and prewhere:
        pair_exprs = [f"(CAST('{f}' AS String), toString({_field_sql_column(f, table=target)}))" for f in fields]
        if include_bots:
            pair_exprs.append(
                "(CAST('__ngwaf_bot__' AS String), if(custom_fields['ngwaf_bot'] != '', "
                "concat(custom_fields['ngwaf_bot'], '\x1f', custom_fields['ngwaf_bot_category']), ''))"
            )
        array_parts = [f"arrayFilter(p -> p.2 != '', [{', '.join(pair_exprs)}])"] if pair_exprs else []
        for ef, bkey in virtual_fields:
            array_parts.append(
                f"arrayMap(s -> (CAST('{ef}' AS String), s), "
                f"arrayFilter(s -> s != '', arrayMap(x -> trimBoth(x), splitByChar(',', custom_fields['{bkey}']))))"
            )
        pairs_expr = array_parts[0] if len(array_parts) == 1 else f"arrayConcat({', '.join(array_parts)})"
        source = (
            f"FROM (SELECT {pairs_expr} AS pairs{carry_weight} FROM {target} PREWHERE {where}) ARRAY JOIN pairs AS pair"
        )
    else:
        pair_exprs = [f"('{f}', {_field_sql_column(f, table=target)})" for f in fields]
        if include_bots:
            pair_exprs.append(
                "('__ngwaf_bot__', if(custom_fields['ngwaf_bot'] != '', "
                "concat(custom_fields['ngwaf_bot'], '\x1f', custom_fields['ngwaf_bot_category']), ''))"
            )
        pairs_sql = ", ".join(pair_exprs)
        if prewhere:
            source = (
                f"FROM (SELECT arrayFilter(p -> p.2 != '', [{pairs_sql}]) AS pairs{carry_weight} "
                f"FROM {target} PREWHERE {where}) ARRAY JOIN pairs AS pair"
            )
        else:
            filter_sql = f"PREWHERE {prewhere_sql} WHERE {where}" if prewhere_sql else f"WHERE {where}"
            source = (
                f"FROM (SELECT arrayFilter(p -> p.2 != '', [{pairs_sql}]) AS pairs{carry_weight} "
                f"FROM {target} {filter_sql}) ARRAY JOIN pairs AS pair"
            )
    count_sql = _weighted_count(table=target) if weighted else "count()"
    totals = f", sum({count_sql}) OVER (PARTITION BY field_name) AS nn_total" if include_totals else ""
    return (
        f"SELECT pair.1 AS field_name, pair.2 AS v, {count_sql} AS c{totals} {source} "
        f"GROUP BY field_name, v ORDER BY field_name ASC, c DESC, v ASC LIMIT {limit} BY field_name"
    )


_CF_KEY_RE = re.compile(r"custom_fields\['([^']+)'\]")
_MIN_SAMPLE_PROB_EXPR = _min_sample_prob_expr(REQUEST_FACTS_TABLE)


def _client_ready_cf_keys(client: Any, *, table: str | None = None) -> frozenset[str]:
    if not is_real_clickhouse_client(client):
        return frozenset()
    from backend.core.clickhouse.client import ClickHouseClient
    from backend.core.clickhouse.constants import _MATERIALIZED_CF_KEYS

    target = request_facts_read_table() if table is None else table
    if isinstance(client, ClickHouseClient):
        overridden = type(client)._has_materialized_cf_columns is not ClickHouseClient._has_materialized_cf_columns
        if overridden:
            if not client._has_materialized_cf_columns():
                return frozenset()
            return REQUEST_FACTS_V2_STRING_CF_KEYS if target == REQUEST_FACTS_V2_TABLE else _MATERIALIZED_CF_KEYS
        return client._ready_materialized_cf_keys(table=target)
    getter = getattr(client, "_ready_materialized_cf_keys", None)
    if callable(getter):
        return frozenset(getter(table=target))
    return frozenset()


def _all_fields_materialized(
    fields: Sequence[str], ready_keys: frozenset[str], *, include_bots: bool, table: str | None = None
) -> bool:
    if not ready_keys:
        return False
    if include_bots and not ({"ngwaf_bot", "ngwaf_bot_category"} <= ready_keys):
        return False
    target = request_facts_read_table() if table is None else table
    for field in fields:
        if field in _VIRTUAL_CSV_COLUMNS:
            continue
        col_sql = _field_sql_column(field, table=target)
        keys = _CF_KEY_RE.findall(col_sql)
        if any(key not in ready_keys for key in keys):
            return False
    return True


def _ceil_minute_utc(dt: datetime) -> datetime:
    utc = ensure_utc(dt)
    floored = utc.replace(second=0, microsecond=0)
    return floored if floored == utc else floored + timedelta(minutes=1)


def _floor_minute_utc(dt: datetime) -> datetime:
    return ensure_utc(dt).replace(second=0, microsecond=0)


def _partial_minute_slices(
    start: datetime, end: datetime
) -> tuple[datetime, datetime, list[tuple[datetime, datetime]]]:
    start_utc = ensure_utc(start)
    end_utc = ensure_utc(end)
    int_start = _ceil_minute_utc(start_utc)
    int_end = _floor_minute_utc(end_utc)
    edges = [(lo, hi) for lo, hi in ((start_utc, int_start), (int_end, end_utc)) if lo < hi]
    return int_start, int_end, edges


def _edge_time_clause(edge_slices: Sequence[tuple[datetime, datetime]], params: dict[str, Any]) -> str:
    parts: list[str] = []
    for idx, (lo, hi) in enumerate(edge_slices):
        lo_k, hi_k = f"edge_{idx}_s", f"edge_{idx}_e"
        params[lo_k] = lo
        params[hi_k] = hi
        parts.append(f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


def _interval_sql_expr(norm_interval: str) -> str | None:
    if norm_interval == "1 minute":
        return "toStartOfMinute(event_timestamp)"
    if norm_interval == "5 minutes":
        return "toStartOfFiveMinutes(event_timestamp)"
    if norm_interval == "1 hour":
        return "toStartOfInterval(event_timestamp, INTERVAL 1 hour)"
    if norm_interval == "1 day":
        return "toStartOfDay(event_timestamp)"
    return None


def _merge_count_entries(left: Iterable[tuple[Any, Any]], right: Iterable[tuple[Any, Any]]) -> list[tuple[Any, int]]:
    merged: dict[str, int] = {}
    for val, cnt in left:
        key = str(val)
        merged[key] = merged.get(key, 0) + int(cnt or 0)
    for val, cnt in right:
        key = str(val)
        merged[key] = merged.get(key, 0) + int(cnt or 0)
    return sorted(merged.items(), key=lambda item: (-item[1], item[0]))


def _merge_time_series(
    interior_ts: Sequence[TimeSeriesPoint], edge_ts: Sequence[TimeSeriesPoint]
) -> list[TimeSeriesPoint]:
    if not edge_ts:
        return list(interior_ts)
    if not interior_ts:
        return list(edge_ts)
    merged: dict[str, float] = {}
    canonical: dict[str, str] = {}
    for pt in (*interior_ts, *edge_ts):
        parsed = parse_iso_utc(pt.time)
        key = parsed.isoformat() if parsed is not None else pt.time
        merged[key] = merged.get(key, 0.0) + float(pt.value)
        canonical.setdefault(key, pt.time)
    return [TimeSeriesPoint(time=canonical[k], value=merged[k]) for k in sorted(merged)]


def _will_run_filtered_aggregates(
    req: AggregatesRequest,
    start: datetime | None,
    end: datetime | None,
    norm_interval: str,
    *,
    is_real_ch: bool,
) -> bool:
    if req.filters or norm_interval == "1 second":
        return True
    if start is None or end is None:
        return False
    partial = any(bound.second != 0 or bound.microsecond != 0 for bound in (start, end))
    if not partial:
        return False
    if not is_real_ch:
        return True
    int_start, int_end, edges = _partial_minute_slices(start, end)
    return not (int_start < int_end and edges)


def _filtered_aggregates(
    service: HighScaleService,
    req: AggregatesRequest,
    start_time: str | None,
    end_time: str | None,
    *,
    trace: HighScaleSections | None = None,
    request_watermark: Any = None,
    request_watermark_fut: concurrent.futures.Future[ServingWatermark] | None = None,
    ua_rows_sink: concurrent.futures.Future[list[tuple[str, int]] | None] | None = None,
    known_weighted: bool = False,
):
    def _finish_ua_sink(val: list[tuple[str, int]] | None) -> None:
        if ua_rows_sink is not None and not ua_rows_sink.done():
            ua_rows_sink.set_result(val)

    try:
        start = _range_value(start_time)
        end = _range_value(end_time)
        if trace is None:
            trace = HighScaleSections(service.service_id, "dashboard")
        if request_watermark is None and request_watermark_fut is None:
            request_watermark = trace.run("watermark", lambda: service.watermark_for("request"), activity="overhead")
        want_time_series, want_map, want_top_n = _panels(req)

        if not req.filters:
            filter_dict = {}
        elif hasattr(req.filters, "model_dump"):
            filter_dict = req.filters.model_dump()
        else:
            filter_dict = req.filters
        table = request_facts_read_table()
        filter_clauses, filter_params = request_filter_clauses(filter_dict, service_id=service.service_id, table=table)

        clauses = [
            *visible_fact_clauses("request", client=service.client, service_id=service.service_id, table=table),
            *filter_clauses,
        ]
        params: dict[str, Any] = {"service_id": service.service_id, **filter_params}

        if start is not None and end is not None:
            end_upper = end
            clauses.append("event_timestamp >= {start:DateTime64(3)}")
            clauses.append("event_timestamp < {end_upper:DateTime64(3)}")
            params.update({"start": start, "end_upper": end_upper})

        where_clause = " AND ".join(clauses)
        top_fields, fields_to_query = _fields_to_fetch(req, want_map, want_top_n)
        is_real_ch = is_real_clickhouse_client(service.client)
        norm_interval = _coarsen_1s_interval(_normalize_chart_interval(req.chart_interval), start, end)
        eff_where = (
            service.client.rewrite_publication_fence(where_clause, params)
            if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
            else where_clause
        )
        use_prewhere = is_real_ch and not has_non_publication_subquery(eff_where)
        can_fold_sample_prob = (
            not known_weighted
            and use_prewhere
            and len(fields_to_query) > 2
            and any(f not in _VIRTUAL_CSV_COLUMNS for f in fields_to_query)
        )
        if known_weighted:
            weighted = True
        elif can_fold_sample_prob:
            weighted = False
        else:
            sample_source = f"PREWHERE {eff_where}" if use_prewhere else f"WHERE {where_clause}"
            min_sample_prob_expr = _min_sample_prob_expr(table)
            sample_rows = trace.run(
                "sampling",
                lambda: service.client.execute(
                    f"SELECT {min_sample_prob_expr} AS min_sample_prob FROM {table} {sample_source}",
                    params,
                ),
                source="fact",
                activity="overhead",
            )
            min_sample_prob = (
                float(sample_rows[0]["min_sample_prob"])
                if sample_rows and sample_rows[0].get("min_sample_prob")
                else 1.0
            )
            weighted = min_sample_prob < 1.0
        count_sql = _weighted_count(table=table) if weighted else "count()"

        ua_bot_rows: list[tuple[str, int]] = []
        ngwaf_bot_rows: list[tuple[str, int]] = []
        field_totals: dict[str, int] = {}

        def fetch_field(field: str):
            if field in _VIRTUAL_CSV_COLUMNS:
                backing_key = _VIRTUAL_CSV_COLUMNS[field]
                grouped_count = _weighted_count(table=table) if weighted else "count()"
                rows = service.client.execute(
                    f"SELECT trimBoth(sig) AS v, {grouped_count} AS c, sum({grouped_count}) OVER () AS nn_total "
                    f"FROM {table} ARRAY JOIN splitByChar(',', custom_fields['{backing_key}']) AS sig "
                    f"WHERE {where_clause} AND custom_fields['{backing_key}'] != '' AND trimBoth(sig) != '' "
                    f"GROUP BY v ORDER BY c DESC, v ASC LIMIT 100",
                    params,
                )
                if rows and "nn_total" in rows[0] and rows[0]["nn_total"] is not None:
                    field_totals[field] = int(rows[0]["nn_total"])
                elif not rows:
                    field_totals[field] = 0
                return field, [(str(r["v"]), int(r["c"])) for r in rows]
            sql_col = _field_sql_column(field, table=table)
            field_limit = 250 if (field == "country" and want_map) or field in _MERGE_CARD_FIELDS else 10
            grouped_count = _weighted_count(table=table) if weighted else "count()"
            rows = service.client.execute(
                f"SELECT {sql_col} AS v, {grouped_count} AS c, sum({grouped_count}) OVER () AS nn_total "
                f"FROM {table} WHERE {where_clause} AND {sql_col} != '' "
                f"GROUP BY v ORDER BY c DESC LIMIT {field_limit}",
                params,
            )
            if rows and "nn_total" in rows[0] and rows[0]["nn_total"] is not None:
                field_totals[field] = int(rows[0]["nn_total"])
            elif not rows:
                field_totals[field] = 0
            return field, [(str(r["v"]), int(r["c"])) for r in rows]

        use_approx_top_k = is_real_ch and not weighted and not has_non_publication_subquery(eff_where)
        inline_ts_buckets: list[TimeSeriesPoint] = []
        chunk_total_counts: list[int] = []
        folded_sample_probs: list[float] = []

        def fetch_field_chunk(
            chunk: list[str],
            *,
            include_bots: bool = False,
            include_ts: bool = False,
            include_sample_prob: bool = False,
        ) -> dict[str, list[tuple[str, int]]]:
            direct_out: dict[str, list[tuple[str, int]]] = {}
            remaining: list[str] = []
            for fname in chunk:
                if fname in _VIRTUAL_CSV_COLUMNS:
                    _, direct_out[fname] = fetch_field(fname)
                else:
                    remaining.append(fname)
            chunk = remaining
            if not chunk and not include_bots and not include_ts:
                return direct_out
            if use_approx_top_k:
                exprs: list[str] = ["count() AS __total_count__"]
                if include_sample_prob:
                    exprs.append(f"{_min_sample_prob_expr(table)} AS __min_sample_prob__")
                for f in chunk:
                    col = _field_sql_column(f, table=table)
                    exprs.append(f"countIf({col} != '') AS `_nn_{f}`")
                    if include_bots and f == "ua":
                        exprs.append(f"approx_top_kIf(1000, 3000)({col}, {col} != '') AS `_f_{f}`")
                    elif want_map and f == "country":
                        exprs.append(f"approx_top_kIf(250, 500)({col}, {col} != '') AS `_f_{f}`")
                    elif f in _MERGE_CARD_FIELDS:
                        exprs.append(f"approx_top_kIf(250, 500)({col}, {col} != '') AS `_f_{f}`")
                    else:
                        exprs.append(f"approx_top_kIf(15, 250)({col}, {col} != '') AS `_f_{f}`")
                if include_bots:
                    exprs.append(
                        "approx_top_kIf(200, 1000)("
                        "concat(custom_fields['ngwaf_bot'], '\x1f', custom_fields['ngwaf_bot_category']), "
                        "custom_fields['ngwaf_bot'] != '') AS `__ngwaf_bot__`"
                    )
                if include_ts and (interval_sql := _interval_sql_expr(norm_interval)) is not None:
                    exprs.append(f"approx_top_k(1500, 3000)({interval_sql}) AS `__ts_buckets__`")
                sql = f"SELECT {', '.join(exprs)} FROM {table} PREWHERE {eff_where}"
                rows = service.client.execute(sql, params)
                row = rows[0] if rows else {}
                if include_sample_prob and row.get("__min_sample_prob__"):
                    folded_sample_probs.append(float(row["__min_sample_prob__"]))
                if "__total_count__" in row:
                    chunk_total_counts.append(int(row["__total_count__"] or 0))
                out: dict[str, list[tuple[str, int]]] = dict(direct_out)
                for f in chunk:
                    field_totals[f] = int(row.get(f"_nn_{f}") or 0)
                    items = row.get(f"_f_{f}") or []
                    sorted_items = sorted(items, key=lambda x: (-int(x["count"]), str(x["item"])))
                    keep_n = 250 if (want_map and f == "country") or f in _MERGE_CARD_FIELDS else 10
                    out[f] = [(str(x["item"]), int(x["count"])) for x in sorted_items[:keep_n]]
                    if include_bots and f == "ua":
                        for x in sorted_items:
                            ua_bot_rows.append((str(x["item"]), int(x["count"])))
                if include_bots:
                    for x in row.get("__ngwaf_bot__") or []:
                        ngwaf_bot_rows.append((str(x["item"]), int(x["count"])))
                if include_ts:
                    ts_items = row.get("__ts_buckets__") or []
                    sorted_ts = sorted(ts_items, key=lambda x: str(x["item"]))
                    for x in sorted_ts:
                        b_str = safe_iso(x["item"]) or str(x["item"])
                        inline_ts_buckets.append(TimeSeriesPoint(time=b_str, value=float(x["count"])))
                return out

            has_merge = any(f in _MERGE_CARD_FIELDS for f in chunk)
            limit_by = 1000 if include_bots else (250 if (want_map and "country" in chunk) or has_merge else 10)
            sql = _exact_card_sql(
                chunk,
                eff_where,
                limit=limit_by,
                prewhere=not has_non_publication_subquery(eff_where),
                weighted=weighted,
                include_bots=include_bots,
                table=table,
            )
            rows = service.client.execute(sql, params)
            out = {f: [] for f in chunk}
            out.update(direct_out)
            for r in rows:
                fn = str(r.get("field_name") or "")
                val_str = str(r["v"])
                cnt_int = int(r["c"])
                keep_n = 250 if (want_map and fn == "country") or fn in _MERGE_CARD_FIELDS else 10
                if fn in out and len(out[fn]) < keep_n:
                    out[fn].append((val_str, cnt_int))
                if include_bots:
                    if fn == "ua":
                        ua_bot_rows.append((val_str, cnt_int))
                    elif fn == "__ngwaf_bot__":
                        ngwaf_bot_rows.append((val_str, cnt_int))
            if chunk:
                nn_exprs_list: list[str] = []
                for f in chunk:
                    condition = f"{_field_sql_column(f, table=table)} != ''"
                    expression = _weighted_count(condition, table=table) if weighted else f"countIf({condition})"
                    nn_exprs_list.append(f"{expression} AS `_nn_{f}`")
                nn_exprs = ", ".join(nn_exprs_list)
                nn_rows = service.client.execute(f"SELECT {nn_exprs} FROM {table} WHERE {eff_where}", params)
                if nn_rows:
                    for f in chunk:
                        field_totals[f] = int(nn_rows[0].get(f"_nn_{f}") or 0)
            return out

        def _run_chunked_queries() -> tuple[dict[str, list[tuple[str, int]]], list[TimeSeriesPoint], int]:
            ready_keys = _client_ready_cf_keys(service.client, table=table)
            if _all_fields_materialized(
                fields_to_query, ready_keys, include_bots=("ua" in fields_to_query), table=table
            ):
                chunks = [list(fields_to_query)]
            else:
                # Group custom_fields that share the same ClickHouse Map bucket (cityHash64(key) % 64)
                # into the same chunk so no Map bucket is decompressed across multiple chunks.
                bucket_groups = _DASHBOARD_BUCKET_GROUPS
                req_set = set(fields_to_query)
                chunks = [[f for f in grp if f in req_set] for grp in bucket_groups]
                assigned = {f for c in chunks for f in c}
                leftover = [f for f in fields_to_query if f not in assigned]
                for idx_l, f in enumerate(leftover):
                    chunks[idx_l % len(chunks)].append(f)
                chunks = [c for c in chunks if c]

            sample_chunk_idx = (
                next(
                    (i for i, c in enumerate(chunks) if any(f not in _VIRTUAL_CSV_COLUMNS for f in c)),
                    None,
                )
                if (can_fold_sample_prob and use_approx_top_k)
                else None
            )
            can_inline_ts = (
                use_approx_top_k
                and want_time_series
                and (req.chart_metric or "requests") == "requests"
                and _interval_sql_expr(norm_interval) is not None
            )
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                chunk_futs = [
                    trace.submit(
                        ex,
                        f"top_n_chunk.{idx}",
                        partial(
                            fetch_field_chunk,
                            c,
                            include_bots=("ua" in c),
                            include_ts=(can_inline_ts and idx == len(chunks) - 1),
                            include_sample_prob=(sample_chunk_idx == idx),
                        ),
                        source="fact",
                    )
                    for idx, c in enumerate(chunks)
                ]
                cnt_fut = (
                    None
                    if (want_time_series or use_approx_top_k)
                    else trace.submit(
                        ex,
                        "count",
                        lambda: service.client.execute(
                            f"SELECT {count_sql} AS c FROM {table} WHERE {where_clause}", params
                        ),
                        source="fact",
                    )
                )
                ts_fut = (
                    trace.submit(
                        ex,
                        "time_series",
                        lambda: _facts_time_series_with_count(
                            service,
                            start_time,
                            end_time,
                            norm_interval,
                            req.chart_metric or "requests",
                            where_clause,
                            params,
                            weighted=weighted,
                            table=table,
                        ),
                        source="fact",
                    )
                    if (want_time_series and not can_inline_ts)
                    else None
                )
                local_field_results: dict[str, list[tuple[str, int]]] = {}
                for cf in chunk_futs:
                    local_field_results.update(cf.result())
                if ts_fut is not None:
                    local_ts, local_total = ts_fut.result()
                elif can_inline_ts:
                    local_ts = list(inline_ts_buckets)
                    local_total = chunk_total_counts[0] if chunk_total_counts else int(sum(p.value for p in local_ts))
                elif use_approx_top_k and chunk_total_counts:
                    local_ts = []
                    local_total = chunk_total_counts[0]
                else:
                    local_ts = []
                    total_rows_result = cnt_fut.result() if cnt_fut is not None else []
                    local_total = int(total_rows_result[0]["c"]) if total_rows_result else 0
                return local_field_results, local_ts, local_total

        if is_real_ch and len(fields_to_query) > 2:
            field_results, time_series, total_count = _run_chunked_queries()
            if can_fold_sample_prob and any(p < 1.0 for p in folded_sample_probs):
                weighted = True
                count_sql = _weighted_count(table=table)
                use_approx_top_k = False
                can_fold_sample_prob = False
                field_totals.clear()
                ua_bot_rows.clear()
                ngwaf_bot_rows.clear()
                inline_ts_buckets.clear()
                chunk_total_counts.clear()
                folded_sample_probs.clear()
                field_results, time_series, total_count = _run_chunked_queries()
            if "ua" in fields_to_query and start_time is not None and end_time is not None:
                from backend.high_scale import security as hs_security

                sec_scope = hs_security._scope(service, req, start_time, end_time)
                bot_memo_payload: dict[str, Any] = {
                    "ep": "hs_sec_top_bots_inner",
                    "cid": client_cache_token(service.client),
                    "s": normalize_cache_bound(sec_scope.start),
                    "e": normalize_cache_bound(sec_scope.end),
                    "n": 10,
                    "w": sec_scope.where,
                    "p": sorted((k, str(v)) for k, v in sec_scope.params.items() if k not in ("start", "end")),
                    "t": request_aggregates_read_table(),
                }
                if table == REQUEST_FACTS_V2_TABLE:
                    bot_memo_payload["rt"] = REQUEST_FACTS_V2_TABLE
                bot_memo_key = service_digest_key(service.service_id, bot_memo_payload)
                ngwaf_counts: dict[str, int] = {}
                ngwaf_cats: dict[str, str] = {}
                for raw_v, cnt in ngwaf_bot_rows:
                    bot_name, _, bot_cat = raw_v.partition("\x1f")
                    if not bot_name:
                        continue
                    ngwaf_counts[bot_name] = ngwaf_counts.get(bot_name, 0) + cnt
                    if bot_cat and not ngwaf_cats.get(bot_name):
                        ngwaf_cats[bot_name] = bot_cat
                sorted_ngwaf = sorted(ngwaf_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:10]
                hs_security._security_memo.put(
                    bot_memo_key,
                    {
                        "bots": hs_security.classify_ua_counts(ua_bot_rows, 10),
                        "ngwaf_bots": [
                            hs_security.shape_security_ngwaf_top_bot_row(b_name, ngwaf_cats.get(b_name, ""), b_cnt)
                            for b_name, b_cnt in sorted_ngwaf
                        ],
                    },
                )
                _finish_ua_sink(list(ua_bot_rows) if ua_bot_rows else None)
        else:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                futs = [trace.submit(ex, f"top_n.{f}", partial(fetch_field, f), source="fact") for f in fields_to_query]
                field_results = dict(f.result() for f in futs)

            total_rows_result = trace.run(
                "count",
                lambda: service.client.execute(f"SELECT {count_sql} AS c FROM {table} WHERE {where_clause}", params),
                source="fact",
            )
            time_series = (
                trace.run(
                    "time_series",
                    lambda: _facts_time_series(
                        service,
                        start_time,
                        end_time,
                        norm_interval,
                        req.chart_metric or "requests",
                        where_clause,
                        params,
                        table=table,
                    ),
                    source="fact",
                )
                if want_time_series
                else []
            )

            total_count = int(total_rows_result[0]["c"]) if total_rows_result else 0

        data: dict[str, FieldAggregate] = {}
        for field in top_fields:
            raw_total = field_totals.get(field, total_count)
            shaped_rows, card_total = _shape_card_aggregate(
                field,
                field_results.get(field, ()),
                raw_total,
                limit=10,
                subtract_sentinels_from_total=field not in field_totals,
            )
            if field == "asn":
                _enrich_asn_card_entries(shaped_rows, service.service_id)
            data[field] = FieldAggregate(
                top=[FieldTopEntry(**row) for row in shaped_rows],
                total=card_total,
            )

        map_data = [MapPoint(country=v, count=c) for v, c in field_results.get("country", [])] if want_map else []
        if request_watermark is None:
            if request_watermark_fut is None:
                raise RuntimeError("dashboard watermark future missing")
            request_watermark = request_watermark_fut.result()

        return AggregatesResponse.with_telemetry(
            data=data,
            time_series=time_series,
            map_data=map_data,
            where_clause="high-scale ClickHouse (filtered)",
            section_timings=trace.timings(),
            interval=norm_interval,
            metric=req.chart_metric,
            total_rows=total_count,
            total_rows_total=total_count,
            approx=True if weighted else None,
            approx_note=_IPW_APPROX_NOTE if weighted else None,
            earliest_log_at=_watermark_extent(request_watermark.coverage_start),
            latest_log_at=_watermark_extent(request_watermark.coverage_end),
        )
    finally:
        _finish_ua_sink(None)


def _client_ip_pigeonhole_top_values(
    client: Any,
    *,
    table: str,
    prewhere_sql: str,
    fence: str,
    params: dict[str, Any],
    total_count_f: float,
    n_slices: int,
    pass1_rows: list[dict[str, Any]],
    row_limit: int,
) -> list[tuple[str, int]] | None:
    if not math.isfinite(total_count_f) or total_count_f < 0 or n_slices <= 0:
        return None
    seed = float(_CLIENT_IP_PIGEONHOLE_SEED)
    obs_by_val: dict[str, tuple[float, int]] = {}
    for row in pass1_rows:
        val = str(row["value"])
        obs = float(row.get("observed_w") or 0.0)
        seen_cnt = int(row.get("seen_slices") or 0)
        if val in obs_by_val or not math.isfinite(obs) or obs < 0 or seen_cnt < 0 or seen_cnt > n_slices:
            return None
        obs_by_val[val] = (obs, seen_cnt)
    if len(obs_by_val) < row_limit:
        return None
    lbs = sorted((obs for obs, _ in obs_by_val.values()), reverse=True)
    threshold = lbs[row_limit - 1]
    tol = max(1e-6, 1e-9 * max(abs(threshold), 1.0))
    if seed * n_slices >= threshold - tol:
        return None
    candidates = [
        v for v, (obs, seen_cnt) in obs_by_val.items() if obs + seed * (n_slices - seen_cnt) >= threshold - tol
    ]
    if len(candidates) < row_limit or len(candidates) > _CLIENT_IP_PIGEONHOLE_MAX_CANDIDATES:
        return None
    if any("\x00" in v or "\n" in v or "\r" in v for v in candidates):
        return None
    exact_by_val = {v: obs_by_val[v][0] for v in candidates if obs_by_val[v][1] == n_slices}
    need_exact = [v for v in candidates if obs_by_val[v][1] < n_slices]
    if need_exact:
        try:
            for i in range(0, len(need_exact), _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE):
                literals = ", ".join(
                    clickhouse_string_literal(v) for v in need_exact[i : i + _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE]
                )
                pass2_sql = (
                    f"SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS exact_w "
                    f"FROM {table} PREWHERE {prewhere_sql} "
                    f"WHERE {fence} AND value IN ({literals}) GROUP BY value"
                )
                for row in client.execute(pass2_sql, params):
                    ew = float(row.get("exact_w") or 0.0)
                    if not math.isfinite(ew) or ew < 0:
                        return None
                    val = str(row["value"])
                    exact_by_val[val] = exact_by_val.get(val, 0.0) + ew
        except ClickHouseError as exc:
            if _is_clickhouse_timeout(exc):
                raise
            return None
    ranked = sorted(
        ((exact_by_val.get(v, 0.0), v) for v in candidates),
        key=lambda item: (-item[0], item[1]),
    )
    return [(val, max(0, int(round(total)))) for total, val in ranked[:row_limit]]


def _query_client_ip_aggregate(
    client: Any,
    *,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    watermark: Any,
    limit: int,
) -> AggregateResponse:
    """Read exact top ``client_ip`` values and total via a fused heavy-hitter scan + exact pass 2 on ``request_aggregates_v2``."""
    table = request_aggregates_read_table()
    row_limit = max(1, int(limit))
    prewhere_clauses = ["service_id={service_id:String}", "dimension='client_ip'"]
    params: dict[str, Any] = {"service_id": service_id}
    if start is not None and end is not None:
        prewhere_clauses.extend(["bucket_start >= {start:DateTime64(3)}", "bucket_start < {end:DateTime64(3)}"])
        params.update({"start": start.astimezone(UTC), "end": end.astimezone(UTC)})
    prewhere_sql = " AND ".join(prewhere_clauses)
    fence = visible_publication_fence_sql("request_aggregate")
    seed = float(_CLIENT_IP_PIGEONHOLE_SEED)
    # Collapse sub-seed tail IPs into (0, '') so GROUPING SETS avoids materializing every rare IP.
    fused_sql = (
        "SELECT grouping(is_heavy) AS is_total, "
        f"toUInt8({_REQUEST_AGG_WEIGHT} >= {{ph_seed:Float64}}) AS is_heavy, "
        f"if({_REQUEST_AGG_WEIGHT} >= {{ph_seed:Float64}}, value, '') AS val_key, "
        f"sum({_REQUEST_AGG_WEIGHT}) AS observed_w, "
        "count() AS seen_slices, "
        "uniqExact((bucket_start, batch_id)) AS n_slices "
        f"FROM {table} PREWHERE {prewhere_sql} WHERE {fence} "
        "GROUP BY GROUPING SETS ((is_heavy, val_key), ()) "
        "HAVING is_total = 1 OR is_heavy = 1"
    )
    fused_rows = list(client.execute(fused_sql, {**params, "ph_seed": seed}))
    total_row = next((r for r in fused_rows if int(r.get("is_total") or 0) == 1), None)
    if total_row is None or total_row.get("observed_w") is None:
        return _aggregate_response(
            service_id=service_id,
            domain="request",
            request_count=0,
            top_values=(),
            watermark=watermark,
        )
    total_count_f = float(total_row.get("observed_w") or 0.0)
    n_slices = int(total_row.get("n_slices") or 0)
    if n_slices == 0 and total_count_f == 0.0:
        return _aggregate_response(
            service_id=service_id,
            domain="request",
            request_count=0,
            top_values=(),
            watermark=watermark,
        )
    request_count = max(0, int(round(total_count_f))) if math.isfinite(total_count_f) and total_count_f >= 0 else 0
    max_possible_threshold = total_count_f / row_limit if math.isfinite(total_count_f) and total_count_f > 0 else 0.0
    can_pigeonhole = (
        math.isfinite(total_count_f)
        and total_count_f > 0
        and n_slices > 0
        and seed * n_slices < max_possible_threshold * (1.0 + 1e-9) + 1e-6
    )
    pass1_rows = (
        [
            {
                "value": r.get("val_key", ""),
                "observed_w": r.get("observed_w"),
                "seen_slices": r.get("seen_slices"),
            }
            for r in fused_rows
            if int(r.get("is_total") or 0) == 0 and int(r.get("is_heavy") or 0) == 1
        ]
        if can_pigeonhole
        else None
    )
    top_values = (
        _client_ip_pigeonhole_top_values(
            client,
            table=table,
            prewhere_sql=prewhere_sql,
            fence=fence,
            params=params,
            total_count_f=total_count_f,
            n_slices=n_slices,
            pass1_rows=pass1_rows,
            row_limit=row_limit,
        )
        if pass1_rows is not None
        else None
    )
    if top_values is None:
        fallback_rows = client.execute(
            f"SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS aggregate_count "
            f"FROM {table} PREWHERE {prewhere_sql} WHERE {fence} "
            "GROUP BY value ORDER BY aggregate_count DESC, value ASC "
            f"LIMIT {row_limit}",
            params,
        )
        top_values = []
        for row in fallback_rows:
            agg_f = float(row.get("aggregate_count") or 0.0)
            top_values.append(
                (str(row["value"]), max(0, int(round(agg_f))) if math.isfinite(agg_f) and agg_f >= 0 else 0)
            )
    return _aggregate_response(
        service_id=service_id,
        domain="request",
        request_count=request_count,
        top_values=tuple(top_values),
        watermark=watermark,
    )


def _aggregates_batch(
    service: HighScaleService,
    *,
    start_time: str | None,
    end_time: str | None,
    fields: list[str],
    watermark,
    limits: Mapping[str, int] | None = None,
    hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET,
):
    start = _range_value(start_time)
    end = _range_value(end_time)
    dims = [_FIELD_DIMENSIONS[f] for f in fields]
    dim_limits = {_FIELD_DIMENSIONS[k]: v for k, v in (limits or {}).items() if k in _FIELD_DIMENSIONS}
    partial_minute = (
        start is not None
        and end is not None
        and any(v.astimezone(UTC).second != 0 or v.astimezone(UTC).microsecond != 0 for v in (start, end))
    )
    hourly_bounds = can_use_hourly_rollup(service.client, "request", start, end)
    split_client_ip = (
        is_real_clickhouse_client(service.client)
        and not hasattr(service.client, "responses")
        and "client_ip" in dims
        and not partial_minute
    )
    if split_client_ip:
        other_dims = [d for d in dims if d != "client_ip"]
        ip_limit = dim_limits.get("client_ip", 10)

        def _fetch_client_ip() -> AggregateResponse:
            if hourly_bounds is not None:
                return query_clickhouse_aggregate(
                    service.client,
                    AggregateRequest(
                        service_id=service.service_id,
                        domain="request",
                        start=start,
                        end=end,
                        dimension="client_ip",
                    ),
                    watermark=watermark,
                    limit=ip_limit,
                    hourly_plan=hourly_plan,
                )
            return _query_client_ip_aggregate(
                service.client,
                service_id=service.service_id,
                start=start,
                end=end,
                watermark=watermark,
                limit=ip_limit,
            )

        if not other_dims:
            ip_resp = _fetch_client_ip()
            return {f: ip_resp for f in fields}
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            ip_fut = pool.submit(contextvars.copy_context().run, _fetch_client_ip)
            rest_fut = pool.submit(
                contextvars.copy_context().run,
                query_clickhouse_aggregates_batch,
                service.client,
                service_id=service.service_id,
                domain="request",
                dimensions=other_dims,
                start=start,
                end=end,
                watermark=watermark,
                limits=dim_limits or None,
                hourly_plan=hourly_plan,
            )
            by_dim = {**rest_fut.result(), "client_ip": ip_fut.result()}
        return {f: by_dim[_FIELD_DIMENSIONS[f]] for f in fields}
    by_dim = query_clickhouse_aggregates_batch(
        service.client,
        service_id=service.service_id,
        domain="request",
        dimensions=dims,
        start=start,
        end=end,
        watermark=watermark,
        limits=dim_limits or None,
        hourly_plan=hourly_plan,
    )
    return {f: by_dim[_FIELD_DIMENSIONS[f]] for f in fields}


def _cache_agg_resp(cache_key: str | None, resp: AggregatesResponse) -> AggregatesResponse:
    if cache_key is not None:
        _dashboard_memo.put(
            cache_key,
            {
                "data": resp.data,
                "time_series": resp.time_series,
                "map_data": resp.map_data,
                "where_clause": resp.where_clause,
                "interval": resp.interval,
                "metric": resp.metric,
                "total_rows": resp.total_rows,
                "total_rows_total": resp.total_rows_total,
                "approx": resp.approx,
                "approx_note": resp.approx_note,
                "earliest_log_at": resp.earliest_log_at,
                "latest_log_at": resp.latest_log_at,
                "section_timings": resp.section_timings,
            },
        )
    resp.response_cache = ResponseCacheObservation.model_validate(
        _dashboard_memo.result({}, state="miss" if cache_key is not None else "bypass")["_response_cache"]
    )
    return resp


def _dashboard_aggregates(
    service: HighScaleService,
    req: AggregatesRequest,
    start_time: str | None,
    end_time: str | None,
    *,
    ua_rows_sink: concurrent.futures.Future[list[tuple[str, int]] | None] | None = None,
):
    def _finish_ua_sink(val: list[tuple[str, int]] | None) -> None:
        if ua_rows_sink is not None and not ua_rows_sink.done():
            ua_rows_sink.set_result(val)

    try:
        is_real_ch = is_real_clickhouse_client(service.client)
        start = _range_value(start_time)
        end = _range_value(end_time)
        norm_interval = _normalize_chart_interval(req.chart_interval)
        if (
            (req.chart_interval is None or "chart_interval" not in getattr(req, "model_fields_set", set()))
            and is_real_ch
            and start is not None
            and end is not None
            and (end - start) >= timedelta(hours=24)
        ):
            norm_interval = "1 hour"
        norm_interval = _coarsen_1s_interval(norm_interval, start, end)
        trace = HighScaleSections(service.service_id, "dashboard")
        request_watermark = (
            None
            if is_real_ch and _HS_DASHBOARD_CACHE_TTL > 0 and start is not None and end is not None
            else trace.run("watermark", lambda: service.watermark_for("request"), activity="overhead")
        )
        cache_key: str | None = None
        if _HS_DASHBOARD_CACHE_TTL > 0 and start is not None and end is not None:
            raw_filters = (
                req.filters.model_dump() if req.filters and hasattr(req.filters, "model_dump") else (req.filters or {})
            )
            cache_key = service_digest_key(
                service.service_id,
                {
                    "ep": "hs_dashboard_aggregates",
                    "svc": service.service_id,
                    "cid": client_cache_token(service.client),
                    "wm": (
                        None
                        if is_real_ch or request_watermark is None
                        else (
                            _watermark_extent(request_watermark.coverage_end),
                            request_watermark.last_visible_event_id,
                        )
                    ),
                    "s": normalize_cache_bound(start),
                    "e": normalize_cache_bound(end),
                    "f": serialize_filters_for_key(raw_filters),
                    "ci": norm_interval,
                    "cm": req.chart_metric,
                    "fl": sorted(req.fields) if req.fields is not None else None,
                    "sec": sorted(req.sections) if req.sections else None,
                    "its": req.include_time_series,
                    "icr": req.include_conn_requests,
                    "imd": req.include_map_data,
                    "t": request_aggregates_read_table(),
                    "rt": request_facts_read_table(),
                },
            )
            cached = _dashboard_memo.get_with_telemetry(cache_key)
            if cached is not None:
                return AggregatesResponse.with_telemetry(**cached)

        def _compute_agg() -> AggregatesResponse:
            nonlocal request_watermark
            table = request_facts_read_table()
            if cache_key is not None and (cached_inner := _dashboard_memo.get_with_telemetry(cache_key)) is not None:
                return AggregatesResponse.with_telemetry(**cached_inner)
            wm_pool: concurrent.futures.ThreadPoolExecutor | None = None
            wm_fut: concurrent.futures.Future[ServingWatermark] | None = None
            if request_watermark is None:
                if is_real_ch and not hasattr(service.client, "responses"):
                    wm_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-dash-wm")
                    wm_fut = trace.submit(
                        wm_pool,
                        "watermark",
                        lambda: service.watermark_for("request"),
                        activity="overhead",
                    )
                else:
                    request_watermark = trace.run(
                        "watermark", lambda: service.watermark_for("request"), activity="overhead"
                    )
            try:
                partial_minutes = (
                    start is not None
                    and end is not None
                    and any(bound.second != 0 or bound.microsecond != 0 for bound in (start, end))
                )
                split_partial = False
                edge_slices: list[tuple[datetime, datetime]] = []
                agg_start_time = start_time
                agg_end_time = end_time
                if (
                    partial_minutes
                    and is_real_ch
                    and not req.filters
                    and norm_interval != "1 second"
                    and start is not None
                    and end is not None
                ):
                    int_start, int_end, edge_slices = _partial_minute_slices(start, end)
                    if int_start < int_end and edge_slices:
                        split_partial = True
                        agg_start_time = int_start.isoformat()
                        agg_end_time = int_end.isoformat()
                if req.filters or norm_interval == "1 second" or (partial_minutes and not split_partial):
                    resp = _filtered_aggregates(
                        service,
                        req,
                        start_time,
                        end_time,
                        trace=trace,
                        request_watermark=request_watermark,
                        request_watermark_fut=wm_fut,
                        ua_rows_sink=ua_rows_sink,
                    )
                    return _cache_agg_resp(cache_key, resp)

                want_time_series, want_map, want_top_n = _panels(req)
                top_fields, fields_to_query = _fields_to_fetch(req, want_map, want_top_n)
                dim_fields_to_query = [f for f in fields_to_query if f in _FIELD_DIMENSIONS]
                extra_fact_fields = dict.fromkeys(f for f in top_fields if f not in _FIELD_DIMENSIONS)
                if _REQUEST_COUNT_DIMENSION not in dim_fields_to_query:
                    dim_fields_to_query.append(_REQUEST_COUNT_DIMENSION)
                for vfield, backing_key in _VIRTUAL_CSV_COLUMNS.items():
                    if vfield in top_fields and vfield in _FIELD_DIMENSIONS and backing_key not in dim_fields_to_query:
                        dim_fields_to_query.append(backing_key)

                agg_limits = {f: _EXPANDED_AGG_LIMITS[f] for f in dim_fields_to_query if f in _EXPANDED_AGG_LIMITS}
                if split_partial:
                    for f in dim_fields_to_query:
                        agg_limits[f] = max(agg_limits.get(f, 10), 50)
                if want_map and "country" in dim_fields_to_query:
                    agg_limits["country"] = 250
                ua_bot_limit: int | None = None
                if ua_rows_sink is not None and "ua" in dim_fields_to_query:
                    from backend.repositories.security import _BOT_UA_CLASSIFY_LIMIT

                    ua_bot_limit = _BOT_UA_CLASSIFY_LIMIT
                    agg_limits["ua"] = max(agg_limits.get("ua", 10), _BOT_UA_CLASSIFY_LIMIT + 1)
                else:
                    _finish_ua_sink(None)

                shared_hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET
                if is_real_ch and not hasattr(service.client, "responses"):
                    agg_hourly_bounds = can_use_hourly_rollup(
                        service.client,
                        "request",
                        _range_value(agg_start_time),
                        _range_value(agg_end_time),
                    )
                    if agg_hourly_bounds is not None:
                        shared_hourly_plan = trace.run(
                            "hourly_plan",
                            lambda: _resolve_hourly_rollup_plan(
                                service.client,
                                service.service_id,
                                agg_hourly_bounds[0],
                                agg_hourly_bounds[1],
                            ),
                            source="projection",
                            activity="overhead",
                        )

                batch_watermark = (
                    request_watermark
                    if request_watermark is not None
                    else ServingWatermark(
                        service_id=service.service_id,
                        domain="request",
                        owner_epoch=0,
                        coverage_start=None,
                        coverage_end=None,
                        last_accepted_cursor=None,
                        last_archived_event_id=None,
                        last_visible_event_id=None,
                        exact=True,
                    )
                )

                def _run_agg_batch() -> dict[str, Any]:
                    try:
                        batch_res = _aggregates_batch(
                            service,
                            start_time=agg_start_time,
                            end_time=agg_end_time,
                            fields=dim_fields_to_query,
                            watermark=batch_watermark,
                            limits=agg_limits or None,
                            hourly_plan=shared_hourly_plan,
                        )
                    except Exception:
                        _finish_ua_sink(None)
                        raise
                    if ua_bot_limit is not None and not split_partial:
                        ua_resp = batch_res.get("ua")
                        _finish_ua_sink(
                            [(str(u), int(c)) for u, c in ua_resp.top_values if u][:ua_bot_limit]
                            if ua_resp is not None
                            else None
                        )
                    return batch_res

                parallel_projection_ts = want_time_series and not (req.chart_metric and req.chart_metric != "requests")

                def _fetch_edge_facts(*, weighted: bool = False) -> dict[str, Any]:
                    edge_params: dict[str, Any] = {"service_id": service.service_id}
                    edge_time_sql = _edge_time_clause(edge_slices, edge_params)
                    edge_pk_where = f"service_id={{service_id:String}} AND {edge_time_sql}"
                    edge_fence_raw = visible_publication_fence_sql(
                        "request", client=service.client, service_id=service.service_id, table=table
                    )
                    edge_fence = (
                        service.client.rewrite_publication_fence(edge_fence_raw, edge_params)
                        if hasattr(service.client, "rewrite_publication_fence")
                        else edge_fence_raw
                    )
                    edge_where = f"{edge_pk_where} AND {edge_fence}"
                    edge_prewhere = not has_non_publication_subquery(edge_where)
                    edge_filter_sql = (
                        f"PREWHERE {edge_where}" if edge_prewhere else f"PREWHERE {edge_pk_where} WHERE {edge_fence}"
                    )
                    non_virtual_edge_fields = [f for f in dim_fields_to_query if f not in _VIRTUAL_CSV_COLUMNS]
                    virtual_edge_fields = [
                        (f, _VIRTUAL_CSV_COLUMNS[f])
                        for f in dim_fields_to_query
                        if f in _VIRTUAL_CSV_COLUMNS and f in top_fields
                    ]
                    edge_interval_sql = _interval_sql_expr(norm_interval) if parallel_projection_ts else None
                    edge_cards: dict[str, tuple[list[tuple[str, int]], int]] = {}
                    edge_ts: list[TimeSeriesPoint] = []
                    edge_total = 0
                    min_sample_prob_expr = _min_sample_prob_expr(table)
                    edge_count_sql = _weighted_count(table=table) if weighted else "count()"
                    if edge_prewhere and not weighted:
                        exprs = ["count() AS __total_count__", f"{min_sample_prob_expr} AS __min_sample_prob__"]
                        for f in non_virtual_edge_fields:
                            col = _field_sql_column(f, table=table)
                            exprs.append(f"countIf({col} != '') AS `_nn_{f}`")
                            if ua_bot_limit is not None and f == "ua":
                                k_lim = max(250, ua_bot_limit + 1)
                                exprs.append(
                                    f"approx_top_kIf({k_lim}, {max(1000, k_lim * 2)})({col}, {col} != '') AS `_f_{f}`"
                                )
                            elif (want_map and f == "country") or f in _MERGE_CARD_FIELDS:
                                exprs.append(f"approx_top_kIf(250, 500)({col}, {col} != '') AS `_f_{f}`")
                            else:
                                exprs.append(f"approx_top_kIf(50, 500)({col}, {col} != '') AS `_f_{f}`")
                        if edge_interval_sql is not None:
                            exprs.append(f"approx_top_k(10, 50)({edge_interval_sql}) AS `__ts_buckets__`")
                        rows = service.client.execute(
                            f"SELECT {', '.join(exprs)} FROM {table} PREWHERE {edge_where}",
                            edge_params,
                        )
                        row = rows[0] if rows else {}
                        edge_total = int(row.get("__total_count__") or 0)
                        raw_sp = row.get("__min_sample_prob__")
                        if raw_sp is not None and float(raw_sp) < 1.0:
                            return {"weighted": True}
                        for f in non_virtual_edge_fields:
                            items = row.get(f"_f_{f}") or []
                            entries = [(str(x["item"]), int(x["count"])) for x in items]
                            edge_cards[f] = (entries, int(row.get(f"_nn_{f}") or 0))
                        if edge_interval_sql is not None:
                            for x in sorted(row.get("__ts_buckets__") or [], key=lambda x: str(x["item"])):
                                edge_ts.append(
                                    TimeSeriesPoint(time=safe_iso(x["item"]) or str(x["item"]), value=float(x["count"]))
                                )
                    else:
                        meta_rows = service.client.execute(
                            f"SELECT {edge_count_sql} AS __total_count__"
                            f"{'' if weighted else f', {min_sample_prob_expr} AS __min_sample_prob__'} "
                            f"FROM {table} {edge_filter_sql}",
                            edge_params,
                        )
                        meta_row = meta_rows[0] if meta_rows else {}
                        edge_total = int(meta_row.get("__total_count__") or 0)
                        if not weighted:
                            raw_sp = meta_row.get("__min_sample_prob__")
                            if raw_sp is not None and float(raw_sp) < 1.0:
                                return {"weighted": True}
                        if non_virtual_edge_fields:
                            low_card_fields = [f for f in non_virtual_edge_fields if f in _LOW_CARD_EDGE_FIELDS]
                            ua_edge_lim = max(250, ua_bot_limit + 1) if ua_bot_limit is not None else 250
                            separate_ua = "ua" in non_virtual_edge_fields and ua_edge_lim > 250
                            high_card_fields = [
                                f
                                for f in non_virtual_edge_fields
                                if f not in _LOW_CARD_EDGE_FIELDS and not (separate_ua and f == "ua")
                            ]
                            if low_card_fields:
                                inner_exprs = ([f"{_request_weight_expr(table)} AS _w"] if weighted else []) + [
                                    f"toString({_field_sql_column(f, table=table)}) AS `_lc_{f}`"
                                    for f in low_card_fields
                                ]
                                outer_exprs = [
                                    (
                                        "mapApply((k, v) -> (k, toUInt64(round(v))), "
                                        f"sumMapIf(map(`_lc_{f}`, _w), `_lc_{f}` != '')) AS `_m_{f}`"
                                        if weighted
                                        else f"sumMapIf(map(`_lc_{f}`, toUInt64(1)), `_lc_{f}` != '') AS `_m_{f}`"
                                    )
                                    for f in low_card_fields
                                ]
                                lc_rows = service.client.execute(
                                    f"SELECT {', '.join(outer_exprs)} FROM ("
                                    f"SELECT {', '.join(inner_exprs)} FROM {table} {edge_filter_sql})",
                                    edge_params,
                                )
                                lc_row = lc_rows[0] if lc_rows else {}
                                for f in low_card_fields:
                                    entries = _unpack_edge_map(lc_row.get(f"_m_{f}"))
                                    nn_total = sum(cnt for _, cnt in entries)
                                    entries.sort(key=lambda item: (-item[1], item[0]))
                                    edge_cards[f] = (entries[:250], nn_total)
                            if high_card_fields:
                                card_rows = service.client.execute(
                                    _exact_card_sql(
                                        high_card_fields,
                                        edge_where if edge_prewhere else edge_fence,
                                        limit=250,
                                        prewhere=edge_prewhere,
                                        prewhere_sql=None if edge_prewhere else edge_pk_where,
                                        weighted=weighted,
                                        include_totals=True,
                                        table=table,
                                    ),
                                    edge_params,
                                )
                                for cr in card_rows:
                                    fn = str(cr["field_name"])
                                    entries, _ = edge_cards.setdefault(fn, ([], int(cr["nn_total"])))
                                    entries.append((str(cr["v"]), int(cr["c"])))
                            if separate_ua:
                                ua_col = _field_sql_column("ua", table=table)
                                ua_rows = service.client.execute(
                                    f"SELECT {ua_col} AS v, {edge_count_sql} AS c, "
                                    f"sum({edge_count_sql}) OVER () AS nn_total "
                                    f"FROM {table} {edge_filter_sql} AND {ua_col} != '' "
                                    f"GROUP BY v ORDER BY c DESC, v ASC LIMIT {ua_edge_lim}",
                                    edge_params,
                                )
                                if ua_rows:
                                    edge_cards["ua"] = (
                                        [(str(r["v"]), int(r["c"])) for r in ua_rows],
                                        int(ua_rows[0]["nn_total"]),
                                    )
                        if edge_interval_sql is not None:
                            ts_rows = service.client.execute(
                                f"SELECT {edge_interval_sql} AS bucket_start, {edge_count_sql} AS value "
                                f"FROM {table} {edge_filter_sql} GROUP BY bucket_start ORDER BY bucket_start",
                                edge_params,
                            )
                            edge_ts = [
                                TimeSeriesPoint(
                                    time=safe_iso(r["bucket_start"]) or str(r["bucket_start"]),
                                    value=float(r["value"]),
                                )
                                for r in ts_rows
                                if r.get("value") is not None
                            ]
                    if parallel_projection_ts and edge_interval_sql is None:
                        edge_ts, _ = _facts_time_series_with_count(
                            service,
                            None,
                            None,
                            norm_interval,
                            "requests",
                            edge_where,
                            edge_params,
                            weighted=weighted,
                            table=table,
                        )
                    for vf, bkey in virtual_edge_fields:
                        vf_rows = service.client.execute(
                            f"SELECT trimBoth(sig) AS v, {edge_count_sql} AS c, sum({edge_count_sql}) OVER () AS nn_total "
                            f"FROM {table} ARRAY JOIN splitByChar(',', custom_fields['{bkey}']) AS sig "
                            f"WHERE {edge_where} AND custom_fields['{bkey}'] != '' AND trimBoth(sig) != '' "
                            "GROUP BY v ORDER BY c DESC, v ASC LIMIT 100",
                            edge_params,
                        )
                        vf_entries = [(str(r["v"]), int(r["c"])) for r in vf_rows]
                        vf_total = (
                            int(vf_rows[0]["nn_total"]) if vf_rows and vf_rows[0].get("nn_total") is not None else 0
                        )
                        edge_cards[vf] = (vf_entries, vf_total)
                    return {"weighted": weighted, "total_count": edge_total, "cards": edge_cards, "ts": edge_ts}

                edge_res: dict[str, Any] | None = None
                if split_partial:
                    workers = 3 if parallel_projection_ts else 2
                    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                        batch_fut = trace.submit(pool, "aggregates_batch", _run_agg_batch, source="projection")
                        edge_fut = trace.submit(pool, "partial_minute_edges", _fetch_edge_facts, source="fact")
                        ts_fut = (
                            trace.submit(
                                pool,
                                "time_series",
                                partial(
                                    _time_series,
                                    service,
                                    agg_start_time,
                                    agg_end_time,
                                    norm_interval,
                                    hourly_plan=shared_hourly_plan,
                                ),
                                source="projection",
                            )
                            if parallel_projection_ts
                            else None
                        )
                        responses = batch_fut.result()
                        edge_res = edge_fut.result()
                        raw_projection_ts = ts_fut.result() if ts_fut is not None else None
                    if edge_res["weighted"]:
                        int_fence = visible_publication_fence_sql(
                            "request", client=service.client, service_id=service.service_id, table=table
                        )
                        int_sp_rows = trace.run(
                            "interior_sampling",
                            lambda: service.client.execute(
                                f"SELECT {_min_sample_prob_expr(table)} AS min_sample_prob FROM {table} "
                                f"WHERE service_id={{service_id:String}} AND {int_fence} "
                                "AND event_timestamp >= {int_s:DateTime64(3)} AND event_timestamp < {int_e:DateTime64(3)}",
                                {
                                    "service_id": service.service_id,
                                    "int_s": _range_value(agg_start_time),
                                    "int_e": _range_value(agg_end_time),
                                },
                            ),
                            source="fact",
                            activity="overhead",
                        )
                        int_sp = int_sp_rows[0].get("min_sample_prob") if int_sp_rows else None
                        if int_sp is not None and float(int_sp) < 1.0:
                            resp = _filtered_aggregates(
                                service,
                                req,
                                start_time,
                                end_time,
                                trace=trace,
                                request_watermark=request_watermark,
                                request_watermark_fut=wm_fut,
                                ua_rows_sink=ua_rows_sink,
                                known_weighted=True,
                            )
                            return _cache_agg_resp(cache_key, resp)
                        edge_res = trace.run(
                            "partial_minute_edges_weighted",
                            partial(_fetch_edge_facts, weighted=True),
                            source="fact",
                        )
                    if raw_projection_ts is not None:
                        raw_projection_ts = _merge_time_series(raw_projection_ts, edge_res["ts"])
                elif parallel_projection_ts and not hasattr(service.client, "responses"):
                    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                        batch_fut = trace.submit(pool, "aggregates_batch", _run_agg_batch, source="projection")
                        ts_fut = trace.submit(
                            pool,
                            "time_series",
                            partial(
                                _time_series,
                                service,
                                agg_start_time,
                                agg_end_time,
                                norm_interval,
                                hourly_plan=shared_hourly_plan,
                            ),
                            source="projection",
                        )
                        responses = batch_fut.result()
                        raw_projection_ts = ts_fut.result()
                else:
                    responses = trace.run("aggregates_batch", _run_agg_batch, source="projection")
                    raw_projection_ts = None

                merged_dim_data: dict[str, tuple[list[tuple[Any, int]], int]] = {}
                if edge_res is not None:
                    edge_cards = edge_res["cards"]
                    for field in dim_fields_to_query:
                        int_resp = responses[field]
                        int_entries = int_resp.top_values
                        int_total = int(int_resp.request_count)
                        if (
                            field in _VIRTUAL_CSV_COLUMNS
                            and not int_entries
                            and (bkey := _VIRTUAL_CSV_COLUMNS[field]) in responses
                        ):
                            int_entries, int_total = _waf_sig_ind_from_raw_rows(
                                responses[bkey].top_values, field_key=field
                            )  # type: ignore[assignment]
                        e_entries, e_total = edge_cards.get(field, ([], 0))
                        merged_dim_data[field] = (
                            _merge_count_entries(int_entries, e_entries),
                            int_total + int(e_total),
                        )
                    if ua_bot_limit is not None:
                        ua_entries = merged_dim_data["ua"][0] if "ua" in merged_dim_data else []
                        _finish_ua_sink([(str(u), int(c)) for u, c in ua_entries if u][:ua_bot_limit] or None)
                    total_request_count = responses[_REQUEST_COUNT_DIMENSION].request_count + int(
                        edge_res["total_count"]
                    )
                else:
                    total_request_count = responses[_REQUEST_COUNT_DIMENSION].request_count

                extra_responses: dict[str, tuple[list[tuple[Any, int]], int]] = {}
                if extra_fact_fields and is_real_ch:
                    fence = visible_publication_fence_sql("request", table=table)
                    extra_params: dict[str, Any] = {"service_id": service.service_id}
                    fact_clauses = ["service_id={service_id:String}"]
                    if start is not None:
                        extra_params["start"] = start.astimezone(UTC)
                        fact_clauses.append("event_timestamp >= {start:DateTime64(3)}")
                    if end is not None:
                        extra_params["end"] = end.astimezone(UTC)
                        fact_clauses.append("event_timestamp < {end:DateTime64(3)}")
                    fact_clauses.append(fence)
                    fact_where = " AND ".join(fact_clauses)
                    custom_batches = list(
                        batched(
                            (f for f in extra_fact_fields if f not in _VIRTUAL_CSV_COLUMNS), _CUSTOM_CARD_BATCH_SIZE
                        )
                    )
                    fused_virtual_fields = (
                        [(ef, bkey) for ef, bkey in _VIRTUAL_CSV_COLUMNS.items() if ef in extra_fact_fields]
                        if custom_batches
                        else []
                    )
                    card_tasks = [
                        (
                            f"custom_cards.{idx}",
                            _exact_card_sql(
                                chunk,
                                fact_where,
                                limit=100 if (idx == 0 and fused_virtual_fields) else 10,
                                prewhere=True,
                                weighted=True,
                                include_totals=True,
                                virtual_fields=fused_virtual_fields if idx == 0 else (),
                                table=table,
                            ),
                        )
                        for idx, chunk in enumerate(custom_batches)
                    ]
                    extra_weight_sql = _request_weight_expr(table)
                    virtual_tasks = (
                        []
                        if fused_virtual_fields
                        else [
                            (
                                ef,
                                f"{ef}_fallback",
                                f"SELECT trimBoth(sig) AS v, sum({extra_weight_sql}) AS cnt, "
                                f"sum(sum({extra_weight_sql})) OVER () AS nn_total "
                                f"FROM {table} ARRAY JOIN splitByChar(',', custom_fields['{bkey}']) AS sig "
                                f"PREWHERE {fact_where} AND custom_fields['{bkey}'] != '' WHERE trimBoth(sig) != '' "
                                "GROUP BY v ORDER BY cnt DESC, v ASC LIMIT 100",
                            )
                            for ef, bkey in _VIRTUAL_CSV_COLUMNS.items()
                            if ef in extra_fact_fields
                        ]
                    )
                    all_extra = [*card_tasks, *((name, sql) for _, name, sql in virtual_tasks)]
                    extra_results: dict[str, list[dict[str, Any]]] = {}
                    if len(all_extra) == 1:
                        name, sql = all_extra[0]
                        try:
                            extra_results[name] = trace.run(
                                name, partial(service.client.execute, sql, extra_params), source="fact"
                            )
                        except ClickHouseError:
                            pass
                    elif all_extra:
                        with concurrent.futures.ThreadPoolExecutor(
                            max_workers=min(8, len(all_extra)), thread_name_prefix="hs-custom-cards"
                        ) as ex:
                            extra_futs = [
                                (
                                    name,
                                    trace.submit(
                                        ex, name, partial(service.client.execute, sql, extra_params), source="fact"
                                    ),
                                )
                                for name, sql in all_extra
                            ]
                            for name, fut in extra_futs:
                                try:
                                    extra_results[name] = fut.result()
                                except ClickHouseError:
                                    continue
                    virtual_names = {ef for ef, _ in fused_virtual_fields}
                    for name, _ in card_tasks:
                        if name not in extra_results:
                            continue
                        for row in extra_results[name]:
                            fname = str(row["field_name"])
                            entries, _ = extra_responses.setdefault(fname, ([], int(row["nn_total"])))
                            if len(entries) < (100 if fname in virtual_names else 10):
                                entries.append((str(row["v"]), int(row["c"])))
                    for ef, name, _ in virtual_tasks:
                        if name not in extra_results:
                            continue
                        fb_rows = extra_results[name]
                        ef_entries = [(str(r.get("v") or ""), int(round(float(r.get("cnt") or 0)))) for r in fb_rows]
                        ef_total = (
                            int(round(float(fb_rows[0]["nn_total"])))
                            if fb_rows and fb_rows[0].get("nn_total") is not None
                            else 0
                        )
                        extra_responses[ef] = (ef_entries, ef_total)

                data: dict[str, FieldAggregate] = {}
                for field in top_fields:
                    if field in extra_responses:
                        raw_entries, raw_total = extra_responses[field]
                    elif field in merged_dim_data:
                        raw_entries, raw_total = merged_dim_data[field]
                    elif field in responses:
                        raw_entries = responses[field].top_values
                        raw_total = responses[field].request_count
                        if field in _VIRTUAL_CSV_COLUMNS:
                            backing_key = _VIRTUAL_CSV_COLUMNS[field]
                            if not raw_entries and backing_key in responses:
                                raw_entries, raw_total = _waf_sig_ind_from_raw_rows(
                                    responses[backing_key].top_values, field_key=field
                                )  # type: ignore[assignment]
                            if (
                                not raw_entries
                                and backing_key not in responses
                                and is_real_ch
                                and not hasattr(service.client, "responses")
                                and start is not None
                                and end is not None
                            ):
                                try:
                                    fence = visible_publication_fence_sql("request", table=table)

                                    def _fetch_backing(bkey: str = backing_key) -> list[dict[str, Any]]:
                                        w_expr = _request_weight_expr(table)
                                        return service.client.execute(
                                            f"SELECT custom_fields['{bkey}'] AS sig, sum({w_expr}) AS cnt "
                                            f"FROM {table} "
                                            "PREWHERE service_id={service_id:String} "
                                            "AND event_timestamp >= {start:DateTime64(3)} "
                                            "AND event_timestamp < {end:DateTime64(3)} "
                                            f"AND {fence} AND custom_fields['{bkey}'] != '' "
                                            "GROUP BY sig ORDER BY cnt DESC LIMIT 200",
                                            {
                                                "service_id": service.service_id,
                                                "start": start.astimezone(UTC),
                                                "end": end.astimezone(UTC),
                                            },
                                        )

                                    fb_rows = trace.run(
                                        f"{field}_fallback",
                                        _fetch_backing,
                                        source="fact",
                                    )
                                    raw_entries, raw_total = _waf_sig_ind_from_raw_rows(
                                        [(r.get("sig"), int(round(float(r.get("cnt") or 0)))) for r in fb_rows],
                                        field_key=field,
                                    )  # type: ignore[assignment]
                                except ClickHouseError:
                                    pass
                    else:
                        raw_entries, raw_total = [], 0
                    shaped_rows, card_total = _shape_card_aggregate(field, raw_entries, raw_total, limit=10)
                    if field == "asn":
                        _enrich_asn_card_entries(shaped_rows, service.service_id)
                    data[field] = FieldAggregate(
                        top=[FieldTopEntry(**row) for row in shaped_rows],
                        total=card_total,
                    )
                if "country" in merged_dim_data:
                    map_top_values: Iterable[tuple[Any, int]] = merged_dim_data["country"][0]
                    map_data = (
                        [MapPoint(country=str(value), count=count) for value, count in map_top_values if value != ""]
                        if want_map
                        else []
                    )
                else:
                    map_response = responses.get("country")
                    map_top_values = map_response.top_values if map_response is not None else ()
                    map_data = (
                        [MapPoint(country=value, count=count) for value, count in map_top_values if value != ""]
                        if want_map and map_response is not None
                        else []
                    )
                if not want_time_series:
                    time_series = []
                elif (
                    req.chart_metric
                    and req.chart_metric in _ROLLUP_CHART_METRICS
                    and (not split_partial or not (edge_res and edge_res["weighted"]))
                ):
                    time_series = trace.run(
                        "time_series",
                        lambda: _agg_chart_metric_time_series(
                            service,
                            agg_start_time if split_partial else start_time,
                            agg_end_time if split_partial else end_time,
                            norm_interval,
                            req.chart_metric,
                            edge_slices=edge_slices if split_partial else (),
                            table=table,
                            hourly_plan=shared_hourly_plan,
                        ),
                        source="mixed" if split_partial else "projection",
                    )
                elif req.chart_metric and req.chart_metric != "requests":
                    # throughput requires hit-only resp_bytes, which request_aggregates and value_minute_summary do not store.
                    start_ts = _range_value(start_time)
                    end_ts = _range_value(end_time)
                    clauses = list(visible_fact_clauses("request", table=table))
                    params: dict[str, Any] = {"service_id": service.service_id}
                    if start_ts is not None and end_ts is not None:
                        clauses.append("event_timestamp >= {start:DateTime64(3)}")
                        clauses.append("event_timestamp < {end_upper:DateTime64(3)}")
                        params.update({"start": start_ts, "end_upper": end_ts})
                    time_series = trace.run(
                        "time_series",
                        lambda: _facts_time_series(
                            service,
                            start_time,
                            end_time,
                            norm_interval,
                            req.chart_metric,
                            " AND ".join(clauses),
                            params,
                            table=table,
                        ),
                        source="fact",
                    )
                else:
                    time_series = (
                        raw_projection_ts
                        if raw_projection_ts is not None
                        else trace.run(
                            "time_series",
                            lambda: _time_series(service, start_time, end_time, norm_interval),
                            source="projection",
                        )
                    )
                if request_watermark is None:
                    if wm_fut is None:
                        raise RuntimeError("dashboard watermark future missing")
                    request_watermark = wm_fut.result()
                resp = AggregatesResponse.with_telemetry(
                    data=data,
                    time_series=time_series,
                    map_data=map_data,
                    where_clause="high-scale ClickHouse",
                    section_timings=trace.timings(),
                    interval=norm_interval,
                    metric=req.chart_metric,
                    total_rows=total_request_count,
                    total_rows_total=total_request_count,
                    earliest_log_at=_watermark_extent(request_watermark.coverage_start),
                    latest_log_at=_watermark_extent(request_watermark.coverage_end),
                )
                return _cache_agg_resp(cache_key, resp)
            finally:
                if wm_pool is not None:
                    wm_pool.shutdown(wait=True)

        if is_real_ch and cache_key is not None:
            resp_out, is_leader = coalesce(f"hs_dashboard_agg:{cache_key}", _compute_agg)
            if not is_leader:
                return resp_out.model_copy(update={"is_cached": True})
            return resp_out
        return _compute_agg()
    finally:
        _finish_ua_sink(None)


def dashboard_aggregates(
    service: HighScaleService, req: AggregatesRequest, start_time: str | None, end_time: str | None
):
    return _dashboard_aggregates(service, req, start_time, end_time)


aggregates = dashboard_aggregates


def bundle(
    service: HighScaleService, req: AggregatesRequest, start_time: str | None, end_time: str | None
) -> dict[str, Any]:
    from backend.high_scale import security as hs_security
    from backend.utils.telemetry import get_queries, get_sqlite_queries, get_tracked_calls

    sections = set(req.sections) if req.sections else None
    want_aggregates = sections is None or bool(sections & {"core", "topten"})
    want_bots = sections is None or "bots" in sections
    is_real_ch = is_real_clickhouse_client(service.client)
    start_dt = _range_value(start_time)
    end_dt = _range_value(end_time)
    req_chart_interval = getattr(req, "chart_interval", None)
    bundle_interval = _normalize_chart_interval(req_chart_interval)
    if (
        (req_chart_interval is None or "chart_interval" not in getattr(req, "model_fields_set", set()))
        and is_real_ch
        and start_dt is not None
        and end_dt is not None
        and (end_dt - start_dt) >= timedelta(hours=24)
    ):
        bundle_interval = "1 hour"
    bundle_interval = _coarsen_1s_interval(bundle_interval, start_dt, end_dt)
    will_filter = is_real_ch and _will_run_filtered_aggregates(
        req, start_dt, end_dt, bundle_interval, is_real_ch=is_real_ch
    )
    res_aggregates: AggregatesResponse | None
    res_top_bots: Any
    if want_aggregates and want_bots and not hasattr(service.client, "responses") and not will_filter:
        ua_rows_fut: concurrent.futures.Future[list[tuple[str, int]] | None] | None = (
            concurrent.futures.Future() if is_real_ch else None
        )
        get_queries()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            agg_call = (
                partial(_dashboard_aggregates, service, req, start_time, end_time, ua_rows_sink=ua_rows_fut)
                if ua_rows_fut is not None
                else partial(aggregates, service, req, start_time, end_time)
            )
            bots_call = (
                partial(hs_security.top_bots, service, req, start_time, end_time, _prefetched_ua_rows=ua_rows_fut)
                if ua_rows_fut is not None
                else partial(hs_security.top_bots, service, req, start_time, end_time)
            )
            agg_fut = pool.submit(contextvars.copy_context().run, agg_call)
            bots_fut = pool.submit(contextvars.copy_context().run, bots_call)
            res_aggregates = agg_fut.result()
            res_top_bots = bots_fut.result()
    else:
        res_aggregates = aggregates(service, req, start_time, end_time) if want_aggregates else None
        res_top_bots = hs_security.top_bots(service, req, start_time, end_time) if want_bots else None

    sub_queries: list[Any] = []
    sub_calls: list[Any] = []
    if res_aggregates is not None and hasattr(res_aggregates, "debug_queries"):
        sub_queries.extend(res_aggregates.debug_queries or [])
        sub_calls.extend(getattr(res_aggregates, "debug_calls", None) or [])
        res_aggregates.debug_queries = []
        res_aggregates.debug_calls = []
    if res_top_bots is not None and hasattr(res_top_bots, "debug_queries"):
        sub_queries.extend(res_top_bots.debug_queries or [])
        sub_calls.extend(getattr(res_top_bots, "debug_calls", None) or [])
        res_top_bots.debug_queries = []
        res_top_bots.debug_calls = []

    merged_queries: list[Any] = []
    seen_q_keys: set[tuple[str, str]] = set()
    for q in [*get_queries(), *sub_queries]:
        q_sql = q.get("sql") if isinstance(q, dict) else getattr(q, "sql", None)
        q_params = q.get("params") if isinstance(q, dict) else getattr(q, "params", None)
        qk = (str(q_sql or "").strip(), str(q_params if q_params is not None else ""))
        if qk in seen_q_keys:
            continue
        seen_q_keys.add(qk)
        merged_queries.append(q)

    merged_calls = list(get_tracked_calls()) or sub_calls

    combined_timings = [
        t for r in (res_aggregates, res_top_bots) if r is not None for t in (getattr(r, "section_timings", None) or [])
    ]
    sub_results = tuple(r for r in (res_aggregates, res_top_bots) if r is not None)
    all_cached = (
        (not want_aggregates or bool(getattr(res_aggregates, "is_cached", False)))
        and (not want_bots or bool(getattr(res_top_bots, "is_cached", False)))
        and (want_aggregates or want_bots)
    )
    any_bypass = not sub_results or any(
        getattr(getattr(r, "response_cache", None), "state", None) == "bypass" for r in sub_results
    )
    bundle_obs = cache_result(
        {},
        state="hit" if all_cached else ("bypass" if any_bypass else "miss"),
        prewarmer=False,
    )
    return {
        **bundle_obs,
        "aggregates": res_aggregates,
        "top_bots": res_top_bots,
        "section_timings": combined_timings,
        "debug_queries": merged_queries,
        "debug_calls": merged_calls,
        "debug_sqlite": list(get_sqlite_queries()),
    }


def _append_field_value_search_clause(
    *,
    key: str,
    search: str,
    sql_col: str,
    clauses: list[str],
    params: dict[str, Any],
    service_id: str,
    limit: int,
    matched_asns: set[int] | None = None,
) -> tuple[int, set[int] | None]:
    query_limit = limit
    asn_matched = matched_asns
    if not search:
        return query_limit, asn_matched
    if key == "asn":
        if asn_matched is None:
            asn_matched = search_matching_asn_ints(service_id, search)
        if len(asn_matched) <= 2000:
            params["search_pat"] = f"%{search}%"
            if asn_matched:
                params["matched_asn_strs"] = json.dumps(sorted(str(a) for a in asn_matched))
                clauses.append(
                    f"({sql_col} ILIKE {{search_pat:String}} "
                    f"OR concat('AS', {sql_col}) ILIKE {{search_pat:String}} "
                    f"OR {sql_col} IN JSONExtract({{matched_asn_strs:String}}, 'Array(String)'))"
                )
            else:
                clauses.append(
                    f"({sql_col} ILIKE {{search_pat:String}} OR concat('AS', {sql_col}) ILIKE {{search_pat:String}})"
                )
        else:
            query_limit = 10000
    elif key == "country":
        params["search_pat"] = f"%{search}%"
        matched_country_list = _matching_country_codes(search)
        if matched_country_list:
            params["matched_countries"] = json.dumps(matched_country_list)
            clauses.append(
                f"({sql_col} ILIKE {{search_pat:String}} "
                f"OR upper({sql_col}) IN JSONExtract({{matched_countries:String}}, 'Array(String)'))"
            )
        else:
            clauses.append(f"{sql_col} ILIKE {{search_pat:String}}")
    elif key == "pop":
        params["search_pat"] = f"%{search}%"
        matched_pop_list = _matching_pop_codes(search)
        if matched_pop_list:
            params["matched_pops"] = json.dumps(matched_pop_list)
            clauses.append(
                f"({sql_col} ILIKE {{search_pat:String}} "
                f"OR upper({sql_col}) IN JSONExtract({{matched_pops:String}}, 'Array(String)'))"
            )
        else:
            clauses.append(f"{sql_col} ILIKE {{search_pat:String}}")
    else:
        params["search_pat"] = f"%{search}%"
        clauses.append(f"{sql_col} ILIKE {{search_pat:String}}")
    return query_limit, asn_matched


def field_values(
    service: HighScaleService, req: FieldValuesRequest, start_time: str | None, end_time: str | None
) -> FieldValuesResponse:
    """Return top values for a single field in high-scale ClickHouse mode."""
    from backend.repositories.utils.filters import normalize_filter_key

    clean_field = "".join(ch for ch in req.field if ch.isalnum() or ch == "_")
    if not clean_field:
        raise ValueError("Invalid field name")

    key = normalize_filter_key(clean_field)
    if not key:
        raise ValueError("Invalid field name")

    raw_filters = (
        req.filters.model_dump() if req.filters and hasattr(req.filters, "model_dump") else (req.filters or {})
    )
    table = request_facts_read_table()
    filters_excl = {k: v for k, v in raw_filters.items() if k != req.field and normalize_filter_key(k) != key}
    filter_clauses, filter_params = request_filter_clauses(filters_excl, service_id=service.service_id, table=table)

    limit = max(1, min(int(req.limit or 100), 1000))
    start = _range_value(start_time)
    end = _range_value(end_time)

    partial_minutes = (
        start is not None
        and end is not None
        and any(bound.second != 0 or bound.microsecond != 0 for bound in (start, end))
    )
    needle = req.search.strip().lower()

    if key in {"_bot_name", "_ngwaf_bot_name"}:
        from backend.high_scale import security as hs_security

        clean_req = FieldValuesRequest(field=req.field, search=req.search, limit=limit, filters=filters_excl)
        sec_scope = hs_security._scope(service, clean_req, start_time, end_time)
        bot_data = hs_security._top_bots(service, sec_scope, n=max(limit, 100))
        raw_bots = bot_data.get("bots", []) if key == "_bot_name" else bot_data.get("ngwaf_bots", [])
        bot_entries: list[dict[str, Any]] = []
        for entry in raw_bots:
            name = str(entry.get("name") or "")
            value = str(entry.get("id") or name) if key == "_bot_name" else name
            if not value or not name:
                continue
            if needle and needle not in value.lower() and needle not in name.lower():
                continue
            bot_entries.append({"value": value, "count": int(entry.get("request_count") or 0), "label": name})
            if len(bot_entries) >= limit:
                break
        return FieldValuesResponse.with_telemetry(values=[FieldTopEntry(**v) for v in bot_entries], field=req.field)

    if key == "_tunnel_requests":
        return FieldValuesResponse.with_telemetry(values=[], field=req.field)

    label_rollup_search = key in {"asn", "country", "pop"}
    plain_rollup_search = (
        bool(needle) and not label_rollup_search and key not in _VIRTUAL_CSV_COLUMNS and is_plain_request_dimension(key)
    )
    if (
        not filter_clauses
        and key in _FIELD_DIMENSIONS
        and getattr(service, "request_watermark", None) is not None
        and (not needle or label_rollup_search or plain_rollup_search)
    ):
        split_partial = False
        edge_slices: list[tuple[datetime, datetime]] = []
        agg_start_time = start_time
        agg_end_time = end_time
        if partial_minutes and start is not None and end is not None:
            int_start, int_end, edge_slices = _partial_minute_slices(start, end)
            if int_start < int_end and edge_slices:
                split_partial = True
                agg_start_time = int_start.isoformat()
                agg_end_time = int_end.isoformat()
        if not partial_minutes or split_partial:
            req_watermark = service.watermark_for("request")
            agg_dim = _FIELD_DIMENSIONS[key]
            base_limit = limit if not needle else (10000 if key == "asn" else (1000 if label_rollup_search else limit))
            agg_limit = (
                max(base_limit, _EXPANDED_AGG_LIMITS.get(key, 250))
                if (split_partial and not label_rollup_search)
                else base_limit
            )
            matched_asns = (
                search_matching_asn_ints(service.service_id, req.search) if (needle and key == "asn") else None
            )

            def _fetch_interior() -> tuple[Iterable[tuple[Any, Any]], int]:
                if plain_rollup_search:
                    agg_table = request_aggregates_read_table()
                    agg_fence = visible_publication_fence_sql(
                        "request_aggregate", client=service.client, service_id=service.service_id
                    )
                    i_start = _range_value(agg_start_time)
                    i_end = _range_value(agg_end_time)
                    s_params: dict[str, Any] = {
                        "service_id": service.service_id,
                        "dimension": agg_dim,
                        "search_pat": f"%{req.search}%",
                        "limit": agg_limit,
                    }
                    hourly_bounds = (
                        can_use_hourly_rollup(service.client, "request", i_start, i_end)
                        if agg_dim in ROLLUP_HOUR_DIMENSIONS and i_start is not None and i_end is not None
                        else None
                    )
                    if hourly_bounds is not None and i_start is not None and i_end is not None:
                        h_start, h_end = hourly_bounds
                        h_params = {**s_params, **hourly_rollup_params(h_start, h_end)}
                        edge_clause = _hourly_edge_time_clause(
                            i_start.astimezone(UTC), i_end.astimezone(UTC), h_start, h_end
                        )
                        plan = _resolve_hourly_rollup_plan(service.client, service.service_id, h_start, h_end)
                        cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
                        union_sql = (
                            _hourly_rollup_v2_sql(
                                select=f"value, sum({_REQUEST_AGG_WEIGHT}) AS c",
                                where="dimension={dimension:String} AND value != '' AND value ILIKE {search_pat:String}",
                                group_by="value",
                                plan=plan,
                                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                            )
                            if plan is not None
                            else hourly_rollup_sql(
                                service.client,
                                service.service_id,
                                select=f"value, sum({_REQUEST_AGG_WEIGHT}) AS c",
                                where="dimension={dimension:String} AND value != '' AND value ILIKE {search_pat:String}",
                                group_by="value",
                            )
                        )
                        if edge_clause is not None:
                            union_sql += (
                                f" UNION ALL SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS c FROM {agg_table} "
                                "WHERE service_id={service_id:String} AND dimension={dimension:String} "
                                "AND value != '' AND value ILIKE {search_pat:String} "
                                f"AND {edge_clause} AND {agg_fence} GROUP BY value"
                            )
                        rows = service.client.execute(
                            f"{cte_prefix}SELECT value AS v, sum(c) AS c FROM ({union_sql}) "
                            "GROUP BY v ORDER BY c DESC, v ASC LIMIT {limit:UInt32}",
                            h_params,
                        )
                    else:
                        s_clauses = [
                            "service_id={service_id:String}",
                            "dimension={dimension:String}",
                            "value != ''",
                            "value ILIKE {search_pat:String}",
                            agg_fence,
                        ]
                        if i_start is not None:
                            s_clauses.append("bucket_start >= {start:DateTime64(3)}")
                            s_params["start"] = i_start
                        if i_end is not None:
                            s_clauses.append("bucket_start < {end:DateTime64(3)}")
                            s_params["end"] = i_end
                        rows = service.client.execute(
                            f"SELECT value AS v, sum({_REQUEST_AGG_WEIGHT}) AS c FROM {agg_table} "
                            f"WHERE {' AND '.join(s_clauses)} "
                            "GROUP BY v ORDER BY c DESC, v ASC LIMIT {limit:UInt32}",
                            s_params,
                        )
                    return [(r["v"], int(round(float(r["c"] or 0)))) for r in rows or []], 0
                agg = _aggregate(
                    service,
                    start_time=agg_start_time,
                    end_time=agg_end_time,
                    dimension=agg_dim,
                    watermark=req_watermark,
                    limit=agg_limit,
                )
                top: Iterable[tuple[Any, Any]] = agg.top_values
                if key in _VIRTUAL_CSV_COLUMNS and not top:
                    sig_agg = _aggregate(
                        service,
                        start_time=agg_start_time,
                        end_time=agg_end_time,
                        dimension=_VIRTUAL_CSV_COLUMNS[key],
                        watermark=req_watermark,
                        limit=agg_limit,
                    )
                    top, _ = _waf_sig_ind_from_raw_rows(sig_agg.top_values, key)
                return top, agg.request_count

            if split_partial:
                edge_params: dict[str, Any] = {"service_id": service.service_id, "limit": agg_limit}
                edge_time_sql = _edge_time_clause(edge_slices, edge_params)

                def _fetch_edge() -> list[tuple[Any, int]]:
                    edge_w = _request_weight_expr(table)
                    if key in _VIRTUAL_CSV_COLUMNS:
                        raw_csv_col = _VIRTUAL_CSV_COLUMNS[key]
                        edge_clauses = [
                            *visible_fact_clauses("request", table=table),
                            edge_time_sql,
                            f"custom_fields['{raw_csv_col}'] != ''",
                            "trimBoth(sig) != ''",
                        ]
                        rows = service.client.execute(
                            f"SELECT trimBoth(sig) AS v, sum({edge_w}) AS c FROM {table} "
                            f"ARRAY JOIN splitByChar(',', custom_fields['{raw_csv_col}']) AS sig "
                            f"WHERE {' AND '.join(edge_clauses)} GROUP BY v ORDER BY c DESC, v ASC LIMIT {{limit:UInt32}}",
                            edge_params,
                        )
                        return [(r["v"], int(round(float(r["c"] or 0)))) for r in rows]
                    edge_col = _column(key, edge_params, "target_field", table=table)
                    edge_clauses = [*visible_fact_clauses("request", table=table), edge_time_sql, f"{edge_col} != ''"]
                    edge_query_limit, _ = _append_field_value_search_clause(
                        key=key,
                        search=req.search,
                        sql_col=edge_col,
                        clauses=edge_clauses,
                        params=edge_params,
                        service_id=service.service_id,
                        limit=agg_limit,
                        matched_asns=matched_asns,
                    )
                    edge_params["limit"] = edge_query_limit
                    rows = service.client.execute(
                        f"SELECT {edge_col} AS v, sum({edge_w}) AS c FROM {table} "
                        f"WHERE {' AND '.join(edge_clauses)} GROUP BY v ORDER BY c DESC LIMIT {{limit:UInt32}}",
                        edge_params,
                    )
                    return [(r["v"], int(round(float(r["c"] or 0)))) for r in rows]

                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    int_fut = pool.submit(contextvars.copy_context().run, _fetch_interior)
                    edge_fut = pool.submit(contextvars.copy_context().run, _fetch_edge)
                    raw_top, agg_count = int_fut.result()
                    edge_top = edge_fut.result()
                raw_top = _merge_count_entries(raw_top, edge_top)
            else:
                raw_top, agg_count = _fetch_interior()
            vals, _ = _shape_card_aggregate(key, raw_top, agg_count, limit=agg_limit)
            if needle and label_rollup_search:
                if key == "asn":
                    vals = [row for row in vals if _matches_asn_search(row, matched_asns or set(), needle)][:limit]
                elif key == "country":
                    matched_countries = set(_matching_country_codes(req.search))
                    vals = [
                        row
                        for row in vals
                        if needle in str(row.get("value", "")).lower()
                        or str(row.get("value", "")).upper() in matched_countries
                    ][:limit]
                elif key == "pop":
                    matched_pops = set(_matching_pop_codes(req.search))
                    vals = [
                        row
                        for row in vals
                        if needle in str(row.get("value", "")).lower()
                        or str(row.get("value", "")).upper() in matched_pops
                    ][:limit]
            else:
                vals = vals[:limit]
            if key == "asn":
                _enrich_asn_card_entries(vals, service.service_id)
            return FieldValuesResponse.with_telemetry(values=[FieldTopEntry(**v) for v in vals], field=req.field)

    params: dict[str, Any] = {"service_id": service.service_id, "limit": limit, **filter_params}
    if key in _VIRTUAL_CSV_COLUMNS:
        raw_csv_col = _VIRTUAL_CSV_COLUMNS[key]
        clauses = [
            *visible_fact_clauses("request", table=table),
            *filter_clauses,
            f"custom_fields['{raw_csv_col}'] != ''",
            "trimBoth(sig) != ''",
        ]
        if start is not None:
            clauses.append("event_timestamp >= {start:DateTime64(3)}")
            params["start"] = start
        if end is not None:
            clauses.append("event_timestamp < {end_upper:DateTime64(3)}")
            params["end_upper"] = end
        if req.search:
            params["search_pat"] = f"%{req.search}%"
            clauses.append("trimBoth(sig) ILIKE {search_pat:String}")
        where_clause = " AND ".join(clauses)
        fv_weight = _request_weight_expr(table)
        rows = service.client.execute(
            f"SELECT trimBoth(sig) AS v, sum({fv_weight}) AS c FROM {table} "
            f"ARRAY JOIN splitByChar(',', custom_fields['{raw_csv_col}']) AS sig "
            f"WHERE {where_clause} GROUP BY v ORDER BY c DESC, v ASC LIMIT {{limit:UInt32}}",
            params,
        )
        vals_sig, _ = _shape_card_aggregate(
            key,
            [(r["v"], int(round(float(r["c"] or 0)))) for r in rows],
            0,
            limit=limit,
            subtract_sentinels_from_total=False,
        )
        return FieldValuesResponse.with_telemetry(values=[FieldTopEntry(**v) for v in vals_sig], field=req.field)

    sql_col = _column(key, params, "target_field", table=table)
    clauses = [*visible_fact_clauses("request", table=table), *filter_clauses, f"{sql_col} != ''"]

    if start is not None:
        clauses.append("event_timestamp >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        clauses.append("event_timestamp < {end_upper:DateTime64(3)}")
        params["end_upper"] = end

    query_limit, asn_matched = _append_field_value_search_clause(
        key=key,
        search=req.search,
        sql_col=sql_col,
        clauses=clauses,
        params=params,
        service_id=service.service_id,
        limit=limit,
    )

    params["limit"] = query_limit
    where_clause = " AND ".join(clauses)
    fv_weight = _request_weight_expr(table)
    rows = service.client.execute(
        f"SELECT {sql_col} AS v, sum({fv_weight}) AS c FROM {table} "
        f"WHERE {where_clause} GROUP BY v ORDER BY c DESC LIMIT {{limit:UInt32}}",
        params,
    )
    vals_facts, _ = _shape_card_aggregate(
        key,
        [(r["v"], int(round(float(r["c"] or 0)))) for r in rows],
        0,
        limit=query_limit,
        subtract_sentinels_from_total=False,
    )
    if asn_matched is not None and len(asn_matched) > 2000 and req.search:
        needle = req.search.strip().lower()
        vals_facts = [row for row in vals_facts if _matches_asn_search(row, asn_matched, needle)][:limit]
    if key == "asn":
        _enrich_asn_card_entries(vals_facts, service.service_id)
    return FieldValuesResponse.with_telemetry(values=[FieldTopEntry(**v) for v in vals_facts], field=req.field)


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "dashboard", sys.modules[__name__])
