"""Batch-free hourly origin dimension rollup (``origin_hourly_dimensions_v1``) and dirty-hour tracker.

Each closed v2/v3 hour is rebuilt once from visible ``origin_minute_dimensions`` rows under a monotonic
``generation`` and published atomically via ``origin_hourly_dimensions_v1_marker``. Any late publish or
batch delete marks the hour in ``origin_hourly_dimensions_v1_dirty`` before mutating visibility, so
readers immediately route dirty/open hours back to minute rows until rebuilt.

Dry run by default:

    uv run python -m backend.high_scale.origin_hourly_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.origin_hourly_rollup --service-id SID --apply
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import (
    f64_key_to_val_expr,
    f64_order_key_expr,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale.hourly_rollup import (
    DEFAULT_SETTLE_GRACE_SECONDS,
    MAX_BACKFILL_DAYS,
    _compute_domain_publication_digest,
    _execute_with_optional_settings,
    _has_active_unpublished_batch,
    _hour_settled,
    _hour_utc,
    _load_retired_batch_uuids,
    _now_ms,
    _now_utc,
    _rollup_query_settings,
    _validate_service_id,
    _within_source_ttl,
)

logger = logging.getLogger(__name__)
_ROLLUP_QUERY_SETTINGS: dict[str, str] = _rollup_query_settings()

ORIGIN_MINUTE_TABLE = "origin_minute_dimensions"
ORIGIN_HOURLY_V1_TABLE = "origin_hourly_dimensions_v1"
ORIGIN_HOURLY_V1_MARKER_TABLE = "origin_hourly_dimensions_v1_marker"
ORIGIN_HOURLY_V1_DIRTY_TABLE = "origin_hourly_dimensions_v1_dirty"
ORIGIN_HOURLY_V1_MARKER_COLUMNS = (
    "service_id",
    "bucket_start",
    "generation",
    "source_digest",
    "source_rows",
    "source_requests",
    "built_at",
    "source_w_requests",
)
ORIGIN_HOURLY_V1_DIRTY_COLUMNS = ("service_id", "bucket_start", "dirty_at")

_ROLLUP_DOMAIN = "origin_dimensions"
_MIN_SEMANTIC_VERSION = 2
_WEIGHTED_SEMANTIC_VERSION = 3
# Keep superseded generations briefly so a concurrent slower reader with a pinned marker cannot lose its slice.
_STALE_GEN_GRACE_MS = 10 * 60 * 1000


class _RollupClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> object: ...


def _resolved_col(col: str, *, weighted_only: bool = False) -> str:
    if weighted_only:
        return f"w_{col}"
    return f"if(semantic_version >= {_WEIGHTED_SEMANTIC_VERSION}, w_{col}, toFloat64({col}))"


def _resolved_sk_wf(col: str, *, weighted_only: bool = False) -> str:
    if weighted_only:
        return f"{col}_sk_wf"
    return (
        f"if(semantic_version >= {_WEIGHTED_SEMANTIC_VERSION}, {col}_sk_wf, arrayMap(_w -> toFloat64(_w), {col}_sk_w))"
    )


def _parse_utc_hour(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
    else:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
    return _hour_utc(dt)


def _float_matches(actual: float, expected: float) -> bool:
    return abs(actual - expected) <= max(1e-6, 1e-9 * abs(expected))


@dataclass(frozen=True)
class OriginHourDigest:
    source_rows: int
    legacy_rows: int
    total_requests: int
    total_w_requests: float
    total_w_origin_5xx: float
    total_w_origin_bytes: float
    total_w_latency_count: float
    batch_count: int
    batch_xor: int
    source_w_requests: float = 0.0
    min_semantic_version: int = 0

    @property
    def digest(self) -> str:
        payload = (
            f"{self.source_rows}:{self.legacy_rows}:{self.total_requests}:"
            f"{self.total_w_requests:.6f}:{self.total_w_origin_5xx:.6f}:"
            f"{self.total_w_origin_bytes:.6f}:{self.total_w_latency_count:.6f}:"
            f"{self.batch_count}:{self.batch_xor}"
        )
        if self.source_w_requests > 0:
            payload = f"{payload}:{self.source_w_requests:.6f}"
        return f"sha256:{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class OriginHourMarker:
    generation: int
    source_digest: str
    source_rows: int
    source_requests: int
    built_at: int
    source_w_requests: float = 0.0


@dataclass(frozen=True)
class BuildOriginHourResult:
    hour: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    source_requests: int = 0
    source_w_requests: float = 0.0


@dataclass
class OriginBackfillReport:
    service_id: str
    applied: bool
    sealed: list[datetime] = field(default_factory=list)
    rebuilt: list[datetime] = field(default_factory=list)
    stale: list[datetime] = field(default_factory=list)
    dirty: list[datetime] = field(default_factory=list)
    legacy: list[datetime] = field(default_factory=list)
    open_or_unpublished: list[datetime] = field(default_factory=list)
    aborted: list[datetime] = field(default_factory=list)
    skipped_ttl: list[datetime] = field(default_factory=list)


def mark_origin_hours_dirty(
    client: _RollupClient,
    service_id: str,
    hours: Iterable[datetime],
    *,
    now: datetime | None = None,
) -> list[datetime]:
    """Mark affected hours inside the source TTL window dirty before mutating visibility."""
    current = _now_utc(now)
    eligible = sorted({_hour_utc(h) for h in hours if _within_source_ttl(_hour_utc(h), current)})
    if not eligible:
        return []
    dirty_at = _now_ms(current)
    rows = [(service_id, hour, dirty_at) for hour in eligible]
    client.insert_rows(ORIGIN_HOURLY_V1_DIRTY_TABLE, list(ORIGIN_HOURLY_V1_DIRTY_COLUMNS), rows)
    return eligible


def mark_origin_batch_hours_dirty(
    client: _RollupClient,
    source_table: str,
    batch_id: str,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Find hours an ``origin_minute_dimensions`` batch touches and mark them dirty before deletion."""
    if source_table != ORIGIN_MINUTE_TABLE:
        return []
    rows = (
        client.execute(
            "SELECT DISTINCT service_id, toStartOfHour(bucket_start) AS hour "
            f"FROM {ORIGIN_MINUTE_TABLE} "
            "WHERE batch_id={batch_id:UUID}",
            {"batch_id": batch_id},
        )
        or []
    )
    by_service: dict[str, list[datetime]] = {}
    for row in rows:
        sid = str(row.get("service_id") or "")
        raw_hour = row.get("hour")
        if not sid or raw_hour is None:
            continue
        by_service.setdefault(sid, []).append(_parse_utc_hour(raw_hour))
    marked: list[tuple[str, datetime]] = []
    current = _now_utc(now)
    for sid, svc_hours in sorted(by_service.items()):
        for hour in mark_origin_hours_dirty(client, sid, svc_hours, now=current):
            marked.append((sid, hour))
    return marked


def get_origin_hour_marker(client: _RollupClient, service_id: str, hour_start: datetime) -> OriginHourMarker | None:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            "SELECT max(generation) AS latest_generation, "
            "argMax(source_digest, generation) AS source_digest, "
            "argMax(source_rows, generation) AS source_rows, "
            "argMax(source_requests, generation) AS source_requests, "
            "argMax(source_w_requests, generation) AS source_w_requests, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {ORIGIN_HOURLY_V1_MARKER_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
            "HAVING count() > 0",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    if not rows:
        return None
    row = rows[0]
    generation = int(row.get("latest_generation") or 0)
    if generation <= 0:
        return None
    return OriginHourMarker(
        generation=generation,
        source_digest=str(row.get("source_digest") or ""),
        source_rows=int(row.get("source_rows") or 0),
        source_requests=int(row.get("source_requests") or 0),
        built_at=int(row.get("built_at") or 0),
        source_w_requests=float(row.get("source_w_requests") or 0.0),
    )


def get_origin_hour_dirty_at(client: _RollupClient, service_id: str, hour_start: datetime) -> int:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {ORIGIN_HOURLY_V1_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def compute_origin_hour_digest(client: _RollupClient, service_id: str, hour_start: datetime) -> OriginHourDigest:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
    res_reqs = _resolved_col("requests")
    res_5xx = _resolved_col("origin_5xx")
    res_bytes = _resolved_col("origin_bytes")
    res_lat_cnt = _resolved_col("latency_count")
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT count() AS source_rows, "
            f"countIf(semantic_version < {_MIN_SEMANTIC_VERSION}) AS legacy_rows, "
            "min(semantic_version) AS min_semantic_version, "
            "sum(requests) AS total_requests, "
            "sum(w_requests) AS raw_total_w_requests, "
            f"sum({res_reqs}) AS resolved_total_w_requests, "
            f"sum({res_5xx}) AS total_w_origin_5xx, "
            f"sum({res_bytes}) AS total_w_origin_bytes, "
            f"sum({res_lat_cnt}) AS total_w_latency_count, "
            "uniqExact(batch_id) AS batch_count, "
            "groupBitXor(sipHash64(batch_id, dimension, value, capture_v1, semantic_version, "
            "requests, w_requests, origin_5xx, w_origin_5xx, origin_bytes, w_origin_bytes, "
            "latency_count, w_latency_count, toUnixTimestamp(bucket_start))) AS batch_xor "
            f"FROM {ORIGIN_MINUTE_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND {fence}",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end},
            _rollup_query_settings(),
        )
        or []
    )
    if not rows:
        return OriginHourDigest(0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0, 0)
    row = rows[0]
    raw_w = float(row.get("raw_total_w_requests") or 0.0)
    resolved_w = float(row.get("resolved_total_w_requests") or 0.0)
    return OriginHourDigest(
        source_rows=int(row.get("source_rows") or 0),
        legacy_rows=int(row.get("legacy_rows") or 0),
        total_requests=int(row.get("total_requests") or 0),
        total_w_requests=resolved_w,
        total_w_origin_5xx=float(row.get("total_w_origin_5xx") or 0.0),
        total_w_origin_bytes=float(row.get("total_w_origin_bytes") or 0.0),
        total_w_latency_count=float(row.get("total_w_latency_count") or 0.0),
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(row.get("batch_xor") or 0),
        source_w_requests=resolved_w if raw_w > 0 else 0.0,
        min_semantic_version=int(row.get("min_semantic_version") or 0),
    )


def has_unpublished_origin_batch_in_hour(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    retired_batch_uuids: frozenset[str] | None = None,
) -> bool:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    unpublished = None
    unpub_fn = getattr(client, "unpublished_batch_clause", None)
    if callable(unpub_fn):
        unpublished = unpub_fn(service_id, _ROLLUP_DOMAIN, "rollup_domain")
    predicate = (
        unpublished if unpublished is not None else f"NOT ({visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)})"
    )
    retired = (
        retired_batch_uuids
        if retired_batch_uuids is not None
        else _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=h_start)
    )
    return _has_active_unpublished_batch(
        client,
        table=ORIGIN_MINUTE_TABLE,
        where_sql=(
            "service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND ({predicate})"
        ),
        params={"service_id": service_id, "h_start": h_start, "h_end": h_end, "rollup_domain": _ROLLUP_DOMAIN},
        retired_batch_uuids=retired,
        settings=_rollup_query_settings(),
    )


def _insert_hour_sql(fence: str, *, weighted_only: bool = False) -> str:
    # Match exact column order defined in origin_schema.sql.
    target_cols = (
        "service_id",
        "bucket_start",
        "dimension",
        "value",
        "generation",
        "capture_v1",
        "requests",
        "origin_5xx",
        "origin_bytes",
        "latency_count",
        "latency_sk_v",
        "latency_sk_wf",
    )
    lat_keys = f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v)"
    lat_wf = _resolved_sk_wf("latency", weighted_only=weighted_only)
    # Prefix aggregated aliases so enable_analyzer=1 does not substitute them into raw column references.
    return (
        f"INSERT INTO {ORIGIN_HOURLY_V1_TABLE} ({', '.join(target_cols)}) "
        "SELECT "
        "service_id, "
        "_hour_start AS bucket_start, "
        "_dim AS dimension, "
        "_val AS value, "
        "{generation:UInt64} AS generation, "
        "_g_capture_v1 AS capture_v1, "
        "_g_requests AS requests, "
        "_g_origin_5xx AS origin_5xx, "
        "_g_origin_bytes AS origin_bytes, "
        "_g_latency_count AS latency_count, "
        f"arrayMap(_k -> {f64_key_to_val_expr('_k')}, _m_latency.1) AS latency_sk_v, "
        "_m_latency.2 AS latency_sk_wf "
        "FROM ("
        "SELECT "
        "service_id, "
        "toStartOfHour(bucket_start) AS _hour_start, "
        "if(capture_v1 = 0, '_capture', dimension) AS _dim, "
        "if(capture_v1 = 0, '', value) AS _val, "
        "groupBitAnd(capture_v1) AS _g_capture_v1, "
        f"sum({_resolved_col('requests', weighted_only=weighted_only)}) AS _g_requests, "
        f"sum({_resolved_col('origin_5xx', weighted_only=weighted_only)}) AS _g_origin_5xx, "
        f"sum({_resolved_col('origin_bytes', weighted_only=weighted_only)}) AS _g_origin_bytes, "
        f"sum({_resolved_col('latency_count', weighted_only=weighted_only)}) AS _g_latency_count, "
        f"sumMap("
        f"if(capture_v1 = 0 OR dimension = 'status', CAST([], 'Array(UInt64)'), {lat_keys}), "
        f"if(capture_v1 = 0 OR dimension = 'status', CAST([], 'Array(Float64)'), {lat_wf})"
        ") AS _m_latency "
        f"FROM {ORIGIN_MINUTE_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} "
        "AND bucket_start < {h_end:DateTime64(3)} "
        f"AND {fence} "
        "GROUP BY service_id, _hour_start, _dim, _val)"
    )


def _cleanup_stale_generations(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    new_generation: int,
) -> None:
    cutoff = new_generation - _STALE_GEN_GRACE_MS
    if cutoff <= 0:
        return
    client.execute(
        f"ALTER TABLE {ORIGIN_HOURLY_V1_TABLE} DELETE "
        "WHERE service_id={service_id:String} "
        "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
        "AND generation < {cutoff:UInt64} "
        "SETTINGS mutations_sync=0",
        {"service_id": service_id, "h_start": hour_start, "cutoff": cutoff},
    )


def build_origin_hour(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    force: bool = False,
    retired_batch_uuids: frozenset[str] | None = None,
) -> BuildOriginHourResult:
    """Rebuild one settled v2/v3 hour into ``origin_hourly_dimensions_v1`` and publish its marker atomically."""
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if not _within_source_ttl(h_start, current):
        return BuildOriginHourResult(h_start, "skipped_ttl")
    if not _hour_settled(h_start, current, settle_grace_seconds):
        return BuildOriginHourResult(h_start, "open")
    if has_unpublished_origin_batch_in_hour(client, service_id, h_start, retired_batch_uuids=retired_batch_uuids):
        return BuildOriginHourResult(h_start, "unpublished")

    marker = get_origin_hour_marker(client, service_id, h_start)
    initial_dirty_at = get_origin_hour_dirty_at(client, service_id, h_start)
    need_pub_digest = force or marker is None or initial_dirty_at >= marker.built_at
    before_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN) if need_pub_digest else None
    )
    before = compute_origin_hour_digest(client, service_id, h_start)
    if before.legacy_rows > 0:
        return BuildOriginHourResult(h_start, "legacy")
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        return BuildOriginHourResult(
            h_start,
            "clean",
            marker.generation,
            marker.source_rows,
            marker.source_requests,
            marker.source_w_requests,
        )

    current_gen = marker.generation if marker is not None else 0
    generation = max(current_gen + 1, _now_ms(current))
    built_at = max(generation, initial_dirty_at + 1)
    h_end = h_start + timedelta(hours=1)
    settings = _rollup_query_settings()

    if before.source_rows > 0:
        fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
        weighted_only = before.min_semantic_version >= _WEIGHTED_SEMANTIC_VERSION
        _execute_with_optional_settings(
            client,
            _insert_hour_sql(fence, weighted_only=weighted_only),
            {
                "service_id": service_id,
                "h_start": h_start,
                "h_end": h_end,
                "generation": generation,
            },
            settings,
        )
        verify_rows = (
            _execute_with_optional_settings(
                client,
                "SELECT sum(requests) AS total_requests, "
                "sum(origin_5xx) AS total_origin_5xx, "
                "sum(origin_bytes) AS total_origin_bytes, "
                "sum(latency_count) AS total_latency_count "
                f"FROM {ORIGIN_HOURLY_V1_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
                settings,
            )
            or []
        )
        vrow = verify_rows[0] if verify_rows else {}
        if not (
            _float_matches(float(vrow.get("total_requests") or 0.0), before.total_w_requests)
            and _float_matches(float(vrow.get("total_origin_5xx") or 0.0), before.total_w_origin_5xx)
            and _float_matches(float(vrow.get("total_origin_bytes") or 0.0), before.total_w_origin_bytes)
            and _float_matches(float(vrow.get("total_latency_count") or 0.0), before.total_w_latency_count)
        ):
            return BuildOriginHourResult(h_start, "aborted_mismatch", generation)

    after_dirty_at = get_origin_hour_dirty_at(client, service_id, h_start)
    if after_dirty_at != initial_dirty_at:
        return BuildOriginHourResult(h_start, "aborted_race", generation)
    after_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN)
        if before_pub_digest is not None
        else None
    )
    if before_pub_digest is None or after_pub_digest != before_pub_digest:
        after = compute_origin_hour_digest(client, service_id, h_start)
        if after.digest != before.digest:
            return BuildOriginHourResult(h_start, "aborted_race", generation)

    client.insert_rows(
        ORIGIN_HOURLY_V1_MARKER_TABLE,
        list(ORIGIN_HOURLY_V1_MARKER_COLUMNS),
        [
            (
                service_id,
                h_start,
                generation,
                before.digest,
                before.source_rows,
                before.total_requests,
                built_at,
                before.source_w_requests,
            )
        ],
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, h_start, generation)
    return BuildOriginHourResult(
        h_start,
        "rebuilt",
        generation,
        before.source_rows,
        before.total_requests,
        before.source_w_requests,
    )


def list_candidate_origin_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    now: datetime | None = None,
) -> list[datetime]:
    """Distinct UTC hours present in ``origin_minute_dimensions``."""
    current = _now_utc(now)
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    start = _hour_utc(current - timedelta(days=clamped_days))
    end = _hour_utc(current) + timedelta(hours=1)
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT DISTINCT toStartOfHour(bucket_start) AS hour FROM {ORIGIN_MINUTE_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
            "ORDER BY hour DESC",
            {"service_id": service_id, "start": start, "end": end},
            _rollup_query_settings(),
        )
        or []
    )
    hours: list[datetime] = []
    for row in rows:
        raw = row.get("hour")
        if raw is None:
            continue
        hours.append(_parse_utc_hour(raw))
    return hours


def backfill_origin_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    apply: bool = False,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    verify_clean: bool = False,
    max_hours: int | None = None,
) -> OriginBackfillReport:
    """Audit (and with ``apply=True`` populate) ``origin_hourly_dimensions_v1`` for one service."""
    _validate_service_id(service_id)
    current = _now_utc(now)
    report = OriginBackfillReport(service_id=service_id, applied=apply)
    candidate_hours = list_candidate_origin_hours(client, service_id, days=days, now=current)
    retired_batch_uuids = (
        _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=min(candidate_hours))
        if candidate_hours
        else frozenset()
    )
    attempted = 0
    for hour in candidate_hours:
        if max_hours is not None and attempted >= max_hours:
            break
        try:
            if not _within_source_ttl(hour, current):
                marker = get_origin_hour_marker(client, service_id, hour)
                if marker is not None:
                    report.sealed.append(hour)
                else:
                    report.skipped_ttl.append(hour)
                continue
            if not _hour_settled(hour, current, settle_grace_seconds):
                report.open_or_unpublished.append(hour)
                continue
            if apply and not verify_clean:
                marker = get_origin_hour_marker(client, service_id, hour)
                if marker is not None and get_origin_hour_dirty_at(client, service_id, hour) < marker.built_at:
                    report.sealed.append(hour)
                    continue
            if has_unpublished_origin_batch_in_hour(client, service_id, hour, retired_batch_uuids=retired_batch_uuids):
                report.open_or_unpublished.append(hour)
                continue
            if apply:
                attempted += 1
                res = build_origin_hour(
                    client,
                    service_id,
                    hour,
                    now=current,
                    settle_grace_seconds=settle_grace_seconds,
                    retired_batch_uuids=retired_batch_uuids,
                )
                if res.status == "clean":
                    report.sealed.append(hour)
                elif res.status == "rebuilt":
                    report.rebuilt.append(hour)
                elif res.status == "legacy":
                    report.legacy.append(hour)
                elif res.status in {"open", "unpublished"}:
                    report.open_or_unpublished.append(hour)
                else:
                    report.aborted.append(hour)
                continue
            marker = get_origin_hour_marker(client, service_id, hour)
            dirty_at = get_origin_hour_dirty_at(client, service_id, hour)
            digest = compute_origin_hour_digest(client, service_id, hour)
            if digest.legacy_rows > 0:
                report.legacy.append(hour)
            elif marker is not None and dirty_at >= marker.built_at:
                report.dirty.append(hour)
            elif marker is None or marker.source_digest != digest.digest:
                report.stale.append(hour)
            else:
                report.sealed.append(hour)
        except Exception as exc:
            logger.warning("origin hourly rollup hour %s failed for %s: %s", hour.isoformat(), service_id, exc)
            report.aborted.append(hour)
    return report


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit or backfill origin_hourly_dimensions_v1.")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_DAYS)
    parser.add_argument("--settle-grace-seconds", type=int, default=DEFAULT_SETTLE_GRACE_SECONDS)
    parser.add_argument(
        "--apply", action="store_true", help="Write missing/stale hours to origin_hourly_dimensions_v1."
    )
    args = parser.parse_args(argv)
    _validate_service_id(args.service_id)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1
    report = backfill_origin_hours(
        client,
        args.service_id,
        days=args.days,
        apply=args.apply,
        settle_grace_seconds=args.settle_grace_seconds,
    )
    mode = "apply" if args.apply else "dry-run"
    sys.stdout.write(
        f"origin_hourly_rollup_v1 ({mode}) service={report.service_id} "
        f"sealed={len(report.sealed)} rebuilt={len(report.rebuilt)} "
        f"stale={len(report.stale)} dirty={len(report.dirty)} legacy={len(report.legacy)} "
        f"open_or_unpublished={len(report.open_or_unpublished)} "
        f"skipped_ttl={len(report.skipped_ttl)} aborted={len(report.aborted)}\n"
    )
    return 1 if report.aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
