"""Compacted batch-free settled hourly insight rollup (``request_insight_hourly_settled_v1``).

Each closed hour is compacted once from ``request_insight_hourly_v2_effective`` (all 8 shapes in
one pass) under a monotonic ``generation`` and published atomically via
``request_insight_hourly_settled_v1_marker``. Any late request publish, batch delete, or repair
write marks the hour in ``request_insight_hourly_settled_v1_dirty`` before mutating visibility,
so readers immediately route dirty or uncompacted hours back to the per-batch tables.

Dry run by default:

    uv run python -m backend.high_scale.insights.settled_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.insights.settled_rollup --service-id SID --apply
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import logging
import re
import sys
import threading
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from backend.core.clickhouse.constants import request_facts_read_table
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import visible_publication_fence_sql
from backend.high_scale.hourly_rollup import _load_retired_batch_uuids
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour

from .rollup import (
    ROLLUP_EFFECTIVE_COLUMNS,
    ROLLUP_REPAIR_MARKER_TABLE,
    ROLLUP_SHAPES,
    SETTLED_ROLLUP_TABLE,
    scoped_effective_rollup_from_sql,
)

logger = logging.getLogger(__name__)

SETTLED_ROLLUP_MARKER_TABLE = "request_insight_hourly_settled_v1_marker"
SETTLED_ROLLUP_DIRTY_TABLE = "request_insight_hourly_settled_v1_dirty"
SETTLED_ROLLUP_MARKER_COLUMNS = (
    "service_id",
    "bucket_start",
    "generation",
    "source_rows",
    "batch_checksum",
    "source_digest",
    "built_at",
)
SETTLED_ROLLUP_DIRTY_COLUMNS = ("service_id", "bucket_start", "dirty_at")
_COMPACT_SOURCE_COLUMNS: tuple[str, ...] = tuple(
    c for c in ROLLUP_EFFECTIVE_COLUMNS if c not in {"batch_id", "publication_state"}
)
_COMPACT_DIM_COLUMNS: tuple[str, ...] = tuple(
    c for c in _COMPACT_SOURCE_COLUMNS if c not in {"request_count", "row_count"}
)

_ROLLUP_DOMAIN = "request"
MAX_REBUILD_AGE_DAYS = 29
MAX_BACKFILL_DAYS = 30
DEFAULT_SETTLE_GRACE_SECONDS = 300
DEFAULT_SKIP_RECENT_HOURS = 2
DEFAULT_SWEEP_MAX_HOURS = 4
DEFAULT_SWEEP_COOLDOWN_SECONDS = 3600
# Keep superseded generations briefly so a slower reader with a pinned marker cannot lose its slice.
_STALE_GEN_GRACE_MS = 600_000
_UNPUBLISHED_BATCH_SCAN_LIMIT = 200
_UNPUBLISHED_FULL_SCAN_LIMIT = 50_000
_UINT64_MASK = (1 << 64) - 1
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SWEEP_LOCK = threading.Lock()
_SWEEP_RETRY_AFTER: dict[tuple[str, int], float] = {}


class _SettledRollupClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> object: ...


def _now_utc(now: datetime | None) -> datetime:
    return (now or datetime.now(UTC)).astimezone(UTC)


def _now_ms(now: datetime) -> int:
    return max(1, int(now.timestamp() * 1000))


def _hour_utc(dt: datetime) -> datetime:
    return floor_utc_hour(dt.astimezone(UTC))


def _parse_hour_utc(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        dt = raw
    else:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return _hour_utc(dt)


def _within_source_ttl(hour_start: datetime, now: datetime) -> bool:
    return hour_start >= _hour_utc(now - timedelta(days=MAX_REBUILD_AGE_DAYS))


def _hour_settled(
    hour_start: datetime,
    now: datetime,
    settle_grace_seconds: int,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
) -> bool:
    if hour_start > _hour_utc(now) - timedelta(hours=skip_recent_hours):
        return False
    return hour_start + timedelta(hours=1) <= now - timedelta(seconds=max(0, settle_grace_seconds))


def _validate_service_id(service_id: str) -> str:
    if not _SERVICE_ID_RE.fullmatch(service_id):
        raise ValueError(f"invalid service_id: {service_id!r}")
    return service_id


def _is_missing_table_error(exc: Exception) -> bool:
    if getattr(exc, "ch_code", None) == 60 or getattr(exc, "code", None) == 60:
        return True
    msg = str(exc).lower()
    return "unknown_table" in msg or "doesn't exist" in msg


def _execute_with_optional_settings(
    client: Any,
    sql: str,
    params: dict[str, Any],
    settings: Mapping[str, str],
) -> list[dict[str, Any]]:
    if "settings" in inspect.signature(client.execute).parameters:
        return client.execute(sql, params, settings=dict(settings))
    return client.execute(sql, params)


@dataclass(frozen=True)
class InsightHourDigest:
    source_rows: int
    batch_checksum: int
    batch_count: int
    batch_xor: int
    repair_gen_sum: int = 0
    repair_marker_xor: int = 0

    @property
    def digest(self) -> str:
        payload = (
            f"{self.source_rows}:{self.batch_checksum}:{self.batch_count}:"
            f"{self.batch_xor}:{self.repair_gen_sum}:{self.repair_marker_xor}"
        )
        return f"sha256:{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class SettledHourMarker:
    generation: int
    source_rows: int
    batch_checksum: int
    source_digest: str
    built_at: int


@dataclass(frozen=True)
class CompactHourResult:
    hour: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    batch_checksum: int = 0


@dataclass
class SettledBackfillReport:
    service_id: str
    applied: bool
    settled: list[datetime] = field(default_factory=list)
    compacted: list[datetime] = field(default_factory=list)
    stale: list[datetime] = field(default_factory=list)
    dirty: list[datetime] = field(default_factory=list)
    open_or_unpublished: list[datetime] = field(default_factory=list)
    aborted: list[datetime] = field(default_factory=list)
    skipped_ttl: list[datetime] = field(default_factory=list)


@dataclass(frozen=True)
class SettledSweepReport:
    service_id: str
    backlog: int = 0
    attempted: int = 0
    compacted: int = 0
    clean: int = 0
    unpublished: int = 0
    aborted: int = 0
    failed: int = 0
    cooldown_skipped: int = 0


def mark_insight_hours_dirty(
    client: _SettledRollupClient,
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
    try:
        client.insert_rows(SETTLED_ROLLUP_DIRTY_TABLE, list(SETTLED_ROLLUP_DIRTY_COLUMNS), rows)
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled insight rollup dirty table unavailable for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            return []
        raise
    return eligible


def mark_insight_batch_hours_dirty(
    client: _SettledRollupClient,
    source_table: str,
    batch_id: str,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Find hours a ``request_facts`` or ``request_facts_v2`` batch touches and mark them dirty before deletion."""
    if source_table not in {"request_facts", "request_facts_v2"}:
        return []
    rows = (
        client.execute(
            "SELECT DISTINCT service_id, toStartOfHour(event_timestamp) AS hour "
            f"FROM {source_table} "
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
        by_service.setdefault(sid, []).append(_parse_hour_utc(raw_hour))
    marked: list[tuple[str, datetime]] = []
    current = _now_utc(now)
    for sid, svc_hours in sorted(by_service.items()):
        for hour in mark_insight_hours_dirty(client, sid, svc_hours, now=current):
            marked.append((sid, hour))
    return marked


def get_settled_hour_marker(
    client: _SettledRollupClient,
    service_id: str,
    hour_start: datetime,
) -> SettledHourMarker | None:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            "SELECT max(generation) AS latest_generation, "
            "argMax(source_rows, generation) AS source_rows, "
            "argMax(batch_checksum, generation) AS batch_checksum, "
            "argMax(source_digest, generation) AS source_digest, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {SETTLED_ROLLUP_MARKER_TABLE} "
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
    return SettledHourMarker(
        generation=generation,
        source_rows=int(row.get("source_rows") or 0),
        batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
        source_digest=str(row.get("source_digest") or ""),
        built_at=int(row.get("built_at") or 0),
    )


def get_insight_hour_dirty_at(client: _SettledRollupClient, service_id: str, hour_start: datetime) -> int:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {SETTLED_ROLLUP_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def compute_insight_hour_digest(
    client: _SettledRollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    table: str | None = None,
) -> InsightHourDigest:
    target = request_facts_read_table() if table is None else table
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    fence = visible_publication_fence_sql(_ROLLUP_DOMAIN, table=target)
    rows = (
        client.execute(
            "SELECT "
            "sum(b_rows) AS source_rows, "
            "sum(cityHash64(batch_id) * b_rows) AS batch_checksum, "
            "count() AS batch_count, "
            "groupBitXor(sipHash64(toString(batch_id), toString(b_rows))) AS batch_xor "
            "FROM ("
            "SELECT batch_id, count() AS b_rows "
            f"FROM {target} "
            "WHERE service_id={service_id:String} "
            "AND event_timestamp >= {h_start:DateTime64(3)} "
            "AND event_timestamp < {h_end:DateTime64(3)} "
            f"AND {fence} "
            "GROUP BY batch_id"
            ")",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end},
        )
        or []
    )
    marker_rows = (
        client.execute(
            "SELECT "
            "sum(latest_gen) AS repair_gen_sum, "
            "groupBitXor(sipHash64(toString(batch_id), toString(latest_gen))) AS repair_marker_xor "
            "FROM ("
            "SELECT batch_id, max(repair_generation) AS latest_gen "
            f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
            "GROUP BY batch_id"
            ")",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    row = rows[0] if rows else {}
    mrow = marker_rows[0] if marker_rows else {}
    return InsightHourDigest(
        source_rows=int(row.get("source_rows") or 0),
        batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(str(row.get("batch_xor") or 0)) & _UINT64_MASK,
        repair_gen_sum=int(str(mrow.get("repair_gen_sum") or 0)) & _UINT64_MASK,
        repair_marker_xor=int(str(mrow.get("repair_marker_xor") or 0)) & _UINT64_MASK,
    )


def _has_active_unpublished_batch_for_hour(
    client: _SettledRollupClient,
    *,
    table: str,
    where_sql: str,
    params: dict[str, Any],
    retired_batch_uuids: frozenset[str],
) -> bool:
    """Return True if any non-visible batch in the hour is not terminally retired in Postgres.

    Uses bounded ``SELECT DISTINCT`` + Python set lookup (never ``Array(UUID)`` params, which
    ``ClickHouseClient.execute`` rejects) so large retired sets stay under query/form size limits.
    """
    if not retired_batch_uuids:
        rows = (
            client.execute(
                f"SELECT 1 AS found FROM {table} WHERE {where_sql} LIMIT 1",
                params,
            )
            or []
        )
        return bool(rows)
    rows = (
        client.execute(
            f"SELECT DISTINCT toString(batch_id) AS batch_id FROM {table} WHERE {where_sql} "
            f"LIMIT {_UNPUBLISHED_BATCH_SCAN_LIMIT}",
            params,
        )
        or []
    )
    if not rows:
        return False
    for row in rows:
        bid = str(row.get("batch_id") or "")
        if not bid or bid not in retired_batch_uuids:
            return True
    if len(rows) < _UNPUBLISHED_BATCH_SCAN_LIMIT:
        return False
    # Over the first page and every batch was retired: re-scan once with a wider cap to rule out active batches.
    second_limit = min(len(retired_batch_uuids) + 1, _UNPUBLISHED_FULL_SCAN_LIMIT)
    all_rows = (
        client.execute(
            f"SELECT DISTINCT toString(batch_id) AS batch_id FROM {table} WHERE {where_sql} LIMIT {second_limit}",
            params,
        )
        or []
    )
    for row in all_rows:
        bid = str(row.get("batch_id") or "")
        if not bid or bid not in retired_batch_uuids:
            return True
    return len(all_rows) >= second_limit


def has_unpublished_batch_in_hour(
    client: _SettledRollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    table: str | None = None,
    retired_batch_uuids: frozenset[str] | None = None,
) -> bool:
    target = request_facts_read_table() if table is None else table
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    unpublished = None
    unpub_fn = getattr(client, "unpublished_batch_clause", None)
    if callable(unpub_fn):
        unpublished = unpub_fn(service_id, _ROLLUP_DOMAIN, "rollup_domain")
    predicate = (
        unpublished
        if unpublished is not None
        else f"NOT ({visible_publication_fence_sql(_ROLLUP_DOMAIN, table=target)})"
    )
    retired = (
        retired_batch_uuids
        if retired_batch_uuids is not None
        else _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=h_start)
    )
    return _has_active_unpublished_batch_for_hour(
        client,
        table=target,
        where_sql=(
            "service_id={service_id:String} "
            "AND event_timestamp >= {h_start:DateTime64(3)} "
            "AND event_timestamp < {h_end:DateTime64(3)} "
            f"AND ({predicate})"
        ),
        params={"service_id": service_id, "h_start": h_start, "h_end": h_end, "rollup_domain": _ROLLUP_DOMAIN},
        retired_batch_uuids=retired,
    )


def _cleanup_stale_generations(
    client: _SettledRollupClient,
    service_id: str,
    hour_start: datetime,
    new_generation: int,
) -> None:
    cutoff = new_generation - _STALE_GEN_GRACE_MS
    if cutoff <= 0:
        return
    client.execute(
        f"ALTER TABLE {SETTLED_ROLLUP_TABLE} DELETE "
        "WHERE service_id={service_id:String} "
        "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
        "AND generation < {cutoff:UInt64} "
        "SETTINGS mutations_sync=0",
        {"service_id": service_id, "h_start": hour_start, "cutoff": cutoff},
    )


def _deduplication_token(service_id: str, hour_start: datetime, source_digest: str, generation: int) -> str:
    payload = f"insights-settled-v1:{service_id}:{hour_start.isoformat()}:{source_digest}:{generation}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def compact_settled_hour(
    client: _SettledRollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    now: datetime | None = None,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    force: bool = False,
    retired_batch_uuids: frozenset[str] | None = None,
) -> CompactHourResult:
    """Compact one closed settled hour (all 8 shapes in one pass) into ``request_insight_hourly_settled_v1``."""
    _validate_service_id(service_id)
    if skip_recent_hours < 2:
        raise ValueError("skip_recent_hours must leave the current and previous hours untouched")
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if not _within_source_ttl(h_start, current):
        return CompactHourResult(h_start, "skipped_ttl")
    if not _hour_settled(h_start, current, settle_grace_seconds, skip_recent_hours=skip_recent_hours):
        return CompactHourResult(h_start, "open")
    if has_unpublished_batch_in_hour(client, service_id, h_start, retired_batch_uuids=retired_batch_uuids):
        return CompactHourResult(h_start, "unpublished")

    marker = get_settled_hour_marker(client, service_id, h_start)
    initial_dirty_at = get_insight_hour_dirty_at(client, service_id, h_start)
    before = compute_insight_hour_digest(client, service_id, h_start)
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        return CompactHourResult(
            h_start,
            "clean",
            marker.generation,
            marker.source_rows,
            marker.batch_checksum,
        )

    current_gen = marker.generation if marker is not None else 0
    generation = max(current_gen + 1, _now_ms(current))
    built_at = max(generation, initial_dirty_at + 1)
    h_end = h_start + timedelta(hours=1)

    if before.source_rows > 0:
        dim_cols_sql = ", ".join(_COMPACT_DIM_COLUMNS)
        effective_from = scoped_effective_rollup_from_sql(
            None,
            "h_start",
            "h_end",
            columns=_COMPACT_SOURCE_COLUMNS,
        )
        insert_sql = (
            f"INSERT INTO {SETTLED_ROLLUP_TABLE} ({dim_cols_sql}, generation, request_count, row_count) "
            f"SELECT {dim_cols_sql}, {{generation:UInt64}} AS generation, "
            "sum(request_count) AS request_count, sum(row_count) AS row_count "
            f"FROM {effective_from} "
            f"GROUP BY {dim_cols_sql}"
        )
        token = _deduplication_token(service_id, h_start, before.digest, generation)
        _execute_with_optional_settings(
            client,
            insert_sql,
            {"service_id": service_id, "h_start": h_start, "h_end": h_end, "generation": generation},
            {"insert_deduplication_token": token, "max_execution_time": "120"},
        )
        verify_rows = (
            client.execute(
                "SELECT shape, sum(row_count) AS shape_rows "
                f"FROM {SETTLED_ROLLUP_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64} "
                "GROUP BY shape",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
            )
            or []
        )
        by_shape = {str(r.get("shape") or ""): int(r.get("shape_rows") or 0) for r in verify_rows}
        if set(by_shape) != set(ROLLUP_SHAPES) or any(total != before.source_rows for total in by_shape.values()):
            return CompactHourResult(h_start, "aborted_mismatch", generation)

    after = compute_insight_hour_digest(client, service_id, h_start)
    after_dirty_at = get_insight_hour_dirty_at(client, service_id, h_start)
    if after.digest != before.digest or after_dirty_at != initial_dirty_at:
        return CompactHourResult(h_start, "aborted_race", generation)

    client.insert_rows(
        SETTLED_ROLLUP_MARKER_TABLE,
        list(SETTLED_ROLLUP_MARKER_COLUMNS),
        [
            (
                service_id,
                h_start,
                generation,
                before.source_rows,
                before.batch_checksum,
                before.digest,
                built_at,
            )
        ],
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, h_start, generation)
    return CompactHourResult(h_start, "compacted", generation, before.source_rows, before.batch_checksum)


def read_settled_hours(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
) -> dict[int, SettledHourMarker]:
    """Read clean settled hour markers in ``[start, end)``; fail closed to ``{}`` on any error."""
    if start >= end:
        return {}
    try:
        rows = (
            client.execute(
                "/* insight:settled_hours */ SELECT "
                "toUInt32(toUnixTimestamp(m.bucket_start)) AS hour, "
                "m.latest_generation AS generation, "
                "m.source_rows AS source_rows, "
                "m.batch_checksum AS batch_checksum, "
                "m.source_digest AS source_digest, "
                "m.built_at AS built_at "
                "FROM ("
                "SELECT service_id, bucket_start, "
                "max(generation) AS latest_generation, "
                "argMax(source_rows, generation) AS source_rows, "
                "argMax(batch_checksum, generation) AS batch_checksum, "
                "argMax(source_digest, generation) AS source_digest, "
                "argMax(built_at, generation) AS built_at "
                f"FROM {SETTLED_ROLLUP_MARKER_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start >= {start:DateTime64(3)} "
                "AND bucket_start < {end:DateTime64(3)} "
                "GROUP BY service_id, bucket_start "
                "HAVING latest_generation > 0"
                ") AS m "
                "LEFT JOIN ("
                "SELECT service_id, bucket_start, max(dirty_at) AS latest_dirty_at "
                f"FROM {SETTLED_ROLLUP_DIRTY_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start >= {start:DateTime64(3)} "
                "AND bucket_start < {end:DateTime64(3)} "
                "GROUP BY service_id, bucket_start"
                ") AS d "
                "ON m.service_id = d.service_id AND m.bucket_start = d.bucket_start "
                "WHERE ifNull(d.latest_dirty_at, toUInt64(0)) < m.built_at",
                {"service_id": service_id, "start": start, "end": end},
            )
            or []
        )
    except Exception as exc:
        logger.debug("settled insight rollup markers unavailable for %s: %s", service_id, exc)
        return {}
    out: dict[int, SettledHourMarker] = {}
    for row in rows:
        generation = int(row.get("generation") or 0)
        if generation <= 0:
            continue
        hour = int(str(row["hour"]))
        out[hour] = SettledHourMarker(
            generation=generation,
            source_rows=int(row.get("source_rows") or 0),
            batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
            source_digest=str(row.get("source_digest") or ""),
            built_at=int(row.get("built_at") or 0),
        )
    return out


def split_settled_spans(
    start: datetime,
    end: datetime,
    settled_map: Mapping[int, SettledHourMarker],
) -> tuple[tuple[tuple[int, int], ...], tuple[tuple[int, int], ...]]:
    """Partition whole hours in ``[start, end)`` into ``((hour, generation), ...)`` and unsettled ``(lo, hi)`` spans."""
    first_h = int(ceil_utc_hour(start).timestamp())
    last_h = int(floor_utc_hour(end).timestamp())
    settled_pairs: list[tuple[int, int]] = []
    unsettled_spans: list[tuple[int, int]] = []
    for h in range(first_h, last_h, 3600):
        marker = settled_map.get(h)
        if marker is not None and marker.generation > 0:
            settled_pairs.append((h, marker.generation))
        elif unsettled_spans and h == unsettled_spans[-1][1]:
            unsettled_spans[-1] = (unsettled_spans[-1][0], h + 3600)
        else:
            unsettled_spans.append((h, h + 3600))
    return tuple(settled_pairs), tuple(unsettled_spans)


def list_candidate_hours(
    client: _SettledRollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
    now: datetime | None = None,
) -> list[datetime]:
    """Whole closed UTC hours in the requested lookback window, newest first."""
    current = _hour_utc(_now_utc(now))
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    total_hours = max(0, clamped_days * 24 - skip_recent_hours)
    newest = current - timedelta(hours=skip_recent_hours)
    hours = [newest - timedelta(hours=i) for i in range(total_hours)]
    # Restrict to hours present in request_facts unless already marked so empty sweeps stay fast.
    if not hours:
        return []
    target = request_facts_read_table()
    rows = (
        client.execute(
            f"SELECT DISTINCT toStartOfHour(event_timestamp) AS hour FROM {target} "
            "WHERE service_id={service_id:String} "
            "AND event_timestamp >= {start:DateTime64(3)} "
            "AND event_timestamp < {end:DateTime64(3)} "
            "ORDER BY hour DESC",
            {"service_id": service_id, "start": hours[-1], "end": newest + timedelta(hours=1)},
        )
        or []
    )
    present: list[datetime] = []
    for row in rows:
        raw = row.get("hour")
        if raw is None:
            continue
        present.append(_parse_hour_utc(raw))
    return present


def list_dirty_or_missing_settled_hours(
    client: _SettledRollupClient,
    service_id: str,
    *,
    days: int = MAX_REBUILD_AGE_DAYS,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    now: datetime | None = None,
) -> list[datetime]:
    """Closed hours in the rebuild window with repair/dirty rows missing or stale in settled_v1, oldest first."""
    _validate_service_id(service_id)
    if not 1 <= days <= MAX_REBUILD_AGE_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_REBUILD_AGE_DAYS}")
    if skip_recent_hours < 2:
        raise ValueError("skip_recent_hours must leave the current and previous hours untouched")
    current = _now_utc(now)
    window_start = _hour_utc(current - timedelta(days=days))
    newest_closed = _hour_utc(current) - timedelta(hours=skip_recent_hours)
    if window_start > newest_closed:
        return []
    window_end = newest_closed + timedelta(hours=1)
    rows = (
        client.execute(
            "SELECT toUInt32(toUnixTimestamp(c.bucket_start)) AS hour "
            "FROM ("
            "SELECT bucket_start, max(dirty_at) AS dirty_at FROM ("
            f"SELECT DISTINCT bucket_start, toUInt64(0) AS dirty_at FROM {ROLLUP_REPAIR_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {start:DateTime64(3)} "
            "AND bucket_start < {end:DateTime64(3)} "
            "UNION ALL "
            f"SELECT bucket_start, max(dirty_at) AS dirty_at FROM {SETTLED_ROLLUP_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {start:DateTime64(3)} "
            "AND bucket_start < {end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") GROUP BY bucket_start"
            ") AS c "
            "LEFT JOIN ("
            "SELECT bucket_start, max(generation) AS latest_generation, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {SETTLED_ROLLUP_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {start:DateTime64(3)} "
            "AND bucket_start < {end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") AS s ON c.bucket_start = s.bucket_start "
            "WHERE ifNull(s.latest_generation, toUInt64(0)) = 0 "
            "OR c.dirty_at >= ifNull(s.built_at, toUInt64(0)) "
            "ORDER BY c.bucket_start ASC",
            {"service_id": service_id, "start": window_start, "end": window_end},
        )
        or []
    )
    hours: list[datetime] = []
    for row in rows:
        raw = row.get("hour")
        if raw is None:
            continue
        hour = datetime.fromtimestamp(int(str(raw)), tz=UTC)
        if _hour_settled(hour, current, settle_grace_seconds, skip_recent_hours=skip_recent_hours):
            hours.append(hour)
    return hours


def sweep_dirty_settled_hours(
    client: _SettledRollupClient,
    service_id: str,
    *,
    days: int = MAX_REBUILD_AGE_DAYS,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    max_hours: int = DEFAULT_SWEEP_MAX_HOURS,
    cooldown_seconds: int = DEFAULT_SWEEP_COOLDOWN_SECONDS,
    now: datetime | None = None,
    retired_batch_uuids: frozenset[str] | None = None,
) -> SettledSweepReport:
    """Compact up to ``max_hours`` oldest dirty/missing settled hours across the full rebuild window."""
    _validate_service_id(service_id)
    if not 1 <= days <= MAX_REBUILD_AGE_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_REBUILD_AGE_DAYS}")
    if skip_recent_hours < 2:
        raise ValueError("skip_recent_hours must leave the current and previous hours untouched")
    if max_hours <= 0:
        return SettledSweepReport(service_id=service_id)
    current = _now_utc(now)
    now_ts = current.timestamp()
    try:
        candidates = list_dirty_or_missing_settled_hours(
            client,
            service_id,
            days=days,
            skip_recent_hours=skip_recent_hours,
            settle_grace_seconds=settle_grace_seconds,
            now=current,
        )
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled insight rollup sweep skipped for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            return SettledSweepReport(service_id=service_id)
        raise
    if not candidates:
        return SettledSweepReport(service_id=service_id)

    with _SWEEP_LOCK:
        expired = [k for k, deadline in _SWEEP_RETRY_AFTER.items() if deadline <= now_ts]
        for k in expired:
            _SWEEP_RETRY_AFTER.pop(k, None)
        eligible: list[datetime] = []
        cooldown_skipped = 0
        for hour in candidates:
            deadline = _SWEEP_RETRY_AFTER.get((service_id, int(hour.timestamp())))
            if deadline is not None and deadline > now_ts:
                cooldown_skipped += 1
            else:
                eligible.append(hour)

    eligible_batch = eligible[:max_hours]
    if not eligible_batch:
        return SettledSweepReport(
            service_id=service_id,
            backlog=len(candidates),
            cooldown_skipped=cooldown_skipped,
        )
    retired = (
        retired_batch_uuids
        if retired_batch_uuids is not None
        else _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=min(eligible_batch))
    )

    attempted = 0
    compacted = 0
    clean = 0
    unpublished = 0
    aborted = 0
    failed = 0
    cooldown_updates: list[tuple[tuple[str, int], float]] = []
    for hour in eligible_batch:
        attempted += 1
        key = (service_id, int(hour.timestamp()))
        try:
            res = compact_settled_hour(
                client,
                service_id,
                hour,
                now=current,
                skip_recent_hours=skip_recent_hours,
                settle_grace_seconds=settle_grace_seconds,
                retired_batch_uuids=retired,
            )
        except Exception as exc:
            failed += 1
            if cooldown_seconds > 0:
                cooldown_updates.append((key, now_ts + cooldown_seconds))
            logger.warning(
                "settled insight rollup sweep failed for %s at %s: %s",
                service_id,
                hour.isoformat(),
                exc,
            )
            continue
        if res.status == "compacted":
            compacted += 1
        elif res.status == "clean":
            clean += 1
        elif res.status == "unpublished":
            unpublished += 1
            if cooldown_seconds > 0:
                cooldown_updates.append((key, now_ts + cooldown_seconds))
            logger.warning(
                "settled insight rollup sweep unpublished for %s at %s",
                service_id,
                hour.isoformat(),
            )
        elif res.status in {"aborted_mismatch", "aborted_race"}:
            aborted += 1
            if cooldown_seconds > 0:
                cooldown_updates.append((key, now_ts + cooldown_seconds))
            logger.warning(
                "settled insight rollup sweep %s for %s at %s",
                res.status,
                service_id,
                hour.isoformat(),
            )

    if cooldown_updates:
        with _SWEEP_LOCK:
            for key, deadline in cooldown_updates:
                _SWEEP_RETRY_AFTER[key] = deadline

    return SettledSweepReport(
        service_id=service_id,
        backlog=len(candidates),
        attempted=attempted,
        compacted=compacted,
        clean=clean,
        unpublished=unpublished,
        aborted=aborted,
        failed=failed,
        cooldown_skipped=cooldown_skipped,
    )


def backfill_settled_service(
    client: _SettledRollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    skip_recent_hours: int = DEFAULT_SKIP_RECENT_HOURS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    max_hours: int | None = None,
    apply: bool = False,
    now: datetime | None = None,
    retired_batch_uuids: frozenset[str] | None = None,
) -> SettledBackfillReport:
    """Audit (and with ``apply=True`` compact) ``request_insight_hourly_settled_v1`` for one service."""
    _validate_service_id(service_id)
    if not 1 <= days <= MAX_BACKFILL_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_BACKFILL_DAYS}")
    if skip_recent_hours < 2:
        raise ValueError("skip_recent_hours must leave the current and previous hours untouched")
    current = _now_utc(now)
    report = SettledBackfillReport(service_id=service_id, applied=apply)
    candidate_hours = list_candidate_hours(
        client,
        service_id,
        days=days,
        skip_recent_hours=skip_recent_hours,
        now=current,
    )
    retired = (
        retired_batch_uuids
        if retired_batch_uuids is not None
        else (
            _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=min(candidate_hours))
            if candidate_hours
            else frozenset()
        )
    )
    for hour in candidate_hours:
        if max_hours is not None and len(report.compacted) >= max_hours:
            break
        if not _within_source_ttl(hour, current):
            marker = get_settled_hour_marker(client, service_id, hour)
            if marker is not None:
                report.settled.append(hour)
            else:
                report.skipped_ttl.append(hour)
            continue
        if not _hour_settled(
            hour,
            current,
            settle_grace_seconds,
            skip_recent_hours=skip_recent_hours,
        ) or has_unpublished_batch_in_hour(client, service_id, hour, retired_batch_uuids=retired):
            report.open_or_unpublished.append(hour)
            continue
        if apply:
            res = compact_settled_hour(
                client,
                service_id,
                hour,
                now=current,
                skip_recent_hours=skip_recent_hours,
                settle_grace_seconds=settle_grace_seconds,
                retired_batch_uuids=retired,
            )
            if res.status == "clean":
                report.settled.append(hour)
            elif res.status == "compacted":
                report.compacted.append(hour)
            elif res.status in {"open", "unpublished"}:
                report.open_or_unpublished.append(hour)
            else:
                report.aborted.append(hour)
            continue
        marker = get_settled_hour_marker(client, service_id, hour)
        dirty_at = get_insight_hour_dirty_at(client, service_id, hour)
        digest = compute_insight_hour_digest(client, service_id, hour)
        if marker is not None and dirty_at >= marker.built_at:
            report.dirty.append(hour)
        elif marker is None or marker.source_digest != digest.digest:
            report.stale.append(hour)
        else:
            report.settled.append(hour)
    return report


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit or backfill request_insight_hourly_settled_v1.")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_DAYS)
    parser.add_argument("--skip-recent-hours", type=int, default=DEFAULT_SKIP_RECENT_HOURS)
    parser.add_argument("--settle-grace-seconds", type=int, default=DEFAULT_SETTLE_GRACE_SECONDS)
    parser.add_argument("--max-hours", type=int, default=None)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Compact missing/stale/dirty hours into request_insight_hourly_settled_v1.",
    )
    args = parser.parse_args(argv)
    _validate_service_id(args.service_id)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1
    report = backfill_settled_service(
        client,
        args.service_id,
        days=args.days,
        skip_recent_hours=args.skip_recent_hours,
        settle_grace_seconds=args.settle_grace_seconds,
        max_hours=args.max_hours,
        apply=args.apply,
    )
    mode = "apply" if args.apply else "dry-run"
    sys.stdout.write(
        f"settled_insight_rollup_v1 ({mode}) service={report.service_id} "
        f"settled={len(report.settled)} compacted={len(report.compacted)} "
        f"stale={len(report.stale)} dirty={len(report.dirty)} "
        f"open_or_unpublished={len(report.open_or_unpublished)} "
        f"skipped_ttl={len(report.skipped_ttl)} aborted={len(report.aborted)}\n"
    )
    return 1 if report.aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
