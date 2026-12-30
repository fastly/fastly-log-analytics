"""Batch-free hourly request rollup (``request_aggregates_1h_v2``) builder and dirty-hour tracker.

Each closed hour is rebuilt once from visible ``request_aggregates`` rows under a monotonic ``generation``
and published atomically via ``request_aggregates_1h_v2_marker``. Any late publish or batch delete marks
the hour in ``request_aggregates_1h_v2_dirty`` before mutating visibility, so readers immediately route
dirty/open hours to ``request_aggregates`` with exact publication fencing until rebuilt.

Dry run by default:

    uv run python -m backend.high_scale.hourly_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.hourly_rollup --service-id SID --apply
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import logging
import os
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from backend.core.clickhouse.constants import ROLLUP_HOUR_DIMENSIONS, request_aggregates_read_table
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import (
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.utils.date_utils import floor_utc_hour

logger = logging.getLogger(__name__)


def _rollup_query_settings() -> dict[str, str]:
    raw_threads = os.getenv("CLICKHOUSE_ROLLUP_MAX_THREADS", "2").strip()
    max_threads = raw_threads if raw_threads.isdigit() and int(raw_threads) > 0 else "2"
    raw_ext = os.getenv(
        "CLICKHOUSE_ROLLUP_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY",
        os.getenv("CLICKHOUSE_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", "134217728"),
    ).strip()
    ext_group_by = raw_ext if raw_ext.isdigit() and int(raw_ext) > 0 else "134217728"
    return {
        "max_execution_time": "120",
        "max_threads": max_threads,
        "max_bytes_before_external_group_by": ext_group_by,
    }


_ROLLUP_QUERY_SETTINGS: dict[str, str] = _rollup_query_settings()


def _execute_with_optional_settings(
    client: Any,
    sql: str,
    params: dict[str, Any],
    settings: Mapping[str, str],
) -> list[dict[str, Any]]:
    if "settings" in inspect.signature(client.execute).parameters:
        return client.execute(sql, params, settings=dict(settings))
    return client.execute(sql, params)


HOURLY_V2_TABLE = "request_aggregates_1h_v2"
HOURLY_V2_MARKER_TABLE = "request_aggregates_1h_v2_marker"
HOURLY_V2_DIRTY_TABLE = "request_aggregates_1h_v2_dirty"
HOURLY_V2_MARKER_COLUMNS = (
    "service_id",
    "bucket_start",
    "generation",
    "source_digest",
    "source_rows",
    "source_requests",
    "built_at",
    "source_w_requests",
)
HOURLY_V2_DIRTY_COLUMNS = ("service_id", "bucket_start", "dirty_at")

_ROLLUP_DOMAIN = "request_aggregate"
# Stay safely inside request_aggregates' 30-day TTL so older sealed hours are never overwritten.
MAX_REBUILD_AGE_DAYS = 29
MAX_BACKFILL_DAYS = 90
DEFAULT_SETTLE_GRACE_SECONDS = 300
# Keep superseded generations briefly so a concurrent slower builder cannot have its slice deleted.
_STALE_GEN_GRACE_MS = 10 * 60 * 1000
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class _RollupClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> object: ...


def _now_utc(now: datetime | None) -> datetime:
    return (now or datetime.now(UTC)).astimezone(UTC)


def _now_ms(now: datetime) -> int:
    return max(1, int(now.timestamp() * 1000))


def _hour_utc(dt: datetime) -> datetime:
    return floor_utc_hour(dt.astimezone(UTC))


def _within_source_ttl(hour_start: datetime, now: datetime) -> bool:
    return hour_start >= _hour_utc(now - timedelta(days=MAX_REBUILD_AGE_DAYS))


def _hour_settled(hour_start: datetime, now: datetime, settle_grace_seconds: int) -> bool:
    return hour_start + timedelta(hours=1) <= now - timedelta(seconds=max(0, settle_grace_seconds))


def _validate_service_id(service_id: str) -> str:
    if not _SERVICE_ID_RE.fullmatch(service_id):
        raise ValueError(f"invalid service_id: {service_id!r}")
    return service_id


@dataclass(frozen=True)
class HourDigest:
    source_rows: int
    total_requests: int
    status_requests: int
    batch_count: int
    batch_xor: int
    source_w_requests: float = 0.0

    @property
    def digest(self) -> str:
        payload = f"{self.source_rows}:{self.total_requests}:{self.status_requests}:{self.batch_count}:{self.batch_xor}"
        if self.source_w_requests > 0:
            payload = f"{payload}:{self.source_w_requests:.6f}"
        return f"sha256:{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class HourMarker:
    generation: int
    source_digest: str
    source_rows: int
    source_requests: int
    built_at: int
    source_w_requests: float = 0.0


@dataclass(frozen=True)
class BuildHourResult:
    hour: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    source_requests: int = 0
    source_w_requests: float = 0.0


@dataclass
class BackfillReport:
    service_id: str
    applied: bool
    sealed: list[datetime] = field(default_factory=list)
    rebuilt: list[datetime] = field(default_factory=list)
    seeded_legacy: list[datetime] = field(default_factory=list)
    stale: list[datetime] = field(default_factory=list)
    dirty: list[datetime] = field(default_factory=list)
    open_or_unpublished: list[datetime] = field(default_factory=list)
    aborted: list[datetime] = field(default_factory=list)
    skipped_ttl: list[datetime] = field(default_factory=list)


def mark_hours_dirty(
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
    client.insert_rows(HOURLY_V2_DIRTY_TABLE, list(HOURLY_V2_DIRTY_COLUMNS), rows)
    return eligible


def mark_batch_hours_dirty(
    client: _RollupClient,
    source_table: str,
    batch_id: str,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Find hours a ``request_aggregates`` or ``request_aggregates_v2`` batch touches and mark them dirty before deletion."""
    if source_table not in {"request_aggregates", "request_aggregates_v2"}:
        return []
    rows = (
        client.execute(
            "SELECT DISTINCT service_id, toStartOfHour(bucket_start) AS hour "
            f"FROM {source_table} "
            f"WHERE batch_id={{batch_id:UUID}} AND dimension IN {ROLLUP_HOUR_DIMENSIONS}",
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
        dt = raw_hour if isinstance(raw_hour, datetime) else datetime.fromisoformat(str(raw_hour))
        by_service.setdefault(sid, []).append(_hour_utc(dt))
    marked: list[tuple[str, datetime]] = []
    current = _now_utc(now)
    for sid, svc_hours in sorted(by_service.items()):
        for hour in mark_hours_dirty(client, sid, svc_hours, now=current):
            marked.append((sid, hour))
    return marked


def get_hour_marker(client: _RollupClient, service_id: str, hour_start: datetime) -> HourMarker | None:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            "SELECT max(generation) AS latest_generation, "
            "argMax(source_digest, generation) AS source_digest, "
            "argMax(source_rows, generation) AS source_rows, "
            "argMax(source_requests, generation) AS source_requests, "
            "argMax(source_w_requests, generation) AS source_w_requests, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {HOURLY_V2_MARKER_TABLE} "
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
    return HourMarker(
        generation=generation,
        source_digest=str(row.get("source_digest") or ""),
        source_rows=int(row.get("source_rows") or 0),
        source_requests=int(row.get("source_requests") or 0),
        built_at=int(row.get("built_at") or 0),
        source_w_requests=float(row.get("source_w_requests") or 0.0),
    )


def get_hour_dirty_at(client: _RollupClient, service_id: str, hour_start: datetime) -> int:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {HOURLY_V2_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def _compute_domain_publication_digest(
    client: Any,
    service_id: str,
    domain: str,
) -> tuple[int, int] | None:
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT count() AS pub_count, "
            "groupBitXor(sipHash64(batch_id, generation, mv)) AS pub_xor "
            "FROM ("
            "SELECT batch_id, generation, "
            "max(manifest_version) AS mv "
            "FROM high_scale_batch_publications "
            "WHERE service_id={service_id:String} AND domain={domain:String} "
            "GROUP BY generation, batch_id "
            "HAVING argMax(publication_state, manifest_version) = 'visible'"
            ")",
            {"service_id": service_id, "domain": domain},
            _rollup_query_settings(),
        )
        or []
    )
    if not rows:
        return None
    row = rows[0]
    return (int(row.get("pub_count") or 0), int(row.get("pub_xor") or 0))


def _list_hour_dimensions(
    client: Any,
    table: str,
    service_id: str,
    h_start: datetime,
    h_end: datetime,
    fence: str,
) -> list[str]:
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT DISTINCT dimension FROM {table} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND {fence} "
            "ORDER BY dimension ASC",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end},
            _rollup_query_settings(),
        )
        or []
    )
    return [str(r["dimension"]) for r in rows if r.get("dimension") is not None]


def compute_hour_digest(client: _RollupClient, service_id: str, hour_start: datetime) -> HourDigest:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT count() AS source_rows, "
            "sum(request_count) AS total_requests, "
            "sumIf(request_count, dimension = 'status') AS status_requests, "
            "sumIf(w_request_count, dimension = 'status') AS raw_status_w_requests, "
            "sumIf(if(w_request_count > 0, w_request_count, toFloat64(request_count)), dimension = 'status') "
            "AS resolved_status_w_requests, "
            "uniqExact(batch_id) AS batch_count, "
            "groupBitXor(sipHash64(batch_id, dimension, value, request_count, "
            "toUnixTimestamp(bucket_start))) AS batch_xor "
            f"FROM {request_aggregates_read_table()} "
            "WHERE service_id={service_id:String} "
            f"AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND {fence}",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end},
            _rollup_query_settings(),
        )
        or []
    )
    if not rows:
        return HourDigest(0, 0, 0, 0, 0)
    row = rows[0]
    raw_w = float(row.get("raw_status_w_requests") or 0.0)
    resolved_w = float(row.get("resolved_status_w_requests") or 0.0)
    return HourDigest(
        source_rows=int(row.get("source_rows") or 0),
        total_requests=int(row.get("total_requests") or 0),
        status_requests=int(row.get("status_requests") or 0),
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(row.get("batch_xor") or 0),
        source_w_requests=resolved_w if raw_w > 0 else 0.0,
    )


_UNPUBLISHED_BATCH_SCAN_LIMIT = 200
_RETIRED_NOT_IN_CHUNK_SIZE = 2000


def _load_retired_batch_uuids(service_id: str, domain: str, *, since: datetime) -> frozenset[str]:
    """Load terminally superseded/abandoned batch UUIDs from Postgres; fails closed to empty set."""
    if not os.getenv("METADATA_DSN", "").strip():
        return frozenset()
    try:
        from backend.high_scale.postgres_control import PostgresControlPlane

        return PostgresControlPlane().retired_publication_batch_uuids(service_id, domain, since=since)
    except Exception as exc:
        logger.warning(
            "failed to load retired %s batch UUIDs for %s since %s: %s",
            domain,
            service_id,
            since.isoformat(),
            exc,
        )
        return frozenset()


def _has_active_unpublished_batch(
    client: Any,
    *,
    table: str,
    where_sql: str,
    params: dict[str, Any],
    retired_batch_uuids: frozenset[str],
    settings: Mapping[str, str],
) -> bool:
    if not retired_batch_uuids:
        rows = (
            _execute_with_optional_settings(
                client,
                f"SELECT 1 AS found FROM {table} WHERE {where_sql} LIMIT 1",
                params,
                settings,
            )
            or []
        )
        return bool(rows)
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT DISTINCT toString(batch_id) AS batch_id FROM {table} WHERE {where_sql} "
            f"LIMIT {_UNPUBLISHED_BATCH_SCAN_LIMIT}",
            params,
            settings,
        )
        or []
    )
    if not rows:
        return False
    found = {str(r.get("batch_id") or "") for r in rows if r.get("batch_id")}
    if any(bid not in retired_batch_uuids for bid in found):
        return True
    if len(rows) < _UNPUBLISHED_BATCH_SCAN_LIMIT:
        return False
    # Over the first page and every batch was retired: verify no active batch hides past LIMIT.
    retired_sorted = sorted(retired_batch_uuids)
    clauses: list[str] = []
    extra_params: dict[str, Any] = {}
    for idx in range(0, len(retired_sorted), _RETIRED_NOT_IN_CHUNK_SIZE):
        chunk = retired_sorted[idx : idx + _RETIRED_NOT_IN_CHUNK_SIZE]
        key = f"retired_batch_ids_{idx}"
        clauses.append(f"batch_id NOT IN {{{key}:Array(UUID)}}")
        extra_params[key] = chunk
    extra_rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT 1 AS found FROM {table} WHERE {where_sql} AND {' AND '.join(clauses)} LIMIT 1",
            {**params, **extra_params},
            settings,
        )
        or []
    )
    return bool(extra_rows)


def has_unpublished_batch_in_hour(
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
        table=request_aggregates_read_table(),
        where_sql=(
            "service_id={service_id:String} "
            f"AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND ({predicate})"
        ),
        params={"service_id": service_id, "h_start": h_start, "h_end": h_end, "rollup_domain": _ROLLUP_DOMAIN},
        retired_batch_uuids=retired,
        settings=_rollup_query_settings(),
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
        f"ALTER TABLE {HOURLY_V2_TABLE} DELETE "
        "WHERE service_id={service_id:String} "
        "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
        "AND generation < {cutoff:UInt64} "
        "SETTINGS mutations_sync=0",
        {"service_id": service_id, "h_start": hour_start, "cutoff": cutoff},
    )


def build_hour(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    force: bool = False,
    retired_batch_uuids: frozenset[str] | None = None,
) -> BuildHourResult:
    """Rebuild one settled hour into ``request_aggregates_1h_v2`` and publish its marker atomically."""
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if not _within_source_ttl(h_start, current):
        return BuildHourResult(h_start, "skipped_ttl")
    if not _hour_settled(h_start, current, settle_grace_seconds):
        return BuildHourResult(h_start, "open")
    if has_unpublished_batch_in_hour(client, service_id, h_start, retired_batch_uuids=retired_batch_uuids):
        return BuildHourResult(h_start, "unpublished")

    marker = get_hour_marker(client, service_id, h_start)
    initial_dirty_at = get_hour_dirty_at(client, service_id, h_start)
    need_pub_digest = force or marker is None or initial_dirty_at >= marker.built_at
    before_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN) if need_pub_digest else None
    )
    before = compute_hour_digest(client, service_id, h_start)
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        return BuildHourResult(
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
        source_table = request_aggregates_read_table()
        fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
        dims = _list_hour_dimensions(client, source_table, service_id, h_start, h_end, fence)
        if not dims:
            return BuildHourResult(h_start, "aborted_race", generation)
        for dim in dims:
            _execute_with_optional_settings(
                client,
                f"INSERT INTO {HOURLY_V2_TABLE} "
                "(service_id, bucket_start, dimension, value, request_count, w_request_count, generation) "
                "SELECT service_id, toStartOfHour(bucket_start) AS hour_start, dimension, value, "
                "sum(request_count) AS agg_requests, "
                "sum(if(w_request_count > 0, w_request_count, toFloat64(request_count))) AS agg_w_requests, "
                "{generation:UInt64} AS generation "
                f"FROM {source_table} "
                "WHERE service_id={service_id:String} "
                "AND dimension={dimension:String} "
                "AND bucket_start >= {h_start:DateTime64(3)} "
                "AND bucket_start < {h_end:DateTime64(3)} "
                f"AND {fence} "
                "GROUP BY service_id, toStartOfHour(bucket_start), dimension, value",
                {
                    "service_id": service_id,
                    "dimension": dim,
                    "h_start": h_start,
                    "h_end": h_end,
                    "generation": generation,
                },
                settings,
            )
        verify_rows = (
            _execute_with_optional_settings(
                client,
                "SELECT sum(request_count) AS status_requests, "
                "sum(w_request_count) AS status_w_requests "
                f"FROM {HOURLY_V2_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND dimension='status' "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
                settings,
            )
            or []
        )
        built_status_requests = int(verify_rows[0].get("status_requests") or 0) if verify_rows else 0
        built_w = float(verify_rows[0].get("status_w_requests") or 0.0) if verify_rows else 0.0
        before_w = before.source_w_requests if before.source_w_requests > 0 else float(before.status_requests)
        if built_status_requests != before.status_requests or abs(built_w - before_w) > max(1e-6, 1e-9 * before_w):
            return BuildHourResult(h_start, "aborted_mismatch", generation)

    after_dirty_at = get_hour_dirty_at(client, service_id, h_start)
    if after_dirty_at != initial_dirty_at:
        return BuildHourResult(h_start, "aborted_race", generation)
    after_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN)
        if before_pub_digest is not None
        else None
    )
    if before_pub_digest is None or after_pub_digest != before_pub_digest:
        after = compute_hour_digest(client, service_id, h_start)
        if after.digest != before.digest:
            return BuildHourResult(h_start, "aborted_race", generation)

    client.insert_rows(
        HOURLY_V2_MARKER_TABLE,
        list(HOURLY_V2_MARKER_COLUMNS),
        [
            (
                service_id,
                h_start,
                generation,
                before.digest,
                before.source_rows,
                before.status_requests,
                built_at,
                before.source_w_requests,
            )
        ],
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, h_start, generation)
    return BuildHourResult(
        h_start,
        "rebuilt",
        generation,
        before.source_rows,
        before.status_requests,
        before.source_w_requests,
    )


def _candidate_probe_settings() -> dict[str, str]:
    settings = _rollup_query_settings()
    settings["max_threads"] = "1"
    settings["max_block_size"] = "8192"
    return settings


_CANDIDATE_PROBE_CHUNK_SIZE = 48


def _probe_time_ranges(
    client: _RollupClient,
    table: str,
    service_id: str,
    ranges: Sequence[tuple[int, int]],
    *,
    settings: Mapping[str, str],
    dimension: str | None = None,
) -> set[int]:
    if not ranges:
        return set()
    dim_clause = "AND dimension={dimension:String} " if dimension is not None else ""
    params: dict[str, Any] = {"service_id": service_id}
    if dimension is not None:
        params["dimension"] = dimension
    found: set[int] = set()
    for offset in range(0, len(ranges), _CANDIDATE_PROBE_CHUNK_SIZE):
        chunk = ranges[offset : offset + _CANDIDATE_PROBE_CHUNK_SIZE]
        branches = [
            f"SELECT * FROM (SELECT toUInt32({r_start}) AS hour_epoch FROM {table} "
            f"WHERE service_id={{service_id:String}} {dim_clause}"
            f"AND bucket_start >= toDateTime({r_start}, 'UTC') "
            f"AND bucket_start < toDateTime({r_end}, 'UTC') "
            "LIMIT 1)"
            for r_start, r_end in chunk
        ]
        sql = " UNION ALL ".join(branches)
        rows = _execute_with_optional_settings(client, sql, params, settings) or []
        for row in rows:
            raw = row.get("hour_epoch")
            if raw is not None:
                found.add(int(str(raw)))
    return found


def _discover_candidate_hours_by_day_and_hour(
    client: _RollupClient,
    table: str,
    service_id: str,
    start: datetime,
    end: datetime,
    *,
    dimensions: Sequence[str] | None = None,
) -> list[datetime]:
    """Discover distinct UTC hours in ``[start, end)`` via day-then-hour ``LIMIT 1`` probes."""
    start_s = int(_hour_utc(start).timestamp())
    end_s = int(_hour_utc(end).timestamp())
    if end_s <= start_s:
        return []
    settings = _candidate_probe_settings()
    day_hours: dict[int, list[int]] = {}
    cur_s = start_s
    while cur_s < end_s:
        next_day_s = (cur_s // 86400 + 1) * 86400
        day_end_s = min(next_day_s, end_s)
        day_hours[cur_s] = list(range(cur_s, day_end_s, 3600))
        cur_s = day_end_s

    found_hours: set[int] = set()
    dim_passes: Sequence[str | None] = dimensions if dimensions is not None else (None,)
    for dim in dim_passes:
        incomplete_days = [
            (d_start, hours[-1] + 3600)
            for d_start, hours in sorted(day_hours.items(), reverse=True)
            if any(h not in found_hours for h in hours)
        ]
        if not incomplete_days:
            break
        active_day_starts = _probe_time_ranges(
            client,
            table,
            service_id,
            incomplete_days,
            settings=settings,
            dimension=dim,
        )
        hour_ranges: list[tuple[int, int]] = []
        for d_start in sorted(active_day_starts, reverse=True):
            for h in reversed(day_hours[d_start]):
                if h not in found_hours:
                    hour_ranges.append((h, h + 3600))
        if hour_ranges:
            found_hours.update(
                _probe_time_ranges(
                    client,
                    table,
                    service_id,
                    hour_ranges,
                    settings=settings,
                    dimension=dim,
                )
            )
    return [datetime.fromtimestamp(h, tz=UTC) for h in sorted(found_hours, reverse=True)]


def list_candidate_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    now: datetime | None = None,
) -> list[datetime]:
    """Distinct UTC hours present in ``request_aggregates``."""
    current = _now_utc(now)
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    start = _hour_utc(current - timedelta(days=clamped_days))
    end = _hour_utc(current) + timedelta(hours=1)
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT DISTINCT toStartOfHour(bucket_start) AS hour FROM {request_aggregates_read_table()} "
            "WHERE service_id={service_id:String} AND dimension='status' "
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
        dt = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw))
        hours.append(_hour_utc(dt))
    return hours


def backfill_service(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    apply: bool = False,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    verify_clean: bool = False,
    max_hours: int | None = None,
) -> BackfillReport:
    """Audit (and with ``apply=True`` populate) ``request_aggregates_1h_v2`` for one service."""
    _validate_service_id(service_id)
    current = _now_utc(now)
    report = BackfillReport(service_id=service_id, applied=apply)
    candidate_hours = list_candidate_hours(client, service_id, days=days, now=current)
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
                marker = get_hour_marker(client, service_id, hour)
                if marker is not None:
                    report.sealed.append(hour)
                else:
                    report.skipped_ttl.append(hour)
                continue
            if not _hour_settled(hour, current, settle_grace_seconds):
                report.open_or_unpublished.append(hour)
                continue
            if apply and not verify_clean:
                marker = get_hour_marker(client, service_id, hour)
                if marker is not None and get_hour_dirty_at(client, service_id, hour) < marker.built_at:
                    report.sealed.append(hour)
                    continue
            if has_unpublished_batch_in_hour(client, service_id, hour, retired_batch_uuids=retired_batch_uuids):
                report.open_or_unpublished.append(hour)
                continue
            if apply:
                attempted += 1
                res = build_hour(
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
                elif res.status in {"open", "unpublished"}:
                    report.open_or_unpublished.append(hour)
                else:
                    report.aborted.append(hour)
                continue
            marker = get_hour_marker(client, service_id, hour)
            dirty_at = get_hour_dirty_at(client, service_id, hour)
            digest = compute_hour_digest(client, service_id, hour)
            if marker is not None and dirty_at >= marker.built_at:
                report.dirty.append(hour)
            elif marker is None or marker.source_digest != digest.digest:
                report.stale.append(hour)
            else:
                report.sealed.append(hour)
        except Exception as exc:
            logger.warning("hourly rollup hour %s failed for %s: %s", hour.isoformat(), service_id, exc)
            report.aborted.append(hour)
    return report


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit or backfill request_aggregates_1h_v2.")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_DAYS)
    parser.add_argument("--settle-grace-seconds", type=int, default=DEFAULT_SETTLE_GRACE_SECONDS)
    parser.add_argument("--apply", action="store_true", help="Write missing/stale hours to request_aggregates_1h_v2.")
    args = parser.parse_args(argv)
    _validate_service_id(args.service_id)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1
    report = backfill_service(
        client,
        args.service_id,
        days=args.days,
        apply=args.apply,
        settle_grace_seconds=args.settle_grace_seconds,
    )
    mode = "apply" if args.apply else "dry-run"
    sys.stdout.write(
        f"hourly_rollup_v2 ({mode}) service={report.service_id} "
        f"sealed={len(report.sealed)} rebuilt={len(report.rebuilt)} "
        f"seeded_legacy={len(report.seeded_legacy)} stale={len(report.stale)} "
        f"dirty={len(report.dirty)} open_or_unpublished={len(report.open_or_unpublished)} "
        f"skipped_ttl={len(report.skipped_ttl)} aborted={len(report.aborted)}\n"
    )
    return 1 if report.aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
