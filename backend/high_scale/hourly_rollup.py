"""Batch-free hourly request rollup (``request_aggregates_1h_v2``) builder and dirty-hour tracker.

Legacy ``request_aggregates_1h`` carries ``batch_id`` in its sort key so batch deletes can target rows
directly, which prevents merging across batches and requires a duplicate ``proj_hour_totals`` projection.
``request_aggregates_1h_v2`` drops ``batch_id`` and the projection: each closed hour is rebuilt once from
visible ``request_aggregates`` rows under a monotonic ``generation`` and published atomically via
``request_aggregates_1h_v2_marker``. Any late publish or batch delete marks the hour in
``request_aggregates_1h_v2_dirty`` before mutating visibility, so readers immediately route dirty/open
hours to ``request_aggregates`` with exact publication fencing until rebuilt.

Dry run by default:

    uv run python -m backend.high_scale.hourly_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.hourly_rollup --service-id SID --apply
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from backend.core.clickhouse.constants import ROLLUP_HOUR_DIMENSIONS
from backend.high_scale._common import (
    is_real_clickhouse_client,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.utils.date_utils import floor_utc_hour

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
)
HOURLY_V2_DIRTY_COLUMNS = ("service_id", "bucket_start", "dirty_at")

_ROLLUP_DOMAIN = "request_aggregate"
# Stay safely inside request_aggregates' 30-day TTL so older sealed hours are never overwritten.
MAX_REBUILD_AGE_DAYS = 29
MAX_BACKFILL_DAYS = 90
DEFAULT_SETTLE_GRACE_SECONDS = 300
# Keep superseded generations briefly so a concurrent slower builder cannot have its slice deleted.
_STALE_GEN_GRACE_MS = 10 * 60 * 1000
_TRUE_VALUES = frozenset({"1", "true", "yes"})
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class _RollupClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None: ...


def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in _TRUE_VALUES


def hourly_rollup_v2_read_enabled(client: Any) -> bool:
    """True when callers should read clean sealed hours from ``request_aggregates_1h_v2``."""
    if getattr(client, "enable_hourly_rollups_v2", False):
        return True
    return is_real_clickhouse_client(client) and _env_flag("HIGH_SCALE_AGG_1H_V2_READ")


def hourly_rollup_v2_write_enabled() -> bool:
    """True when batch writes and deletes should mark affected hours in ``request_aggregates_1h_v2_dirty``."""
    return _env_flag("HIGH_SCALE_AGG_1H_V2_WRITE")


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

    @property
    def digest(self) -> str:
        payload = f"{self.source_rows}:{self.total_requests}:{self.status_requests}:{self.batch_count}:{self.batch_xor}"
        return f"sha256:{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class HourMarker:
    generation: int
    source_digest: str
    source_rows: int
    source_requests: int
    built_at: int


@dataclass(frozen=True)
class BuildHourResult:
    hour: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    source_requests: int = 0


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
    """Find hours a ``request_aggregates`` batch touches and mark them dirty before deletion."""
    if source_table != "request_aggregates":
        return []
    rows = (
        client.execute(
            "SELECT DISTINCT service_id, toStartOfHour(bucket_start) AS hour "
            "FROM request_aggregates "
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


def compute_hour_digest(client: _RollupClient, service_id: str, hour_start: datetime) -> HourDigest:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
    rows = (
        client.execute(
            "SELECT count() AS source_rows, "
            "sum(request_count) AS total_requests, "
            "sumIf(request_count, dimension = 'status') AS status_requests, "
            "uniqExact(batch_id) AS batch_count, "
            "groupBitXor(sipHash64(toString(batch_id), dimension, value, request_count, "
            "toUnixTimestamp(bucket_start))) AS batch_xor "
            "FROM request_aggregates "
            "WHERE service_id={service_id:String} "
            f"AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND {fence}",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end},
        )
        or []
    )
    if not rows:
        return HourDigest(0, 0, 0, 0, 0)
    row = rows[0]
    return HourDigest(
        source_rows=int(row.get("source_rows") or 0),
        total_requests=int(row.get("total_requests") or 0),
        status_requests=int(row.get("status_requests") or 0),
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(row.get("batch_xor") or 0),
    )


def has_unpublished_batch_in_hour(client: _RollupClient, service_id: str, hour_start: datetime) -> bool:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    unpublished = None
    unpub_fn = getattr(client, "unpublished_batch_clause", None)
    if callable(unpub_fn):
        unpublished = unpub_fn(service_id, _ROLLUP_DOMAIN, "rollup_domain")
    predicate = (
        unpublished if unpublished is not None else f"NOT ({visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)})"
    )
    rows = (
        client.execute(
            "SELECT 1 AS found FROM request_aggregates "
            "WHERE service_id={service_id:String} "
            f"AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND ({predicate}) LIMIT 1",
            {"service_id": service_id, "h_start": h_start, "h_end": h_end, "rollup_domain": _ROLLUP_DOMAIN},
        )
        or []
    )
    return bool(rows)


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
) -> BuildHourResult:
    """Rebuild one settled hour into ``request_aggregates_1h_v2`` and publish its marker atomically."""
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if not _within_source_ttl(h_start, current):
        return BuildHourResult(h_start, "skipped_ttl")
    if not _hour_settled(h_start, current, settle_grace_seconds):
        return BuildHourResult(h_start, "open")
    if has_unpublished_batch_in_hour(client, service_id, h_start):
        return BuildHourResult(h_start, "unpublished")

    marker = get_hour_marker(client, service_id, h_start)
    initial_dirty_at = get_hour_dirty_at(client, service_id, h_start)
    before = compute_hour_digest(client, service_id, h_start)
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        return BuildHourResult(h_start, "clean", marker.generation, marker.source_rows, marker.source_requests)

    current_gen = marker.generation if marker is not None else 0
    generation = max(current_gen + 1, _now_ms(current))
    built_at = max(generation, initial_dirty_at + 1)
    h_end = h_start + timedelta(hours=1)

    if before.source_rows > 0:
        fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
        client.execute(
            f"INSERT INTO {HOURLY_V2_TABLE} "
            "(service_id, bucket_start, dimension, value, request_count, generation) "
            "SELECT service_id, toStartOfHour(bucket_start) AS hour_start, dimension, value, "
            "sum(request_count) AS request_count, {generation:UInt64} AS generation "
            "FROM request_aggregates "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} "
            "AND bucket_start < {h_end:DateTime64(3)} "
            f"AND {fence} "
            "GROUP BY service_id, toStartOfHour(bucket_start), dimension, value",
            {
                "service_id": service_id,
                "h_start": h_start,
                "h_end": h_end,
                "generation": generation,
            },
        )
        verify_rows = (
            client.execute(
                "SELECT sum(request_count) AS status_requests "
                f"FROM {HOURLY_V2_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND dimension='status' "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
            )
            or []
        )
        built_status_requests = int(verify_rows[0].get("status_requests") or 0) if verify_rows else 0
        if built_status_requests != before.status_requests:
            return BuildHourResult(h_start, "aborted_mismatch", generation)

    after = compute_hour_digest(client, service_id, h_start)
    after_dirty_at = get_hour_dirty_at(client, service_id, h_start)
    if after.digest != before.digest or after_dirty_at != initial_dirty_at:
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
            )
        ],
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, h_start, generation)
    return BuildHourResult(h_start, "rebuilt", generation, before.source_rows, before.status_requests)


def seed_hour_from_legacy(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    now: datetime | None = None,
) -> BuildHourResult:
    """One-time seed of a pre-TTL historical hour from legacy ``request_aggregates_1h``."""
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if _within_source_ttl(h_start, current):
        return BuildHourResult(h_start, "within_source_ttl")
    if get_hour_marker(client, service_id, h_start) is not None:
        return BuildHourResult(h_start, "clean")

    h_end = h_start + timedelta(hours=1)
    generation = _now_ms(current)
    fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    client.execute(
        f"INSERT INTO {HOURLY_V2_TABLE} "
        "(service_id, bucket_start, dimension, value, request_count, generation) "
        "SELECT service_id, bucket_start, dimension, value, "
        "sum(request_count) AS request_count, {generation:UInt64} AS generation "
        "FROM request_aggregates_1h "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} "
        "AND bucket_start < {h_end:DateTime64(3)} "
        f"AND {fence} "
        "GROUP BY service_id, bucket_start, dimension, value",
        {"service_id": service_id, "h_start": h_start, "h_end": h_end, "generation": generation},
    )
    verify_rows = (
        client.execute(
            "SELECT count() AS row_count, sumIf(request_count, dimension = 'status') AS status_requests "
            f"FROM {HOURLY_V2_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
            "AND generation={generation:UInt64}",
            {"service_id": service_id, "h_start": h_start, "generation": generation},
        )
        or []
    )
    source_rows = int(verify_rows[0].get("row_count") or 0) if verify_rows else 0
    source_requests = int(verify_rows[0].get("status_requests") or 0) if verify_rows else 0
    digest = f"legacy:{hashlib.sha256(f'{source_rows}:{source_requests}'.encode('ascii')).hexdigest()}"
    client.insert_rows(
        HOURLY_V2_MARKER_TABLE,
        list(HOURLY_V2_MARKER_COLUMNS),
        [(service_id, h_start, generation, digest, source_rows, source_requests, generation)],
    )
    return BuildHourResult(h_start, "seeded_legacy", generation, source_rows, source_requests)


def list_candidate_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    now: datetime | None = None,
) -> list[datetime]:
    """Distinct UTC hours present in ``request_aggregates`` or legacy ``request_aggregates_1h``."""
    current = _now_utc(now)
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    start = _hour_utc(current - timedelta(days=clamped_days))
    end = _hour_utc(current) + timedelta(hours=1)
    rows = (
        client.execute(
            "SELECT DISTINCT hour FROM ("
            "SELECT toStartOfHour(bucket_start) AS hour FROM request_aggregates "
            "WHERE service_id={service_id:String} AND dimension='status' "
            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
            "UNION ALL "
            "SELECT bucket_start AS hour FROM request_aggregates_1h "
            "WHERE service_id={service_id:String} AND dimension='status' "
            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
            ") ORDER BY hour ASC",
            {"service_id": service_id, "start": start, "end": end},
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
) -> BackfillReport:
    """Audit (and with ``apply=True`` populate) ``request_aggregates_1h_v2`` for one service."""
    _validate_service_id(service_id)
    current = _now_utc(now)
    report = BackfillReport(service_id=service_id, applied=apply)
    for hour in list_candidate_hours(client, service_id, days=days, now=current):
        if not _within_source_ttl(hour, current):
            marker = get_hour_marker(client, service_id, hour)
            if marker is not None:
                report.sealed.append(hour)
            elif apply:
                res = seed_hour_from_legacy(client, service_id, hour, now=current)
                if res.status == "seeded_legacy":
                    report.seeded_legacy.append(hour)
            else:
                report.skipped_ttl.append(hour)
            continue
        if not _hour_settled(hour, current, settle_grace_seconds) or has_unpublished_batch_in_hour(
            client, service_id, hour
        ):
            report.open_or_unpublished.append(hour)
            continue
        if apply:
            res = build_hour(
                client,
                service_id,
                hour,
                now=current,
                settle_grace_seconds=settle_grace_seconds,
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
    return report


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
