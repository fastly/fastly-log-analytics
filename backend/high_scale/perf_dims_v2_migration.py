"""Chunked backfill and per-(service_id, hour) parity audit for ``performance_minute_dimensions_v2``.

Dry run by default:

    uv run python -m backend.high_scale.perf_dims_v2_migration --days 29
    uv run python -m backend.high_scale.perf_dims_v2_migration --days 29 --apply
    uv run python -m backend.high_scale.perf_dims_v2_migration --days 29 --verify
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

from backend.core.clickhouse.constants import PERFORMANCE_DIMENSIONS_TABLE, PERFORMANCE_DIMENSIONS_V2_TABLE
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour, iso_z, parse_iso_utc

SOURCE_TABLE = PERFORMANCE_DIMENSIONS_TABLE
TARGET_TABLE = PERFORMANCE_DIMENSIONS_V2_TABLE
PERF_DIMS_V2_COLUMNS = (
    "service_id",
    "bucket_start",
    "dimension",
    "value",
    "requests",
    "latency_count",
    "latency_sum_ms",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "latency_min_us",
    "latency_max_us",
    "latency_sk_v",
    "latency_sk_w",
    "semantic_version",
    "batch_id",
    "publication_state",
    "w_requests",
    "w_latency_count",
    "w_latency_sum_ms",
    "latency_sk_wf",
)
_COLUMNS_SQL = ", ".join(PERF_DIMS_V2_COLUMNS)
# Stay inside the 30-day TTL on both performance_minute_dimensions and performance_minute_dimensions_v2.
MAX_BACKFILL_AGE_DAYS = 29
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

ChunkSize = Literal["hour", "day"]
MigrationMode = Literal["dry-run", "apply", "verify"]
MismatchKind = Literal["missing_in_v2", "extra_in_v2", "value_mismatch"]

_ROW_HASH_SQL = (
    "groupBitXor("
    "sipHash64("
    "toString(service_id), "
    "toUnixTimestamp(bucket_start), "
    "toString(dimension), "
    "value, "
    "requests, "
    "latency_count, "
    "isNull(latency_sum_ms), ifNull(latency_sum_ms, 0.0), "
    "isNull(latency_p50_ms), ifNull(latency_p50_ms, 0.0), "
    "isNull(latency_p95_ms), ifNull(latency_p95_ms, 0.0), "
    "isNull(latency_p99_ms), ifNull(latency_p99_ms, 0.0), "
    "isNull(latency_min_us), ifNull(latency_min_us, 0.0), "
    "isNull(latency_max_us), ifNull(latency_max_us, 0.0), "
    "length(latency_sk_v), latency_sk_v, "
    "length(latency_sk_w), latency_sk_w, "
    "semantic_version, "
    "toString(batch_id), "
    "toString(publication_state), "
    "w_requests, "
    "w_latency_count, "
    "isNull(w_latency_sum_ms), ifNull(w_latency_sum_ms, 0.0), "
    "length(latency_sk_wf), latency_sk_wf"
    "))"
)


class _MigrationClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class ResolvedWindow:
    window_start: datetime
    window_end: datetime
    ttl_clamped: bool
    skipped_ttl_hours: int


@dataclass(frozen=True)
class BucketStats:
    service_id: str
    hour: datetime
    row_count: int
    total_requests: int
    total_latency_count: int
    row_hash_xor: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "service_id": self.service_id,
            "hour": iso_z(self.hour),
            "row_count": self.row_count,
            "total_requests": self.total_requests,
            "total_latency_count": self.total_latency_count,
            "row_hash_xor": str(self.row_hash_xor),
        }


@dataclass(frozen=True)
class BucketMismatch:
    service_id: str
    hour: datetime
    kind: MismatchKind
    diff_fields: tuple[str, ...]
    source: BucketStats | None
    v2: BucketStats | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "service_id": self.service_id,
            "hour": iso_z(self.hour),
            "kind": self.kind,
            "diff_fields": list(self.diff_fields),
            "source": self.source.to_dict() if self.source is not None else None,
            "v2": self.v2.to_dict() if self.v2 is not None else None,
        }


@dataclass(frozen=True)
class ChunkReport:
    chunk_start: datetime
    chunk_end: datetime
    source_rows: int
    source_batches: int
    skipped_existing_batches: int
    skipped_existing_rows: int
    candidate_batches: int
    candidate_rows: int
    applied: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_start": iso_z(self.chunk_start),
            "chunk_end": iso_z(self.chunk_end),
            "source_rows": self.source_rows,
            "source_batches": self.source_batches,
            "skipped_existing_batches": self.skipped_existing_batches,
            "skipped_existing_rows": self.skipped_existing_rows,
            "candidate_batches": self.candidate_batches,
            "candidate_rows": self.candidate_rows,
            "applied": self.applied,
        }


@dataclass(frozen=True)
class ParityReport:
    window_start: datetime
    window_end: datetime
    service_id: str | None
    chunk_size: ChunkSize
    ttl_clamped: bool
    skipped_ttl_hours: int
    buckets_checked: int
    source_rows: int
    v2_rows: int
    source_requests: int
    v2_requests: int
    source_latency_count: int
    v2_latency_count: int
    mismatches: tuple[BucketMismatch, ...]

    @property
    def ok(self) -> bool:
        return not self.mismatches

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "window_start": iso_z(self.window_start),
            "window_end": iso_z(self.window_end),
            "service_id": self.service_id,
            "chunk_size": self.chunk_size,
            "ttl_clamped": self.ttl_clamped,
            "skipped_ttl_hours": self.skipped_ttl_hours,
            "buckets_checked": self.buckets_checked,
            "source_rows": self.source_rows,
            "v2_rows": self.v2_rows,
            "source_requests": self.source_requests,
            "v2_requests": self.v2_requests,
            "source_latency_count": self.source_latency_count,
            "v2_latency_count": self.v2_latency_count,
            "mismatch_count": len(self.mismatches),
            "mismatches": [m.to_dict() for m in self.mismatches],
        }


@dataclass(frozen=True)
class MigrationReport:
    mode: MigrationMode
    window_start: datetime
    window_end: datetime
    service_id: str | None
    chunk_size: ChunkSize
    ttl_clamped: bool
    skipped_ttl_hours: int
    chunks: tuple[ChunkReport, ...]
    parity: ParityReport | None

    @property
    def ok(self) -> bool:
        return self.parity is None or self.parity.ok

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "ok": self.ok,
            "window_start": iso_z(self.window_start),
            "window_end": iso_z(self.window_end),
            "service_id": self.service_id,
            "chunk_size": self.chunk_size,
            "ttl_clamped": self.ttl_clamped,
            "skipped_ttl_hours": self.skipped_ttl_hours,
            "source_rows": sum(c.source_rows for c in self.chunks),
            "skipped_existing_batches": sum(c.skipped_existing_batches for c in self.chunks),
            "skipped_existing_rows": sum(c.skipped_existing_rows for c in self.chunks),
            "candidate_batches": sum(c.candidate_batches for c in self.chunks),
            "candidate_rows": sum(c.candidate_rows for c in self.chunks),
            "applied_chunks": sum(1 for c in self.chunks if c.applied),
            "chunks": [c.to_dict() for c in self.chunks],
            "parity": self.parity.to_dict() if self.parity is not None else None,
        }


def _now_utc(now: datetime | None) -> datetime:
    return ensure_utc(now or datetime.now(UTC))


def _validate_service_id(service_id: str | None) -> str | None:
    if service_id is None:
        return None
    if not _SERVICE_ID_RE.fullmatch(service_id):
        raise ValueError(f"invalid service_id: {service_id!r}")
    return service_id


def _validate_chunk_size(chunk_size: str) -> ChunkSize:
    if chunk_size == "hour":
        return "hour"
    if chunk_size == "day":
        return "day"
    raise ValueError(f"chunk_size must be 'hour' or 'day', got {chunk_size!r}")


def resolve_window(
    *,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
) -> ResolvedWindow:
    """Resolve and clamp a migration/audit window inside the 29-day TTL bound."""
    if days <= 0:
        raise ValueError("days must be positive")
    current = _now_utc(now)
    ttl_floor = floor_utc_hour(current - timedelta(days=MAX_BACKFILL_AGE_DAYS))
    effective_end = ceil_utc_hour(end) if end is not None else floor_utc_hour(current)
    requested_start = (
        floor_utc_hour(start) if start is not None else floor_utc_hour(effective_end - timedelta(days=days))
    )
    if effective_end <= requested_start:
        raise ValueError("window end must be after window start")
    if effective_end <= ttl_floor:
        raise ValueError(f"requested window ends before the {MAX_BACKFILL_AGE_DAYS}-day TTL bound ({iso_z(ttl_floor)})")
    if requested_start < ttl_floor:
        skipped = int((ttl_floor - requested_start).total_seconds() // 3600)
        return ResolvedWindow(
            window_start=ttl_floor, window_end=effective_end, ttl_clamped=True, skipped_ttl_hours=skipped
        )
    return ResolvedWindow(
        window_start=requested_start, window_end=effective_end, ttl_clamped=False, skipped_ttl_hours=0
    )


def iter_chunks(window_start: datetime, window_end: datetime, chunk_size: ChunkSize) -> list[tuple[datetime, datetime]]:
    """Split ``[window_start, window_end)`` into UTC hour or day-aligned chunks."""
    start = ensure_utc(window_start)
    end = ensure_utc(window_end)
    chunks: list[tuple[datetime, datetime]] = []
    cursor = start
    while cursor < end:
        if chunk_size == "hour":
            nxt = min(cursor + timedelta(hours=1), end)
        else:
            next_midnight = datetime(cursor.year, cursor.month, cursor.day, tzinfo=UTC) + timedelta(days=1)
            nxt = min(next_midnight, end)
        chunks.append((cursor, nxt))
        cursor = nxt
    return chunks


def _range_params(chunk_start: datetime, chunk_end: datetime, service_id: str | None) -> dict[str, Any]:
    params: dict[str, Any] = {"chunk_start": chunk_start, "chunk_end": chunk_end}
    if service_id is not None:
        params["service_id"] = service_id
    return params


def _where_clause(service_id: str | None) -> str:
    clauses = [
        "bucket_start >= {chunk_start:DateTime64(3, 'UTC')}",
        "bucket_start < {chunk_end:DateTime64(3, 'UTC')}",
    ]
    if service_id is not None:
        clauses.append("service_id = {service_id:String}")
    return " AND ".join(clauses)


def _require_uint(row: dict[str, Any], key: str) -> int:
    if key not in row or row[key] is None or isinstance(row[key], bool):
        raise ValueError(f"missing or invalid integer column {key!r} in ClickHouse response")
    raw = row[key]
    if isinstance(raw, int):
        val = raw
    elif isinstance(raw, str) and raw.isdigit():
        val = int(raw)
    else:
        raise ValueError(f"invalid unsigned integer value for {key!r}: {raw!r}")
    if val < 0:
        raise ValueError(f"negative unsigned integer value for {key!r}: {val}")
    return val


def _require_hour(row: dict[str, Any]) -> datetime:
    if "hour" not in row or row["hour"] is None:
        raise ValueError("missing 'hour' column in ClickHouse response")
    raw = row["hour"]
    if isinstance(raw, datetime):
        return floor_utc_hour(raw)
    parsed = parse_iso_utc(str(raw))
    if parsed is None:
        raise ValueError(f"invalid 'hour' value in ClickHouse response: {raw!r}")
    return floor_utc_hour(parsed)


def _inspect_chunk(
    client: _MigrationClient,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> tuple[int, int, int, int]:
    where = _where_clause(service_id)
    sql = (
        "SELECT "
        "count() AS source_rows, "
        "uniqExact(src.batch_id) AS source_batches, "
        "countIf(coalesce(existing.present, 0) = 1) AS skipped_existing_rows, "
        "uniqExactIf(src.batch_id, coalesce(existing.present, 0) = 1) AS skipped_existing_batches "
        "FROM ("
        f"SELECT batch_id FROM {SOURCE_TABLE} WHERE {where}"
        ") AS src "
        "LEFT ANY JOIN ("
        f"SELECT DISTINCT batch_id, toUInt8(1) AS present FROM {TARGET_TABLE} WHERE {where}"
        ") AS existing ON src.batch_id = existing.batch_id"
    )
    rows = client.execute(sql, _range_params(chunk_start, chunk_end, service_id))
    if len(rows) != 1:
        raise ValueError(f"expected 1 inspect row for chunk {iso_z(chunk_start)}, got {len(rows)}")
    row = rows[0]
    return (
        _require_uint(row, "source_rows"),
        _require_uint(row, "source_batches"),
        _require_uint(row, "skipped_existing_batches"),
        _require_uint(row, "skipped_existing_rows"),
    )


def _insert_chunk(
    client: _MigrationClient,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> None:
    where = _where_clause(service_id)
    sql = (
        f"INSERT INTO {TARGET_TABLE} ({_COLUMNS_SQL}) "
        f"SELECT {_COLUMNS_SQL} "
        f"FROM {SOURCE_TABLE} "
        f"WHERE {where} "
        "AND batch_id NOT IN ("
        f"SELECT DISTINCT batch_id FROM {TARGET_TABLE} WHERE {where}"
        ")"
    )
    client.execute(sql, _range_params(chunk_start, chunk_end, service_id))


def _fetch_bucket_stats(
    client: _MigrationClient,
    table: str,
    chunk_start: datetime,
    chunk_end: datetime,
    service_id: str | None,
) -> dict[tuple[str, datetime], BucketStats]:
    where = _where_clause(service_id)
    sql = (
        "SELECT "
        "service_id, "
        "toStartOfHour(bucket_start) AS hour, "
        "count() AS row_count, "
        "sum(requests) AS total_requests, "
        "sum(latency_count) AS total_latency_count, "
        f"{_ROW_HASH_SQL} AS row_hash_xor "
        f"FROM {table} "
        f"WHERE {where} "
        "GROUP BY service_id, hour"
    )
    rows = client.execute(sql, _range_params(chunk_start, chunk_end, service_id))
    buckets: dict[tuple[str, datetime], BucketStats] = {}
    for row in rows:
        if "service_id" not in row or row["service_id"] is None:
            raise ValueError("missing 'service_id' column in ClickHouse response")
        sid = str(row["service_id"])
        hour = _require_hour(row)
        key = (sid, hour)
        if key in buckets:
            raise ValueError(f"duplicate parity bucket returned for ({sid!r}, {iso_z(hour)}) from {table}")
        buckets[key] = BucketStats(
            service_id=sid,
            hour=hour,
            row_count=_require_uint(row, "row_count"),
            total_requests=_require_uint(row, "total_requests"),
            total_latency_count=_require_uint(row, "total_latency_count"),
            row_hash_xor=_require_uint(row, "row_hash_xor"),
        )
    return buckets


def _compare_bucket(src: BucketStats | None, dst: BucketStats | None) -> BucketMismatch | None:
    if src is not None and dst is None:
        return BucketMismatch(
            service_id=src.service_id,
            hour=src.hour,
            kind="missing_in_v2",
            diff_fields=("bucket_present",),
            source=src,
            v2=None,
        )
    if src is None and dst is not None:
        return BucketMismatch(
            service_id=dst.service_id,
            hour=dst.hour,
            kind="extra_in_v2",
            diff_fields=("bucket_present",),
            source=None,
            v2=dst,
        )
    if src is None or dst is None:
        raise RuntimeError("_compare_bucket called with missing source and destination buckets")
    diffs: list[str] = []
    if src.row_count != dst.row_count:
        diffs.append("row_count")
    if src.total_requests != dst.total_requests:
        diffs.append("total_requests")
    if src.total_latency_count != dst.total_latency_count:
        diffs.append("total_latency_count")
    if src.row_hash_xor != dst.row_hash_xor:
        diffs.append("row_hash_xor")
    if not diffs:
        return None
    return BucketMismatch(
        service_id=src.service_id,
        hour=src.hour,
        kind="value_mismatch",
        diff_fields=tuple(diffs),
        source=src,
        v2=dst,
    )


def verify_parity(
    client: _MigrationClient,
    *,
    service_id: str | None = None,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
    chunk_size: ChunkSize = "hour",
) -> ParityReport:
    """Compare ``performance_minute_dimensions`` and ``performance_minute_dimensions_v2`` per ``(service_id, hour)``."""
    sid = _validate_service_id(service_id)
    validated_chunk_size = _validate_chunk_size(chunk_size)
    window = resolve_window(days=days, start=start, end=end, now=now)

    mismatches: list[BucketMismatch] = []
    buckets_checked = 0
    source_rows = 0
    v2_rows = 0
    source_requests = 0
    v2_requests = 0
    source_latency_count = 0
    v2_latency_count = 0

    for chunk_start, chunk_end in iter_chunks(window.window_start, window.window_end, validated_chunk_size):
        src_buckets = _fetch_bucket_stats(client, SOURCE_TABLE, chunk_start, chunk_end, sid)
        dst_buckets = _fetch_bucket_stats(client, TARGET_TABLE, chunk_start, chunk_end, sid)
        for key in sorted(set(src_buckets) | set(dst_buckets)):
            buckets_checked += 1
            src = src_buckets.get(key)
            dst = dst_buckets.get(key)
            if src is not None:
                source_rows += src.row_count
                source_requests += src.total_requests
                source_latency_count += src.total_latency_count
            if dst is not None:
                v2_rows += dst.row_count
                v2_requests += dst.total_requests
                v2_latency_count += dst.total_latency_count
            mismatch = _compare_bucket(src, dst)
            if mismatch is not None:
                mismatches.append(mismatch)

    return ParityReport(
        window_start=window.window_start,
        window_end=window.window_end,
        service_id=sid,
        chunk_size=validated_chunk_size,
        ttl_clamped=window.ttl_clamped,
        skipped_ttl_hours=window.skipped_ttl_hours,
        buckets_checked=buckets_checked,
        source_rows=source_rows,
        v2_rows=v2_rows,
        source_requests=source_requests,
        v2_requests=v2_requests,
        source_latency_count=source_latency_count,
        v2_latency_count=v2_latency_count,
        mismatches=tuple(mismatches),
    )


def backfill_perf_dims_v2(
    client: _MigrationClient,
    *,
    service_id: str | None = None,
    days: int = MAX_BACKFILL_AGE_DAYS,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
    chunk_size: ChunkSize = "hour",
    apply: bool = False,
    verify: bool = True,
) -> MigrationReport:
    """Inspect (dry-run by default) or backfill missing ``batch_id``s into ``performance_minute_dimensions_v2``."""
    sid = _validate_service_id(service_id)
    validated_chunk_size = _validate_chunk_size(chunk_size)
    window = resolve_window(days=days, start=start, end=end, now=now)

    chunk_reports: list[ChunkReport] = []
    for chunk_start, chunk_end in iter_chunks(window.window_start, window.window_end, validated_chunk_size):
        source_rows, source_batches, skipped_batches, skipped_rows = _inspect_chunk(client, chunk_start, chunk_end, sid)
        candidate_batches = max(0, source_batches - skipped_batches)
        candidate_rows = max(0, source_rows - skipped_rows)
        applied = False
        if apply and candidate_rows > 0:
            _insert_chunk(client, chunk_start, chunk_end, sid)
            applied = True
        chunk_reports.append(
            ChunkReport(
                chunk_start=chunk_start,
                chunk_end=chunk_end,
                source_rows=source_rows,
                source_batches=source_batches,
                skipped_existing_batches=skipped_batches,
                skipped_existing_rows=skipped_rows,
                candidate_batches=candidate_batches,
                candidate_rows=candidate_rows,
                applied=applied,
            )
        )

    parity: ParityReport | None = None
    if apply and verify:
        parity = verify_parity(
            client,
            service_id=sid,
            start=window.window_start,
            end=window.window_end,
            now=now or window.window_end,
            chunk_size=validated_chunk_size,
        )

    return MigrationReport(
        mode="apply" if apply else "dry-run",
        window_start=window.window_start,
        window_end=window.window_end,
        service_id=sid,
        chunk_size=validated_chunk_size,
        ttl_clamped=window.ttl_clamped,
        skipped_ttl_hours=window.skipped_ttl_hours,
        chunks=tuple(chunk_reports),
        parity=parity,
    )


def _parse_utc_arg(value: str) -> datetime:
    parsed = parse_iso_utc(value)
    if parsed is None:
        raise argparse.ArgumentTypeError(f"invalid ISO-8601 UTC timestamp: {value!r}")
    return parsed


def _format_report(report: MigrationReport, *, as_json: bool) -> str:
    if as_json:
        return json.dumps(report.to_dict(), sort_keys=True) + "\n"
    svc = report.service_id or "*"
    ttl_note = f" ttl_clamped=true skipped_ttl_hours={report.skipped_ttl_hours}" if report.ttl_clamped else ""
    lines: list[str] = []
    if report.mode != "verify":
        source_rows = sum(c.source_rows for c in report.chunks)
        skipped_batches = sum(c.skipped_existing_batches for c in report.chunks)
        skipped_rows = sum(c.skipped_existing_rows for c in report.chunks)
        candidate_batches = sum(c.candidate_batches for c in report.chunks)
        candidate_rows = sum(c.candidate_rows for c in report.chunks)
        applied_chunks = sum(1 for c in report.chunks if c.applied)
        lines.append(
            f"perf_dims_v2_migration ({report.mode}) service={svc} "
            f"window={iso_z(report.window_start)}..{iso_z(report.window_end)} "
            f"chunk_size={report.chunk_size} chunks={len(report.chunks)} applied_chunks={applied_chunks} "
            f"source_rows={source_rows} skipped_batches={skipped_batches} skipped_rows={skipped_rows} "
            f"candidate_batches={candidate_batches} candidate_rows={candidate_rows}{ttl_note}"
        )
    if report.parity is not None:
        p = report.parity
        lines.append(
            f"perf_dims_v2_parity service={svc} "
            f"window={iso_z(p.window_start)}..{iso_z(p.window_end)} "
            f"buckets_checked={p.buckets_checked} source_rows={p.source_rows} v2_rows={p.v2_rows} "
            f"source_requests={p.source_requests} v2_requests={p.v2_requests} "
            f"source_latency_count={p.source_latency_count} v2_latency_count={p.v2_latency_count} "
            f"mismatches={len(p.mismatches)} ok={str(p.ok).lower()}{ttl_note if report.mode == 'verify' else ''}"
        )
        for mismatch in p.mismatches:
            lines.append(json.dumps(mismatch.to_dict(), sort_keys=True))
    return "\n".join(lines) + "\n"


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill and verify parity for performance_minute_dimensions_v2.")
    parser.add_argument("--service-id", default=None, help="Optional single service_id to scope backfill/parity.")
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_AGE_DAYS)
    parser.add_argument("--start", type=_parse_utc_arg, default=None, help="Window start (ISO-8601 UTC).")
    parser.add_argument("--end", type=_parse_utc_arg, default=None, help="Window end (ISO-8601 UTC, exclusive).")
    parser.add_argument("--chunk-size", choices=("hour", "day"), default="hour")
    parser.add_argument("--json", action="store_true", help="Emit JSON report output.")
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run", action="store_true", help="Inspect candidate chunks without writing (default)."
    )
    mode_group.add_argument("--apply", action="store_true", help="Insert missing batch_ids and verify parity.")
    mode_group.add_argument("--verify", action="store_true", help="Run per-(service_id, hour) parity audit only.")
    args = parser.parse_args(argv)

    _validate_service_id(args.service_id)
    now = _now_utc(None)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1

    if args.verify:
        parity = verify_parity(
            client,
            service_id=args.service_id,
            days=args.days,
            start=args.start,
            end=args.end,
            now=now,
            chunk_size=args.chunk_size,
        )
        report = MigrationReport(
            mode="verify",
            window_start=parity.window_start,
            window_end=parity.window_end,
            service_id=parity.service_id,
            chunk_size=parity.chunk_size,
            ttl_clamped=parity.ttl_clamped,
            skipped_ttl_hours=parity.skipped_ttl_hours,
            chunks=(),
            parity=parity,
        )
    else:
        report = backfill_perf_dims_v2(
            client,
            service_id=args.service_id,
            days=args.days,
            start=args.start,
            end=args.end,
            now=now,
            chunk_size=args.chunk_size,
            apply=args.apply,
        )

    sys.stdout.write(_format_report(report, as_json=args.json))
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
