"""Compacted batch-free settled 30-minute session gap buckets (``session_gap_buckets_settled_v1``).

Each closed 30-minute bucket is compacted once from fenced ``session_gap_buckets`` rows under a
monotonic ``generation`` and published atomically via ``session_gap_buckets_settled_v1_marker``.
Any late ``session_gap_buckets`` publish or batch delete marks the bucket in
``session_gap_buckets_settled_v1_dirty`` before mutating visibility, so readers immediately route
dirty or uncompacted buckets back to ``session_gap_buckets``.

Dry run by default:

    uv run python -m backend.high_scale.session_settled_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.session_settled_rollup --service-id SID --apply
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

from backend.core.clickhouse.constants import (
    SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_TABLE,
    _validate_join_algorithm,
    request_aggregates_read_table,
)
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import visible_publication_fence_sql, visible_rollup_publication_fence_sql
from backend.high_scale.hourly_rollup import _rollup_query_settings

logger = logging.getLogger(__name__)

SESSION_SETTLED_TABLE = SESSION_GAP_BUCKETS_SETTLED_TABLE
SESSION_SETTLED_MARKER_TABLE = SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE
SESSION_SETTLED_DIRTY_TABLE = SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE
SESSION_GAP_BUCKET_JOINS_TABLE = "session_gap_bucket_joins_v1"
SESSION_SETTLED_JOINS_TABLE = SESSION_GAP_BUCKET_JOINS_TABLE
SESSION_SETTLED_MARKER_COLUMNS = (
    "service_id",
    "gap_bucket",
    "generation",
    "source_rows",
    "source_requests",
    "batch_checksum",
    "source_digest",
    "built_at",
    "source_w_requests",
)
SESSION_SETTLED_DIRTY_COLUMNS = ("service_id", "gap_bucket", "dirty_at")
SESSION_SETTLED_JOINS_COLUMNS = (
    "service_id",
    "gap_bucket",
    "cur_gen",
    "prev_gen",
    "bucket_rows",
    "prev_continued_sessions",
    "built_at",
)

_GAP_BUCKET_SECONDS = 1800
_CANDIDATE_CHUNK_SIZE = 48
_ROLLUP_DOMAIN = "session_gap_buckets"
MAX_REBUILD_AGE_DAYS = 29
MAX_BACKFILL_DAYS = 30
DEFAULT_SETTLE_GRACE_SECONDS = 300
DEFAULT_SKIP_RECENT_BUCKETS = 4
DEFAULT_MAX_JOIN_REPAIRS = 8
# Keep superseded generations briefly so a slower reader with a pinned marker cannot lose its slice.
_STALE_GEN_GRACE_MS = 600_000
_UINT64_MASK = (1 << 64) - 1
_DIGEST_PREFIX_V1 = "sha256:"
_DIGEST_PREFIX_V2 = "sha256-v2:"
_CURRENT_DIGEST_VERSION = 2
_SERVICE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_DEFAULT_JOIN_ALGORITHM = "full_sorting_merge"
# Settled buckets are sorted by (service_id, gap_bucket, generation, has_ip, client_ip, ja4),
# so full_sorting_merge streams the adjacent-bucket join in order with flat memory.
_ROLLUP_QUERY_SETTINGS: dict[str, str] = {
    **_rollup_query_settings(),
    "join_algorithm": _validate_join_algorithm(_DEFAULT_JOIN_ALGORITHM),
}


class _SettledSessionClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> object: ...


def _now_utc(now: datetime | None) -> datetime:
    return (now or datetime.now(UTC)).astimezone(UTC)


def _now_ms(now: datetime) -> int:
    return max(1, int(now.timestamp() * 1000))


def _bucket_utc(dt: datetime) -> datetime:
    utc = dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    epoch_s = int(utc.timestamp())
    return datetime.fromtimestamp(epoch_s - (epoch_s % _GAP_BUCKET_SECONDS), tz=UTC)


def _parse_bucket_utc(raw: Any) -> datetime:
    dt = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    return _bucket_utc(dt)


def _within_source_ttl(bucket_start: datetime, now: datetime) -> bool:
    return bucket_start >= _bucket_utc(now - timedelta(days=MAX_REBUILD_AGE_DAYS))


def _bucket_settled(
    bucket_start: datetime,
    now: datetime,
    settle_grace_seconds: int,
    skip_recent_buckets: int = DEFAULT_SKIP_RECENT_BUCKETS,
) -> bool:
    if bucket_start > _bucket_utc(now) - timedelta(seconds=skip_recent_buckets * _GAP_BUCKET_SECONDS):
        return False
    return bucket_start + timedelta(seconds=_GAP_BUCKET_SECONDS) <= now - timedelta(
        seconds=max(0, settle_grace_seconds)
    )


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
    if settings is _ROLLUP_QUERY_SETTINGS:
        resolved = {
            **_rollup_query_settings(),
            "join_algorithm": _validate_join_algorithm(settings["join_algorithm"]),
        }
    else:
        resolved = dict(settings)
    if "settings" in inspect.signature(client.execute).parameters:
        return client.execute(sql, params, settings=resolved)
    return client.execute(sql, params)


@dataclass(frozen=True)
class SessionBucketDigest:
    source_rows: int
    distinct_keys: int
    source_requests: int
    batch_checksum: int
    batch_count: int
    batch_xor: int
    min_ms: int = 0
    max_ms: int = 0
    source_w_requests: float = 0.0
    digest_version: int = _CURRENT_DIGEST_VERSION

    @property
    def digest(self) -> str:
        payload = (
            f"{self.source_rows}:{self.distinct_keys}:{self.source_requests}:"
            f"{self.batch_checksum}:{self.batch_count}:{self.batch_xor}:{self.min_ms}:{self.max_ms}"
        )
        if self.source_w_requests > 0:
            payload = f"{payload}:{self.source_w_requests:.6f}"
        prefix = _DIGEST_PREFIX_V1 if self.digest_version == 1 else _DIGEST_PREFIX_V2
        return f"{prefix}{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class _SessionBucketBatchState:
    source_requests: int
    raw_w_requests: float
    resolved_w_requests: float
    batch_checksum: int
    batch_count: int
    min_ms: int
    max_ms: int


@dataclass(frozen=True)
class SettledSessionBucketMarker:
    generation: int
    source_rows: int
    source_requests: int
    batch_checksum: int
    source_digest: str
    built_at: int
    source_w_requests: float = 0.0


@dataclass(frozen=True)
class SettledSessionBucketJoin:
    bucket: int
    cur_gen: int
    prev_gen: int
    bucket_rows: int
    prev_continued_sessions: int
    built_at: int


@dataclass(frozen=True)
class CompactSessionBucketResult:
    bucket: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    source_requests: int = 0
    batch_checksum: int = 0
    source_w_requests: float = 0.0


@dataclass
class SettledSessionBackfillReport:
    service_id: str
    applied: bool
    settled: list[datetime] = field(default_factory=list)
    compacted: list[datetime] = field(default_factory=list)
    joins_repaired: list[datetime] = field(default_factory=list)
    stale: list[datetime] = field(default_factory=list)
    dirty: list[datetime] = field(default_factory=list)
    open_or_unpublished: list[datetime] = field(default_factory=list)
    incomplete: list[datetime] = field(default_factory=list)
    aborted: list[datetime] = field(default_factory=list)
    skipped_ttl: list[datetime] = field(default_factory=list)


def mark_session_buckets_dirty(
    client: _SettledSessionClient,
    service_id: str,
    buckets: Iterable[datetime],
    *,
    now: datetime | None = None,
) -> list[datetime]:
    """Mark affected 30-minute buckets inside the source TTL window dirty before mutating visibility."""
    current = _now_utc(now)
    eligible = sorted({_bucket_utc(b) for b in buckets if _within_source_ttl(_bucket_utc(b), current)})
    if not eligible:
        return []
    dirty_at = _now_ms(current)
    rows = [(service_id, bucket, dirty_at) for bucket in eligible]
    try:
        client.insert_rows(SESSION_SETTLED_DIRTY_TABLE, list(SESSION_SETTLED_DIRTY_COLUMNS), rows)
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled session rollup dirty table unavailable for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            return []
        raise
    return eligible


def mark_session_batch_buckets_dirty(
    client: _SettledSessionClient,
    source_table: str,
    batch_id: str,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Find 30-minute buckets a ``session_gap_buckets`` batch touches and mark them dirty before deletion."""
    if source_table != SESSION_GAP_BUCKETS_TABLE:
        return []
    try:
        rows = (
            client.execute(
                "SELECT DISTINCT service_id, gap_bucket "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                "WHERE batch_id={batch_id:UUID}",
                {"batch_id": batch_id},
            )
            or []
        )
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "session rollup table unavailable when marking batch %s dirty during rolling deploy: %s",
                batch_id,
                exc,
            )
            return []
        raise
    by_service: dict[str, list[datetime]] = {}
    for row in rows:
        sid = str(row.get("service_id") or "")
        raw_bucket = row.get("gap_bucket")
        if not sid or raw_bucket is None:
            continue
        by_service.setdefault(sid, []).append(_parse_bucket_utc(raw_bucket))
    marked: list[tuple[str, datetime]] = []
    current = _now_utc(now)
    for sid, svc_buckets in sorted(by_service.items()):
        for bucket in mark_session_buckets_dirty(client, sid, svc_buckets, now=current):
            marked.append((sid, bucket))
    return marked


def get_settled_session_marker(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
) -> SettledSessionBucketMarker | None:
    b_start = _bucket_utc(bucket_start)
    rows = (
        client.execute(
            "SELECT max(generation) AS latest_generation, "
            "argMax(source_rows, generation) AS source_rows, "
            "argMax(source_requests, generation) AS source_requests, "
            "argMax(source_w_requests, generation) AS source_w_requests, "
            "argMax(batch_checksum, generation) AS batch_checksum, "
            "argMax(source_digest, generation) AS source_digest, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {SESSION_SETTLED_MARKER_TABLE} "
            "WHERE service_id={service_id:String} AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "HAVING count() > 0",
            {"service_id": service_id, "b_start": b_start},
        )
        or []
    )
    if not rows:
        return None
    row = rows[0]
    generation = int(row.get("latest_generation") or 0)
    if generation <= 0:
        return None
    return SettledSessionBucketMarker(
        generation=generation,
        source_rows=int(row.get("source_rows") or 0),
        source_requests=int(row.get("source_requests") or 0),
        batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
        source_digest=str(row.get("source_digest") or ""),
        built_at=int(row.get("built_at") or 0),
        source_w_requests=float(row.get("source_w_requests") or 0.0),
    )


def get_session_bucket_dirty_at(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
) -> int:
    b_start = _bucket_utc(bucket_start)
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {SESSION_SETTLED_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "b_start": b_start},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def _digest_version_for_marker(
    marker: SettledSessionBucketMarker | None,
    dirty_at: int,
    *,
    force: bool = False,
) -> int:
    # Keep verifying clean v1 markers with the legacy hash expression so upgrades do not falsely report stale buckets.
    if (
        not force
        and marker is not None
        and dirty_at < marker.built_at
        and marker.source_digest.startswith(_DIGEST_PREFIX_V1)
    ):
        return 1
    return _CURRENT_DIGEST_VERSION


def _batch_state_matches_digest(state: _SessionBucketBatchState, digest: SessionBucketDigest) -> bool:
    expected_w = digest.source_w_requests
    actual_w = state.resolved_w_requests if state.raw_w_requests > 0 else 0.0
    w_tol = max(1e-6, 1e-9 * abs(expected_w))
    return (
        state.source_requests == digest.source_requests
        and state.batch_checksum == digest.batch_checksum
        and state.batch_count == digest.batch_count
        and state.min_ms == digest.min_ms
        and state.max_ms == digest.max_ms
        and ((expected_w == 0.0 and actual_w == 0.0) or abs(actual_w - expected_w) <= w_tol)
    )


def _compute_session_bucket_batch_state(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
) -> _SessionBucketBatchState:
    b_start = _bucket_utc(bucket_start)
    fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    # Group by batch_id so background AggregatingMergeTree merges cannot shift batch-level counts or sums.
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT "
            "toUInt64(sum(batch_reqs)) AS source_requests, "
            "toFloat64(sum(batch_raw_w_reqs)) AS raw_w_requests, "
            "toFloat64(sum(batch_resolved_w_reqs)) AS resolved_w_requests, "
            "sum(cityHash64(batch_id) * batch_reqs) AS batch_checksum, "
            "count() AS batch_count, "
            "if(count() > 0, min(batch_min_ms), toInt64(0)) AS min_ms, "
            "if(count() > 0, max(batch_max_ms), toInt64(0)) AS max_ms "
            "FROM ("
            "SELECT batch_id, "
            "toUInt64(sum(b_reqs)) AS batch_reqs, "
            "toFloat64(sum(w_b_reqs)) AS batch_raw_w_reqs, "
            "if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_resolved_w_reqs, "
            "min(b_min_ms) AS batch_min_ms, "
            "max(b_max_ms) AS batch_max_ms "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "AND publication_state='visible' "
            f"AND {fence} "
            "GROUP BY batch_id"
            ")",
            {"service_id": service_id, "b_start": b_start},
            _rollup_query_settings(),
        )
        or []
    )
    row = rows[0] if rows else {}
    return _SessionBucketBatchState(
        source_requests=int(row.get("source_requests") or 0),
        raw_w_requests=float(row.get("raw_w_requests") or 0.0),
        resolved_w_requests=float(row.get("resolved_w_requests") or 0.0),
        batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
        batch_count=int(row.get("batch_count") or 0),
        min_ms=int(row.get("min_ms") or 0),
        max_ms=int(row.get("max_ms") or 0),
    )


def compute_session_bucket_digest(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    *,
    digest_version: int = _CURRENT_DIGEST_VERSION,
) -> SessionBucketDigest:
    if digest_version not in (1, 2):
        raise ValueError(f"unsupported digest_version: {digest_version!r}")
    b_start = _bucket_utc(bucket_start)
    fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    xor_expr = (
        "sipHash64("
        "toString(batch_id), toString(has_ip), IPv6NumToString(client_ip), ja4, "
        "toString(k_min), toString(k_max), toString(k_reqs)"
        ")"
        if digest_version == 1
        else "sipHash64(batch_id, has_ip, client_ip, ja4, k_min, k_max, k_reqs)"
    )
    # Group in sorting-key order so optimize_aggregation_in_order streams without spilling while staying merge-invariant.
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT "
            "count() AS source_rows, "
            "uniqExact(has_ip, client_ip, ja4) AS distinct_keys, "
            "toUInt64(sum(k_reqs)) AS source_requests, "
            "toFloat64(sum(k_raw_w_reqs)) AS raw_w_requests, "
            "toFloat64(sum(k_w_reqs)) AS resolved_w_requests, "
            "sum(cityHash64(batch_id) * k_reqs) AS batch_checksum, "
            "uniqExact(batch_id) AS batch_count, "
            f"groupBitXor({xor_expr}) AS batch_xor, "
            "if(count() > 0, min(k_min), toInt64(0)) AS min_ms, "
            "if(count() > 0, max(k_max), toInt64(0)) AS max_ms "
            "FROM ("
            "SELECT batch_id, has_ip, client_ip, ja4, "
            "min(b_min_ms) AS k_min, max(b_max_ms) AS k_max, toUInt64(sum(b_reqs)) AS k_reqs, "
            "toFloat64(sum(w_b_reqs)) AS k_raw_w_reqs, "
            "if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS k_w_reqs "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "AND publication_state='visible' "
            f"AND {fence} "
            "GROUP BY has_ip, client_ip, ja4, batch_id"
            ")",
            {"service_id": service_id, "b_start": b_start},
            {
                **_rollup_query_settings(),
                "max_bytes_before_external_group_by": os.getenv(
                    "CLICKHOUSE_ROLLUP_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", "1073741824"
                ),
                "optimize_aggregation_in_order": "1",
            },
        )
        or []
    )
    row = rows[0] if rows else {}
    raw_w = float(row.get("raw_w_requests") or 0.0)
    resolved_w = float(row.get("resolved_w_requests") or 0.0)
    return SessionBucketDigest(
        source_rows=int(row.get("source_rows") or 0),
        distinct_keys=int(row.get("distinct_keys") or 0),
        source_requests=int(row.get("source_requests") or 0),
        batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(str(row.get("batch_xor") or 0)) & _UINT64_MASK,
        min_ms=int(row.get("min_ms") or 0),
        max_ms=int(row.get("max_ms") or 0),
        source_w_requests=resolved_w if raw_w > 0 else 0.0,
        digest_version=digest_version,
    )


def has_unpublished_batch_in_bucket(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    *,
    retired_batch_uuids: frozenset[str] | None = None,
) -> bool:
    from backend.high_scale.hourly_rollup import _has_active_unpublished_batch, _load_retired_batch_uuids

    b_start = _bucket_utc(bucket_start)
    fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    retired = (
        retired_batch_uuids
        if retired_batch_uuids is not None
        else _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=b_start)
    )
    return _has_active_unpublished_batch(
        client,
        table=SESSION_GAP_BUCKETS_TABLE,
        where_sql=(
            "service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            f"AND NOT (publication_state='visible' AND {fence})"
        ),
        params={"service_id": service_id, "b_start": b_start},
        retired_batch_uuids=retired,
        settings=_ROLLUP_QUERY_SETTINGS,
    )


def bucket_coverage_matches_agg(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
) -> bool:
    b_start = _bucket_utc(bucket_start)
    b_end = b_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
    sess_fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    agg_table = request_aggregates_read_table()
    agg_fence = visible_publication_fence_sql("request_aggregate")
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT "
            "toUInt64(ifNull(("
            f"SELECT sum(b_reqs) FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            f"AND publication_state='visible' AND {sess_fence}"
            "), 0)) AS sess_reqs, "
            "toUInt64(ifNull(("
            f"SELECT sum(request_count) FROM {agg_table} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {b_start:DateTime64(3)} "
            "AND bucket_start < {b_end:DateTime64(3)} "
            f"AND dimension = 'status' AND {agg_fence}"
            "), 0)) AS agg_reqs",
            {"service_id": service_id, "b_start": b_start, "b_end": b_end},
            _ROLLUP_QUERY_SETTINGS,
        )
        or []
    )
    row = rows[0] if rows else {}
    sess_reqs = int(row.get("sess_reqs") or 0)
    agg_reqs = int(row.get("agg_reqs") or 0)
    return (sess_reqs == 0 and agg_reqs == 0) or (sess_reqs > 0 and agg_reqs > 0 and sess_reqs >= agg_reqs)


def _get_clean_settled_marker(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
) -> SettledSessionBucketMarker | None:
    marker = get_settled_session_marker(client, service_id, bucket_start)
    if marker is None:
        return None
    if get_session_bucket_dirty_at(client, service_id, bucket_start) >= marker.built_at:
        return None
    return marker


def _count_settled_bucket_rows(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    generation: int,
) -> int:
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT count() AS bucket_rows FROM {SESSION_SETTLED_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "AND generation={generation:UInt64}",
            {"service_id": service_id, "b_start": _bucket_utc(bucket_start), "generation": generation},
            _ROLLUP_QUERY_SETTINGS,
        )
        or []
    )
    return int(rows[0].get("bucket_rows") or 0) if rows else 0


def _compute_prev_continued_sessions(
    client: _SettledSessionClient,
    service_id: str,
    prev_bucket: datetime,
    prev_gen: int,
    cur_bucket: datetime,
    cur_gen: int,
) -> int:
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT count() AS cont "
            "FROM ("
            "SELECT has_ip, client_ip, ja4, b_max_ms "
            f"FROM {SESSION_SETTLED_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({prev_b:DateTime64(3, 'UTC')}) "
            "AND generation={prev_gen:UInt64}"
            ") AS prev "
            "INNER JOIN ("
            "SELECT has_ip, client_ip, ja4, b_min_ms "
            f"FROM {SESSION_SETTLED_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({cur_b:DateTime64(3, 'UTC')}) "
            "AND generation={cur_gen:UInt64}"
            ") AS cur "
            "ON prev.has_ip = cur.has_ip AND prev.client_ip = cur.client_ip AND prev.ja4 = cur.ja4 "
            "WHERE intDiv(cur.b_min_ms, 1000) - intDiv(prev.b_max_ms, 1000) <= 1800",
            {
                "service_id": service_id,
                "prev_b": _bucket_utc(prev_bucket),
                "prev_gen": prev_gen,
                "cur_b": _bucket_utc(cur_bucket),
                "cur_gen": cur_gen,
            },
            _ROLLUP_QUERY_SETTINGS,
        )
        or []
    )
    return int(rows[0].get("cont") or 0) if rows else 0


def _write_bucket_join_row(
    client: _SettledSessionClient,
    service_id: str,
    cur_bucket: datetime,
    cur_gen: int,
    prev_gen: int,
    bucket_rows: int,
    prev_continued_sessions: int,
    built_at: int,
) -> None:
    client.insert_rows(
        SESSION_SETTLED_JOINS_TABLE,
        list(SESSION_SETTLED_JOINS_COLUMNS),
        [
            (
                service_id,
                _bucket_utc(cur_bucket),
                cur_gen,
                prev_gen,
                bucket_rows,
                prev_continued_sessions,
                built_at,
            )
        ],
    )


def _publish_bucket_joins_after_compact(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    generation: int,
    source_rows: int,
    bucket_rows: int,
    *,
    built_at: int,
) -> None:
    first_error: Exception | None = None
    try:
        prev_b = bucket_start - timedelta(seconds=_GAP_BUCKET_SECONDS)
        prev_marker = _get_clean_settled_marker(client, service_id, prev_b)
        if prev_marker is not None:
            prev_cont = (
                0
                if (source_rows == 0 or prev_marker.source_rows == 0)
                else _compute_prev_continued_sessions(
                    client, service_id, prev_b, prev_marker.generation, bucket_start, generation
                )
            )
            _write_bucket_join_row(
                client, service_id, bucket_start, generation, prev_marker.generation, bucket_rows, prev_cont, built_at
            )
        else:
            _write_bucket_join_row(client, service_id, bucket_start, generation, 0, bucket_rows, 0, built_at)
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled session join table unavailable for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            return
        first_error = exc

    try:
        next_b = bucket_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
        next_marker = _get_clean_settled_marker(client, service_id, next_b)
        if next_marker is not None:
            built_dt = datetime.fromtimestamp(built_at // 1000, tz=UTC) + timedelta(milliseconds=built_at % 1000)
            ensure_settled_session_bucket_join(client, service_id, next_b, next_marker, now=built_dt)
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled session join table unavailable for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            if first_error is not None:
                raise first_error from None
            return
        if first_error is None:
            first_error = exc
    if first_error is not None:
        raise first_error


def ensure_settled_session_bucket_join(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    marker: SettledSessionBucketMarker,
    *,
    now: datetime | None = None,
) -> bool:
    """Populate missing ``session_gap_bucket_joins_v1`` metadata for an already-clean settled bucket."""
    b_start = _bucket_utc(bucket_start)
    try:
        existing_rows = (
            client.execute(
                "SELECT cur_gen, prev_gen, max(bucket_rows) AS bucket_rows, max(built_at) AS built_at "
                f"FROM {SESSION_SETTLED_JOINS_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
                "AND cur_gen={cur_gen:UInt64} "
                "GROUP BY cur_gen, prev_gen",
                {"service_id": service_id, "b_start": b_start, "cur_gen": marker.generation},
            )
            or []
        )
    except Exception as exc:
        if _is_missing_table_error(exc):
            return False
        raise
    existing_prev_gens = {int(r.get("prev_gen") or 0) for r in existing_rows}
    prev_b = b_start - timedelta(seconds=_GAP_BUCKET_SECONDS)
    prev_marker = _get_clean_settled_marker(client, service_id, prev_b)
    if prev_marker is None and existing_rows:
        return False
    target_prev_gen = prev_marker.generation if prev_marker is not None else 0
    if target_prev_gen in existing_prev_gens:
        return False
    built_at = max(_now_ms(_now_utc(now)), *(int(r.get("built_at") or 0) + 1 for r in existing_rows), 1)
    if marker.source_rows == 0:
        bucket_rows = 0
        prev_cont = 0
    else:
        bucket_rows = (
            max(int(r.get("bucket_rows") or 0) for r in existing_rows)
            if existing_rows
            else _count_settled_bucket_rows(client, service_id, b_start, marker.generation)
        )
        prev_cont = (
            0
            if (prev_marker is None or prev_marker.source_rows == 0)
            else _compute_prev_continued_sessions(
                client, service_id, prev_b, prev_marker.generation, b_start, marker.generation
            )
        )
    try:
        _write_bucket_join_row(
            client, service_id, b_start, marker.generation, target_prev_gen, bucket_rows, prev_cont, built_at
        )
    except Exception as exc:
        if _is_missing_table_error(exc):
            logger.warning(
                "settled session join table unavailable for %s during rolling deploy: %s",
                service_id,
                exc,
            )
            return False
        raise
    return True


def backfill_missing_settled_session_joins(
    client: _SettledSessionClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    skip_recent_buckets: int = DEFAULT_SKIP_RECENT_BUCKETS,
    max_repairs: int | None = DEFAULT_MAX_JOIN_REPAIRS,
    now: datetime | None = None,
    skip_buckets: frozenset[datetime] = frozenset(),
) -> tuple[list[datetime], list[datetime]]:
    """Backfill missing or stale ``session_gap_bucket_joins_v1`` edges for clean settled buckets, newest first."""
    if max_repairs is not None and max_repairs < 0:
        raise ValueError("max_repairs must be >= 0")
    if max_repairs == 0:
        return [], []
    current = _now_utc(now)
    bucket_now = _bucket_utc(current)
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    total_buckets = max(0, clamped_days * 48 - skip_recent_buckets)
    if total_buckets <= 0:
        return [], []
    newest_bucket = bucket_now - timedelta(seconds=skip_recent_buckets * _GAP_BUCKET_SECONDS)
    oldest_bucket = newest_bucket - timedelta(seconds=(total_buckets - 1) * _GAP_BUCKET_SECONDS)
    end = newest_bucket + timedelta(seconds=_GAP_BUCKET_SECONDS)
    settled_map = read_settled_session_buckets(
        client,
        service_id,
        oldest_bucket - timedelta(seconds=_GAP_BUCKET_SECONDS),
        end,
    )
    if not settled_map:
        return [], []
    joins_map = read_settled_session_bucket_joins(client, service_id, oldest_bucket, end)
    if joins_map is None:
        return [], []
    rows_known = {(b, g) for (b, g, _pg) in joins_map}
    skip_epochs = {int(_bucket_utc(b).timestamp()) for b in skip_buckets}
    start_s = int(oldest_bucket.timestamp())
    end_s = int(end.timestamp())
    repaired: list[datetime] = []
    aborted: list[datetime] = []
    attempts = 0
    for b in sorted(settled_map, reverse=True):
        if not (start_s <= b < end_s):
            continue
        if max_repairs is not None and attempts >= max_repairs:
            break
        prev_b = b - _GAP_BUCKET_SECONDS
        if b in skip_epochs or prev_b in skip_epochs:
            continue
        marker = settled_map[b]
        prev_marker = settled_map.get(prev_b)
        needs_repair = (
            (b, marker.generation, prev_marker.generation) not in joins_map
            if prev_marker is not None
            else (b, marker.generation) not in rows_known
        )
        if not needs_repair:
            continue
        bucket_dt = datetime.fromtimestamp(b, tz=UTC)
        try:
            if ensure_settled_session_bucket_join(client, service_id, bucket_dt, marker, now=current):
                attempts += 1
                repaired.append(bucket_dt)
        except Exception as exc:
            attempts += 1
            logger.warning("settled session join repair %s failed for %s: %s", bucket_dt.isoformat(), service_id, exc)
            aborted.append(bucket_dt)
    return repaired, aborted


def read_settled_session_bucket_joins(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
) -> dict[tuple[int, int, int], SettledSessionBucketJoin] | None:
    """Read precomputed bucket row and adjacent-continuation metadata; return ``None`` if unavailable."""
    if start >= end:
        return {}
    try:
        rows = (
            client.execute(
                "/* sessions:bucket_joins */ SELECT "
                "toUInt32(toUnixTimestamp(gap_bucket)) AS bucket, "
                "cur_gen, prev_gen, bucket_rows, prev_continued_sessions, built_at "
                f"FROM {SESSION_SETTLED_JOINS_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND gap_bucket >= {start:DateTime64(3)} "
                "AND gap_bucket < {end:DateTime64(3)}",
                {"service_id": service_id, "start": start, "end": end},
            )
            or []
        )
    except Exception as exc:
        logger.debug("settled session bucket joins unavailable for %s: %s", service_id, exc)
        return None
    out: dict[tuple[int, int, int], SettledSessionBucketJoin] = {}
    for row in rows:
        bucket = int(str(row["bucket"]))
        cur_gen = int(row.get("cur_gen") or 0)
        prev_gen = int(row.get("prev_gen") or 0)
        built_at = int(row.get("built_at") or 0)
        key = (bucket, cur_gen, prev_gen)
        prev = out.get(key)
        if prev is not None and prev.built_at >= built_at:
            continue
        out[key] = SettledSessionBucketJoin(
            bucket=bucket,
            cur_gen=cur_gen,
            prev_gen=prev_gen,
            bucket_rows=int(row.get("bucket_rows") or 0),
            prev_continued_sessions=int(row.get("prev_continued_sessions") or 0),
            built_at=built_at,
        )
    return out


def _cleanup_stale_generations(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    new_generation: int,
) -> None:
    cutoff = new_generation - _STALE_GEN_GRACE_MS
    if cutoff <= 0:
        return
    client.execute(
        f"ALTER TABLE {SESSION_SETTLED_TABLE} DELETE "
        "WHERE service_id={service_id:String} "
        "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
        "AND generation < {cutoff:UInt64} "
        "SETTINGS mutations_sync=0",
        {"service_id": service_id, "b_start": bucket_start, "cutoff": cutoff},
    )


def _deduplication_token(service_id: str, bucket_start: datetime, source_digest: str, generation: int) -> str:
    payload = f"session-settled-v1:{service_id}:{bucket_start.isoformat()}:{source_digest}:{generation}"
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def compact_settled_session_bucket(
    client: _SettledSessionClient,
    service_id: str,
    bucket_start: datetime,
    *,
    now: datetime | None = None,
    skip_recent_buckets: int = DEFAULT_SKIP_RECENT_BUCKETS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    force: bool = False,
    retired_batch_uuids: frozenset[str] | None = None,
    ensure_joins: bool = True,
) -> CompactSessionBucketResult:
    """Compact one closed settled 30-minute bucket into ``session_gap_buckets_settled_v1``."""
    _validate_service_id(service_id)
    if skip_recent_buckets < 1:
        raise ValueError("skip_recent_buckets must leave the current bucket untouched")
    current = _now_utc(now)
    b_start = _bucket_utc(bucket_start)
    if not _within_source_ttl(b_start, current):
        return CompactSessionBucketResult(b_start, "skipped_ttl")
    if not _bucket_settled(b_start, current, settle_grace_seconds, skip_recent_buckets=skip_recent_buckets):
        return CompactSessionBucketResult(b_start, "open")
    if has_unpublished_batch_in_bucket(client, service_id, b_start, retired_batch_uuids=retired_batch_uuids):
        return CompactSessionBucketResult(b_start, "unpublished")
    if not bucket_coverage_matches_agg(client, service_id, b_start):
        return CompactSessionBucketResult(b_start, "incomplete")

    marker = get_settled_session_marker(client, service_id, b_start)
    initial_dirty_at = get_session_bucket_dirty_at(client, service_id, b_start)
    target_version = _digest_version_for_marker(marker, initial_dirty_at, force=force)
    before = compute_session_bucket_digest(client, service_id, b_start, digest_version=target_version)
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        if ensure_joins:
            first_error: Exception | None = None
            try:
                ensure_settled_session_bucket_join(client, service_id, b_start, marker, now=current)
            except Exception as exc:
                first_error = exc
            try:
                next_b = b_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
                next_marker = _get_clean_settled_marker(client, service_id, next_b)
                if next_marker is not None:
                    ensure_settled_session_bucket_join(client, service_id, next_b, next_marker, now=current)
            except Exception as exc:
                if first_error is None:
                    first_error = exc
            if first_error is not None:
                raise first_error
        return CompactSessionBucketResult(
            b_start,
            "clean",
            marker.generation,
            marker.source_rows,
            marker.source_requests,
            marker.batch_checksum,
            marker.source_w_requests,
        )

    current_gen = marker.generation if marker is not None else 0
    generation = max(current_gen + 1, _now_ms(current))
    built_at = max(generation, initial_dirty_at + 1)

    if before.source_rows > 0:
        fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
        # Resolve the per-batch w_b_reqs fallback before dropping batch_id so mixed pre-R9 and R9 batches add cleanly.
        insert_sql = (
            f"INSERT INTO {SESSION_SETTLED_TABLE} "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, generation, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
            "SELECT service_id, gap_bucket, has_ip, client_ip, ja4, "
            "{generation:UInt64} AS generation, "
            "toInt64(min(b_min_ms)) AS b_min_ms, "
            "toInt64(max(b_max_ms)) AS b_max_ms, "
            "toUInt64(sum(batch_reqs)) AS b_reqs, "
            "toFloat64(sum(batch_w_reqs)) AS w_b_reqs "
            "FROM ("
            "SELECT service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, "
            "min(b_min_ms) AS b_min_ms, "
            "max(b_max_ms) AS b_max_ms, "
            "toUInt64(sum(b_reqs)) AS batch_reqs, "
            "if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_w_reqs "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "AND publication_state='visible' "
            f"AND {fence} "
            "GROUP BY service_id, gap_bucket, has_ip, client_ip, ja4, batch_id"
            ") "
            "GROUP BY service_id, gap_bucket, has_ip, client_ip, ja4"
        )
        token = _deduplication_token(service_id, b_start, before.digest, generation)
        _execute_with_optional_settings(
            client,
            insert_sql,
            {"service_id": service_id, "b_start": b_start, "generation": generation},
            {"insert_deduplication_token": token, "max_execution_time": "120"},
        )
        verify_rows = (
            _execute_with_optional_settings(
                client,
                "SELECT count() AS settled_rows, "
                "toUInt64(sum(b_reqs)) AS settled_reqs, "
                "toFloat64(sum(w_b_reqs)) AS settled_w_reqs, "
                "if(count() > 0, min(b_min_ms), toInt64(0)) AS min_ms, "
                "if(count() > 0, max(b_max_ms), toInt64(0)) AS max_ms "
                f"FROM {SESSION_SETTLED_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "b_start": b_start, "generation": generation},
                _ROLLUP_QUERY_SETTINGS,
            )
            or []
        )
        vrow = verify_rows[0] if verify_rows else {}
        settled_w = float(vrow.get("settled_w_reqs") or 0.0)
        before_w = before.source_w_requests if before.source_w_requests > 0 else float(before.source_requests)
        if (
            int(vrow.get("settled_rows") or 0) != before.distinct_keys
            or int(vrow.get("settled_reqs") or 0) != before.source_requests
            or abs(settled_w - before_w) > max(1e-6, 1e-9 * before_w)
            or int(vrow.get("min_ms") or 0) != before.min_ms
            or int(vrow.get("max_ms") or 0) != before.max_ms
        ):
            return CompactSessionBucketResult(b_start, "aborted_mismatch", generation)

    after_dirty_at = get_session_bucket_dirty_at(client, service_id, b_start)
    if after_dirty_at != initial_dirty_at:
        return CompactSessionBucketResult(b_start, "aborted_race", generation)
    after_batch_state = _compute_session_bucket_batch_state(client, service_id, b_start)
    if not _batch_state_matches_digest(after_batch_state, before):
        after = compute_session_bucket_digest(client, service_id, b_start, digest_version=before.digest_version)
        if after.digest != before.digest:
            return CompactSessionBucketResult(b_start, "aborted_race", generation)

    client.insert_rows(
        SESSION_SETTLED_MARKER_TABLE,
        list(SESSION_SETTLED_MARKER_COLUMNS),
        [
            (
                service_id,
                b_start,
                generation,
                before.source_rows,
                before.source_requests,
                before.batch_checksum,
                before.digest,
                built_at,
                before.source_w_requests,
            )
        ],
    )
    _publish_bucket_joins_after_compact(
        client,
        service_id,
        b_start,
        generation,
        before.source_rows,
        before.distinct_keys,
        built_at=built_at,
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, b_start, generation)
    return CompactSessionBucketResult(
        b_start,
        "compacted",
        generation,
        before.source_rows,
        before.source_requests,
        before.batch_checksum,
        before.source_w_requests,
    )


def read_settled_session_buckets(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
    *,
    buckets: Sequence[datetime] | None = None,
) -> dict[int, SettledSessionBucketMarker]:
    """Read clean settled 30-minute bucket markers in ``[start, end)`` or explicit ``buckets``; fail closed to ``{}``."""
    if buckets is not None:
        unique_buckets = sorted({_bucket_utc(b) for b in buckets})
        if not unique_buckets:
            return {}
        bucket_lits = ", ".join(f"toDateTime({int(b.timestamp())}, 'UTC')" for b in unique_buckets)
        time_pred = f"AND gap_bucket IN ({bucket_lits})"
        params: dict[str, Any] = {"service_id": service_id}
    else:
        if start >= end:
            return {}
        time_pred = "AND gap_bucket >= {start:DateTime64(3)}\n                AND gap_bucket < {end:DateTime64(3)}"
        params = {"service_id": service_id, "start": start, "end": end}
    try:
        rows = (
            client.execute(
                "/* sessions:settled_buckets */ SELECT "
                "toUInt32(toUnixTimestamp(m.gap_bucket)) AS bucket, "
                "m.latest_generation AS generation, "
                "m.source_rows AS source_rows, "
                "m.source_requests AS source_requests, "
                "m.source_w_requests AS source_w_requests, "
                "m.batch_checksum AS batch_checksum, "
                "m.source_digest AS source_digest, "
                "m.built_at AS built_at "
                "FROM ("
                "SELECT service_id, gap_bucket, "
                "max(generation) AS latest_generation, "
                "argMax(source_rows, generation) AS source_rows, "
                "argMax(source_requests, generation) AS source_requests, "
                "argMax(source_w_requests, generation) AS source_w_requests, "
                "argMax(batch_checksum, generation) AS batch_checksum, "
                "argMax(source_digest, generation) AS source_digest, "
                "argMax(built_at, generation) AS built_at "
                f"FROM {SESSION_SETTLED_MARKER_TABLE} "
                "WHERE service_id={service_id:String} "
                f"{time_pred} "
                "GROUP BY service_id, gap_bucket "
                "HAVING latest_generation > 0"
                ") AS m "
                "LEFT JOIN ("
                "SELECT service_id, gap_bucket, max(dirty_at) AS latest_dirty_at "
                f"FROM {SESSION_SETTLED_DIRTY_TABLE} "
                "WHERE service_id={service_id:String} "
                f"{time_pred} "
                "GROUP BY service_id, gap_bucket"
                ") AS d "
                "ON m.service_id = d.service_id AND m.gap_bucket = d.gap_bucket "
                "WHERE ifNull(d.latest_dirty_at, toUInt64(0)) < m.built_at",
                params,
            )
            or []
        )
    except Exception as exc:
        logger.debug("settled session rollup markers unavailable for %s: %s", service_id, exc)
        return {}
    out: dict[int, SettledSessionBucketMarker] = {}
    for row in rows:
        generation = int(row.get("generation") or 0)
        if generation <= 0:
            continue
        bucket = int(str(row["bucket"]))
        out[bucket] = SettledSessionBucketMarker(
            generation=generation,
            source_rows=int(row.get("source_rows") or 0),
            source_requests=int(row.get("source_requests") or 0),
            batch_checksum=int(str(row.get("batch_checksum") or 0)) & _UINT64_MASK,
            source_digest=str(row.get("source_digest") or ""),
            built_at=int(row.get("built_at") or 0),
            source_w_requests=float(row.get("source_w_requests") or 0.0),
        )
    return out


def split_settled_session_spans(
    start: datetime,
    end: datetime,
    settled_map: Mapping[int, SettledSessionBucketMarker],
) -> tuple[tuple[tuple[int, int], ...], tuple[tuple[int, int], ...]]:
    """Partition aligned 30-minute buckets in ``[start, end)`` into ``((bucket, gen), ...)`` and unsettled spans."""
    start_s = int(start.astimezone(UTC).timestamp())
    end_s = int(end.astimezone(UTC).timestamp())
    first_b = (
        start_s
        if start_s % _GAP_BUCKET_SECONDS == 0
        else start_s + (_GAP_BUCKET_SECONDS - start_s % _GAP_BUCKET_SECONDS)
    )
    last_b = end_s - (end_s % _GAP_BUCKET_SECONDS)
    settled_pairs: list[tuple[int, int]] = []
    unsettled_spans: list[tuple[int, int]] = []
    for b in range(first_b, last_b, _GAP_BUCKET_SECONDS):
        marker = settled_map.get(b)
        if marker is not None and marker.generation > 0:
            settled_pairs.append((b, marker.generation))
        elif unsettled_spans and b == unsettled_spans[-1][1]:
            unsettled_spans[-1] = (unsettled_spans[-1][0], b + _GAP_BUCKET_SECONDS)
        else:
            unsettled_spans.append((b, b + _GAP_BUCKET_SECONDS))
    return tuple(settled_pairs), tuple(unsettled_spans)


def _find_candidate_buckets_point_lookups(
    client: _SettledSessionClient,
    service_id: str,
    slots: Sequence[int],
    *,
    table: str,
    is_agg: bool,
) -> set[int]:
    found: set[int] = set()
    for offset in range(0, len(slots), _CANDIDATE_CHUNK_SIZE):
        chunk = slots[offset : offset + _CANDIDATE_CHUNK_SIZE]
        if is_agg:
            branches = [
                f"SELECT * FROM (SELECT toUInt32({b}) AS b FROM {table} "
                "WHERE service_id={service_id:String} "
                "AND dimension = 'status' "
                f"AND bucket_start >= toDateTime({b}, 'UTC') "
                f"AND bucket_start < toDateTime({b + _GAP_BUCKET_SECONDS}, 'UTC') "
                "LIMIT 1)"
                for b in chunk
            ]
        else:
            branches = [
                f"SELECT * FROM (SELECT toUInt32({b}) AS b FROM {table} "
                "WHERE service_id={service_id:String} "
                f"AND gap_bucket = toDateTime({b}, 'UTC') "
                "LIMIT 1)"
                for b in chunk
            ]
        sql = " UNION ALL ".join(branches)
        rows = _execute_with_optional_settings(client, sql, {"service_id": service_id}, _ROLLUP_QUERY_SETTINGS) or []
        for row in rows:
            if row.get("b") is not None:
                found.add(int(str(row["b"])))
    return found


def list_candidate_buckets(
    client: _SettledSessionClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    skip_recent_buckets: int = DEFAULT_SKIP_RECENT_BUCKETS,
    now: datetime | None = None,
) -> list[datetime]:
    """Closed 30-minute UTC buckets present in ``session_gap_buckets`` or ``request_aggregates``, newest first."""
    current = _bucket_utc(_now_utc(now))
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    total_buckets = max(0, clamped_days * 48 - skip_recent_buckets)
    if total_buckets <= 0:
        return []
    newest_s = int((current - timedelta(seconds=skip_recent_buckets * _GAP_BUCKET_SECONDS)).timestamp())
    slots = [newest_s - idx * _GAP_BUCKET_SECONDS for idx in range(total_buckets)]
    found_sess = _find_candidate_buckets_point_lookups(
        client, service_id, slots, table=SESSION_GAP_BUCKETS_TABLE, is_agg=False
    )
    missing = [b for b in slots if b not in found_sess]
    found_agg = (
        _find_candidate_buckets_point_lookups(
            client, service_id, missing, table=request_aggregates_read_table(), is_agg=True
        )
        if missing
        else set()
    )
    return [datetime.fromtimestamp(b, tz=UTC) for b in slots if b in found_sess or b in found_agg]


def backfill_settled_sessions(
    client: _SettledSessionClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    skip_recent_buckets: int = DEFAULT_SKIP_RECENT_BUCKETS,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    max_buckets: int | None = None,
    max_join_repairs: int | None = DEFAULT_MAX_JOIN_REPAIRS,
    apply: bool = False,
    now: datetime | None = None,
    verify_clean: bool = False,
) -> SettledSessionBackfillReport:
    """Audit (and with ``apply=True`` compact) ``session_gap_buckets_settled_v1`` for one service."""
    _validate_service_id(service_id)
    if not 1 <= days <= MAX_BACKFILL_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_BACKFILL_DAYS}")
    if skip_recent_buckets < 1:
        raise ValueError("skip_recent_buckets must leave the current bucket untouched")
    if max_join_repairs is not None and max_join_repairs < 0:
        raise ValueError("max_join_repairs must be >= 0")
    current = _now_utc(now)
    from backend.high_scale.hourly_rollup import _load_retired_batch_uuids

    report = SettledSessionBackfillReport(service_id=service_id, applied=apply)
    candidate_buckets = list_candidate_buckets(
        client,
        service_id,
        days=days,
        skip_recent_buckets=skip_recent_buckets,
        now=current,
    )
    retired_batch_uuids = (
        _load_retired_batch_uuids(service_id, _ROLLUP_DOMAIN, since=min(candidate_buckets))
        if candidate_buckets
        else frozenset()
    )
    for bucket in candidate_buckets:
        if max_buckets is not None and len(report.compacted) >= max_buckets:
            break
        try:
            if not _within_source_ttl(bucket, current):
                marker = get_settled_session_marker(client, service_id, bucket)
                if marker is not None:
                    report.settled.append(bucket)
                else:
                    report.skipped_ttl.append(bucket)
                continue
            if not _bucket_settled(
                bucket,
                current,
                settle_grace_seconds,
                skip_recent_buckets=skip_recent_buckets,
            ):
                report.open_or_unpublished.append(bucket)
                continue
            if apply and not verify_clean:
                marker = get_settled_session_marker(client, service_id, bucket)
                if marker is not None and get_session_bucket_dirty_at(client, service_id, bucket) < marker.built_at:
                    report.settled.append(bucket)
                    continue
            if has_unpublished_batch_in_bucket(client, service_id, bucket, retired_batch_uuids=retired_batch_uuids):
                report.open_or_unpublished.append(bucket)
                continue
            if not bucket_coverage_matches_agg(client, service_id, bucket):
                report.incomplete.append(bucket)
                continue
            if apply:
                res = compact_settled_session_bucket(
                    client,
                    service_id,
                    bucket,
                    now=current,
                    skip_recent_buckets=skip_recent_buckets,
                    settle_grace_seconds=settle_grace_seconds,
                    retired_batch_uuids=retired_batch_uuids,
                    ensure_joins=False,
                )
                if res.status == "clean":
                    report.settled.append(bucket)
                elif res.status == "compacted":
                    report.compacted.append(bucket)
                elif res.status in {"open", "unpublished"}:
                    report.open_or_unpublished.append(bucket)
                elif res.status == "incomplete":
                    report.incomplete.append(bucket)
                else:
                    report.aborted.append(bucket)
                continue
            marker = get_settled_session_marker(client, service_id, bucket)
            dirty_at = get_session_bucket_dirty_at(client, service_id, bucket)
            target_version = _digest_version_for_marker(marker, dirty_at)
            digest = compute_session_bucket_digest(client, service_id, bucket, digest_version=target_version)
            if marker is not None and dirty_at >= marker.built_at:
                report.dirty.append(bucket)
            elif marker is None or marker.source_digest != digest.digest:
                report.stale.append(bucket)
            else:
                report.settled.append(bucket)
        except Exception as exc:
            logger.warning("settled session bucket %s failed for %s: %s", bucket.isoformat(), service_id, exc)
            report.aborted.append(bucket)
    if apply and max_join_repairs != 0:
        repaired, join_aborted = backfill_missing_settled_session_joins(
            client,
            service_id,
            days=days,
            skip_recent_buckets=skip_recent_buckets,
            max_repairs=max_join_repairs,
            now=current,
            skip_buckets=frozenset(report.aborted),
        )
        report.joins_repaired.extend(repaired)
        report.aborted.extend(join_aborted)
    return report


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit or backfill session_gap_buckets_settled_v1.")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_DAYS)
    parser.add_argument("--skip-recent-buckets", type=int, default=DEFAULT_SKIP_RECENT_BUCKETS)
    parser.add_argument("--settle-grace-seconds", type=int, default=DEFAULT_SETTLE_GRACE_SECONDS)
    parser.add_argument("--max-buckets", type=int, default=None)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Compact missing/stale/dirty buckets into session_gap_buckets_settled_v1.",
    )
    args = parser.parse_args(argv)
    _validate_service_id(args.service_id)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1
    report = backfill_settled_sessions(
        client,
        args.service_id,
        days=args.days,
        skip_recent_buckets=args.skip_recent_buckets,
        settle_grace_seconds=args.settle_grace_seconds,
        max_buckets=args.max_buckets,
        apply=args.apply,
    )
    mode = "apply" if args.apply else "dry-run"
    sys.stdout.write(
        f"session_gap_buckets_settled_v1 ({mode}) service={report.service_id} "
        f"settled={len(report.settled)} compacted={len(report.compacted)} "
        f"joins_repaired={len(report.joins_repaired)} "
        f"stale={len(report.stale)} dirty={len(report.dirty)} "
        f"open_or_unpublished={len(report.open_or_unpublished)} "
        f"incomplete={len(report.incomplete)} "
        f"skipped_ttl={len(report.skipped_ttl)} aborted={len(report.aborted)}\n"
    )
    return 1 if report.aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
