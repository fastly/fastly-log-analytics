"""Batch-free split CMCD session hourly rollups and dirty-hour tracker.

Each closed v1/v2 hour is rebuilt once from visible ``cmcd_session_minute`` rows into three
batch-free tables under a single monotonic ``generation``:

- ``cmcd_session_core_minute_v1`` keyed by ``(bucket_start[1m], sid_h, cid, sf, st)``
- ``cmcd_session_hourly_country_v1`` keyed by ``(bucket_start[1h], country, sid_h)``
- ``cmcd_session_hourly_asn_v1`` keyed by ``(bucket_start[1h], asn, sid_h)``

Hours are published atomically via ``cmcd_session_hourly_v1_marker``. Any late publish or batch
delete marks the hour in ``cmcd_session_hourly_v1_dirty`` before mutating visibility, so readers
immediately route dirty/open hours back to ``cmcd_session_minute`` until rebuilt.

Dry run by default:

    uv run python -m backend.high_scale.cmcd_session_hourly_rollup --service-id SID          # dry run
    uv run python -m backend.high_scale.cmcd_session_hourly_rollup --service-id SID --apply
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

CMCD_SESSION_MINUTE_TABLE = "cmcd_session_minute"
CMCD_SESSION_CORE_MINUTE_V1_TABLE = "cmcd_session_core_minute_v1"
CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE = "cmcd_session_hourly_country_v1"
CMCD_SESSION_HOURLY_ASN_V1_TABLE = "cmcd_session_hourly_asn_v1"
CMCD_SESSION_HOURLY_V1_MARKER_TABLE = "cmcd_session_hourly_v1_marker"
CMCD_SESSION_HOURLY_V1_DIRTY_TABLE = "cmcd_session_hourly_v1_dirty"
CMCD_SESSION_HOURLY_V1_MARKER_COLUMNS = (
    "service_id",
    "bucket_start",
    "generation",
    "source_digest",
    "source_rows",
    "source_requests",
    "built_at",
    "source_w_requests",
)
CMCD_SESSION_HOURLY_V1_DIRTY_COLUMNS = ("service_id", "bucket_start", "dirty_at")

_ROLLUP_DOMAIN = "cmcd_session_minute"
_MIN_SEMANTIC_VERSION = 1
_WEIGHTED_SEMANTIC_VERSION = 2
# Keep superseded generations briefly so a concurrent slower reader with a pinned marker cannot lose its slice.
_STALE_GEN_GRACE_MS = 10 * 60 * 1000


class _RollupClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> object: ...


def _resolved_col(col: str, *, is_float: bool = False, weighted_only: bool = False) -> str:
    if weighted_only:
        return f"w_{col}"
    old_expr = col if is_float else f"toFloat64({col})"
    return f"if(semantic_version >= {_WEIGHTED_SEMANTIC_VERSION}, w_{col}, {old_expr})"


def _resolved_hist(col: str, *, weighted_only: bool = False) -> str:
    if weighted_only:
        return f"w_{col}"
    return f"if(semantic_version >= {_WEIGHTED_SEMANTIC_VERSION}, w_{col}, CAST({col}, 'Map(UInt16, Float64)'))"


def _parse_utc_hour(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
    else:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
    return _hour_utc(dt)


@dataclass(frozen=True)
class CmcdSessionHourDigest:
    source_rows: int
    unsupported_rows: int
    source_events: int
    source_w_events: float
    country_w_events: float
    asn_w_events: float
    total_w_bs_true_cnt: float
    batch_count: int
    batch_xor: int
    min_semantic_version: int = 0

    @property
    def digest(self) -> str:
        payload = (
            f"{self.source_rows}:{self.unsupported_rows}:{self.source_events}:"
            f"{self.source_w_events:.6f}:{self.country_w_events:.6f}:{self.asn_w_events:.6f}:"
            f"{self.total_w_bs_true_cnt:.6f}:{self.batch_count}:{self.batch_xor}"
        )
        return f"sha256:{hashlib.sha256(payload.encode('ascii')).hexdigest()}"


@dataclass(frozen=True)
class CmcdSessionHourMarker:
    generation: int
    source_digest: str
    source_rows: int
    source_requests: int
    built_at: int
    source_w_requests: float = 0.0


@dataclass(frozen=True)
class BuildCmcdSessionHourResult:
    hour: datetime
    status: str
    generation: int | None = None
    source_rows: int = 0
    source_requests: int = 0
    source_w_requests: float = 0.0


@dataclass
class CmcdSessionBackfillReport:
    service_id: str
    applied: bool
    sealed: list[datetime] = field(default_factory=list)
    rebuilt: list[datetime] = field(default_factory=list)
    stale: list[datetime] = field(default_factory=list)
    dirty: list[datetime] = field(default_factory=list)
    unsupported: list[datetime] = field(default_factory=list)
    open_or_unpublished: list[datetime] = field(default_factory=list)
    aborted: list[datetime] = field(default_factory=list)
    skipped_ttl: list[datetime] = field(default_factory=list)


def mark_cmcd_session_hours_dirty(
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
    client.insert_rows(CMCD_SESSION_HOURLY_V1_DIRTY_TABLE, list(CMCD_SESSION_HOURLY_V1_DIRTY_COLUMNS), rows)
    return eligible


def mark_cmcd_session_batch_hours_dirty(
    client: _RollupClient,
    source_table: str,
    batch_id: str,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Find hours a ``cmcd_session_minute`` batch touches and mark them dirty before deletion."""
    if source_table != CMCD_SESSION_MINUTE_TABLE:
        return []
    rows = (
        client.execute(
            "SELECT DISTINCT service_id, toStartOfHour(bucket_start) AS hour "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} "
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
        for hour in mark_cmcd_session_hours_dirty(client, sid, svc_hours, now=current):
            marked.append((sid, hour))
    return marked


def get_cmcd_session_hour_marker(
    client: _RollupClient, service_id: str, hour_start: datetime
) -> CmcdSessionHourMarker | None:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            "SELECT max(generation) AS latest_generation, "
            "argMax(source_digest, generation) AS source_digest, "
            "argMax(source_rows, generation) AS source_rows, "
            "argMax(source_requests, generation) AS source_requests, "
            "argMax(source_w_requests, generation) AS source_w_requests, "
            "argMax(built_at, generation) AS built_at "
            f"FROM {CMCD_SESSION_HOURLY_V1_MARKER_TABLE} "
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
    return CmcdSessionHourMarker(
        generation=generation,
        source_digest=str(row.get("source_digest") or ""),
        source_rows=int(row.get("source_rows") or 0),
        source_requests=int(row.get("source_requests") or 0),
        built_at=int(row.get("built_at") or 0),
        source_w_requests=float(row.get("source_w_requests") or 0.0),
    )


def get_cmcd_session_hour_dirty_at(client: _RollupClient, service_id: str, hour_start: datetime) -> int:
    h_start = _hour_utc(hour_start)
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {CMCD_SESSION_HOURLY_V1_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "h_start": h_start},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def compute_cmcd_session_hour_digest(
    client: _RollupClient, service_id: str, hour_start: datetime
) -> CmcdSessionHourDigest:
    h_start = _hour_utc(hour_start)
    h_end = h_start + timedelta(hours=1)
    fence = visible_publication_fence_sql(_ROLLUP_DOMAIN)
    res_events = _resolved_col("events")
    res_bs = _resolved_col("bs_true_cnt")
    rows = (
        _execute_with_optional_settings(
            client,
            "SELECT count() AS source_rows, "
            f"countIf(semantic_version NOT IN ({_MIN_SEMANTIC_VERSION}, {_WEIGHTED_SEMANTIC_VERSION})) AS unsupported_rows, "
            "min(semantic_version) AS min_semantic_version, "
            "sum(events) AS source_events, "
            f"sum({res_events}) AS source_w_events, "
            f"sumIf({res_events}, country != '') AS country_w_events, "
            f"sumIf({res_events}, asn > 0) AS asn_w_events, "
            f"sum({res_bs}) AS total_w_bs_true_cnt, "
            "uniqExact(batch_id) AS batch_count, "
            "groupBitXor(sipHash64(batch_id, toUnixTimestamp(bucket_start), sid_h, cid, country, asn, "
            "sf, st, semantic_version, events, w_events, bs_true_cnt, w_bs_true_cnt)) AS batch_xor "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} "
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
        return CmcdSessionHourDigest(0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0, 0)
    row = rows[0]
    return CmcdSessionHourDigest(
        source_rows=int(row.get("source_rows") or 0),
        unsupported_rows=int(row.get("unsupported_rows") or 0),
        source_events=int(row.get("source_events") or 0),
        source_w_events=float(row.get("source_w_events") or 0.0),
        country_w_events=float(row.get("country_w_events") or 0.0),
        asn_w_events=float(row.get("asn_w_events") or 0.0),
        total_w_bs_true_cnt=float(row.get("total_w_bs_true_cnt") or 0.0),
        batch_count=int(row.get("batch_count") or 0),
        batch_xor=int(row.get("batch_xor") or 0),
        min_semantic_version=int(row.get("min_semantic_version") or 0),
    )


def has_unpublished_cmcd_session_batch_in_hour(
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
        table=CMCD_SESSION_MINUTE_TABLE,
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


def _insert_core_minute_sql(fence: str, *, weighted_only: bool = False) -> str:
    return (
        f"INSERT INTO {CMCD_SESSION_CORE_MINUTE_V1_TABLE} "
        "(service_id, bucket_start, generation, sid_h, cid, sf, st, first_ts_ms, last_ts_ms, "
        "events, bs_true_cnt, ladder_mask, "
        "br_sum_v, br_cnt_v, br_sum_all, br_cnt_all, "
        "bl_sum_v, bl_cnt_v, bl_sum_all, bl_cnt_all) "
        "SELECT service_id, bucket_start, {generation:UInt64} AS generation, sid_h, cid, sf, st, "
        "min(first_ts_ms) AS first_ts_ms, "
        "max(last_ts_ms) AS last_ts_ms, "
        f"sum({_resolved_col('events', weighted_only=weighted_only)}) AS events, "
        f"sum({_resolved_col('bs_true_cnt', weighted_only=weighted_only)}) AS bs_true_cnt, "
        "groupBitOr(ladder_mask) AS ladder_mask, "
        f"sum({_resolved_col('br_sum_v', is_float=True, weighted_only=weighted_only)}) AS br_sum_v, "
        f"sum({_resolved_col('br_cnt_v', weighted_only=weighted_only)}) AS br_cnt_v, "
        f"sum({_resolved_col('br_sum_all', is_float=True, weighted_only=weighted_only)}) AS br_sum_all, "
        f"sum({_resolved_col('br_cnt_all', weighted_only=weighted_only)}) AS br_cnt_all, "
        f"sum({_resolved_col('bl_sum_v', is_float=True, weighted_only=weighted_only)}) AS bl_sum_v, "
        f"sum({_resolved_col('bl_cnt_v', weighted_only=weighted_only)}) AS bl_cnt_v, "
        f"sum({_resolved_col('bl_sum_all', is_float=True, weighted_only=weighted_only)}) AS bl_sum_all, "
        f"sum({_resolved_col('bl_cnt_all', weighted_only=weighted_only)}) AS bl_cnt_all "
        f"FROM {CMCD_SESSION_MINUTE_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} "
        "AND bucket_start < {h_end:DateTime64(3)} "
        f"AND {fence} "
        "GROUP BY service_id, bucket_start, sid_h, cid, sf, st"
    )


def _insert_hourly_country_sql(fence: str, *, weighted_only: bool = False) -> str:
    return (
        f"INSERT INTO {CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE} "
        "(service_id, bucket_start, generation, country, sid_h, events, bs_true_cnt, mtp_hist_v, mtp_hist_all) "
        "SELECT service_id, toStartOfHour(bucket_start) AS bucket_start, {generation:UInt64} AS generation, "
        "country, sid_h, "
        f"sum({_resolved_col('events', weighted_only=weighted_only)}) AS events, "
        f"sum({_resolved_col('bs_true_cnt', weighted_only=weighted_only)}) AS bs_true_cnt, "
        f"sumMap({_resolved_hist('mtp_hist_v', weighted_only=weighted_only)}) AS mtp_hist_v, "
        f"sumMap({_resolved_hist('mtp_hist_all', weighted_only=weighted_only)}) AS mtp_hist_all "
        f"FROM {CMCD_SESSION_MINUTE_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} "
        "AND bucket_start < {h_end:DateTime64(3)} "
        f"AND country != '' AND {fence} "
        "GROUP BY service_id, bucket_start, country, sid_h"
    )


def _insert_hourly_asn_sql(fence: str, *, weighted_only: bool = False) -> str:
    return (
        f"INSERT INTO {CMCD_SESSION_HOURLY_ASN_V1_TABLE} "
        "(service_id, bucket_start, generation, asn, sid_h, events, bs_true_cnt, "
        "br_sum_v, br_cnt_v, br_sum_all, br_cnt_all, "
        "bl_sum_v, bl_cnt_v, bl_sum_all, bl_cnt_all) "
        "SELECT service_id, toStartOfHour(bucket_start) AS bucket_start, {generation:UInt64} AS generation, "
        "asn, sid_h, "
        f"sum({_resolved_col('events', weighted_only=weighted_only)}) AS events, "
        f"sum({_resolved_col('bs_true_cnt', weighted_only=weighted_only)}) AS bs_true_cnt, "
        f"sum({_resolved_col('br_sum_v', is_float=True, weighted_only=weighted_only)}) AS br_sum_v, "
        f"sum({_resolved_col('br_cnt_v', weighted_only=weighted_only)}) AS br_cnt_v, "
        f"sum({_resolved_col('br_sum_all', is_float=True, weighted_only=weighted_only)}) AS br_sum_all, "
        f"sum({_resolved_col('br_cnt_all', weighted_only=weighted_only)}) AS br_cnt_all, "
        f"sum({_resolved_col('bl_sum_v', is_float=True, weighted_only=weighted_only)}) AS bl_sum_v, "
        f"sum({_resolved_col('bl_cnt_v', weighted_only=weighted_only)}) AS bl_cnt_v, "
        f"sum({_resolved_col('bl_sum_all', is_float=True, weighted_only=weighted_only)}) AS bl_sum_all, "
        f"sum({_resolved_col('bl_cnt_all', weighted_only=weighted_only)}) AS bl_cnt_all "
        f"FROM {CMCD_SESSION_MINUTE_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} "
        "AND bucket_start < {h_end:DateTime64(3)} "
        f"AND asn > 0 AND {fence} "
        "GROUP BY service_id, bucket_start, asn, sid_h"
    )


def _float_matches(actual: float, expected: float) -> bool:
    return abs(actual - expected) <= max(1e-6, 1e-9 * abs(expected))


def _cleanup_stale_generations(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    new_generation: int,
) -> None:
    cutoff = new_generation - _STALE_GEN_GRACE_MS
    if cutoff <= 0:
        return
    h_end = hour_start + timedelta(hours=1)
    client.execute(
        f"ALTER TABLE {CMCD_SESSION_CORE_MINUTE_V1_TABLE} DELETE "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= toDateTime({h_start:DateTime64(3, 'UTC')}) "
        "AND bucket_start < toDateTime({h_end:DateTime64(3, 'UTC')}) "
        "AND generation < {cutoff:UInt64} "
        "SETTINGS mutations_sync=0",
        {"service_id": service_id, "h_start": hour_start, "h_end": h_end, "cutoff": cutoff},
    )
    for table in (CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE, CMCD_SESSION_HOURLY_ASN_V1_TABLE):
        client.execute(
            f"ALTER TABLE {table} DELETE "
            "WHERE service_id={service_id:String} "
            "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
            "AND generation < {cutoff:UInt64} "
            "SETTINGS mutations_sync=0",
            {"service_id": service_id, "h_start": hour_start, "cutoff": cutoff},
        )


def build_cmcd_session_hour(
    client: _RollupClient,
    service_id: str,
    hour_start: datetime,
    *,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    force: bool = False,
    retired_batch_uuids: frozenset[str] | None = None,
) -> BuildCmcdSessionHourResult:
    """Rebuild one settled v1/v2 hour into the three split CMCD session tables and publish its marker atomically."""
    current = _now_utc(now)
    h_start = _hour_utc(hour_start)
    if not _within_source_ttl(h_start, current):
        return BuildCmcdSessionHourResult(h_start, "skipped_ttl")
    if not _hour_settled(h_start, current, settle_grace_seconds):
        return BuildCmcdSessionHourResult(h_start, "open")
    if has_unpublished_cmcd_session_batch_in_hour(client, service_id, h_start, retired_batch_uuids=retired_batch_uuids):
        return BuildCmcdSessionHourResult(h_start, "unpublished")

    marker = get_cmcd_session_hour_marker(client, service_id, h_start)
    initial_dirty_at = get_cmcd_session_hour_dirty_at(client, service_id, h_start)
    need_pub_digest = force or marker is None or initial_dirty_at >= marker.built_at
    before_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN) if need_pub_digest else None
    )
    before = compute_cmcd_session_hour_digest(client, service_id, h_start)
    if before.unsupported_rows > 0:
        return BuildCmcdSessionHourResult(h_start, "unsupported")
    if (
        not force
        and marker is not None
        and marker.source_digest == before.digest
        and initial_dirty_at < marker.built_at
    ):
        return BuildCmcdSessionHourResult(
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
        write_params = {
            "service_id": service_id,
            "h_start": h_start,
            "h_end": h_end,
            "generation": generation,
        }
        for sql in (
            _insert_core_minute_sql(fence, weighted_only=weighted_only),
            _insert_hourly_country_sql(fence, weighted_only=weighted_only),
            _insert_hourly_asn_sql(fence, weighted_only=weighted_only),
        ):
            _execute_with_optional_settings(client, sql, write_params, settings)

        core_rows = (
            _execute_with_optional_settings(
                client,
                "SELECT sum(events) AS total_events, sum(bs_true_cnt) AS total_bs "
                f"FROM {CMCD_SESSION_CORE_MINUTE_V1_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start >= toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND bucket_start < toDateTime({h_end:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                write_params,
                settings,
            )
            or []
        )
        country_rows = (
            _execute_with_optional_settings(
                client,
                f"SELECT sum(events) AS total_events FROM {CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
                settings,
            )
            or []
        )
        asn_rows = (
            _execute_with_optional_settings(
                client,
                f"SELECT sum(events) AS total_events FROM {CMCD_SESSION_HOURLY_ASN_V1_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')}) "
                "AND generation={generation:UInt64}",
                {"service_id": service_id, "h_start": h_start, "generation": generation},
                settings,
            )
            or []
        )
        core_row = core_rows[0] if core_rows else {}
        country_row = country_rows[0] if country_rows else {}
        asn_row = asn_rows[0] if asn_rows else {}
        if not (
            _float_matches(float(core_row.get("total_events") or 0.0), before.source_w_events)
            and _float_matches(float(core_row.get("total_bs") or 0.0), before.total_w_bs_true_cnt)
            and _float_matches(float(country_row.get("total_events") or 0.0), before.country_w_events)
            and _float_matches(float(asn_row.get("total_events") or 0.0), before.asn_w_events)
        ):
            return BuildCmcdSessionHourResult(h_start, "aborted_mismatch", generation)

    after_dirty_at = get_cmcd_session_hour_dirty_at(client, service_id, h_start)
    if after_dirty_at != initial_dirty_at:
        return BuildCmcdSessionHourResult(h_start, "aborted_race", generation)
    after_pub_digest = (
        _compute_domain_publication_digest(client, service_id, _ROLLUP_DOMAIN)
        if before_pub_digest is not None
        else None
    )
    if before_pub_digest is None or after_pub_digest != before_pub_digest:
        after = compute_cmcd_session_hour_digest(client, service_id, h_start)
        if after.digest != before.digest:
            return BuildCmcdSessionHourResult(h_start, "aborted_race", generation)

    client.insert_rows(
        CMCD_SESSION_HOURLY_V1_MARKER_TABLE,
        list(CMCD_SESSION_HOURLY_V1_MARKER_COLUMNS),
        [
            (
                service_id,
                h_start,
                generation,
                before.digest,
                before.source_rows,
                before.source_events,
                built_at,
                before.source_w_events,
            )
        ],
    )
    if current_gen > 0:
        _cleanup_stale_generations(client, service_id, h_start, generation)
    return BuildCmcdSessionHourResult(
        h_start,
        "rebuilt",
        generation,
        before.source_rows,
        before.source_events,
        before.source_w_events,
    )


def list_candidate_cmcd_session_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    now: datetime | None = None,
) -> list[datetime]:
    """Distinct UTC hours present in ``cmcd_session_minute``."""
    current = _now_utc(now)
    clamped_days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    start = _hour_utc(current - timedelta(days=clamped_days))
    end = _hour_utc(current) + timedelta(hours=1)
    rows = (
        _execute_with_optional_settings(
            client,
            f"SELECT DISTINCT toStartOfHour(bucket_start) AS hour FROM {CMCD_SESSION_MINUTE_TABLE} "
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


def backfill_cmcd_session_hours(
    client: _RollupClient,
    service_id: str,
    *,
    days: int = MAX_BACKFILL_DAYS,
    apply: bool = False,
    now: datetime | None = None,
    settle_grace_seconds: int = DEFAULT_SETTLE_GRACE_SECONDS,
    verify_clean: bool = False,
    max_hours: int | None = None,
) -> CmcdSessionBackfillReport:
    """Audit (and with ``apply=True`` populate) the split CMCD session hourly rollup tables for one service."""
    _validate_service_id(service_id)
    current = _now_utc(now)
    report = CmcdSessionBackfillReport(service_id=service_id, applied=apply)
    candidate_hours = list_candidate_cmcd_session_hours(client, service_id, days=days, now=current)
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
                marker = get_cmcd_session_hour_marker(client, service_id, hour)
                if marker is not None:
                    report.sealed.append(hour)
                else:
                    report.skipped_ttl.append(hour)
                continue
            if not _hour_settled(hour, current, settle_grace_seconds):
                report.open_or_unpublished.append(hour)
                continue
            if apply and not verify_clean:
                marker = get_cmcd_session_hour_marker(client, service_id, hour)
                if marker is not None and get_cmcd_session_hour_dirty_at(client, service_id, hour) < marker.built_at:
                    report.sealed.append(hour)
                    continue
            if has_unpublished_cmcd_session_batch_in_hour(
                client, service_id, hour, retired_batch_uuids=retired_batch_uuids
            ):
                report.open_or_unpublished.append(hour)
                continue
            if apply:
                attempted += 1
                res = build_cmcd_session_hour(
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
                elif res.status == "unsupported":
                    report.unsupported.append(hour)
                elif res.status in {"open", "unpublished"}:
                    report.open_or_unpublished.append(hour)
                else:
                    report.aborted.append(hour)
                continue
            marker = get_cmcd_session_hour_marker(client, service_id, hour)
            dirty_at = get_cmcd_session_hour_dirty_at(client, service_id, hour)
            digest = compute_cmcd_session_hour_digest(client, service_id, hour)
            if digest.unsupported_rows > 0:
                report.unsupported.append(hour)
            elif marker is not None and dirty_at >= marker.built_at:
                report.dirty.append(hour)
            elif marker is None or marker.source_digest != digest.digest:
                report.stale.append(hour)
            else:
                report.sealed.append(hour)
        except Exception as exc:
            logger.warning("cmcd session hourly rollup hour %s failed for %s: %s", hour.isoformat(), service_id, exc)
            report.aborted.append(hour)
    return report


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit or backfill split CMCD session hourly rollups.")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--days", type=int, default=MAX_BACKFILL_DAYS)
    parser.add_argument("--settle-grace-seconds", type=int, default=DEFAULT_SETTLE_GRACE_SECONDS)
    parser.add_argument(
        "--apply", action="store_true", help="Write missing/stale hours to the split CMCD session hourly tables."
    )
    args = parser.parse_args(argv)
    _validate_service_id(args.service_id)

    from backend.core.clickhouse import get_clickhouse_client

    client = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 1
    report = backfill_cmcd_session_hours(
        client,
        args.service_id,
        days=args.days,
        apply=args.apply,
        settle_grace_seconds=args.settle_grace_seconds,
    )
    mode = "apply" if args.apply else "dry-run"
    sys.stdout.write(
        f"cmcd_session_hourly_rollup_v1 ({mode}) service={report.service_id} "
        f"sealed={len(report.sealed)} rebuilt={len(report.rebuilt)} "
        f"stale={len(report.stale)} dirty={len(report.dirty)} unsupported={len(report.unsupported)} "
        f"open_or_unpublished={len(report.open_or_unpublished)} "
        f"skipped_ttl={len(report.skipped_ttl)} aborted={len(report.aborted)}\n"
    )
    return 1 if report.aborted else 0


if __name__ == "__main__":
    raise SystemExit(main())
