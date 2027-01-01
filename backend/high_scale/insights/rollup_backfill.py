"""Rebuild ``request_insight_hourly_v2`` repair slices asynchronously from ``request_facts``.

Dry run by default: prints, per hour, how many batches already match, are missing, or disagree.
``--apply`` rewrites only the batches that do not match, one hour at a time, so an interrupted run
resumes by running it again (matched hours are skipped). Every batch is rebuilt whatever its
publication state; readers apply the publication fence to the rollup exactly as to the facts.
The durable background lifecycle in ``rollup_migration`` and the scheduled maintenance seal job
use the same planning and repair helpers; the CLI remains available for an explicit audit or repair.

    uv run python -m backend.high_scale.insights.rollup_backfill --service-id SID          # dry run
    uv run python -m backend.high_scale.insights.rollup_backfill --service-id SID --apply
"""

from __future__ import annotations

import argparse
import hashlib
import inspect
import logging
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import v2_typed_cf_string_expr
from backend.high_scale.hourly_rollup import HOURLY_V2_DIRTY_TABLE
from backend.utils.date_utils import floor_utc_hour

from .rollup import ROLLUP_BASE_TABLE, ROLLUP_INSERT_COLUMNS, ROLLUP_SHAPES, rollup_select_sql
from .settled_rollup import (
    SETTLED_ROLLUP_DIRTY_TABLE,
    SETTLED_ROLLUP_MARKER_TABLE,
    compact_settled_hour,
    mark_insight_hours_dirty,
)

logger = logging.getLogger(__name__)

ROLLUP_REPAIR_TABLE = "request_insight_hourly_v2_repair"
ROLLUP_REPAIR_MARKER_TABLE = "request_insight_hourly_v2_repair_marker"

MAX_DAYS = 30
MAX_BATCH_SIZE = 500
MAX_CLEANUP_BATCHES = 500
MAX_CLEANUP_CHUNKS = 10
REPAIR_MARKER_WRITTEN_AT_COLUMN = "written_at"
REPAIR_MARKER_WRITTEN_AT_DDL = (
    f"ALTER TABLE {ROLLUP_REPAIR_MARKER_TABLE} "
    f"ADD COLUMN IF NOT EXISTS {REPAIR_MARKER_WRITTEN_AT_COLUMN} UInt64 DEFAULT 0"
)
# Keep superseded repair generations briefly so a slower reader with a pinned marker cannot lose its slice.
_STALE_GEN_GRACE_MS = 10 * 60 * 1000
_REPAIR_PROBE_SHAPE = "waf"
_SERVICE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_PLAN_SETTINGS: dict[str, str] = {"max_execution_time": "120"}


def _is_missing_written_at_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return REPAIR_MARKER_WRITTEN_AT_COLUMN in msg and (
        "unknown" in msg or "no such column" in msg or "missing column" in msg or "does not exist" in msg
    )


def ensure_repair_marker_written_at_column(client: _Client) -> bool:
    """Ensure ``written_at UInt64 DEFAULT 0`` exists on ``request_insight_hourly_v2_repair_marker``."""
    client.execute(REPAIR_MARKER_WRITTEN_AT_DDL)
    return True


def _execute_with_optional_settings(
    client: Any,
    sql: str,
    params: dict[str, Any],
    settings: Mapping[str, str],
) -> list[dict]:
    if "settings" in inspect.signature(client.execute).parameters:
        return client.execute(sql, params, settings=dict(settings))
    return client.execute(sql, params)


def _hour_range(column: str) -> str:
    return (
        f"service_id={{service_id:String}} AND {column} >= {{hour_start:DateTime64(3)}} "
        f"AND {column} < {{hour_end:DateTime64(3)}}"
    )


class _Client(Protocol):
    def execute(
        self,
        sql: str,
        params: dict | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict]: ...


@dataclass
class HourPlan:
    hour: datetime
    ok: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    mismatched: list[str] = field(default_factory=list)
    orphan: list[str] = field(default_factory=list)
    source_checksums: dict[str, str] = field(default_factory=dict)
    raw_rows: int = 0

    @property
    def to_delete(self) -> list[str]:
        return self.mismatched + self.orphan

    @property
    def to_insert(self) -> list[str]:
        return self.mismatched + self.missing

    def summary(self) -> str:
        return (
            f"{self.hour:%Y-%m-%dT%H:00Z} rows={self.raw_rows} ok={len(self.ok)} missing={len(self.missing)} "
            f"mismatched={len(self.mismatched)} orphan={len(self.orphan)}"
        )


def _hour_value(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return floor_utc_hour(parsed.astimezone(UTC))


def _plan_from_rows(hour: datetime, raw_rows: Sequence[dict], rollup_rows: Sequence[dict]) -> HourPlan:
    raw = {str(row["batch_id"]): int(str(row["row_count"])) for row in raw_rows}
    checksums = {
        str(row["batch_id"]): str(row.get("source_checksum") or f"rows:{row['row_count']}") for row in raw_rows
    }
    rolled: dict[str, dict[str, int]] = {}
    rolled_checksums: dict[str, set[str]] = {}
    for row in rollup_rows:
        batch_id = str(row["batch_id"])
        rolled.setdefault(batch_id, {})[str(row["shape"])] = int(str(row["row_count"]))
        if row.get("source_checksum"):
            rolled_checksums.setdefault(batch_id, set()).add(str(row["source_checksum"]))
    plan = HourPlan(hour=hour, raw_rows=sum(raw.values()), source_checksums=checksums)
    for batch_id in sorted(raw.keys() | rolled.keys()):
        if batch_id not in raw:
            plan.orphan.append(batch_id)
        elif batch_id not in rolled:
            plan.missing.append(batch_id)
        elif rolled[batch_id] == {shape: raw[batch_id] for shape in ROLLUP_SHAPES} and rolled_checksums.get(
            batch_id, {checksums[batch_id]}
        ) == {checksums[batch_id]}:
            plan.ok.append(batch_id)
        else:
            plan.mismatched.append(batch_id)
    return plan


def _effective_rollup_query_sql(
    start_param: str,
    end_param: str,
    *,
    include_hour: bool,
    include_built_at: bool,
    bucket_filter_sql: str | None = None,
    base_bucket_filter_sql: str | None = None,
) -> str:
    """Query effective rollup slices from base + repair tables with one filtered marker scan."""
    base_hour_select = "b.bucket_start AS hour, " if include_hour else ""
    repair_hour_select = "r.bucket_start AS hour, " if include_hour else ""
    base_group_by = "hour, b.batch_id, b.shape" if include_hour else "b.batch_id, b.shape"
    repair_group_by = "hour, r.batch_id, r.shape" if include_hour else "r.batch_id, r.shape"
    built_at_marker = ", argMax(built_at, repair_generation) AS built_at" if include_built_at else ""
    built_at_base = ", toUInt64(0) AS built_at" if include_built_at else ""
    built_at_repair = ", max(m.built_at) AS built_at" if include_built_at else ""
    shapes_sql = ", ".join(f"'{shape}'" for shape in ROLLUP_SHAPES)
    time_filter = (
        bucket_filter_sql
        if bucket_filter_sql is not None
        else f"bucket_start >= {{{start_param}:DateTime64(3)}} AND bucket_start < {{{end_param}:DateTime64(3)}}"
    )
    b_time_filter = (
        base_bucket_filter_sql
        if base_bucket_filter_sql is not None
        else f"b.bucket_start >= {{{start_param}:DateTime64(3)}} AND b.bucket_start < {{{end_param}:DateTime64(3)}}"
    )
    # Pre-aggregate repair rows by (bucket_start, batch_id, shape, repair_generation) after FINAL
    # and omit service_id from the marker join/NOT IN tuple because all branches PREWHERE service_id.
    return (
        "WITH latest_markers AS ("
        "SELECT bucket_start, batch_id, "
        "max(repair_generation) AS latest_generation, "
        f"argMax(source_checksum, repair_generation) AS source_checksum{built_at_marker} "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
        f"PREWHERE service_id={{service_id:String}} AND {time_filter} "
        "GROUP BY bucket_start, batch_id"
        ") "
        f"SELECT {base_hour_select}toString(b.batch_id) AS batch_id, b.shape AS shape, "
        f"sum(b.row_count) AS row_count, '' AS source_checksum{built_at_base} "
        f"FROM {ROLLUP_BASE_TABLE} AS b "
        f"PREWHERE b.service_id={{service_id:String}} AND b.shape IN ({shapes_sql}) AND {b_time_filter} "
        "WHERE (b.bucket_start, b.batch_id) NOT IN ("
        "SELECT bucket_start, batch_id FROM latest_markers"
        ") "
        f"GROUP BY {base_group_by} "
        "UNION ALL "
        f"SELECT {repair_hour_select}toString(r.batch_id) AS batch_id, r.shape AS shape, "
        f"sum(r.row_count) AS row_count, any(m.source_checksum) AS source_checksum{built_at_repair} "
        "FROM ("
        "SELECT bucket_start, batch_id, shape, repair_generation, sum(row_count) AS row_count "
        f"FROM {ROLLUP_REPAIR_TABLE} FINAL "
        f"PREWHERE service_id={{service_id:String}} AND shape IN ({shapes_sql}) AND {time_filter} "
        "AND (bucket_start, batch_id) IN ("
        "SELECT bucket_start, batch_id FROM latest_markers"
        ") "
        "GROUP BY bucket_start, batch_id, shape, repair_generation"
        ") AS r "
        "INNER JOIN latest_markers AS m "
        "ON r.bucket_start = m.bucket_start "
        "AND r.batch_id = m.batch_id "
        "AND r.repair_generation = m.latest_generation "
        f"GROUP BY {repair_group_by}"
    )


def plan_hour(client: _Client, service_id: str, hour: datetime, *, table: str | None = None) -> HourPlan:
    target = request_facts_read_table() if table is None else table
    params = {"service_id": service_id, "hour_start": hour, "hour_end": hour + timedelta(hours=1)}
    raw_rows = _execute_with_optional_settings(
        client,
        "SELECT toString(batch_id) AS batch_id, count() AS row_count, "
        f"{_source_checksum_sql(table=target)} AS source_checksum FROM {target} "
        f"WHERE {_hour_range('event_timestamp')} GROUP BY batch_id",
        params,
        _PLAN_SETTINGS,
    )
    rollup_rows = _execute_with_optional_settings(
        client,
        _effective_rollup_query_sql("hour_start", "hour_end", include_hour=False, include_built_at=False),
        params,
        _PLAN_SETTINGS,
    )
    return _plan_from_rows(hour, raw_rows, rollup_rows)


def source_batch_checksum(
    client: _Client, service_id: str, hour: datetime, batch_id: str, *, table: str | None = None
) -> str:
    target = request_facts_read_table() if table is None else table
    rows = _execute_with_optional_settings(
        client,
        "SELECT "
        f"{_source_checksum_sql(table=target)} AS source_checksum FROM {target} "
        f"WHERE {_hour_range('event_timestamp')} AND batch_id=toUUID({{batch_id:String}}) "
        "GROUP BY batch_id",
        {
            "service_id": service_id,
            "hour_start": hour,
            "hour_end": hour + timedelta(hours=1),
            "batch_id": str(UUID(batch_id)),
        },
        _PLAN_SETTINGS,
    )
    return str(rows[0]["source_checksum"]) if rows else "absent"


def source_batch_checksums(
    client: _Client,
    service_id: str,
    hour: datetime,
    batch_ids: Sequence[str],
    *,
    table: str | None = None,
) -> dict[str, str]:
    target = request_facts_read_table() if table is None else table
    normalized = list(dict.fromkeys(str(UUID(raw_batch_id)) for raw_batch_id in batch_ids))
    if not normalized:
        return {}
    if len(normalized) == 1:
        bid = normalized[0]
        return {bid: source_batch_checksum(client, service_id, hour, bid, table=target)}
    params: dict[str, Any] = {
        "service_id": service_id,
        "hour_start": hour,
        "hour_end": hour + timedelta(hours=1),
    }
    placeholders: list[str] = []
    for idx, bid in enumerate(normalized):
        params[f"batch_id_{idx}"] = bid
        placeholders.append(f"toUUID({{batch_id_{idx}:String}})")
    rows = _execute_with_optional_settings(
        client,
        f"SELECT toString(batch_id) AS batch_id_str, {_source_checksum_sql(table=target)} AS source_checksum "
        f"FROM {target} "
        f"WHERE {_hour_range('event_timestamp')} AND batch_id IN ({', '.join(placeholders)}) "
        "GROUP BY batch_id",
        params,
        _PLAN_SETTINGS,
    )
    found = {str(row["batch_id_str"]): str(row["source_checksum"]) for row in rows}
    return {bid: found.get(bid, "absent") for bid in normalized}


def _read_hour_dirty_at(client: _Client, service_id: str, hour_start: datetime) -> int:
    rows = (
        client.execute(
            f"SELECT max(dirty_at) AS dirty_at FROM {HOURLY_V2_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h_start:DateTime64(3, 'UTC')})",
            {"service_id": service_id, "h_start": floor_utc_hour(hour_start.astimezone(UTC))},
        )
        or []
    )
    return int(rows[0].get("dirty_at") or 0) if rows else 0


def _read_chunk_dirty_at(
    client: _Client, service_id: str, range_start: datetime, range_end: datetime
) -> dict[datetime, int]:
    rows = (
        client.execute(
            f"SELECT bucket_start AS hour, max(dirty_at) AS dirty_at FROM {HOURLY_V2_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {dirty_start:DateTime64(3)} AND bucket_start < {dirty_end:DateTime64(3)} "
            "GROUP BY hour",
            {"service_id": service_id, "dirty_start": range_start, "dirty_end": range_end},
        )
        or []
    )
    return {_hour_value(row["hour"]): int(row.get("dirty_at") or 0) for row in rows}


def _contiguous_hour_ranges(hours: Sequence[datetime]) -> list[tuple[datetime, datetime]]:
    ordered = sorted(set(hours))
    ranges: list[tuple[datetime, datetime]] = []
    start = prev = ordered[0]
    for hour in ordered[1:]:
        if hour == prev + timedelta(hours=1):
            prev = hour
        else:
            ranges.append((start, prev + timedelta(hours=1)))
            start = prev = hour
    ranges.append((start, prev + timedelta(hours=1)))
    return ranges


def _hour_ranges_sql(hours: Sequence[datetime], column: str) -> tuple[str, dict[str, datetime]]:
    ranges = _contiguous_hour_ranges(hours)
    if len(ranges) == 1:
        start, end = ranges[0]
        return (
            f"{column} >= {{range_start:DateTime64(3)}} AND {column} < {{range_end:DateTime64(3)}}",
            {"range_start": start, "range_end": end},
        )
    clauses: list[str] = []
    params: dict[str, datetime] = {}
    for idx, (start, end) in enumerate(ranges):
        params[f"range_start_{idx}"] = start
        params[f"range_end_{idx}"] = end
        clauses.append(
            f"({column} >= {{range_start_{idx}:DateTime64(3)}} AND {column} < {{range_end_{idx}:DateTime64(3)}})"
        )
    return f"({' OR '.join(clauses)})", params


def _counts_match_all_shapes(raw_rows: Sequence[dict], rollup_rows: Sequence[dict]) -> bool:
    raw = {str(row["batch_id"]): int(str(row["row_count"])) for row in raw_rows}
    if not raw:
        return False
    rolled: dict[str, dict[str, int]] = {}
    for row in rollup_rows:
        rolled.setdefault(str(row["batch_id"]), {})[str(row["shape"])] = int(str(row["row_count"]))
    if set(raw) != set(rolled):
        return False
    return all(rolled[batch_id] == dict.fromkeys(ROLLUP_SHAPES, count) for batch_id, count in raw.items())


def _plan_chunk(
    client: _Client, service_id: str, chunk: Sequence[datetime], *, target: str
) -> dict[datetime, HourPlan]:
    chunk_start = min(chunk)
    chunk_end = max(chunk) + timedelta(hours=1)
    rollup_filter, rollup_range_params = _hour_ranges_sql(chunk, "bucket_start")
    b_rollup_filter, _ = _hour_ranges_sql(chunk, "b.bucket_start")
    chunk_params = {
        "service_id": service_id,
        **rollup_range_params,
    }
    rollup_rows = _execute_with_optional_settings(
        client,
        _effective_rollup_query_sql(
            "range_start",
            "range_end",
            include_hour=True,
            include_built_at=True,
            bucket_filter_sql=rollup_filter,
            base_bucket_filter_sql=b_rollup_filter,
        ),
        chunk_params,
        _PLAN_SETTINGS,
    )
    rolled_by_hour: dict[datetime, list[dict]] = {}
    built_at_by_hour: dict[datetime, int] = {}
    checksummed_hours: set[datetime] = set()
    for row in rollup_rows:
        hour = _hour_value(row["hour"])
        rolled_by_hour.setdefault(hour, []).append(row)
        if row.get("source_checksum"):
            checksummed_hours.add(hour)
        built_at = int(row.get("built_at") or 0)
        if built_at > built_at_by_hour.get(hour, 0):
            built_at_by_hour[hour] = built_at

    plans_by_hour: dict[datetime, HourPlan] = {}
    dirty_by_hour = _read_chunk_dirty_at(client, service_id, chunk_start, chunk_end) if built_at_by_hour else {}
    # Rows without a stored checksum have nothing to compare a fresh one with, so counts alone decide those hours.
    candidate_hours = [
        hour
        for hour in chunk
        if built_at_by_hour.get(hour, 0) > dirty_by_hour.get(hour, 0)
        or (hour in rolled_by_hour and hour not in checksummed_hours)
    ]
    if candidate_hours:
        stage1_filter, stage1_range_params = _hour_ranges_sql(candidate_hours, "event_timestamp")
        stage1_rows = _execute_with_optional_settings(
            client,
            "SELECT toStartOfHour(event_timestamp) AS hour, toString(batch_id) AS batch_id, count() AS row_count "
            f"FROM {target} WHERE service_id={{service_id:String}} AND {stage1_filter} "
            "GROUP BY hour, batch_id",
            {"service_id": service_id, **stage1_range_params},
            _PLAN_SETTINGS,
        )
        stage1_by_hour: dict[datetime, list[dict]] = {}
        for row in stage1_rows:
            stage1_by_hour.setdefault(_hour_value(row["hour"]), []).append(row)
        for hour in candidate_hours:
            raw_hour_rows = stage1_by_hour.get(hour, [])
            rolled_hour_rows = rolled_by_hour.get(hour, [])
            if _counts_match_all_shapes(raw_hour_rows, rolled_hour_rows):
                raw_counts = {str(row["batch_id"]): int(str(row["row_count"])) for row in raw_hour_rows}
                rolled_checksums = {
                    str(row["batch_id"]): str(row["source_checksum"])
                    for row in rolled_hour_rows
                    if row.get("source_checksum")
                }
                plans_by_hour[hour] = HourPlan(
                    hour=hour,
                    ok=sorted(raw_counts),
                    raw_rows=sum(raw_counts.values()),
                    source_checksums={
                        bid: rolled_checksums.get(bid, f"rows:{count}") for bid, count in raw_counts.items()
                    },
                )

    unchecked_hours = [hour for hour in chunk if hour not in plans_by_hour]
    if unchecked_hours:
        stage2_filter, stage2_range_params = _hour_ranges_sql(unchecked_hours, "event_timestamp")
        raw_rows = _execute_with_optional_settings(
            client,
            "SELECT toStartOfHour(event_timestamp) AS hour, toString(batch_id) AS batch_id, count() AS row_count, "
            f"{_source_checksum_sql(table=target)} AS source_checksum "
            f"FROM {target} WHERE service_id={{service_id:String}} AND {stage2_filter} "
            "GROUP BY hour, batch_id",
            {"service_id": service_id, **stage2_range_params},
            _PLAN_SETTINGS,
        )
        raw_by_hour: dict[datetime, list[dict]] = {}
        for row in raw_rows:
            raw_by_hour.setdefault(_hour_value(row["hour"]), []).append(row)
        for hour in unchecked_hours:
            plans_by_hour[hour] = _plan_from_rows(hour, raw_by_hour.get(hour, []), rolled_by_hour.get(hour, []))
    return plans_by_hour


def plan_hours(
    client: _Client,
    service_id: str,
    hours: Sequence[datetime],
    *,
    table: str | None = None,
    chunk_hours: int = 4,
) -> list[HourPlan]:
    """Plan retained-history hours in bounded chunks, skipping sipHash64 where it cannot change the plan.

    Matching row counts settle an hour that was rebuilt after its last dirty mark, or whose rollup rows carry no
    stored checksum. Every other hour, and any count mismatch, is checked against a fresh checksum.
    """
    if chunk_hours < 1:
        raise ValueError("chunk_hours must be positive")
    if not hours:
        return []
    target = request_facts_read_table() if table is None else table
    unique_sorted = sorted(set(hours))
    plans_by_hour: dict[datetime, HourPlan] = {}
    for start_idx in range(0, len(unique_sorted), chunk_hours):
        chunk = unique_sorted[start_idx : start_idx + chunk_hours]
        plans_by_hour.update(_plan_chunk(client, service_id, chunk, target=target))
    return [plans_by_hour[hour] for hour in hours]


def _source_checksum_sql(*, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    if target == REQUEST_FACTS_V2_TABLE:
        # Match request_facts.publication_state (Enum8) so sipHash64 checksums stay identical to v1 markers.
        source = (
            "sipHash64(CAST('visible', 'Enum8(\\'pending\\' = 1, \\'visible\\' = 2)'), url, country, "
            f"{v2_typed_cf_string_expr('status')}, `_cf_cache`, `_cf_transport`, {v2_typed_cf_string_expr('ost')}, "
            "`_cf_p_type`, `_cf_method`, `_cf_c_type`, `_cf_c_speed`, "
            f"`_cf_city`, `_cf_region`, {v2_typed_cf_string_expr('asn')}, `_cf_ua`, "
            f"`_cf_referer`, `_cf_waf_sig`, {v2_typed_cf_string_expr('sample_prob')})"
        )
    else:
        # v2 checksum hashes columns directly with sipHash64 to avoid per-row toString(tuple(...)) allocations.
        source = (
            "sipHash64(publication_state, url, country, "
            "custom_fields['status'], custom_fields['cache'], custom_fields['transport'], custom_fields['ost'], "
            "custom_fields['p_type'], custom_fields['method'], custom_fields['c_type'], custom_fields['c_speed'], "
            "custom_fields['city'], custom_fields['region'], custom_fields['asn'], custom_fields['ua'], "
            "custom_fields['referer'], custom_fields['waf_sig'], custom_fields['sample_prob'])"
        )
    return f"concat('v2:', toString(count()), ':', toString(sum({source})), ':', toString(groupBitXor({source})))"


def _deduplication_token(
    service_id: str,
    hour: datetime,
    batch_items: Sequence[tuple[str, str]],
    repair_generation: int,
    operation: str,
) -> str:
    if len(batch_items) == 1:
        batch_id, source_checksum = batch_items[0]
        body = f"{batch_id}:{source_checksum}"
    else:
        body = ",".join(f"{batch_id}={source_checksum}" for batch_id, source_checksum in batch_items)
    value = f"insights-v2-repair:{operation}:{service_id}:{hour.isoformat()}:{body}:{repair_generation}"
    return hashlib.sha256(value.encode()).hexdigest()


def _build_batch_params(
    chunk: Sequence[str],
    source_checksums: Mapping[str, str],
) -> tuple[dict[str, str], list[str], list[str]]:
    batch_params: dict[str, str] = {}
    id_exprs: list[str] = []
    cs_exprs: list[str] = []
    for idx, batch_id in enumerate(chunk):
        batch_params[f"batch_id_{idx}"] = batch_id
        batch_params[f"source_checksum_{idx}"] = source_checksums.get(batch_id, "absent")
        id_exprs.append(f"toUUID({{batch_id_{idx}:String}})")
        cs_exprs.append(f"{{source_checksum_{idx}:String}}")
    return batch_params, id_exprs, cs_exprs


def apply_hour(
    client: _Client,
    service_id: str,
    plan: HourPlan,
    batch_size: int,
    *,
    repair_generation: int = 0,
    before_mutation: Callable[[], object] | None = None,
    source_checksum_reader: Callable[[str], str] | None = None,
    source_checksums_reader: Callable[[Sequence[str]], Mapping[str, str]] | None = None,
    now: datetime | None = None,
) -> None:
    if repair_generation < 0:
        raise ValueError("repair_generation must be non-negative")
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    repair_batches = list(dict.fromkeys(str(UUID(raw_batch_id)) for raw_batch_id in plan.to_delete + plan.missing))
    if not repair_batches:
        return
    expected_checksums = {bid: plan.source_checksums.get(bid, "absent") for bid in repair_batches}
    insert_set = {str(UUID(raw_batch_id)) for raw_batch_id in plan.to_insert}
    hour_end = plan.hour + timedelta(hours=1)
    initial_dirty_at = _read_hour_dirty_at(client, service_id, plan.hour)
    current = (now or datetime.now(UTC)).astimezone(UTC)
    candidate_built_at = max(1, int(current.timestamp() * 1000), initial_dirty_at + 1)
    insight_dirty_marked = False

    def _mark_insight_dirty_once() -> None:
        nonlocal insight_dirty_marked
        if not insight_dirty_marked and callable(getattr(client, "insert_rows", None)):
            mark_insight_hours_dirty(client, service_id, [plan.hour], now=now)  # type: ignore[arg-type]
            insight_dirty_marked = True

    def verify_source_snapshot(target_batches: Sequence[str]) -> None:
        if source_checksums_reader is not None:
            actuals = source_checksums_reader(target_batches)
            for batch_id in target_batches:
                if actuals.get(batch_id, "absent") != expected_checksums[batch_id]:
                    raise RuntimeError(
                        f"Insights repair source snapshot changed for {service_id} at {plan.hour:%FT%TZ}"
                    )
            return
        if source_checksum_reader is None:
            return
        for batch_id in target_batches:
            if source_checksum_reader(batch_id) != expected_checksums[batch_id]:
                raise RuntimeError(f"Insights repair source snapshot changed for {service_id} at {plan.hour:%FT%TZ}")

    for start_idx in range(0, len(repair_batches), batch_size):
        chunk = repair_batches[start_idx : start_idx + batch_size]
        is_last_chunk = start_idx + batch_size >= len(repair_batches)
        insert_chunk = [bid for bid in chunk if bid in insert_set]

        if insert_chunk:
            if before_mutation is not None:
                before_mutation()
            _mark_insight_dirty_once()
            verify_source_snapshot(insert_chunk)
            insert_items = [(bid, expected_checksums[bid]) for bid in insert_chunk]
            if len(insert_chunk) == 1:
                batch_id, source_checksum = insert_items[0]
                insert_params: dict[str, Any] = {
                    "service_id": service_id,
                    "hour_start": plan.hour,
                    "hour_end": hour_end,
                    "batch_id": batch_id,
                    "repair_generation": repair_generation,
                    "source_checksum": source_checksum,
                }
                where = f"{_hour_range('event_timestamp')} AND batch_id = toUUID({{batch_id:String}})"
                insert_sql = (
                    f"INSERT INTO {ROLLUP_REPAIR_TABLE} "
                    f"({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
                    f"SELECT *, {{repair_generation:UInt64}}, {{source_checksum:String}} "
                    f"FROM ({rollup_select_sql(where)})"
                )
            else:
                batch_params, id_exprs, cs_exprs = _build_batch_params(insert_chunk, expected_checksums)
                insert_params = {
                    "service_id": service_id,
                    "hour_start": plan.hour,
                    "hour_end": hour_end,
                    "repair_generation": repair_generation,
                    **batch_params,
                }
                in_sql = ", ".join(id_exprs)
                cs_sql = ", ".join(cs_exprs)
                where = f"{_hour_range('event_timestamp')} AND batch_id IN ({in_sql})"
                insert_sql = (
                    f"INSERT INTO {ROLLUP_REPAIR_TABLE} "
                    f"({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
                    f"SELECT r.*, {{repair_generation:UInt64}}, "
                    f"transform(r.batch_id, [{in_sql}], [{cs_sql}], 'absent') "
                    f"FROM ({rollup_select_sql(where)}) AS r"
                )
            client.execute(
                insert_sql,
                insert_params,
                settings={
                    "insert_deduplication_token": _deduplication_token(
                        service_id,
                        plan.hour,
                        insert_items,
                        repair_generation,
                        "rows",
                    ),
                    "max_execution_time": "120",
                },
            )

        if before_mutation is not None:
            before_mutation()
        _mark_insight_dirty_once()
        verify_source_snapshot(chunk)
        # Only the final chunk may advance built_at, and only if dirty_at stayed unchanged during repair.
        chunk_built_at = 0
        if is_last_chunk and _read_hour_dirty_at(client, service_id, plan.hour) == initial_dirty_at:
            chunk_built_at = candidate_built_at
        written_at = int(current.timestamp() * 1000)
        marker_items = [(bid, expected_checksums[bid]) for bid in chunk]
        if len(chunk) == 1:
            batch_id, source_checksum = marker_items[0]
            marker_params: dict[str, Any] = {
                "service_id": service_id,
                "hour_start": plan.hour,
                "hour_end": hour_end,
                "batch_id": batch_id,
                "repair_generation": repair_generation,
                "source_checksum": source_checksum,
                "built_at": chunk_built_at,
                "written_at": written_at,
            }
            marker_sql = (
                f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at, written_at) "
                "SELECT {service_id:String}, {hour_start:DateTime64(3)}, toUUID({batch_id:String}), "
                "{repair_generation:UInt64}, {source_checksum:String}, {built_at:UInt64}, {written_at:UInt64}"
            )
        else:
            batch_params, id_exprs, cs_exprs = _build_batch_params(chunk, expected_checksums)
            marker_params = {
                "service_id": service_id,
                "hour_start": plan.hour,
                "hour_end": hour_end,
                "repair_generation": repair_generation,
                "built_at": chunk_built_at,
                "written_at": written_at,
                **batch_params,
            }
            pairs_sql = ", ".join(
                f"({id_expr}, {cs_expr})" for id_expr, cs_expr in zip(id_exprs, cs_exprs, strict=True)
            )
            marker_sql = (
                f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at, written_at) "
                "SELECT {service_id:String}, {hour_start:DateTime64(3)}, p.1, "
                "{repair_generation:UInt64}, p.2, {built_at:UInt64}, {written_at:UInt64} "
                f"FROM (SELECT arrayJoin([{pairs_sql}]) AS p)"
            )
        marker_settings = {
            "insert_deduplication_token": _deduplication_token(
                service_id,
                plan.hour,
                marker_items,
                repair_generation,
                "marker",
            )
        }
        try:
            client.execute(marker_sql, marker_params, settings=marker_settings)
        except Exception as exc:
            if not _is_missing_written_at_error(exc):
                raise
            ensure_repair_marker_written_at_column(client)
            client.execute(marker_sql, marker_params, settings=marker_settings)


def hours_to_check(now: datetime, days: int, skip_recent_hours: int) -> list[datetime]:
    """Whole hours newest first, from ``skip_recent_hours`` before the current hour back ``days`` days."""
    current = floor_utc_hour(now)
    newest = current - timedelta(hours=skip_recent_hours)
    return [newest - timedelta(hours=i) for i in range(days * 24 - skip_recent_hours)]


@dataclass(frozen=True)
class SealReport:
    scanned: int
    rewritten: int
    skipped_clean: int
    plans: tuple[HourPlan, ...]
    settled_compacted: int = 0


@dataclass(frozen=True)
class RepairCleanupReport:
    service_id: str
    eligible_batches: int = 0
    repair_batches_pruned: int = 0
    marker_batches_pruned: int = 0


def _stale_delete_sql(
    table: str,
    service_id: str,
    targets: Sequence[tuple[int, str, int]],
) -> tuple[str, dict[str, Any]]:
    grouped: dict[tuple[int, int], list[str]] = {}
    for hour_ts, batch_id, max_gen in targets:
        grouped.setdefault((hour_ts, max_gen), []).append(batch_id)
    params: dict[str, Any] = {"service_id": service_id}
    branches: list[str] = []
    batch_idx = 0
    for group_idx, ((hour_ts, max_gen), batch_ids) in enumerate(sorted(grouped.items())):
        params[f"h_{group_idx}"] = hour_ts
        params[f"g_{group_idx}"] = max_gen
        id_exprs: list[str] = []
        for batch_id in sorted(set(batch_ids)):
            params[f"b_{batch_idx}"] = batch_id
            id_exprs.append(f"toUUID({{b_{batch_idx}:String}})")
            batch_idx += 1
        batch_clause = f"batch_id = {id_exprs[0]}" if len(id_exprs) == 1 else f"batch_id IN ({', '.join(id_exprs)})"
        branches.append(
            f"(bucket_start = toDateTime({{h_{group_idx}:UInt32}}, 'UTC') "
            f"AND {batch_clause} AND repair_generation < {{g_{group_idx}:UInt64}})"
        )
    sql = (
        f"ALTER TABLE {table} DELETE "
        f"WHERE service_id={{service_id:String}} AND ({' OR '.join(branches)}) "
        "SETTINGS mutations_sync=0"
    )
    return sql, params


def _eligible_markers_sql(*, bucket_filter_sql: str | None = None) -> str:
    # repair_generation comes from a monotonic Postgres sequence (not epoch ms). Non-final chunks
    # and dirty_at-interrupted repairs write built_at=0, so written_at bounds their age independently
    # while legacy rows with both built_at=0 and written_at=0 fall back to the hour's settled_max_gen.
    time_filter = (
        bucket_filter_sql
        if bucket_filter_sql is not None
        else "bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    )
    return (
        "SELECT bucket_start, batch_id, min_gen, max_gen, latest_built_at "
        "FROM ("
        "SELECT service_id, bucket_start, batch_id, "
        "min(repair_generation) AS min_gen, "
        "max(repair_generation) AS max_gen, "
        "argMax(built_at, repair_generation) AS latest_built_at, "
        "argMax(written_at, repair_generation) AS latest_written_at, "
        "max(maxIf(repair_generation, built_at > 0 AND built_at <= {cutoff_ms:UInt64})) "
        "OVER (PARTITION BY service_id, bucket_start) AS settled_max_gen "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
        f"PREWHERE service_id={{service_id:String}} AND {time_filter} "
        "GROUP BY service_id, bucket_start, batch_id"
        ") "
        "WHERE max_gen > 0 "
        "AND ("
        "(latest_built_at > 0 AND latest_built_at <= {cutoff_ms:UInt64}) "
        "OR (latest_built_at = 0 AND latest_written_at > 0 AND latest_written_at <= {cutoff_ms:UInt64}) "
        "OR (latest_built_at = 0 AND latest_written_at = 0 AND max_gen <= settled_max_gen)"
        ")"
    )


def _cleanup_hour_filter(
    hours: Sequence[datetime],
    start: datetime,
    end: datetime,
    *,
    column: str,
) -> tuple[str, dict[str, Any]]:
    if len(_contiguous_hour_ranges(hours)) <= 32:
        return _hour_ranges_sql(hours, column)
    return (
        f"{column} >= {{start:DateTime64(3)}} AND {column} < {{end:DateTime64(3)}}",
        {"start": start, "end": end},
    )


def cleanup_stale_repair_generations(
    client: _Client,
    service_id: str,
    *,
    days: int = MAX_DAYS,
    max_batches: int = MAX_CLEANUP_BATCHES,
    max_chunks: int = MAX_CLEANUP_CHUNKS,
    grace_ms: int = _STALE_GEN_GRACE_MS,
    now: datetime | None = None,
) -> RepairCleanupReport:
    """Delete superseded repair and marker rows whose winning generation is older than ``grace_ms``."""
    if not _SERVICE_ID.fullmatch(service_id):
        raise ValueError("invalid service id")
    if not 1 <= days <= MAX_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_DAYS}")
    if max_batches < 1:
        raise ValueError("max_batches must be positive")
    if max_chunks < 1:
        raise ValueError("max_chunks must be positive")
    if grace_ms < 0:
        raise ValueError("grace_ms must be non-negative")
    current = (now or datetime.now(UTC)).astimezone(UTC)
    end = floor_utc_hour(current) + timedelta(hours=1)
    start = floor_utc_hour(current) - timedelta(days=days)
    cutoff_ms = int(current.timestamp() * 1000) - grace_ms
    if cutoff_ms <= 0:
        return RepairCleanupReport(service_id=service_id)
    eligible_sql = _eligible_markers_sql()
    marker_query_sql = (
        "SELECT toUInt32(toUnixTimestamp(bucket_start)) AS hour_ts, "
        "toString(batch_id) AS batch_id, "
        "min_gen, max_gen, latest_built_at "
        f"FROM ({eligible_sql})"
    )
    marker_query_params = {"service_id": service_id, "start": start, "end": end, "cutoff_ms": cutoff_ms}
    try:
        marker_rows = (
            _execute_with_optional_settings(client, marker_query_sql, marker_query_params, _PLAN_SETTINGS) or []
        )
    except Exception as exc:
        if not _is_missing_written_at_error(exc):
            raise
        ensure_repair_marker_written_at_column(client)
        marker_rows = (
            _execute_with_optional_settings(client, marker_query_sql, marker_query_params, _PLAN_SETTINGS) or []
        )
    eligible_count = 0
    stale_markers: list[tuple[int, str, int]] = []
    hour_max_gens: dict[int, set[int]] = {}
    for row in marker_rows:
        max_gen = int(str(row["max_gen"]))
        if max_gen <= 0:
            continue
        hour_ts = int(str(row["hour_ts"]))
        eligible_count += 1
        hour_max_gens.setdefault(hour_ts, set()).add(max_gen)
        if int(str(row["min_gen"])) < max_gen:
            stale_markers.append((hour_ts, str(UUID(str(row["batch_id"]))), max_gen))
    if not eligible_count:
        return RepairCleanupReport(service_id=service_id)

    # Query repair rows even when marker_rows already merged away older generations, because
    # repair's 21-column ORDER BY retains old rows whenever repaired dimensions changed.
    # Hours where every eligible batch shares one max_gen only need min(repair_generation)
    # (skipping the UUID batch_id column); any hour with min_g < max_gen falls through to the
    # exact per-batch join alongside multi-gen hours.
    single_gen_hours = {h: next(iter(gens)) for h, gens in hour_max_gens.items() if len(gens) == 1}
    suspect_hours = {h for h, gens in hour_max_gens.items() if len(gens) > 1}
    waf_present_hours: set[int] = set()
    if single_gen_hours:
        single_dts = [datetime.fromtimestamp(h, tz=UTC) for h in single_gen_hours]
        s_filter, s_params = _cleanup_hour_filter(single_dts, start, end, column="bucket_start")
        # Probe the 1-row-per-batch shape first so binary search on (service_id, shape, bucket_start)
        # avoids full-table generic exclusion search; fall back only for hours absent from that shape.
        min_rows = (
            _execute_with_optional_settings(
                client,
                "SELECT toUInt32(toUnixTimestamp(bucket_start)) AS hour_ts, min(repair_generation) AS min_g "
                f"FROM {ROLLUP_REPAIR_TABLE} "
                f"PREWHERE service_id={{service_id:String}} AND shape='{_REPAIR_PROBE_SHAPE}' AND {s_filter} "
                "GROUP BY bucket_start",
                {"service_id": service_id, **s_params},
                _PLAN_SETTINGS,
            )
            or []
        )
        for row in min_rows:
            hour_ts = int(str(row["hour_ts"]))
            waf_present_hours.add(hour_ts)
            expected_gen = single_gen_hours.get(hour_ts)
            if expected_gen is not None and int(str(row["min_g"])) < expected_gen:
                suspect_hours.add(hour_ts)
        missing_waf_single = [h for h in single_gen_hours if h not in waf_present_hours]
        if missing_waf_single:
            m_dts = [datetime.fromtimestamp(h, tz=UTC) for h in missing_waf_single]
            m_filter, m_params = _cleanup_hour_filter(m_dts, start, end, column="bucket_start")
            fallback_min_rows = (
                _execute_with_optional_settings(
                    client,
                    "SELECT toUInt32(toUnixTimestamp(bucket_start)) AS hour_ts, min(repair_generation) AS min_g "
                    f"FROM {ROLLUP_REPAIR_TABLE} "
                    f"PREWHERE service_id={{service_id:String}} AND {m_filter} "
                    "GROUP BY bucket_start",
                    {"service_id": service_id, **m_params},
                    _PLAN_SETTINGS,
                )
                or []
            )
            for row in fallback_min_rows:
                hour_ts = int(str(row["hour_ts"]))
                expected_gen = single_gen_hours.get(hour_ts)
                if expected_gen is not None and int(str(row["min_g"])) < expected_gen:
                    suspect_hours.add(hour_ts)

    def _prune_suspect_hours(
        hours: set[int],
        *,
        shape_clause: str,
        remaining_chunks: int,
    ) -> tuple[int, int]:
        if not hours or remaining_chunks <= 0:
            return 0, remaining_chunks
        suspect_dts = [datetime.fromtimestamp(h, tz=UTC) for h in hours]
        e_filter, e_params = _cleanup_hour_filter(suspect_dts, start, end, column="bucket_start")
        r_filter, _ = _cleanup_hour_filter(suspect_dts, start, end, column="r.bucket_start")
        repair_eligible_sql = _eligible_markers_sql(bucket_filter_sql=e_filter)
        pruned = 0
        cursor: tuple[int, str] | None = None
        while remaining_chunks > 0:
            remaining_chunks -= 1
            cursor_clause = ""
            query_params: dict[str, Any] = {
                "service_id": service_id,
                "cutoff_ms": cutoff_ms,
                "limit": max_batches,
                **e_params,
            }
            if cursor is not None:
                cursor_clause = (
                    "AND (r.bucket_start > toDateTime({cursor_ts:UInt32}, 'UTC') "
                    "OR (r.bucket_start = toDateTime({cursor_ts:UInt32}, 'UTC') "
                    "AND r.batch_id > toUUID({cursor_batch:String}))) "
                )
                query_params["cursor_ts"] = cursor[0]
                query_params["cursor_batch"] = cursor[1]
            repair_rows = (
                _execute_with_optional_settings(
                    client,
                    f"WITH eligible AS (SELECT bucket_start, batch_id, max_gen FROM ({repair_eligible_sql})) "
                    "SELECT toUInt32(toUnixTimestamp(r.bucket_start)) AS hour_ts, "
                    "toString(r.batch_id) AS batch_id, "
                    "any(e.max_gen) AS max_gen "
                    f"FROM {ROLLUP_REPAIR_TABLE} AS r "
                    "INNER JOIN eligible AS e "
                    "ON r.bucket_start = e.bucket_start AND r.batch_id = e.batch_id "
                    f"PREWHERE r.service_id={{service_id:String}}{shape_clause} AND {r_filter} "
                    f"WHERE r.repair_generation < e.max_gen "
                    f"{cursor_clause}"
                    "AND (r.bucket_start, r.batch_id, r.repair_generation) NOT IN ("
                    "SELECT bucket_start, batch_id, max_gen FROM eligible"
                    ") "
                    "GROUP BY r.bucket_start, r.batch_id "
                    "ORDER BY r.bucket_start, r.batch_id "
                    "LIMIT {limit:UInt64}",
                    query_params,
                    _PLAN_SETTINGS,
                )
                or []
            )
            if not repair_rows:
                break
            chunk_repairs = [
                (int(str(row["hour_ts"])), str(UUID(str(row["batch_id"]))), int(str(row["max_gen"])))
                for row in repair_rows
                if int(str(row["max_gen"])) > 0
            ]
            if chunk_repairs:
                repair_sql, repair_params = _stale_delete_sql(ROLLUP_REPAIR_TABLE, service_id, chunk_repairs)
                _execute_with_optional_settings(client, repair_sql, repair_params, _PLAN_SETTINGS)
                pruned += len(chunk_repairs)
            if len(repair_rows) < max_batches:
                break
            last_row = repair_rows[-1]
            cursor = (int(str(last_row["hour_ts"])), str(UUID(str(last_row["batch_id"]))))
        return pruned, remaining_chunks

    repair_batches_pruned = 0
    if suspect_hours:
        unchecked_suspect = suspect_hours - set(single_gen_hours)
        if unchecked_suspect:
            u_dts = [datetime.fromtimestamp(h, tz=UTC) for h in unchecked_suspect]
            u_filter, u_params = _cleanup_hour_filter(u_dts, start, end, column="bucket_start")
            waf_rows = (
                _execute_with_optional_settings(
                    client,
                    "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour_ts "
                    f"FROM {ROLLUP_REPAIR_TABLE} "
                    f"PREWHERE service_id={{service_id:String}} AND shape='{_REPAIR_PROBE_SHAPE}' AND {u_filter}",
                    {"service_id": service_id, **u_params},
                    _PLAN_SETTINGS,
                )
                or []
            )
            for row in waf_rows:
                waf_present_hours.add(int(str(row["hour_ts"])))
        waf_suspect = suspect_hours & waf_present_hours
        fallback_suspect = suspect_hours - waf_present_hours
        pruned_waf, remaining_chunks = _prune_suspect_hours(
            waf_suspect,
            shape_clause=f" AND r.shape='{_REPAIR_PROBE_SHAPE}'",
            remaining_chunks=max_chunks,
        )
        pruned_fallback, _ = _prune_suspect_hours(
            fallback_suspect,
            shape_clause="",
            remaining_chunks=remaining_chunks,
        )
        repair_batches_pruned = pruned_waf + pruned_fallback

    marker_batches_pruned = 0
    sorted_markers = sorted(stale_markers)
    for chunk_idx in range(max_chunks):
        start_idx = chunk_idx * max_batches
        if start_idx >= len(sorted_markers):
            break
        marker_chunk = sorted_markers[start_idx : start_idx + max_batches]
        marker_sql, marker_params = _stale_delete_sql(ROLLUP_REPAIR_MARKER_TABLE, service_id, marker_chunk)
        _execute_with_optional_settings(client, marker_sql, marker_params, _PLAN_SETTINGS)
        marker_batches_pruned += len(marker_chunk)

    return RepairCleanupReport(
        service_id=service_id,
        eligible_batches=eligible_count,
        repair_batches_pruned=repair_batches_pruned,
        marker_batches_pruned=marker_batches_pruned,
    )


def _clean_sealed_hours(client: _Client, service_id: str, hours: Sequence[datetime]) -> set[datetime]:
    """Hours clean in both the settled marker table and (when non-empty) the per-batch repair markers."""
    if not hours:
        return set()
    ordered = sorted(set(hours))
    params = {
        "service_id": service_id,
        "settled_start": ordered[0],
        "settled_end": ordered[-1] + timedelta(hours=1),
    }
    try:
        settled_rows = (
            client.execute(
                "SELECT toUInt32(toUnixTimestamp(m.bucket_start)) AS hour, "
                "m.source_rows AS source_rows, m.built_at AS built_at, "
                "ifNull(d.dirty_at, toUInt64(0)) AS dirty_at "
                "FROM ("
                "SELECT service_id, bucket_start, "
                "max(generation) AS latest_generation, "
                "argMax(source_rows, generation) AS source_rows, "
                "argMax(built_at, generation) AS built_at "
                f"FROM {SETTLED_ROLLUP_MARKER_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start >= {settled_start:DateTime64(3)} "
                "AND bucket_start < {settled_end:DateTime64(3)} "
                "GROUP BY service_id, bucket_start "
                "HAVING latest_generation > 0"
                ") AS m "
                "LEFT JOIN ("
                "SELECT service_id, bucket_start, max(dirty_at) AS dirty_at "
                f"FROM {SETTLED_ROLLUP_DIRTY_TABLE} "
                "WHERE service_id={service_id:String} "
                "AND bucket_start >= {settled_start:DateTime64(3)} "
                "AND bucket_start < {settled_end:DateTime64(3)} "
                "GROUP BY service_id, bucket_start"
                ") AS d "
                "ON m.service_id = d.service_id AND m.bucket_start = d.bucket_start",
                params,
            )
            or []
        )
    except Exception:
        return set()
    wanted = {int(h.timestamp()): h for h in ordered}
    clean_nonempty: dict[datetime, int] = {}
    clean_empty: dict[datetime, int] = {}
    for row in settled_rows:
        if not isinstance(row, Mapping) or row.get("hour") is None:
            continue
        hour = wanted.get(int(str(row["hour"])))
        if hour is None:
            continue
        built_at = int(row.get("built_at") or 0)
        dirty_at = int(row.get("dirty_at") or 0)
        if built_at <= dirty_at:
            continue
        if int(row.get("source_rows") or 0) > 0:
            clean_nonempty[hour] = built_at
        else:
            clean_empty[hour] = built_at
    clean: set[datetime] = set()
    if clean_nonempty:
        ne_filter, ne_params = _hour_ranges_sql(list(clean_nonempty), "bucket_start")
        try:
            repair_rows = (
                client.execute(
                    "SELECT toUInt32(toUnixTimestamp(m.bucket_start)) AS hour, "
                    "m.built_at AS built_at, ifNull(d.dirty_at, toUInt64(0)) AS dirty_at "
                    "FROM ("
                    "SELECT service_id, bucket_start, max(built_at) AS built_at "
                    f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
                    f"WHERE service_id={{service_id:String}} AND {ne_filter} "
                    "GROUP BY service_id, bucket_start"
                    ") AS m "
                    "LEFT JOIN ("
                    "SELECT service_id, bucket_start, max(dirty_at) AS dirty_at "
                    f"FROM {HOURLY_V2_DIRTY_TABLE} "
                    f"WHERE service_id={{service_id:String}} AND {ne_filter} "
                    "GROUP BY service_id, bucket_start"
                    ") AS d "
                    "ON m.service_id = d.service_id AND m.bucket_start = d.bucket_start",
                    {"service_id": service_id, **ne_params},
                )
                or []
            )
            for row in repair_rows:
                if not isinstance(row, Mapping) or row.get("hour") is None:
                    continue
                hour = wanted.get(int(str(row["hour"])))
                if hour in clean_nonempty and int(row.get("built_at") or 0) > int(row.get("dirty_at") or 0):
                    clean.add(hour)
        except Exception:
            pass
    if clean_empty:
        em_filter, em_params = _hour_ranges_sql(list(clean_empty), "bucket_start")
        try:
            dirty_rows = (
                client.execute(
                    "SELECT toUInt32(toUnixTimestamp(bucket_start)) AS hour, max(dirty_at) AS dirty_at "
                    f"FROM {HOURLY_V2_DIRTY_TABLE} "
                    f"WHERE service_id={{service_id:String}} AND {em_filter} "
                    "GROUP BY bucket_start",
                    {"service_id": service_id, **em_params},
                )
                or []
            )
            agg_dirty = {
                wanted[int(str(row["hour"]))]: int(row.get("dirty_at") or 0)
                for row in dirty_rows
                if isinstance(row, Mapping) and row.get("hour") is not None and int(str(row["hour"])) in wanted
            }
            for hour, settled_built_at in clean_empty.items():
                if agg_dirty.get(hour, 0) < settled_built_at:
                    clean.add(hour)
        except Exception:
            pass
    return clean


def seal_recent_hours(
    client: _Client,
    service_id: str,
    *,
    days: int = 2,
    skip_recent_hours: int = 2,
    batch_size: int = 100,
    max_hours: int | None = 24,
    max_settled_hours: int = 4,
    now: datetime | None = None,
    repair_generation_factory: Callable[[], int] | None = None,
) -> SealReport:
    """Plan recent closed hours in two aggregate reads and repair any missing or mismatched slices."""
    if not _SERVICE_ID.fullmatch(service_id):
        raise ValueError("invalid service id")
    if not 1 <= days <= MAX_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_DAYS}")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}")
    if skip_recent_hours < 2:
        raise ValueError("skip_recent_hours must leave the current and previous hours untouched")
    if repair_generation_factory is None:
        raise ValueError("sealing Insights hours requires a durable repair generation factory")
    hours = hours_to_check(now or datetime.now(UTC), days, skip_recent_hours)
    already_clean = _clean_sealed_hours(client, service_id, hours)
    hours_to_plan = [hour for hour in hours if hour not in already_clean]
    plans = plan_hours(client, service_id, hours_to_plan) if hours_to_plan else []
    rewritten = 0
    skipped_clean = len(already_clean)
    clean_hours: list[datetime] = []
    for plan in plans:
        if not plan.to_delete and not plan.to_insert:
            skipped_clean += 1
            clean_hours.append(plan.hour)
            continue
        if max_hours is not None and rewritten >= max_hours:
            break

        def _read_source_checksums(
            batch_ids: Sequence[str],
            hour_start: datetime = plan.hour,
        ) -> dict[str, str]:
            return source_batch_checksums(client, service_id, hour_start, batch_ids)

        apply_hour(
            client,
            service_id,
            plan,
            batch_size,
            repair_generation=repair_generation_factory(),
            source_checksums_reader=_read_source_checksums,
            now=now,
        )
        rewritten += 1
    settled_compacted = 0
    if max_settled_hours > 0 and clean_hours and callable(getattr(client, "insert_rows", None)):
        settled_failures = 0
        for hour in clean_hours:
            if settled_compacted >= max_settled_hours or settled_failures >= max_settled_hours:
                break
            try:
                res = compact_settled_hour(
                    client,  # type: ignore[arg-type]
                    service_id,
                    hour,
                    now=now,
                    skip_recent_hours=skip_recent_hours,
                )
            except Exception as exc:
                settled_failures += 1
                logger.warning(
                    "settled insight rollup compaction failed for %s at %s: %s",
                    service_id,
                    hour.isoformat(),
                    exc,
                )
                continue
            if res.status == "compacted":
                settled_compacted += 1
            elif res.status in {"unpublished", "aborted_mismatch", "aborted_race"}:
                logger.warning(
                    "settled insight rollup compaction %s for %s at %s",
                    res.status,
                    service_id,
                    hour.isoformat(),
                )
    return SealReport(
        scanned=len(plans),
        rewritten=rewritten,
        skipped_clean=skipped_clean,
        plans=tuple(plans),
        settled_compacted=settled_compacted,
    )


def run(
    client: _Client,
    service_id: str,
    *,
    apply: bool,
    days: int = 8,
    skip_recent_hours: int = 2,
    batch_size: int = 100,
    max_hours: int | None = None,
    now: datetime | None = None,
    repair_generation_factory: Callable[[], int] | None = None,
    emit: Callable[[str], object] = lambda line: sys.stdout.write(line + "\n"),
) -> list[HourPlan]:
    if not _SERVICE_ID.fullmatch(service_id):
        raise ValueError("invalid service id")
    if not 1 <= days <= MAX_DAYS:
        raise ValueError(f"--days must be between 1 and {MAX_DAYS}")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"--batch-size must be between 1 and {MAX_BATCH_SIZE}")
    if skip_recent_hours < 2:
        raise ValueError("--skip-recent-hours must leave the current and previous hours untouched")
    plans: list[HourPlan] = []
    changed = 0
    repair_started_at = now or datetime.now(UTC)
    if apply and repair_generation_factory is None:
        raise ValueError("applying Insights repairs requires a durable repair generation factory")
    for hour in hours_to_check(repair_started_at, days, skip_recent_hours):
        if max_hours is not None and changed >= max_hours:
            emit(f"stopping after {max_hours} rewritten hour(s); run again to continue")
            break
        plan = plan_hour(client, service_id, hour)
        plans.append(plan)
        if not plan.raw_rows and not plan.orphan:
            continue
        emit(plan.summary())
        if plan.to_delete or plan.to_insert:
            changed += 1
            if apply:
                if repair_generation_factory is None:
                    raise RuntimeError("durable repair generation factory disappeared during repair")
                apply_hour(
                    client,
                    service_id,
                    plan,
                    batch_size,
                    repair_generation=repair_generation_factory(),
                )
    pending = sum(1 for plan in plans if plan.to_delete or plan.to_insert)
    emit(f"{'rewrote' if apply else 'would rewrite'} {pending} hour(s){'' if apply else ' (dry run; add --apply)'}")
    return plans


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    from backend.core.metadata.base import closing_pg_pool

    with closing_pg_pool():
        parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
        parser.add_argument("--service-id", required=True)
        parser.add_argument("--apply", action="store_true", help="write changes (default: dry run)")
        parser.add_argument("--days", type=int, default=8, help=f"hours to check, in days (1-{MAX_DAYS}, default 8)")
        parser.add_argument("--skip-recent-hours", type=int, default=2, help="newest hours to leave alone (default 2)")
        parser.add_argument("--batch-size", type=int, default=100, help="batches per statement (default 100)")
        parser.add_argument("--max-hours", type=int, default=None, help="stop after rewriting this many hours")
        args = parser.parse_args(argv)
        from backend.core.clickhouse import get_clickhouse_client

        client: Any = get_clickhouse_client()
        if client is None:
            sys.stderr.write("ClickHouse is not configured\n")
            return 2
        repair_generation_factory: Callable[[], int] | None = None
        if args.apply:
            from backend.high_scale.postgres_control import PostgresControlPlane

            from .rollup_migration import PostgresMigrationStore

            control = PostgresControlPlane()
            control.create_schema()
            repair_generation_factory = PostgresMigrationStore(control).next_repair_generation
        run(
            client,
            args.service_id,
            apply=args.apply,
            days=args.days,
            skip_recent_hours=args.skip_recent_hours,
            batch_size=args.batch_size,
            max_hours=args.max_hours,
            repair_generation_factory=repair_generation_factory,
        )
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
