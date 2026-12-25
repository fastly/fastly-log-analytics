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
import re
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from backend.utils.date_utils import floor_utc_hour

from .rollup import ROLLUP_INSERT_COLUMNS, ROLLUP_SHAPES, ROLLUP_TABLE, rollup_select_sql

ROLLUP_REPAIR_TABLE = "request_insight_hourly_v2_repair"
ROLLUP_REPAIR_MARKER_TABLE = "request_insight_hourly_v2_repair_marker"

MAX_DAYS = 30
MAX_BATCH_SIZE = 500
_SERVICE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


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


def plan_hour(client: _Client, service_id: str, hour: datetime) -> HourPlan:
    params = {"service_id": service_id, "hour_start": hour, "hour_end": hour + timedelta(hours=1)}
    raw_rows = client.execute(
        "SELECT toString(batch_id) AS batch_id, count() AS row_count, "
        f"{_source_checksum_sql()} AS source_checksum FROM request_facts "
        f"WHERE {_hour_range('event_timestamp')} GROUP BY batch_id",
        params,
    )
    rollup_rows = client.execute(
        "SELECT toString(r.batch_id) AS batch_id, r.shape, sum(r.row_count) AS row_count, "
        "any(m.source_checksum) AS source_checksum "
        f"FROM {ROLLUP_TABLE} AS r "
        "LEFT JOIN (SELECT service_id, bucket_start, batch_id, source_checksum "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} FINAL) AS m "
        "ON r.service_id=m.service_id AND r.bucket_start=m.bucket_start AND r.batch_id=m.batch_id "
        "WHERE r.service_id={service_id:String} "
        "AND r.bucket_start >= {hour_start:DateTime64(3)} AND r.bucket_start < {hour_end:DateTime64(3)} "
        "GROUP BY batch_id, shape",
        params,
    )
    return _plan_from_rows(hour, raw_rows, rollup_rows)


def source_batch_checksum(client: _Client, service_id: str, hour: datetime, batch_id: str) -> str:
    rows = client.execute(
        "SELECT "
        f"{_source_checksum_sql()} AS source_checksum FROM request_facts "
        f"WHERE {_hour_range('event_timestamp')} AND batch_id=toUUID({{batch_id:String}}) "
        "GROUP BY batch_id",
        {
            "service_id": service_id,
            "hour_start": hour,
            "hour_end": hour + timedelta(hours=1),
            "batch_id": str(UUID(batch_id)),
        },
    )
    return str(rows[0]["source_checksum"]) if rows else "absent"


def plan_hours(client: _Client, service_id: str, hours: Sequence[datetime]) -> list[HourPlan]:
    """Plan a retained-history migration with two aggregate reads instead of one pair per hour."""
    if not hours:
        return []
    params = {
        "service_id": service_id,
        "range_start": min(hours),
        "range_end": max(hours) + timedelta(hours=1),
    }
    raw_rows = client.execute(
        "SELECT toStartOfHour(event_timestamp) AS hour, toString(batch_id) AS batch_id, count() AS row_count, "
        f"{_source_checksum_sql()} AS source_checksum "
        "FROM request_facts WHERE service_id={service_id:String} "
        "AND event_timestamp >= {range_start:DateTime64(3)} AND event_timestamp < {range_end:DateTime64(3)} "
        "GROUP BY hour, batch_id",
        params,
    )
    rollup_rows = client.execute(
        f"SELECT r.bucket_start AS hour, toString(r.batch_id) AS batch_id, r.shape, "
        "sum(r.row_count) AS row_count, any(m.source_checksum) AS source_checksum "
        f"FROM {ROLLUP_TABLE} AS r "
        "LEFT JOIN (SELECT service_id, bucket_start, batch_id, source_checksum "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} FINAL) AS m "
        "ON r.service_id=m.service_id AND r.bucket_start=m.bucket_start AND r.batch_id=m.batch_id "
        "WHERE r.service_id={service_id:String} "
        "AND r.bucket_start >= {range_start:DateTime64(3)} AND r.bucket_start < {range_end:DateTime64(3)} "
        "GROUP BY hour, batch_id, shape",
        params,
    )
    raw_by_hour: dict[datetime, list[dict]] = {}
    rolled_by_hour: dict[datetime, list[dict]] = {}
    for row in raw_rows:
        raw_by_hour.setdefault(_hour_value(row["hour"]), []).append(row)
    for row in rollup_rows:
        rolled_by_hour.setdefault(_hour_value(row["hour"]), []).append(row)
    return [_plan_from_rows(hour, raw_by_hour.get(hour, []), rolled_by_hour.get(hour, [])) for hour in hours]


def _source_checksum_sql() -> str:
    source = (
        "cityHash64(toString(tuple(publication_state, url, country, "
        "custom_fields['status'], custom_fields['cache'], custom_fields['transport'], custom_fields['ost'], "
        "custom_fields['p_type'], custom_fields['method'], custom_fields['c_type'], custom_fields['c_speed'], "
        "custom_fields['city'], custom_fields['region'], custom_fields['asn'], custom_fields['ua'], "
        "custom_fields['referer'], custom_fields['waf_sig'], custom_fields['sample_prob'])))"
    )
    return f"concat(toString(count()), ':', toString(sum({source})), ':', toString(groupBitXor({source})))"


def _deduplication_token(
    service_id: str,
    hour: datetime,
    batch_id: str,
    source_checksum: str,
    repair_generation: int,
    operation: str,
) -> str:
    value = (
        f"insights-v2-repair:{operation}:{service_id}:{hour.isoformat()}:{batch_id}:"
        f"{source_checksum}:{repair_generation}"
    )
    return hashlib.sha256(value.encode()).hexdigest()


def apply_hour(
    client: _Client,
    service_id: str,
    plan: HourPlan,
    batch_size: int,
    *,
    repair_generation: int = 0,
    before_mutation: Callable[[], object] | None = None,
    source_checksum_reader: Callable[[str], str] | None = None,
) -> None:
    if repair_generation < 0:
        raise ValueError("repair_generation must be non-negative")
    for raw_batch_id in plan.to_delete + plan.missing:
        batch_id = str(UUID(raw_batch_id))
        source_checksum = plan.source_checksums.get(batch_id, "absent")
        params = {
            "service_id": service_id,
            "hour_start": plan.hour,
            "hour_end": plan.hour + timedelta(hours=1),
            "batch_id": batch_id,
            "repair_generation": repair_generation,
            "source_checksum": source_checksum,
        }
        expected_source_checksum = source_checksum

        def verify_source_snapshot() -> None:
            if source_checksum_reader is None:
                return
            actual = source_checksum_reader(batch_id)
            if actual != expected_source_checksum:
                raise RuntimeError(f"Insights repair source snapshot changed for {service_id} at {plan.hour:%FT%TZ}")

        if batch_id in plan.to_insert:
            if before_mutation is not None:
                before_mutation()
            verify_source_snapshot()
            where = f"{_hour_range('event_timestamp')} AND batch_id = toUUID({{batch_id:String}})"
            client.execute(
                f"INSERT INTO {ROLLUP_REPAIR_TABLE} "
                f"({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
                f"SELECT *, {{repair_generation:UInt64}}, {{source_checksum:String}} "
                f"FROM ({rollup_select_sql(where)})",
                params,
                settings={
                    "insert_deduplication_token": _deduplication_token(
                        service_id,
                        plan.hour,
                        batch_id,
                        source_checksum,
                        repair_generation,
                        "rows",
                    )
                },
            )
        if before_mutation is not None:
            before_mutation()
        verify_source_snapshot()
        client.execute(
            f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
            "(service_id, bucket_start, batch_id, repair_generation, source_checksum) "
            "SELECT {service_id:String}, {hour_start:DateTime64(3)}, toUUID({batch_id:String}), "
            "{repair_generation:UInt64}, {source_checksum:String}",
            params,
            settings={
                "insert_deduplication_token": _deduplication_token(
                    service_id,
                    plan.hour,
                    batch_id,
                    source_checksum,
                    repair_generation,
                    "marker",
                )
            },
        )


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


def seal_recent_hours(
    client: _Client,
    service_id: str,
    *,
    days: int = 2,
    skip_recent_hours: int = 2,
    batch_size: int = 100,
    max_hours: int | None = 24,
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
    plans = plan_hours(client, service_id, hours)
    rewritten = 0
    skipped_clean = 0
    for plan in plans:
        if not plan.to_delete and not plan.to_insert:
            skipped_clean += 1
            continue
        if max_hours is not None and rewritten >= max_hours:
            break

        def _read_source_checksum(batch_id: str, hour_start: datetime = plan.hour) -> str:
            return source_batch_checksum(client, service_id, hour_start, batch_id)

        apply_hour(
            client,
            service_id,
            plan,
            batch_size,
            repair_generation=repair_generation_factory(),
            source_checksum_reader=_read_source_checksum,
        )
        rewritten += 1
    return SealReport(scanned=len(plans), rewritten=rewritten, skipped_clean=skipped_clean, plans=tuple(plans))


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


def main(argv: Sequence[str] | None = None) -> int:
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
