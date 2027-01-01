"""Durable background lifecycle for the request Insights v2 rollup."""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

import structlog

from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale.postgres_control import (
    INSIGHTS_MIGRATION_ID,
    PostgresControlPlane,
)
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour
from backend.utils.telemetry import clear_queries, process_context_scope
from backend.utils.telemetry.logging_config import redact_error_text

from .rollup_backfill import MAX_DAYS, apply_hour, plan_hours, source_batch_checksums

MIGRATION_ID = INSIGHTS_MIGRATION_ID
_logger = structlog.get_logger(__name__)
_status_lock = threading.Lock()
_status: dict[str, dict[str, Any]] = {}


@dataclass(frozen=True)
class MigrationConfig:
    retention_days: int = MAX_DAYS
    immutable_delay_hours: int = 2
    max_hours_per_run: int = 24
    interval_seconds: float = 60.0
    lease_seconds: float = 900.0
    full_audit_interval_seconds: float = 86400.0

    @classmethod
    def from_environment(cls) -> MigrationConfig:
        config = cls(
            retention_days=int(os.getenv("INSIGHTS_V2_MIGRATION_RETENTION_DAYS", str(MAX_DAYS))),
            immutable_delay_hours=int(os.getenv("INSIGHTS_V2_IMMUTABLE_DELAY_HOURS", "2")),
            max_hours_per_run=int(os.getenv("INSIGHTS_V2_MIGRATION_MAX_HOURS", "24")),
            interval_seconds=float(os.getenv("INSIGHTS_V2_MIGRATION_INTERVAL_SECONDS", "60")),
            lease_seconds=float(os.getenv("INSIGHTS_V2_MIGRATION_LEASE_SECONDS", "900")),
            full_audit_interval_seconds=float(os.getenv("INSIGHTS_V2_FULL_AUDIT_INTERVAL_SECONDS", "86400")),
        )
        if not 1 <= config.retention_days <= MAX_DAYS:
            raise ValueError(f"INSIGHTS_V2_MIGRATION_RETENTION_DAYS must be 1..{MAX_DAYS}")
        if config.immutable_delay_hours < 2:
            raise ValueError("INSIGHTS_V2_IMMUTABLE_DELAY_HOURS must leave current and previous hours untouched")
        if config.max_hours_per_run < 1:
            raise ValueError("Insights v2 max-hours setting must be positive")
        if config.interval_seconds <= 0 or config.lease_seconds <= 0:
            raise ValueError("Insights v2 interval and lease settings must be positive")
        if config.full_audit_interval_seconds <= config.interval_seconds:
            raise ValueError("INSIGHTS_V2_FULL_AUDIT_INTERVAL_SECONDS must exceed the normal migration interval")
        return config


MigrationStatus = Literal["pending", "running", "monitoring", "failed"]


@dataclass(frozen=True)
class MigrationState:
    service_id: str
    migration_id: str
    status: MigrationStatus
    cursor_hour: datetime
    audit_hour: datetime
    next_run_at: datetime
    initial_completed_at: datetime | None = None
    audit_completed_at: datetime | None = None
    next_full_audit_at: datetime | None = None
    membership_version: str | None = None
    frontier_generation: int | None = None
    lease_owner: str | None = None
    lease_until: datetime | None = None
    lease_generation: int = 0
    hours_scanned: int = 0
    hours_changed: int = 0
    last_error: str | None = None


@dataclass(frozen=True)
class MigrationLease:
    state: MigrationState
    owner: str
    generation: int


@dataclass(frozen=True)
class ConfiguredMembership:
    version: str
    service_ids: tuple[str, ...]


@dataclass(frozen=True)
class SettledWatermark:
    service_id: str
    domain: str
    settled_through: datetime
    generation: int


class MigrationStore(Protocol):
    def claim(
        self,
        service_id: str,
        migration_id: str,
        *,
        owner: str,
        initial_cursor: datetime,
        lease_seconds: float,
        now: datetime,
    ) -> MigrationLease | None: ...

    def renew(self, lease: MigrationLease, *, lease_seconds: float, now: datetime) -> MigrationLease: ...

    def save(self, lease: MigrationLease, state: MigrationState) -> None: ...

    def fail(self, lease: MigrationLease, *, error_kind: str, next_run_at: datetime) -> None: ...

    def status(self, service_id: str, migration_id: str) -> MigrationState | None: ...

    def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership | None: ...

    def next_repair_generation(self) -> int: ...

    def settled_watermark(self, service_id: str, domain: str) -> SettledWatermark | None: ...


_STATE_COLUMNS = (
    "service_id, migration_id, status, cursor_hour, audit_hour, next_run_at, initial_completed_at, "
    "audit_completed_at, next_full_audit_at, membership_version, frontier_generation, "
    "lease_owner, lease_until, lease_generation, hours_scanned, hours_changed, last_error"
)


class PostgresMigrationStore:
    def __init__(self, control: PostgresControlPlane) -> None:
        self.control = control

    def claim(
        self,
        service_id: str,
        migration_id: str,
        *,
        owner: str,
        initial_cursor: datetime,
        lease_seconds: float,
        now: datetime,
    ) -> MigrationLease | None:
        with self.control.transaction() as connection:
            row = connection.execute(
                f"INSERT INTO high_scale_migration_state "
                "(service_id, migration_id, status, cursor_hour, audit_hour, next_run_at, lease_owner, "
                "lease_until, lease_generation) "
                "VALUES (%s, %s, 'running', %s, %s, %s, %s, "
                "clock_timestamp() + (%s * interval '1 second'), 1) "
                "ON CONFLICT (service_id, migration_id) DO UPDATE SET "
                "status='running', lease_owner=EXCLUDED.lease_owner, "
                "lease_until=clock_timestamp() + (%s * interval '1 second'), "
                "lease_generation=high_scale_migration_state.lease_generation + 1, updated_at=clock_timestamp() "
                "WHERE (high_scale_migration_state.lease_until IS NULL "
                "OR high_scale_migration_state.lease_until <= clock_timestamp()) "
                "AND high_scale_migration_state.next_run_at <= clock_timestamp() "
                f"RETURNING {_STATE_COLUMNS}",
                (
                    service_id,
                    migration_id,
                    initial_cursor,
                    initial_cursor,
                    now,
                    owner,
                    lease_seconds,
                    lease_seconds,
                ),
            ).fetchone()
        if row is None:
            return None
        state = _state_from_row(row)
        return MigrationLease(state=state, owner=owner, generation=state.lease_generation)

    def renew(self, lease: MigrationLease, *, lease_seconds: float, now: datetime) -> MigrationLease:
        with self.control.transaction() as connection:
            row = connection.execute(
                "UPDATE high_scale_migration_state SET "
                "lease_until=clock_timestamp() + (%s * interval '1 second'), updated_at=clock_timestamp() "
                "WHERE service_id=%s AND migration_id=%s AND lease_owner=%s AND lease_generation=%s "
                "AND lease_until > clock_timestamp() "
                f"RETURNING {_STATE_COLUMNS}",
                (
                    lease_seconds,
                    lease.state.service_id,
                    lease.state.migration_id,
                    lease.owner,
                    lease.generation,
                ),
            ).fetchone()
        if row is None:
            raise RuntimeError("stale Insights migration lease")
        return replace(lease, state=_state_from_row(row))

    def save(self, lease: MigrationLease, state: MigrationState) -> None:
        with self.control.transaction() as connection:
            row = connection.execute(
                "UPDATE high_scale_migration_state SET status=%s, cursor_hour=%s, audit_hour=%s, next_run_at=%s, "
                "initial_completed_at=%s, audit_completed_at=%s, next_full_audit_at=%s, "
                "membership_version=%s, frontier_generation=%s, lease_owner=NULL, "
                "lease_until=NULL, hours_scanned=%s, hours_changed=%s, last_error=%s, updated_at=clock_timestamp() "
                "WHERE service_id=%s AND migration_id=%s AND lease_owner=%s AND lease_generation=%s "
                "AND lease_until > clock_timestamp() "
                "AND (%s::bigint IS NULL OR EXISTS ("
                "SELECT 1 FROM high_scale_settled_watermarks "
                "WHERE service_id=%s AND domain='request' AND valid AND generation=%s::bigint))",
                (
                    state.status,
                    state.cursor_hour,
                    state.audit_hour,
                    state.next_run_at,
                    state.initial_completed_at,
                    state.audit_completed_at,
                    state.next_full_audit_at,
                    state.membership_version,
                    state.frontier_generation,
                    state.hours_scanned,
                    state.hours_changed,
                    state.last_error,
                    state.service_id,
                    state.migration_id,
                    lease.owner,
                    lease.generation,
                    state.frontier_generation,
                    state.service_id,
                    state.frontier_generation,
                ),
            )
            if row.rowcount != 1:
                lease_row = connection.execute(
                    "SELECT 1 FROM high_scale_migration_state "
                    "WHERE service_id=%s AND migration_id=%s AND lease_owner=%s "
                    "AND lease_generation=%s AND lease_until > clock_timestamp()",
                    (
                        state.service_id,
                        state.migration_id,
                        lease.owner,
                        lease.generation,
                    ),
                ).fetchone()
                if lease_row is not None and state.frontier_generation is not None:
                    raise StaleFrontierError("stale Insights migration frontier")
                raise LeaseLostError("stale Insights migration lease")

    def fail(self, lease: MigrationLease, *, error_kind: str, next_run_at: datetime) -> None:
        with self.control.transaction() as connection:
            row = connection.execute(
                "UPDATE high_scale_migration_state SET status='failed', lease_owner=NULL, lease_until=NULL, "
                "next_run_at=%s, last_error=%s, updated_at=clock_timestamp() "
                "WHERE service_id=%s AND migration_id=%s AND lease_owner=%s AND lease_generation=%s "
                "AND lease_until > clock_timestamp()",
                (
                    next_run_at,
                    error_kind,
                    lease.state.service_id,
                    lease.state.migration_id,
                    lease.owner,
                    lease.generation,
                ),
            )
            if row.rowcount != 1:
                raise RuntimeError("stale Insights migration lease")

    def status(self, service_id: str, migration_id: str) -> MigrationState | None:
        with self.control.transaction(read_only=True) as connection:
            row = connection.execute(
                f"SELECT {_STATE_COLUMNS} FROM high_scale_migration_state WHERE service_id=%s AND migration_id=%s",
                (service_id, migration_id),
            ).fetchone()
        return _state_from_row(row) if row is not None else None

    def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership | None:
        with self.control.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT membership_version, service_ids, conflict_version "
                "FROM high_scale_migration_desired_membership WHERE migration_id=%s",
                (migration_id,),
            ).fetchone()
        if row is None or _row_item(row, "conflict_version", 2) is not None:
            return None
        return _membership_from_row(row)

    def next_repair_generation(self) -> int:
        with self.control.transaction() as connection:
            row = connection.execute("SELECT nextval('high_scale_migration_repair_generation_seq')").fetchone()
        if row is None:
            raise RuntimeError("failed to allocate Insights repair generation")
        return int(_row_item(row, "nextval", 0))

    def settled_watermark(self, service_id: str, domain: str) -> SettledWatermark | None:
        value = self.control.settled_watermark(service_id, domain)
        if value is None:
            return None
        settled_through, generation = value
        return SettledWatermark(service_id, domain, settled_through, generation)


def _row_item(row: Mapping[str, Any] | Sequence[Any], name: str, index: int) -> Any:
    return row[name] if isinstance(row, Mapping) else row[index]


def _membership_from_row(row: Mapping[str, Any] | Sequence[Any]) -> ConfiguredMembership:
    return ConfiguredMembership(
        version=str(_row_item(row, "membership_version", 0)),
        service_ids=tuple(_row_item(row, "service_ids", 1)),
    )


def _state_from_row(row: Mapping[str, Any] | Sequence[Any]) -> MigrationState:
    names = _STATE_COLUMNS.split(", ")
    values = {name: row[name] if isinstance(row, Mapping) else row[index] for index, name in enumerate(names)}
    return MigrationState(**values)


@dataclass(frozen=True)
class MigrationRunResult:
    service_id: str
    claimed: bool
    hours_scanned: int = 0
    hours_changed: int = 0
    error_kind: str | None = None


class LeaseLostError(RuntimeError):
    pass


class StaleFrontierError(RuntimeError):
    pass


class _LeaseGuard:
    def __init__(
        self,
        store: MigrationStore,
        lease: MigrationLease,
        *,
        lease_seconds: float,
        clock: Callable[[], datetime],
    ) -> None:
        self.store = store
        self.lease_seconds = lease_seconds
        self.clock = clock
        self._lease = lease
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._lost = threading.Event()
        self._thread = threading.Thread(target=self._heartbeat, name="insights-migration-lease", daemon=True)

    @property
    def lease(self) -> MigrationLease:
        with self._lock:
            return self._lease

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=1.0)

    def fence(self) -> None:
        if self._lost.is_set():
            raise LeaseLostError("Insights migration lease lost")
        try:
            self._renew()
        except Exception as exc:
            self._lost.set()
            raise LeaseLostError("Insights migration lease lost") from exc

    def _renew(self) -> None:
        with self._lock:
            self._lease = self.store.renew(
                self._lease,
                lease_seconds=self.lease_seconds,
                now=self.clock(),
            )

    def _heartbeat(self) -> None:
        interval = max(0.01, self.lease_seconds / 3)
        while not self._stop.wait(interval):
            try:
                self._renew()
            except Exception:
                self._lost.set()
                return


def membership_version_for_configs(configured_services: Sequence[str] | Sequence[tuple[str, int]]) -> str:
    encoded = "\x1f".join(
        item if isinstance(item, str) else f"{item[0]}:{item[1]}" for item in configured_services
    ).encode()
    return hashlib.md5(encoded, usedforsecurity=False).hexdigest()


def _active_retention_start(now: datetime, retention_days: int, *, lease_seconds: float = 0.0) -> datetime:
    """Earliest whole UTC hour safe from ClickHouse's 30-day rollup bucket TTL through this run."""
    configured_start = floor_utc_hour(now) - timedelta(days=retention_days)
    ttl_horizon = ceil_utc_hour(now + timedelta(seconds=max(0.0, lease_seconds))) - timedelta(days=MAX_DAYS)
    return max(configured_start, ttl_horizon)


class RollupMigrationWorker:
    def __init__(
        self,
        client: Any,
        store: MigrationStore,
        service_ids: Sequence[str],
        *,
        owner: str,
        config: MigrationConfig | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.client = client
        self.store = store
        self.service_ids = tuple(sorted(set(service_ids)))
        self.membership_version = membership_version_for_configs(self.service_ids)
        self.owner = owner
        self.config = config or MigrationConfig.from_environment()
        self.clock = clock
        self._failure_lock = threading.Lock()
        self._failure_counts: dict[tuple[str, str], int] = {}

    def _record_failure_backoff(self, service_id: str) -> tuple[int, float]:
        key = (service_id, MIGRATION_ID)
        with self._failure_lock:
            count = self._failure_counts.get(key, 0) + 1
            self._failure_counts[key] = count
        cap = max(self.config.interval_seconds, 1800.0)
        return count, min(cap, self.config.interval_seconds * (2 ** min(count - 1, 5)))

    def _reset_failure_backoff(self, service_id: str) -> None:
        with self._failure_lock:
            self._failure_counts.pop((service_id, MIGRATION_ID), None)

    def run_once(self) -> dict[str, MigrationRunResult]:
        results: dict[str, MigrationRunResult] = {}
        for service_id in self.service_ids:
            try:
                results[service_id] = self._run_service(service_id)
            except Exception as exc:
                results[service_id] = MigrationRunResult(
                    service_id=service_id,
                    claimed=True,
                    error_kind=type(exc).__name__,
                )
        return results

    def _run_service(self, service_id: str) -> MigrationRunResult:
        now = self.clock()
        retention_start = _active_retention_start(
            now, self.config.retention_days, lease_seconds=self.config.lease_seconds
        )
        lease = self.store.claim(
            service_id,
            MIGRATION_ID,
            owner=self.owner,
            initial_cursor=retention_start,
            lease_seconds=self.config.lease_seconds,
            now=now,
        )
        if lease is None:
            current = self.store.status(service_id, MIGRATION_ID)
            if current is not None:
                _publish_status(current, run_hours_scanned=0, run_hours_changed=0)
            _logger.debug("insights.rollup_migration.skip", service_id=service_id, reason="lease_or_schedule")
            return MigrationRunResult(service_id=service_id, claimed=False)
        started = time.monotonic()
        scanned = changed = 0
        guard = _LeaseGuard(
            self.store,
            lease,
            lease_seconds=self.config.lease_seconds,
            clock=self.clock,
        )
        guard.start()
        try:
            state = lease.state
            _publish_status(state, run_hours_scanned=0, run_hours_changed=0)
            watermark = self.store.settled_watermark(service_id, "request")
            time_cutoff = floor_utc_hour(now) - timedelta(hours=self.config.immutable_delay_hours)
            cutoff = (
                min(time_cutoff, floor_utc_hour(watermark.settled_through - timedelta(microseconds=1)))
                if watermark is not None
                else retention_start - timedelta(hours=1)
            )
            cursor = max(state.cursor_hour, retention_start)
            forward_hours: list[datetime] = []
            while len(forward_hours) < self.config.max_hours_per_run and cursor <= cutoff:
                forward_hours.append(cursor)
                cursor += timedelta(hours=1)
            if forward_hours:
                if watermark is None:
                    raise RuntimeError("migration hours selected without a settled watermark")
                changed += self._repair_hours(service_id, forward_hours, guard, watermark)
                scanned += len(forward_hours)
            initial_completed_at = state.initial_completed_at
            if watermark is not None and cursor > cutoff and initial_completed_at is None:
                initial_completed_at = now

            desired_membership = self.store.configured_membership(MIGRATION_ID, now=now)
            desired_version = (
                desired_membership.version
                if desired_membership is not None and service_id in desired_membership.service_ids
                else None
            )
            initial_enrollment = desired_version is not None and state.membership_version is None
            audit_cursor = retention_start if initial_enrollment else max(state.audit_hour, retention_start)
            audit_completed_at = state.audit_completed_at
            frontier_generation = state.frontier_generation if audit_completed_at is not None else None
            if initial_enrollment:
                audit_completed_at = None
                frontier_generation = None
            persisted_membership_version = desired_version
            next_full_audit_at = state.next_full_audit_at
            audit_hours: list[datetime] = []
            audit_due = (
                watermark is not None
                and desired_version is not None
                and initial_completed_at is not None
                and (audit_completed_at is None or next_full_audit_at is None or next_full_audit_at <= now)
            )
            while audit_due and scanned + len(audit_hours) < self.config.max_hours_per_run and audit_cursor <= cutoff:
                audit_hours.append(audit_cursor)
                audit_cursor += timedelta(hours=1)
            if audit_hours:
                if watermark is None:
                    raise RuntimeError("audit hours selected without a settled watermark")
                changed += self._repair_hours(service_id, audit_hours, guard, watermark)
                scanned += len(audit_hours)
            if audit_due and audit_cursor > cutoff:
                if watermark is None:
                    raise RuntimeError("audit completed without a settled watermark")
                current_membership = self.store.configured_membership(MIGRATION_ID, now=self.clock())
                if current_membership is None or service_id not in current_membership.service_ids:
                    raise RuntimeError("desired migration membership changed during full audit")
                persisted_membership_version = current_membership.version
                audit_completed_at = now
                frontier_generation = watermark.generation
                audit_cursor = retention_start
                next_full_audit_at = now + timedelta(seconds=self.config.full_audit_interval_seconds)

            status: MigrationStatus = "monitoring" if initial_completed_at is not None else "pending"
            saved = replace(
                state,
                status=status,
                cursor_hour=cursor,
                audit_hour=audit_cursor,
                next_run_at=now + timedelta(seconds=self.config.interval_seconds),
                initial_completed_at=initial_completed_at,
                audit_completed_at=audit_completed_at,
                next_full_audit_at=next_full_audit_at,
                membership_version=(
                    persisted_membership_version
                    if (persisted_membership_version is not None and (audit_completed_at is not None or audit_due))
                    else state.membership_version
                ),
                frontier_generation=frontier_generation,
                hours_scanned=state.hours_scanned + scanned,
                hours_changed=state.hours_changed + changed,
                last_error=None,
            )
            released = replace(saved, lease_owner=None, lease_until=None)
            if self.store.settled_watermark(service_id, "request") != watermark:
                raise StaleFrontierError("request settled frontier changed before Insights migration state save")
            guard.fence()
            self.store.save(guard.lease, released)
            self._reset_failure_backoff(service_id)
            guard.stop()
            _publish_status(released, run_hours_scanned=scanned, run_hours_changed=changed)
            _logger.info(
                "insights.rollup_migration.end",
                service_id=service_id,
                migration_id=MIGRATION_ID,
                duration_ms=round((time.monotonic() - started) * 1000, 1),
                hours_scanned=scanned,
                hours_changed=changed,
                cursor_hour=cursor.isoformat(),
                status=status,
            )
            return MigrationRunResult(service_id=service_id, claimed=True, hours_scanned=scanned, hours_changed=changed)
        except StaleFrontierError:
            guard.stop()
            rescheduled = replace(
                state,
                status="pending",
                next_run_at=now + timedelta(seconds=self.config.interval_seconds),
                audit_completed_at=None,
                next_full_audit_at=None,
                frontier_generation=None,
                lease_owner=None,
                lease_until=None,
                last_error=None,
            )
            try:
                guard.fence()
                self.store.save(guard.lease, rescheduled)
            except LeaseLostError:
                pass
            current = self.store.status(service_id, MIGRATION_ID)
            if current is not None:
                _publish_status(current, run_hours_scanned=scanned, run_hours_changed=changed)
            _logger.warning(
                "insights.rollup_migration.frontier_changed",
                service_id=service_id,
                migration_id=MIGRATION_ID,
                duration_ms=round((time.monotonic() - started) * 1000, 1),
            )
            return MigrationRunResult(
                service_id=service_id,
                claimed=True,
                hours_scanned=scanned,
                hours_changed=changed,
                error_kind="StaleFrontierError",
            )
        except LeaseLostError:
            guard.stop()
            current = self.store.status(service_id, MIGRATION_ID)
            if current is not None:
                _publish_status(current, run_hours_scanned=scanned, run_hours_changed=changed)
            _logger.warning(
                "insights.rollup_migration.lease_lost",
                service_id=service_id,
                migration_id=MIGRATION_ID,
                duration_ms=round((time.monotonic() - started) * 1000, 1),
            )
            return MigrationRunResult(
                service_id=service_id,
                claimed=True,
                hours_scanned=scanned,
                hours_changed=changed,
                error_kind="LeaseLostError",
            )
        except Exception as exc:
            guard.stop()
            failure_count, backoff_seconds = self._record_failure_backoff(service_id)
            retry_base = max(now, self.clock())
            try:
                guard.fence()
                self.store.fail(
                    guard.lease,
                    error_kind=type(exc).__name__,
                    next_run_at=retry_base + timedelta(seconds=backoff_seconds),
                )
            except LeaseLostError:
                pass
            failed = self.store.status(service_id, MIGRATION_ID)
            if failed is not None:
                _publish_status(failed, run_hours_scanned=scanned, run_hours_changed=changed)
            _logger.error(
                "insights.rollup_migration.error",
                service_id=service_id,
                migration_id=MIGRATION_ID,
                duration_ms=round((time.monotonic() - started) * 1000, 1),
                failure_count=failure_count,
                retry_in_seconds=round(backoff_seconds, 1),
                error_kind=type(exc).__name__,
                error_message=redact_error_text(exc)[:500],
            )
            raise

    def _repair_hours(
        self,
        service_id: str,
        hours: Sequence[datetime],
        guard: _LeaseGuard,
        watermark: SettledWatermark,
    ) -> int:
        def fence() -> None:
            guard.fence()
            if self.store.settled_watermark(service_id, "request") != watermark:
                raise RuntimeError("request settled watermark changed during Insights repair")

        changed = 0
        fence()
        for plan in plan_hours(self.client, service_id, hours, chunk_hours=1):
            if not plan.to_delete and not plan.to_insert:
                continue

            def read_source_checksums(
                batch_ids: Sequence[str],
                hour_start: datetime = plan.hour,
            ) -> dict[str, str]:
                return source_batch_checksums(self.client, service_id, hour_start, batch_ids)

            apply_hour(
                self.client,
                service_id,
                plan,
                batch_size=100,
                repair_generation=self.store.next_repair_generation(),
                before_mutation=fence,
                source_checksums_reader=read_source_checksums,
            )
            fence()
            verified = plan_hours(self.client, service_id, [plan.hour], chunk_hours=1)[0]
            if verified.to_delete or verified.to_insert:
                raise RuntimeError(f"Insights v2 migration verification failed for {service_id} at {plan.hour:%FT%TZ}")
            changed += 1
        fence()
        return changed


def _publish_status(state: MigrationState, *, run_hours_scanned: int, run_hours_changed: int) -> None:
    payload = _state_payload(state)
    payload["run_hours_scanned"] = run_hours_scanned
    payload["run_hours_changed"] = run_hours_changed
    with _status_lock:
        _status[state.service_id] = payload


def _state_payload(state: MigrationState) -> dict[str, Any]:
    payload = asdict(state)
    for key, value in tuple(payload.items()):
        if isinstance(value, datetime):
            payload[key] = value.isoformat()
    return payload


def migration_status_snapshot(
    service_id: str,
    *,
    store: MigrationStore | None = None,
) -> dict[str, Any] | None:
    durable = store.status(service_id, MIGRATION_ID) if store is not None else None
    watermark = store.settled_watermark(service_id, "request") if store is not None else None
    with _status_lock:
        cached = _status.get(service_id)
        payload = dict(cached) if cached is not None else None
    if durable is not None:
        run_scanned = int(payload.get("run_hours_scanned", 0)) if payload is not None else 0
        run_changed = int(payload.get("run_hours_changed", 0)) if payload is not None else 0
        payload = _state_payload(durable)
        payload["run_hours_scanned"] = run_scanned
        payload["run_hours_changed"] = run_changed
    if payload is None:
        return None
    if watermark is not None:
        payload["settled_through"] = watermark.settled_through.isoformat()
        payload["settled_watermark_generation"] = watermark.generation
        payload["source_frontier_through"] = watermark.settled_through.isoformat()
        payload["source_frontier_generation"] = watermark.generation
    return payload


def durable_migration_status_snapshot(service_id: str) -> dict[str, Any] | None:
    return migration_status_snapshot(
        service_id,
        store=PostgresMigrationStore(PostgresControlPlane()),
    )


def start_rollup_migration_worker(
    client: Any,
    service_ids: Sequence[str],
    stop_event: threading.Event,
) -> threading.Thread:
    config = MigrationConfig.from_environment()
    owner = os.getenv("POD_NAME", "").strip() or f"backend-{os.getpid()}"
    requested_services = tuple(sorted(set(service_ids)))

    def _run() -> None:
        with process_context_scope("background:insights_rollup_migration"), workload_scope(BACKGROUND_WORKLOAD):
            store: PostgresMigrationStore | None = None
            worker: RollupMigrationWorker | None = None
            active_membership_version: str | None = None
            while not stop_event.is_set():
                clear_queries()
                try:
                    if store is None:
                        control = PostgresControlPlane()
                        control.create_schema()
                        store = PostgresMigrationStore(control)
                    membership = store.configured_membership(MIGRATION_ID, now=datetime.now(UTC))
                    if membership is None:
                        _logger.warning(
                            "insights.rollup_migration.membership_wait",
                            migration_id=MIGRATION_ID,
                            requested_service_count=len(requested_services),
                        )
                        worker = None
                        active_membership_version = None
                        stop_event.wait(config.interval_seconds)
                        continue
                    if worker is None or active_membership_version != membership.version:
                        worker = RollupMigrationWorker(
                            client,
                            store,
                            membership.service_ids,
                            owner=owner,
                            config=config,
                        )
                        active_membership_version = membership.version
                        _logger.info(
                            "insights.rollup_migration.membership_loaded",
                            migration_id=MIGRATION_ID,
                            membership_version=membership.version,
                            service_count=len(membership.service_ids),
                        )
                    worker.run_once()
                except Exception:
                    _logger.exception("insights.rollup_migration.loop_error")
                    store = None
                    worker = None
                    active_membership_version = None
                stop_event.wait(config.interval_seconds)

    thread = threading.Thread(target=_run, name="insights-rollup-migration", daemon=True)
    thread.start()
    return thread
