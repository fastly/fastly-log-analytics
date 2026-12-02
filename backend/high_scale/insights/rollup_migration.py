"""Durable background lifecycle for the request Insights v2 rollup."""

from __future__ import annotations

import hashlib
import os
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

import structlog

from backend.high_scale.postgres_control import (
    INSIGHTS_MIGRATION_ID,
    MIGRATION_MEMBERSHIP_LOCK_KEY,
    PostgresControlPlane,
)
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour
from backend.utils.telemetry import process_context_scope

from .rollup_backfill import MAX_DAYS, apply_hour, plan_hour, plan_hours, source_batch_checksum

MIGRATION_ID = INSIGHTS_MIGRATION_ID
RETIREMENT_SERVICE = "__all__"
_RETIREMENT_ID = f"{MIGRATION_ID}:retirement"
MEMBERSHIP_LOCK_KEY = MIGRATION_MEMBERSHIP_LOCK_KEY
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
    rollback_hours: int = 168
    retire_v1_mv: bool = False
    drop_v1_table: bool = False
    v1_table_retention_hours: int = 720
    full_audit_interval_seconds: float = 86400.0

    @classmethod
    def from_environment(cls) -> MigrationConfig:
        config = cls(
            retention_days=int(os.getenv("INSIGHTS_V2_MIGRATION_RETENTION_DAYS", str(MAX_DAYS))),
            immutable_delay_hours=int(os.getenv("INSIGHTS_V2_IMMUTABLE_DELAY_HOURS", "2")),
            max_hours_per_run=int(os.getenv("INSIGHTS_V2_MIGRATION_MAX_HOURS", "24")),
            interval_seconds=float(os.getenv("INSIGHTS_V2_MIGRATION_INTERVAL_SECONDS", "60")),
            lease_seconds=float(os.getenv("INSIGHTS_V2_MIGRATION_LEASE_SECONDS", "900")),
            rollback_hours=int(os.getenv("INSIGHTS_V2_ROLLBACK_HOURS", "168")),
            retire_v1_mv=_env_flag("INSIGHTS_V2_RETIRE_V1_MV"),
            drop_v1_table=_env_flag("INSIGHTS_V2_DROP_V1_TABLE"),
            v1_table_retention_hours=int(os.getenv("INSIGHTS_V2_V1_TABLE_RETENTION_HOURS", "720")),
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
        if config.retire_v1_mv and config.rollback_hours < 1:
            raise ValueError("INSIGHTS_V2_ROLLBACK_HOURS must be positive when v1 retirement is enabled")
        if config.drop_v1_table and not config.retire_v1_mv:
            raise ValueError("INSIGHTS_V2_DROP_V1_TABLE requires INSIGHTS_V2_RETIRE_V1_MV")
        if config.v1_table_retention_hours < 1:
            raise ValueError("INSIGHTS_V2_V1_TABLE_RETENTION_HOURS must be positive")
        if config.full_audit_interval_seconds <= config.interval_seconds:
            raise ValueError("INSIGHTS_V2_FULL_AUDIT_INTERVAL_SECONDS must exceed the normal migration interval")
        return config


def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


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
    rollback_until: datetime | None = None
    next_full_audit_at: datetime | None = None
    membership_version: str | None = None
    frontier_generation: int | None = None
    v1_mv_retired_at: datetime | None = None
    v1_table_retired_at: datetime | None = None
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


class LockedMembership(Protocol):
    def revalidate(self) -> ConfiguredMembership: ...

    def service_states(self, migration_id: str, service_ids: tuple[str, ...]) -> list[MigrationState]: ...

    def service_frontiers(self, service_ids: tuple[str, ...]) -> list[SettledWatermark]: ...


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

    def locked_membership(self, migration_id: str) -> AbstractContextManager[LockedMembership | None]: ...

    def next_repair_generation(self) -> int: ...

    def settled_watermark(self, service_id: str, domain: str) -> SettledWatermark | None: ...


_STATE_COLUMNS = (
    "service_id, migration_id, status, cursor_hour, audit_hour, next_run_at, initial_completed_at, "
    "audit_completed_at, rollback_until, next_full_audit_at, membership_version, frontier_generation, "
    "v1_mv_retired_at, v1_table_retired_at, lease_owner, lease_until, lease_generation, hours_scanned, "
    "hours_changed, last_error"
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
                "initial_completed_at=%s, audit_completed_at=%s, rollback_until=%s, next_full_audit_at=%s, "
                "membership_version=%s, frontier_generation=%s, v1_mv_retired_at=%s, v1_table_retired_at=%s, "
                "lease_owner=NULL, "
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
                    state.rollback_until,
                    state.next_full_audit_at,
                    state.membership_version,
                    state.frontier_generation,
                    state.v1_mv_retired_at,
                    state.v1_table_retired_at,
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
                raise RuntimeError("stale Insights migration lease")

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

    @contextmanager
    def locked_membership(self, migration_id: str):
        with self.control.transaction() as connection:
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (MEMBERSHIP_LOCK_KEY,))
            row = connection.execute(
                "SELECT membership_version, service_ids, conflict_version "
                "FROM high_scale_migration_desired_membership WHERE migration_id=%s FOR UPDATE",
                (migration_id,),
            ).fetchone()
            if row is None or _row_item(row, "conflict_version", 2) is not None:
                yield None
                return
            pinned = _membership_from_row(row)
            yield _PostgresLockedMembership(connection, migration_id, pinned)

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


class _PostgresLockedMembership:
    def __init__(self, connection: Any, migration_id: str, pinned: ConfiguredMembership) -> None:
        self.connection = connection
        self.migration_id = migration_id
        self.pinned = pinned

    def revalidate(self) -> ConfiguredMembership:
        row = self.connection.execute(
            "SELECT membership_version, service_ids, conflict_version "
            "FROM high_scale_migration_desired_membership WHERE migration_id=%s",
            (self.migration_id,),
        ).fetchone()
        if row is None or _row_item(row, "conflict_version", 2) is not None or _membership_from_row(row) != self.pinned:
            raise RuntimeError("desired migration membership changed")
        configured_rows = self.connection.execute(
            "SELECT service_id, revision FROM service_configs ORDER BY service_id"
        ).fetchall()
        configured = ConfiguredMembership(
            membership_version_for_configs(tuple((str(item[0]), int(item[1])) for item in configured_rows)),
            tuple(str(item[0]) for item in configured_rows),
        )
        if configured != self.pinned:
            raise RuntimeError("durable service configuration changed")
        return self.pinned

    def service_states(self, migration_id: str, service_ids: tuple[str, ...]) -> list[MigrationState]:
        self.revalidate()
        rows = self.connection.execute(
            f"SELECT {_STATE_COLUMNS} FROM high_scale_migration_state "  # nosec B608
            "WHERE migration_id=%s AND service_id = ANY(%s) ORDER BY service_id FOR UPDATE",
            (migration_id, list(service_ids)),
        ).fetchall()
        return [_state_from_row(row) for row in rows]

    def service_frontiers(self, service_ids: tuple[str, ...]) -> list[SettledWatermark]:
        self.revalidate()
        rows = self.connection.execute(
            "SELECT service_id, domain, settled_through, generation "
            "FROM high_scale_settled_watermarks "
            "WHERE domain='request' AND valid AND service_id = ANY(%s) ORDER BY service_id FOR UPDATE",
            (list(service_ids),),
        ).fetchall()
        return [
            SettledWatermark(
                service_id=str(_row_item(row, "service_id", 0)),
                domain=str(_row_item(row, "domain", 1)),
                settled_through=_row_item(row, "settled_through", 2),
                generation=int(_row_item(row, "generation", 3)),
            )
            for row in rows
        ]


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
        try:
            self._retire_v1_if_safe()
        except Exception as exc:
            _logger.error("insights.rollup_migration.retirement_error", error_kind=type(exc).__name__)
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
            rollback_until = state.rollback_until
            if watermark is not None and cursor > cutoff and initial_completed_at is None:
                initial_completed_at = now

            desired_membership = self.store.configured_membership(MIGRATION_ID, now=now)
            desired_version = (
                desired_membership.version
                if desired_membership is not None and service_id in desired_membership.service_ids
                else None
            )
            membership_changed = desired_version is not None and state.membership_version != desired_version
            audit_cursor = retention_start if membership_changed else max(state.audit_hour, retention_start)
            audit_completed_at = state.audit_completed_at
            frontier_generation = state.frontier_generation if audit_completed_at is not None else None
            if membership_changed:
                audit_completed_at = None
                rollback_until = None
                frontier_generation = None
            first_full_audit_pending = audit_completed_at is None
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
                if current_membership is None or current_membership.version != desired_version:
                    raise RuntimeError("desired migration membership changed during full audit")
                audit_completed_at = now
                frontier_generation = watermark.generation
                audit_cursor = retention_start
                next_full_audit_at = now + timedelta(seconds=self.config.full_audit_interval_seconds)
                if first_full_audit_pending:
                    verified_rollback_until = now + timedelta(hours=self.config.rollback_hours)
                    rollback_until = max(rollback_until or verified_rollback_until, verified_rollback_until)

            status: MigrationStatus = "monitoring" if initial_completed_at is not None else "pending"
            saved = replace(
                state,
                status=status,
                cursor_hour=cursor,
                audit_hour=audit_cursor,
                next_run_at=now + timedelta(seconds=self.config.interval_seconds),
                initial_completed_at=initial_completed_at,
                audit_completed_at=audit_completed_at,
                rollback_until=rollback_until,
                next_full_audit_at=next_full_audit_at,
                membership_version=desired_version if audit_completed_at is not None else state.membership_version,
                frontier_generation=frontier_generation,
                hours_scanned=state.hours_scanned + scanned,
                hours_changed=state.hours_changed + changed,
                last_error=None,
            )
            released = replace(saved, lease_owner=None, lease_until=None)
            if self.store.settled_watermark(service_id, "request") != watermark:
                raise RuntimeError("request settled frontier changed before Insights migration state save")
            guard.fence()
            self.store.save(guard.lease, released)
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
            try:
                guard.fence()
                self.store.fail(
                    guard.lease,
                    error_kind=type(exc).__name__,
                    next_run_at=now + timedelta(seconds=self.config.interval_seconds),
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
                error_kind=type(exc).__name__,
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
        for plan in plan_hours(self.client, service_id, hours):
            if not plan.to_delete and not plan.to_insert:
                continue

            def read_source_checksum(batch_id: str) -> str:
                return source_batch_checksum(self.client, service_id, plan.hour, batch_id)

            apply_hour(
                self.client,
                service_id,
                plan,
                batch_size=100,
                repair_generation=self.store.next_repair_generation(),
                before_mutation=fence,
                source_checksum_reader=read_source_checksum,
            )
            fence()
            verified = plan_hour(self.client, service_id, plan.hour)
            if verified.to_delete or verified.to_insert:
                raise RuntimeError(f"Insights v2 migration verification failed for {service_id} at {plan.hour:%FT%TZ}")
            changed += 1
        fence()
        return changed

    def _retire_v1_if_safe(self) -> None:
        if not self.config.retire_v1_mv:
            return
        now = self.clock()
        membership = self.store.configured_membership(MIGRATION_ID, now=now)
        if membership is None:
            return
        if self._retirement_states(membership, now) is None:
            return
        retention_start = _active_retention_start(
            now, self.config.retention_days, lease_seconds=self.config.lease_seconds
        )
        lease = self.store.claim(
            RETIREMENT_SERVICE,
            _RETIREMENT_ID,
            owner=self.owner,
            initial_cursor=retention_start,
            lease_seconds=self.config.lease_seconds,
            now=now,
        )
        if lease is None:
            return
        state = lease.state
        guard = _LeaseGuard(
            self.store,
            lease,
            lease_seconds=self.config.lease_seconds,
            clock=self.clock,
        )
        guard.start()
        try:
            with self.store.locked_membership(MIGRATION_ID) as locked:
                if locked is None:
                    guard.fence()
                    self.store.save(
                        guard.lease,
                        replace(state, next_run_at=now + timedelta(seconds=self.config.interval_seconds)),
                    )
                    guard.stop()
                    return
                membership = locked.revalidate()
                states = self._retirement_states(
                    membership,
                    now,
                    locked.service_states(MIGRATION_ID, membership.service_ids),
                    locked.service_frontiers(membership.service_ids),
                )
                if states is None:
                    guard.fence()
                    self.store.save(
                        guard.lease,
                        replace(state, next_run_at=now + timedelta(seconds=self.config.interval_seconds)),
                    )
                    guard.stop()
                    return
                if state.v1_mv_retired_at is None:
                    membership = locked.revalidate()
                    states = self._retirement_states(
                        membership,
                        now,
                        locked.service_states(MIGRATION_ID, membership.service_ids),
                        locked.service_frontiers(membership.service_ids),
                    )
                    if states is None:
                        raise RuntimeError("Insights migration state changed before v1 view retirement")
                    guard.fence()
                    self.client.execute("DROP VIEW IF EXISTS request_insight_hourly_mv")
                    state = replace(state, v1_mv_retired_at=now, membership_version=membership.version)
                    _logger.info("insights.rollup_migration.v1_view_retired", migration_id=MIGRATION_ID)
                if (
                    self.config.drop_v1_table
                    and state.v1_table_retired_at is None
                    and state.v1_mv_retired_at is not None
                    and state.v1_mv_retired_at + timedelta(hours=self.config.v1_table_retention_hours) <= now
                    and all(
                        service_state.audit_completed_at is not None
                        and service_state.audit_completed_at >= state.v1_mv_retired_at
                        for service_state in states
                    )
                ):
                    membership = locked.revalidate()
                    states = self._retirement_states(
                        membership,
                        now,
                        locked.service_states(MIGRATION_ID, membership.service_ids),
                        locked.service_frontiers(membership.service_ids),
                    )
                    if states is None:
                        raise RuntimeError("Insights migration state changed before v1 table retirement")
                    guard.fence()
                    self.client.execute("DROP TABLE IF EXISTS request_insight_hourly")
                    state = replace(state, v1_table_retired_at=now)
                    _logger.info("insights.rollup_migration.v1_table_retired", migration_id=MIGRATION_ID)
                guard.fence()
                self.store.save(
                    guard.lease,
                    replace(
                        state,
                        status="monitoring",
                        membership_version=membership.version,
                        next_run_at=now + timedelta(seconds=self.config.interval_seconds),
                    ),
                )
            guard.stop()
        except LeaseLostError:
            guard.stop()
            _logger.warning("insights.rollup_migration.retirement_lease_lost", migration_id=MIGRATION_ID)
        except Exception as exc:
            guard.stop()
            try:
                guard.fence()
                self.store.fail(
                    guard.lease,
                    error_kind=type(exc).__name__,
                    next_run_at=now + timedelta(seconds=self.config.interval_seconds),
                )
            except LeaseLostError:
                pass
            raise

    def _retirement_states(
        self,
        membership: ConfiguredMembership,
        now: datetime,
        states: Sequence[MigrationState] | None = None,
        frontiers: Sequence[SettledWatermark] | None = None,
    ) -> list[MigrationState] | None:
        loaded_states: list[MigrationState | None] = (
            list(states)
            if states is not None
            else [self.store.status(service_id, MIGRATION_ID) for service_id in membership.service_ids]
        )
        states_by_service = {state.service_id: state for state in loaded_states if state is not None}
        loaded_frontiers = (
            list(frontiers)
            if frontiers is not None
            else [self.store.settled_watermark(service_id, "request") for service_id in membership.service_ids]
        )
        frontiers_by_service = {frontier.service_id: frontier for frontier in loaded_frontiers if frontier is not None}
        ordered_states = [states_by_service.get(service_id) for service_id in membership.service_ids]
        ordered_frontiers = [frontiers_by_service.get(service_id) for service_id in membership.service_ids]
        cutoff = floor_utc_hour(now) - timedelta(hours=self.config.immutable_delay_hours)
        if not ordered_states or any(
            state is None
            or frontier is None
            or state.status != "monitoring"
            or state.initial_completed_at is None
            or state.audit_completed_at is None
            or state.membership_version != membership.version
            or state.frontier_generation != frontier.generation
            or floor_utc_hour(frontier.settled_through - timedelta(microseconds=1)) < cutoff
            or state.rollback_until is None
            or state.rollback_until > now
            or state.cursor_hour <= cutoff
            or state.next_full_audit_at is None
            or state.next_full_audit_at <= now
            for state, frontier in zip(ordered_states, ordered_frontiers, strict=True)
        ):
            return None
        return [state for state in ordered_states if state is not None]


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
    retirement = store.status(RETIREMENT_SERVICE, _RETIREMENT_ID) if store is not None else None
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
    if retirement is not None:
        payload["v1_mv_retired_at"] = (
            retirement.v1_mv_retired_at.isoformat() if retirement.v1_mv_retired_at is not None else None
        )
        payload["v1_table_retired_at"] = (
            retirement.v1_table_retired_at.isoformat() if retirement.v1_table_retired_at is not None else None
        )
        payload["membership_version"] = retirement.membership_version
        payload["retirement_status"] = retirement.status
        payload["retirement_last_error"] = retirement.last_error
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
        with process_context_scope("background:insights_rollup_migration"):
            store: PostgresMigrationStore | None = None
            worker: RollupMigrationWorker | None = None
            active_membership_version: str | None = None
            while not stop_event.is_set():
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
