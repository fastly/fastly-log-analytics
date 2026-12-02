from __future__ import annotations

import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale.insights import rollup_migration as migration_module
from backend.high_scale.insights.rollup import ROLLUP_SHAPES
from backend.high_scale.insights.rollup_migration import (
    MIGRATION_ID,
    RETIREMENT_SERVICE,
    ConfiguredMembership,
    MigrationConfig,
    MigrationLease,
    MigrationState,
    RollupMigrationWorker,
    SettledWatermark,
    migration_status_snapshot,
    start_rollup_migration_worker,
)

pytestmark = pytest.mark.no_postgres

NOW = datetime(2026, 12, 1, 12, tzinfo=UTC)
SERVICE = "svc-1"
BATCH = str(uuid.UUID(int=1))


class MemoryMigrationStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.states: dict[tuple[str, str], MigrationState] = {}
        self.desired_membership: ConfiguredMembership | None = ConfiguredMembership(
            migration_module.membership_version_for_configs((SERVICE,)),
            (SERVICE,),
        )
        self.membership_conflict: str | None = None
        self.before_membership_lock: Any = None
        self.before_frontier_lock: Any = None
        self.repair_generation = 0
        self.claim_attempts = 0
        self.watermarks = {
            SERVICE: SettledWatermark(SERVICE, "request", NOW, 1),
        }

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
        with self._lock:
            self.claim_attempts += 1
            key = (service_id, migration_id)
            state = self.states.get(
                key,
                MigrationState(
                    service_id=service_id,
                    migration_id=migration_id,
                    status="pending",
                    cursor_hour=initial_cursor,
                    audit_hour=initial_cursor,
                    next_run_at=now,
                ),
            )
            if state.next_run_at > now or (state.lease_until is not None and state.lease_until > now):
                self.states[key] = state
                return None
            state = replace(
                state,
                status="running",
                lease_owner=owner,
                lease_until=now + timedelta(seconds=lease_seconds),
                lease_generation=state.lease_generation + 1,
            )
            self.states[key] = state
            return MigrationLease(state=state, owner=owner, generation=state.lease_generation)

    def renew(self, lease: MigrationLease, *, lease_seconds: float, now: datetime) -> MigrationLease:
        with self._lock:
            state = self.states[(lease.state.service_id, lease.state.migration_id)]
            if (
                state.lease_owner != lease.owner
                or state.lease_generation != lease.generation
                or state.lease_until is None
                or state.lease_until <= now
            ):
                raise RuntimeError("stale Insights migration lease")
            state = replace(state, lease_until=now + timedelta(seconds=lease_seconds))
            self.states[(state.service_id, state.migration_id)] = state
            return replace(lease, state=state)

    def save(self, lease: MigrationLease, state: MigrationState) -> None:
        with self._lock:
            current = self.states[(state.service_id, state.migration_id)]
            assert current.lease_owner == lease.owner and current.lease_generation == lease.generation
            if state.frontier_generation is not None:
                frontier = self.watermarks.get(state.service_id)
                if frontier is None or frontier.generation != state.frontier_generation:
                    raise RuntimeError("stale Insights migration frontier")
            self.states[(state.service_id, state.migration_id)] = replace(
                state,
                lease_owner=None,
                lease_until=None,
            )

    def fail(self, lease: MigrationLease, *, error_kind: str, next_run_at: datetime) -> None:
        with self._lock:
            current = self.states[(lease.state.service_id, lease.state.migration_id)]
            self.states[(current.service_id, current.migration_id)] = replace(
                current,
                status="failed",
                lease_owner=None,
                lease_until=None,
                next_run_at=next_run_at,
                last_error=error_kind,
            )

    def status(self, service_id: str, migration_id: str) -> MigrationState | None:
        return self.states.get((service_id, migration_id))

    def provision_desired_membership(
        self,
        migration_id: str,
        *,
        membership_version: str,
        service_ids: tuple[str, ...],
    ) -> ConfiguredMembership:
        with self._lock:
            incoming = ConfiguredMembership(membership_version, service_ids)
            self.desired_membership = incoming
            self.membership_conflict = None
            return incoming

    def mutate_desired_membership(
        self,
        migration_id: str,
        *,
        expected_version: str,
        membership_version: str,
        service_ids: tuple[str, ...],
    ) -> bool:
        with self._lock:
            if self.desired_membership is None or self.desired_membership.version != expected_version:
                return False
            self.desired_membership = ConfiguredMembership(membership_version, service_ids)
            self.membership_conflict = None
            return True

    def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership | None:
        if self.membership_conflict is not None:
            return None
        return self.desired_membership

    @contextmanager
    def locked_membership(self, migration_id: str):
        if self.before_membership_lock is not None:
            callback, self.before_membership_lock = self.before_membership_lock, None
            callback()
        with self._lock:
            if self.membership_conflict is not None or self.desired_membership is None:
                yield None
            else:
                membership = self.desired_membership

                class Locked:
                    def revalidate(inner_self) -> ConfiguredMembership:
                        if self.membership_conflict is not None or self.desired_membership != membership:
                            raise RuntimeError("desired migration membership changed")
                        return membership

                    def service_states(
                        inner_self,
                        migration_id: str,
                        service_ids: tuple[str, ...],
                    ) -> list[MigrationState]:
                        inner_self.revalidate()
                        return [
                            self.states[(service_id, migration_id)]
                            for service_id in service_ids
                            if (service_id, migration_id) in self.states
                        ]

                    def service_frontiers(
                        inner_self,
                        service_ids: tuple[str, ...],
                    ) -> list[SettledWatermark]:
                        inner_self.revalidate()
                        if self.before_frontier_lock is not None:
                            callback, self.before_frontier_lock = self.before_frontier_lock, None
                            callback()
                        return [
                            self.watermarks[service_id] for service_id in service_ids if service_id in self.watermarks
                        ]

                yield Locked()

    def force_takeover(self, service_id: str, migration_id: str, *, owner: str, now: datetime) -> None:
        with self._lock:
            state = self.states[(service_id, migration_id)]
            self.states[(service_id, migration_id)] = replace(
                state,
                lease_owner=owner,
                lease_until=now + timedelta(minutes=5),
                lease_generation=state.lease_generation + 1,
            )

    def next_repair_generation(self) -> int:
        with self._lock:
            self.repair_generation += 1
            return self.repair_generation

    def settled_watermark(self, service_id: str, domain: str) -> SettledWatermark | None:
        watermark = self.watermarks.get(service_id)
        return watermark if watermark is not None and watermark.domain == domain else None


class MigrationClickHouse:
    def __init__(self, raw: dict[datetime, int]) -> None:
        self.raw = {hour: {BATCH: count} for hour, count in raw.items()}
        self.rolled: dict[datetime, dict[str, dict[str, int]]] = {}
        self.writes: list[tuple[str, datetime]] = []
        self.ddl: list[str] = []
        self.range_reads: list[tuple[str, datetime, datetime]] = []
        self.plan_delay = 0.0
        self.after_range_plan: Any = None
        self.after_repair_insert: Any = None
        self.after_marker: Any = None
        self.on_ddl: Any = None
        self.pending_repairs: dict[tuple[datetime, str, int], dict[str, int]] = {}

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        params = params or {}
        if sql.startswith("DROP "):
            self.ddl.append(sql)
            if self.on_ddl is not None:
                self.on_ddl()
            return []
        if "range_start" in params:
            start, end = params["range_start"], params["range_end"]
            self.range_reads.append((str(params["service_id"]), start, end))
            if self.plan_delay:
                time.sleep(self.plan_delay)
            if "FROM request_facts" in sql:
                return [
                    {
                        "hour": hour.isoformat(),
                        "batch_id": batch_id,
                        "row_count": count,
                        "source_checksum": f"rows:{count}",
                    }
                    for hour, batches in self.raw.items()
                    if start <= hour < end
                    for batch_id, count in batches.items()
                ]
            rows = [
                {"hour": hour.isoformat(), "batch_id": batch_id, "shape": shape, "row_count": count}
                for hour, batches in self.rolled.items()
                if start <= hour < end
                for batch_id, shapes in batches.items()
                for shape, count in shapes.items()
            ]
            if self.after_range_plan is not None:
                callback, self.after_range_plan = self.after_range_plan, None
                callback()
            return rows
        hour = params["hour_start"]
        if "INSERT INTO request_insight_hourly_v2_repair " in sql:
            self.writes.append(("insert", hour))
            batch_id = str(params["batch_id"])
            generation = int(params["repair_generation"])
            count = self.raw.get(hour, {}).get(batch_id, 0)
            self.pending_repairs[(hour, batch_id, generation)] = dict.fromkeys(ROLLUP_SHAPES, count)
            if self.after_repair_insert is not None:
                callback, self.after_repair_insert = self.after_repair_insert, None
                callback()
            return []
        if "INSERT INTO request_insight_hourly_v2_repair_marker" in sql:
            batch_id = str(params["batch_id"])
            generation = int(params["repair_generation"])
            replacement = self.pending_repairs.get((hour, batch_id, generation))
            if replacement is None:
                self.rolled.setdefault(hour, {}).pop(batch_id, None)
            else:
                self.rolled.setdefault(hour, {})[batch_id] = replacement
            if self.after_marker is not None:
                callback, self.after_marker = self.after_marker, None
                callback()
            return []
        if "FROM request_facts" in sql:
            return [
                {"batch_id": batch_id, "row_count": count, "source_checksum": f"rows:{count}"}
                for batch_id, count in self.raw.get(hour, {}).items()
            ]
        return [
            {"batch_id": batch_id, "shape": shape, "row_count": count}
            for batch_id, shapes in self.rolled.get(hour, {}).items()
            for shape, count in shapes.items()
        ]


def _config(**changes: Any) -> MigrationConfig:
    return replace(
        MigrationConfig(
            retention_days=1,
            immutable_delay_hours=2,
            max_hours_per_run=2,
            interval_seconds=60,
            lease_seconds=300,
            rollback_hours=24,
            retire_v1_mv=False,
            drop_v1_table=False,
            v1_table_retention_hours=168,
            full_audit_interval_seconds=86400,
        ),
        **changes,
    )


def test_concurrent_workers_only_one_claims_service_version() -> None:
    store = MemoryMigrationStore()
    barrier = threading.Barrier(2)

    def claim(owner: str) -> MigrationLease | None:
        barrier.wait()
        return store.claim(
            SERVICE,
            MIGRATION_ID,
            owner=owner,
            initial_cursor=NOW - timedelta(days=1),
            lease_seconds=300,
            now=NOW,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, ("pod-a", "pod-b")))
    assert sum(claim is not None for claim in claims) == 1


def test_worker_never_establishes_desired_membership() -> None:
    store = MemoryMigrationStore()
    store.desired_membership = None
    RollupMigrationWorker(
        MigrationClickHouse({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()
    assert store.desired_membership is None


def test_worker_startup_retries_schema_and_membership_reads_without_provisioning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = threading.Event()
    schema_attempts = 0
    membership_reads = 0
    worker_runs = 0
    membership = ConfiguredMembership(
        migration_module.membership_version_for_configs((SERVICE,)),
        (SERVICE,),
    )

    class RetryControl:
        def create_schema(self) -> None:
            nonlocal schema_attempts
            schema_attempts += 1
            if schema_attempts == 1:
                raise RuntimeError("postgres unavailable")

    class ReadOnlyStore:
        def __init__(self, control: Any) -> None:
            assert isinstance(control, RetryControl)

        def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership | None:
            nonlocal membership_reads
            membership_reads += 1
            return None if membership_reads == 1 else membership

    class RecordingWorker:
        def __init__(self, client: Any, store: Any, service_ids: Any, **kwargs: Any) -> None:
            assert tuple(service_ids) == (SERVICE,)

        def run_once(self) -> None:
            nonlocal worker_runs
            worker_runs += 1
            stop.set()

    monkeypatch.setattr(migration_module, "PostgresControlPlane", RetryControl)
    monkeypatch.setattr(migration_module, "PostgresMigrationStore", ReadOnlyStore)
    monkeypatch.setattr(migration_module, "RollupMigrationWorker", RecordingWorker)
    monkeypatch.setattr(
        migration_module.MigrationConfig,
        "from_environment",
        classmethod(lambda cls: _config(interval_seconds=0.01)),
    )

    thread = start_rollup_migration_worker(object(), [SERVICE], stop)
    thread.join(timeout=1)

    assert not thread.is_alive()
    assert schema_attempts == 2
    assert membership_reads == 2
    assert worker_runs == 1


def test_worker_does_not_migrate_without_durable_settled_watermark() -> None:
    hour = NOW - timedelta(hours=4)
    store = MemoryMigrationStore()
    store.watermarks.clear()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=NOW,
    )
    client = MigrationClickHouse({hour: 5})
    RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()
    assert client.writes == []
    assert store.status(SERVICE, MIGRATION_ID).initial_completed_at is None  # type: ignore[union-attr]


def test_heartbeat_prevents_takeover_while_planning_past_original_expiry() -> None:
    now = datetime.now(UTC)
    hour = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    client = MigrationClickHouse({hour: 5})
    client.plan_delay = 0.2
    store = MemoryMigrationStore()
    store.watermarks[SERVICE] = SettledWatermark(SERVICE, "request", now, 1)
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=now,
    )
    worker = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(lease_seconds=0.3, max_hours_per_run=1),
        clock=lambda: datetime.now(UTC),
    )
    thread = threading.Thread(target=worker.run_once)
    thread.start()
    time.sleep(0.34)
    takeover = store.claim(
        SERVICE,
        MIGRATION_ID,
        owner="pod-b",
        initial_cursor=hour,
        lease_seconds=60,
        now=datetime.now(UTC),
    )
    thread.join(timeout=2)
    assert takeover is None
    assert ("insert", hour) in client.writes


def test_fencing_aborts_before_mutation_after_lease_takeover() -> None:
    hour = NOW - timedelta(hours=2)
    client = MigrationClickHouse({hour: 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=NOW,
    )
    client.after_range_plan = lambda: store.force_takeover(
        SERVICE,
        MIGRATION_ID,
        owner="pod-b",
        now=NOW,
    )
    result = RollupMigrationWorker(
        client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW
    ).run_once()
    assert result[SERVICE].error_kind == "LeaseLostError"
    assert client.writes == []


def test_settled_watermark_change_aborts_before_repair_mutation() -> None:
    hour = NOW - timedelta(hours=2)
    client = MigrationClickHouse({hour: 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=NOW,
    )
    client.after_range_plan = lambda: store.watermarks.__setitem__(
        SERVICE,
        SettledWatermark(SERVICE, "request", NOW, 2),
    )
    result = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()
    assert result[SERVICE].error_kind == "RuntimeError"
    assert client.writes == []


def test_publication_frontier_change_after_insert_aborts_before_marker_publication() -> None:
    hour = NOW - timedelta(hours=2)
    client = MigrationClickHouse({hour: 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=NOW,
    )
    client.after_repair_insert = lambda: store.watermarks.__setitem__(
        SERVICE,
        SettledWatermark(SERVICE, "request", NOW, 2),
    )
    result = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=1),
        clock=lambda: NOW,
    ).run_once()
    assert result[SERVICE].error_kind == "RuntimeError"
    assert ("insert", hour) in client.writes
    assert client.rolled.get(hour, {}) == {}


def test_late_arrival_after_marker_fails_verification_and_is_repaired_on_retry() -> None:
    hour = NOW - timedelta(hours=2)
    client = MigrationClickHouse({hour: 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=hour,
        audit_hour=hour,
        next_run_at=NOW,
    )
    client.after_marker = lambda: client.raw[hour].__setitem__(BATCH, 7)
    first = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=1),
        clock=lambda: NOW,
    ).run_once()
    assert first[SERVICE].error_kind == "RuntimeError"
    assert client.rolled[hour][BATCH] == dict.fromkeys(ROLLUP_SHAPES, 5)

    retry_at = NOW + timedelta(minutes=1)
    failed = store.status(SERVICE, MIGRATION_ID)
    assert failed is not None
    store.states[(SERVICE, MIGRATION_ID)] = replace(failed, next_run_at=retry_at)
    second = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-b",
        config=_config(max_hours_per_run=1),
        clock=lambda: retry_at,
    ).run_once()
    assert second[SERVICE].error_kind is None
    assert client.rolled[hour][BATCH] == dict.fromkeys(ROLLUP_SHAPES, 7)


def test_restart_resumes_from_durable_cursor_without_duplicate_inserts() -> None:
    hours = {NOW - timedelta(hours=offset): 5 for offset in range(2, 7)}
    client = MigrationClickHouse(hours)
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=NOW - timedelta(hours=6),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
    )
    first = RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW)
    first.run_once()
    after_first = store.status(SERVICE, MIGRATION_ID)
    assert after_first is not None
    assert after_first.cursor_hour == NOW - timedelta(hours=4)
    assert [hour for op, hour in client.writes if op == "insert"] == [
        NOW - timedelta(hours=6),
        NOW - timedelta(hours=5),
    ]

    resumed_at = NOW + timedelta(seconds=60)
    second = RollupMigrationWorker(client, store, [SERVICE], owner="pod-b", config=_config(), clock=lambda: resumed_at)
    second.run_once()
    assert [hour for op, hour in client.writes if op == "insert"] == [
        NOW - timedelta(hours=6),
        NOW - timedelta(hours=5),
        NOW - timedelta(hours=4),
        NOW - timedelta(hours=3),
    ]


def test_delayed_hours_are_caught_up_without_restart_when_the_cutoff_advances() -> None:
    client = MigrationClickHouse({NOW - timedelta(hours=2): 5, NOW - timedelta(hours=1): 7})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=2),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(hours=1),
    )
    worker = RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW)
    worker.run_once()
    assert ("insert", NOW - timedelta(hours=2)) in client.writes

    later = NOW + timedelta(hours=1)
    state = store.status(SERVICE, MIGRATION_ID)
    assert state is not None
    store.states[(SERVICE, MIGRATION_ID)] = replace(state, next_run_at=later)
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: later).run_once()
    assert ("insert", NOW - timedelta(hours=1)) in client.writes


def test_rollback_window_starts_only_after_first_full_verified_audit() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=NOW - timedelta(hours=2),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
    )
    config = _config(max_hours_per_run=1)
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: NOW).run_once()
    forward_complete = store.status(SERVICE, MIGRATION_ID)
    assert forward_complete is not None
    assert forward_complete.initial_completed_at == NOW
    assert forward_complete.audit_completed_at is None
    assert forward_complete.rollback_until is None

    audit_time = NOW + timedelta(minutes=1)
    store.states[(SERVICE, MIGRATION_ID)] = replace(
        forward_complete,
        next_run_at=audit_time,
        rollback_until=audit_time + timedelta(hours=1),
    )
    config = _config(max_hours_per_run=24)
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: audit_time).run_once()
    audited = store.status(SERVICE, MIGRATION_ID)
    assert audited is not None
    assert audited.audit_completed_at == audit_time
    assert audited.rollback_until == audit_time + timedelta(hours=config.rollback_hours)
    assert audited.membership_version == store.desired_membership.version
    assert audited.frontier_generation == store.watermarks[SERVICE].generation


def test_completed_state_only_checks_newly_eligible_hours_until_slow_audit_is_due() -> None:
    newly_eligible = NOW - timedelta(hours=2)
    client = MigrationClickHouse({newly_eligible: 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=newly_eligible,
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=1),
        audit_completed_at=NOW - timedelta(hours=1),
        rollback_until=NOW + timedelta(hours=23),
        next_full_audit_at=NOW + timedelta(hours=23),
        membership_version=store.desired_membership.version,
    )
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW).run_once()
    assert client.range_reads
    assert all(
        start == newly_eligible and end == newly_eligible + timedelta(hours=1) for _, start, end in client.range_reads
    )


def test_scheduled_full_audit_resumes_from_durable_audit_cursor() -> None:
    audit_cursor = NOW - timedelta(hours=8)
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=audit_cursor,
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=NOW - timedelta(days=1),
        rollback_until=NOW + timedelta(days=6),
        next_full_audit_at=NOW,
        membership_version=store.desired_membership.version,
    )
    RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=2),
        clock=lambda: NOW,
    ).run_once()
    assert client.range_reads
    assert all(
        start == audit_cursor and end == audit_cursor + timedelta(hours=2) for _, start, end in client.range_reads
    )
    state = store.status(SERVICE, MIGRATION_ID)
    assert state is not None
    assert state.audit_hour == audit_cursor + timedelta(hours=2)
    assert state.next_full_audit_at == NOW


def test_invalidated_frontier_clears_old_generation_during_resumable_reaudit() -> None:
    audit_cursor = NOW - timedelta(hours=8)
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.watermarks[SERVICE] = SettledWatermark(SERVICE, "request", NOW, 2)
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=audit_cursor,
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=None,
        rollback_until=None,
        next_full_audit_at=None,
        membership_version=store.desired_membership.version,
        frontier_generation=1,
    )
    result = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=1),
        clock=lambda: NOW,
    ).run_once()
    assert result[SERVICE].error_kind is None
    state = store.status(SERVICE, MIGRATION_ID)
    assert state is not None
    assert state.audit_completed_at is None
    assert state.frontier_generation is None


def test_service_failure_is_persisted_without_blocking_later_services() -> None:
    other = "svc-2"

    class FailingFirstServiceClient(MigrationClickHouse):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if params and params.get("service_id") == SERVICE and "range_start" in params:
                raise RuntimeError("broken service")
            return super().execute(sql, params, settings=settings)

    hour = NOW - timedelta(hours=2)
    client = FailingFirstServiceClient({hour: 5})
    store = MemoryMigrationStore()
    store.watermarks[other] = SettledWatermark(other, "request", NOW, 1)
    for service_id in (SERVICE, other):
        store.states[(service_id, MIGRATION_ID)] = MigrationState(
            service_id=service_id,
            migration_id=MIGRATION_ID,
            status="pending",
            cursor_hour=hour,
            audit_hour=hour,
            next_run_at=NOW,
        )
    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE, other],
        owner="pod-a",
        config=_config(max_hours_per_run=1),
        clock=lambda: NOW,
    ).run_once()
    assert results[SERVICE].error_kind == "RuntimeError"
    assert store.status(SERVICE, MIGRATION_ID).status == "failed"  # type: ignore[union-attr]
    assert results[other].error_kind is None
    assert ("insert", hour) in client.writes


def test_rolling_membership_change_blocks_global_v1_retirement() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    for service_id in (SERVICE, "svc-2"):
        store.states[(service_id, MIGRATION_ID)] = MigrationState(
            service_id=service_id,
            migration_id=MIGRATION_ID,
            status="monitoring",
            cursor_hour=NOW - timedelta(hours=1),
            audit_hour=NOW - timedelta(days=1),
            next_run_at=NOW + timedelta(hours=1),
            initial_completed_at=NOW - timedelta(days=3),
            audit_completed_at=NOW - timedelta(days=2),
            rollback_until=NOW - timedelta(hours=1),
            next_full_audit_at=NOW + timedelta(days=1),
            membership_version="old",
        )
    store.provision_desired_membership(
        MIGRATION_ID,
        membership_version="new",
        service_ids=(SERVICE, "svc-2"),
    )
    worker = RollupMigrationWorker(
        client,
        store,
        [SERVICE, "svc-2"],
        owner="new-pod",
        config=_config(retire_v1_mv=True),
        clock=lambda: NOW,
    )
    worker.run_once()
    assert client.ddl == []
    assert store.desired_membership == ConfiguredMembership("new", (SERVICE, "svc-2"))


def test_membership_change_after_snapshot_is_revalidated_under_lock_before_ddl() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW + timedelta(hours=1),
        initial_completed_at=NOW - timedelta(days=3),
        audit_completed_at=NOW - timedelta(days=2),
        rollback_until=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(hours=12),
    )
    worker = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(retire_v1_mv=True),
        clock=lambda: NOW,
    )
    store.provision_desired_membership(
        MIGRATION_ID,
        membership_version=worker.membership_version,
        service_ids=(SERVICE,),
    )
    store.states[(SERVICE, MIGRATION_ID)] = replace(
        store.states[(SERVICE, MIGRATION_ID)],
        membership_version=worker.membership_version,
        frontier_generation=store.watermarks[SERVICE].generation,
    )

    def change_membership() -> None:
        assert store.mutate_desired_membership(
            MIGRATION_ID,
            expected_version=worker.membership_version,
            membership_version="new-version",
            service_ids=(SERVICE, "svc-2"),
        )

    store.before_membership_lock = change_membership
    worker.run_once()
    assert client.ddl == []
    assert store.desired_membership == ConfiguredMembership("new-version", (SERVICE, "svc-2"))


def test_desired_membership_mutation_waits_for_retirement_lock() -> None:
    store = MemoryMigrationStore()
    store.provision_desired_membership(
        MIGRATION_ID,
        membership_version="old",
        service_ids=(SERVICE,),
    )
    result: list[bool] = []
    with store.locked_membership(MIGRATION_ID) as locked:
        assert locked is not None
        thread = threading.Thread(
            target=lambda: result.append(
                store.mutate_desired_membership(
                    MIGRATION_ID,
                    expected_version="old",
                    membership_version="new",
                    service_ids=(SERVICE, "svc-2"),
                )
            )
        )
        thread.start()
        time.sleep(0.02)
        assert thread.is_alive()
        assert locked.revalidate().version == "old"
    thread.join(timeout=1)
    assert result == [True]


def test_retirement_rejects_full_audit_from_an_old_membership_version() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.provision_desired_membership(
        MIGRATION_ID,
        membership_version="new",
        service_ids=(SERVICE,),
    )
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW + timedelta(hours=1),
        initial_completed_at=NOW - timedelta(days=3),
        audit_completed_at=NOW - timedelta(days=2),
        rollback_until=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(days=1),
        membership_version="old",
    )
    RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(retire_v1_mv=True),
        clock=lambda: NOW,
    ).run_once()
    assert client.ddl == []


def test_retirement_revalidates_pinned_frontier_before_clickhouse_ddl() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    frontier = store.watermarks[SERVICE]
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW + timedelta(hours=1),
        initial_completed_at=NOW - timedelta(days=3),
        audit_completed_at=NOW - timedelta(days=2),
        rollback_until=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(days=1),
        membership_version=store.desired_membership.version,
        frontier_generation=frontier.generation,
    )
    store.before_frontier_lock = lambda: store.watermarks.__setitem__(
        SERVICE,
        SettledWatermark(SERVICE, "request", NOW, frontier.generation + 1),
    )
    RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(retire_v1_mv=True),
        clock=lambda: NOW,
    ).run_once()
    assert client.ddl == []


def test_retirement_holds_service_state_rows_locked_through_clickhouse_ddl() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    membership_version = store.desired_membership.version
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW + timedelta(hours=1),
        initial_completed_at=NOW - timedelta(days=3),
        audit_completed_at=NOW - timedelta(days=2),
        rollback_until=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(days=1),
        membership_version=membership_version,
        frontier_generation=store.watermarks[SERVICE].generation,
    )
    writers: list[threading.Thread] = []

    def try_state_change() -> None:
        def mutate() -> None:
            with store._lock:
                state = store.states[(SERVICE, MIGRATION_ID)]
                store.states[(SERVICE, MIGRATION_ID)] = replace(state, audit_completed_at=None)

        writer = threading.Thread(target=mutate)
        writers.append(writer)
        writer.start()
        time.sleep(0.02)
        assert writer.is_alive()

    client.on_ddl = try_state_change
    RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(retire_v1_mv=True),
        clock=lambda: NOW,
    ).run_once()
    for writer in writers:
        writer.join(timeout=1)
    assert client.ddl == ["DROP VIEW IF EXISTS request_insight_hourly_mv"]
    assert store.states[(SERVICE, MIGRATION_ID)].audit_completed_at is None


def test_v1_view_and_table_retire_only_after_verified_audit_and_policy_windows() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW + timedelta(hours=1),
        initial_completed_at=NOW - timedelta(days=3),
        audit_completed_at=NOW - timedelta(days=2),
        rollback_until=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(hours=12),
        membership_version=store.desired_membership.version,
        frontier_generation=store.watermarks[SERVICE].generation,
    )
    config = _config(retire_v1_mv=True, drop_v1_table=True, v1_table_retention_hours=48)
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: NOW).run_once()
    assert client.ddl == ["DROP VIEW IF EXISTS request_insight_hourly_mv"]
    state = store.status(RETIREMENT_SERVICE, f"{MIGRATION_ID}:retirement")
    assert state is not None and state.v1_mv_retired_at == NOW and state.v1_table_retired_at is None

    later = NOW + timedelta(hours=49)
    store.states[(RETIREMENT_SERVICE, f"{MIGRATION_ID}:retirement")] = replace(state, next_run_at=later)
    service_state = store.status(SERVICE, MIGRATION_ID)
    assert service_state is not None
    store.watermarks[SERVICE] = SettledWatermark(SERVICE, "request", later, 2)
    store.states[(SERVICE, MIGRATION_ID)] = replace(
        service_state,
        cursor_hour=later - timedelta(hours=1),
        audit_completed_at=later,
        next_full_audit_at=later + timedelta(hours=12),
        next_run_at=later + timedelta(hours=1),
        frontier_generation=2,
    )
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: later).run_once()
    assert client.ddl[-1] == "DROP TABLE IF EXISTS request_insight_hourly"
    retirement = store.status(RETIREMENT_SERVICE, f"{MIGRATION_ID}:retirement")
    assert retirement is not None and retirement.v1_table_retired_at == later


def test_status_snapshot_reports_cursor_lease_and_retirement_state() -> None:
    client = MigrationClickHouse({NOW - timedelta(hours=2): 5})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=NOW - timedelta(hours=2),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
    )
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW).run_once()
    status = migration_status_snapshot(SERVICE)
    assert status is not None
    assert status["migration_id"] == MIGRATION_ID
    assert status["status"] in {"pending", "monitoring"}
    assert status["cursor_hour"]
    assert status["hours_changed"] == 1
    durable = migration_status_snapshot(SERVICE, store=store)
    assert durable is not None
    assert durable["settled_through"] == NOW.isoformat()
    assert durable["settled_watermark_generation"] == 1
    assert durable["source_frontier_through"] == NOW.isoformat()
    assert durable["source_frontier_generation"] == 1


def test_status_snapshot_loads_durable_service_and_global_retirement_after_restart() -> None:
    with migration_module._status_lock:
        migration_module._status.pop(SERVICE, None)
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=NOW - timedelta(days=1),
        rollback_until=NOW + timedelta(days=6),
        next_full_audit_at=NOW + timedelta(hours=23),
    )
    store.states[(RETIREMENT_SERVICE, f"{MIGRATION_ID}:retirement")] = MigrationState(
        service_id=RETIREMENT_SERVICE,
        migration_id=f"{MIGRATION_ID}:retirement",
        status="monitoring",
        cursor_hour=NOW - timedelta(days=30),
        audit_hour=NOW - timedelta(days=30),
        next_run_at=NOW,
        v1_mv_retired_at=NOW - timedelta(hours=2),
        membership_version="stable-v2",
    )
    status = migration_status_snapshot(SERVICE, store=store)
    assert status is not None
    assert status["v1_mv_retired_at"] == (NOW - timedelta(hours=2)).isoformat()
    assert status["membership_version"] == "stable-v2"


def test_postgres_migration_store_save_casts_nullable_frontier_generation() -> None:
    from contextlib import contextmanager

    from backend.high_scale.insights.rollup_migration import PostgresMigrationStore

    recorded: list[tuple[str, tuple[Any, ...]]] = []

    class _Result:
        rowcount = 1

    class _Conn:
        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Result:
            recorded.append((sql, params))
            return _Result()

    class _Control:
        @contextmanager
        def transaction(self):
            yield _Conn()

    store = PostgresMigrationStore(_Control())  # type: ignore[arg-type]
    state = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW,
        audit_hour=NOW,
        next_run_at=NOW + timedelta(minutes=1),
        frontier_generation=None,
    )
    lease = MigrationLease(state=state, owner="pod-a", generation=1)
    store.save(lease, state)

    assert len(recorded) == 1
    sql, _params = recorded[0]
    assert "%s::bigint IS NULL" in sql
    assert "generation=%s::bigint" in sql


def test_worker_skips_30d_ttl_boundary_hour_that_expires_during_run() -> None:
    now = datetime(2026, 12, 2, 4, 1, 33, tzinfo=UTC)
    expired_boundary_hour = datetime(2026, 11, 2, 4, 0, 0, tzinfo=UTC)
    safe_hour = datetime(2026, 11, 2, 5, 0, 0, tzinfo=UTC)

    class _TTLClickHouse(MigrationClickHouse):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            params = params or {}
            if "INSERT INTO request_insight_hourly_v2_repair " in sql:
                hour = params["hour_start"]
                if hour + timedelta(days=30) <= now:
                    # ClickHouse drops TTL-expired rollup rows on insert.
                    self.writes.append(("expired_insert_dropped", hour))
                    return []
            return super().execute(sql, params, settings=settings)

    client = _TTLClickHouse({expired_boundary_hour: 5, safe_hour: 7})
    store = MemoryMigrationStore()
    store.watermarks[SERVICE] = SettledWatermark(SERVICE, "request", now, 1)
    config = _config(retention_days=30, lease_seconds=900, max_hours_per_run=2, immutable_delay_hours=2)

    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=config,
        clock=lambda: now,
    ).run_once()

    assert results[SERVICE].error_kind is None
    assert results[SERVICE].hours_scanned == 2
    assert results[SERVICE].hours_changed == 1
    assert ("insert", safe_hour) in client.writes
    assert all(hour != expired_boundary_hour for _, hour in client.writes)
    saved = store.status(SERVICE, MIGRATION_ID)
    assert saved is not None
    assert saved.cursor_hour == safe_hour + timedelta(hours=2)
