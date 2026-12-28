from __future__ import annotations

import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale.insights import rollup_migration as migration_module
from backend.high_scale.insights.rollup import ROLLUP_SHAPES
from backend.high_scale.insights.rollup_migration import (
    MIGRATION_ID,
    ConfiguredMembership,
    LeaseLostError,
    MigrationConfig,
    MigrationLease,
    MigrationState,
    RollupMigrationWorker,
    SettledWatermark,
    StaleFrontierError,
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
            if current.lease_owner != lease.owner or current.lease_generation != lease.generation:
                raise LeaseLostError("stale Insights migration lease")
            if state.frontier_generation is not None:
                frontier = self.watermarks.get(state.service_id)
                if frontier is None or frontier.generation != state.frontier_generation:
                    raise StaleFrontierError("stale Insights migration frontier")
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

    def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership | None:
        if self.membership_conflict is not None:
            return None
        return self.desired_membership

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
        if "FROM request_aggregates_1h_v2_dirty" in sql:
            return [{"dirty_at": 0}]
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
            id_key = "batch_id_str" if "AS batch_id_str" in sql else "batch_id"
            return [
                {id_key: batch_id, "row_count": count, "source_checksum": f"rows:{count}"}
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


def test_rollup_migration_loop_clears_tracked_queries_every_iteration(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.utils.telemetry import get_queries

    stop = threading.Event()
    seen_at_start: list[int] = []
    membership = ConfiguredMembership(
        migration_module.membership_version_for_configs((SERVICE,)),
        (SERVICE,),
    )

    class Control:
        def create_schema(self) -> None:
            return None

    class Store:
        def __init__(self, control: Any) -> None:
            return None

        def configured_membership(self, migration_id: str, *, now: datetime) -> ConfiguredMembership:
            return membership

    class QueryingWorker:
        def __init__(self, client: Any, store: Any, service_ids: Any, **kwargs: Any) -> None:
            return None

        def run_once(self) -> None:
            seen_at_start.append(len(get_queries()))
            get_queries().extend({"sql": "SELECT 1"} for _ in range(50))
            if len(seen_at_start) == 3:
                stop.set()

    monkeypatch.setattr(migration_module, "PostgresControlPlane", Control)
    monkeypatch.setattr(migration_module, "PostgresMigrationStore", Store)
    monkeypatch.setattr(migration_module, "RollupMigrationWorker", QueryingWorker)
    monkeypatch.setattr(
        migration_module.MigrationConfig,
        "from_environment",
        classmethod(lambda cls: _config(interval_seconds=0.01)),
    )

    thread = start_rollup_migration_worker(object(), [SERVICE], stop)
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert seen_at_start == [0, 0, 0]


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


def test_full_audit_completes_only_after_the_forward_pass() -> None:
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

    audit_time = NOW + timedelta(minutes=1)
    store.states[(SERVICE, MIGRATION_ID)] = replace(
        forward_complete,
        next_run_at=audit_time,
    )
    config = _config(max_hours_per_run=24)
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: audit_time).run_once()
    audited = store.status(SERVICE, MIGRATION_ID)
    assert audited is not None
    assert audited.audit_completed_at == audit_time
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
    assert client.range_reads == [
        (SERVICE, audit_cursor, audit_cursor + timedelta(hours=1)),
        (SERVICE, audit_cursor, audit_cursor + timedelta(hours=1)),
        (SERVICE, audit_cursor + timedelta(hours=1), audit_cursor + timedelta(hours=2)),
        (SERVICE, audit_cursor + timedelta(hours=1), audit_cursor + timedelta(hours=2)),
    ]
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


def test_status_snapshot_reports_cursor_lease_and_frontier() -> None:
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


def test_status_snapshot_loads_durable_service_state_after_restart() -> None:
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
        next_full_audit_at=NOW + timedelta(hours=23),
    )
    status = migration_status_snapshot(SERVICE, store=store)
    assert status is not None
    assert status["status"] == "monitoring"
    assert status["audit_completed_at"] == (NOW - timedelta(days=1)).isoformat()
    assert status["next_full_audit_at"] == (NOW + timedelta(hours=23)).isoformat()
    assert status["run_hours_scanned"] == 0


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


@pytest.mark.parametrize(
    ("frontier_generation", "lease_row", "expected_exc", "expected_msg"),
    [
        (1, (1,), StaleFrontierError, "stale Insights migration frontier"),
        (1, None, LeaseLostError, "stale Insights migration lease"),
        (None, (1,), LeaseLostError, "stale Insights migration lease"),
        (None, None, LeaseLostError, "stale Insights migration lease"),
    ],
)
def test_postgres_migration_store_save_distinguishes_frontier_vs_lease_errors(
    frontier_generation: int | None,
    lease_row: tuple[int] | None,
    expected_exc: type[Exception],
    expected_msg: str,
) -> None:
    from contextlib import contextmanager

    from backend.high_scale.insights.rollup_migration import PostgresMigrationStore

    recorded: list[tuple[str, tuple[Any, ...]]] = []

    class _Result:
        def __init__(self, rowcount: int, row: tuple[int] | None = None) -> None:
            self.rowcount = rowcount
            self._row = row

        def fetchone(self) -> tuple[int] | None:
            return self._row

    class _Conn:
        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Result:
            recorded.append((sql, params))
            if sql.startswith("UPDATE "):
                return _Result(rowcount=0)
            return _Result(rowcount=1 if lease_row is not None else 0, row=lease_row)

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
        frontier_generation=frontier_generation,
    )
    lease = MigrationLease(state=state, owner="pod-a", generation=1)

    with pytest.raises(expected_exc, match=expected_msg):
        store.save(lease, state)

    assert len(recorded) == 2
    assert recorded[1][0].startswith("SELECT 1 FROM high_scale_migration_state")


def test_save_frontier_race_logs_warning_and_reschedules_without_error(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, dict[str, Any]]] = []

    class _CaptureLogger:
        def debug(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def info(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def warning(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def error(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

    monkeypatch.setattr(migration_module, "_logger", _CaptureLogger())

    class _RacingFrontierStore(MemoryMigrationStore):
        def __init__(self) -> None:
            super().__init__()
            self.raced = False

        def save(self, lease: MigrationLease, state: MigrationState) -> None:
            if not self.raced and state.frontier_generation is not None:
                self.raced = True
                self.watermarks[SERVICE] = SettledWatermark(SERVICE, "request", NOW, 2)
            super().save(lease, state)

    store = _RacingFrontierStore()
    assert store.desired_membership is not None
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(hours=23),
        membership_version=store.desired_membership.version,
        frontier_generation=1,
    )
    config = _config()
    results = RollupMigrationWorker(
        MigrationClickHouse({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=config,
        clock=lambda: NOW,
    ).run_once()

    assert results[SERVICE].error_kind == "StaleFrontierError"
    assert not any(name == "insights.rollup_migration.error" for name, _ in events)
    assert [name for name, _ in events if name == "insights.rollup_migration.frontier_changed"] == [
        "insights.rollup_migration.frontier_changed"
    ]
    rescheduled = store.status(SERVICE, MIGRATION_ID)
    assert rescheduled is not None
    assert rescheduled.status == "pending"
    assert rescheduled.lease_owner is None
    assert rescheduled.lease_until is None
    assert rescheduled.audit_completed_at is None
    assert rescheduled.next_full_audit_at is None
    assert rescheduled.frontier_generation is None
    assert rescheduled.last_error is None
    assert rescheduled.next_run_at == NOW + timedelta(seconds=config.interval_seconds)

    retry_at = rescheduled.next_run_at
    retry_results = RollupMigrationWorker(
        MigrationClickHouse({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=24),
        clock=lambda: retry_at,
    ).run_once()
    assert retry_results[SERVICE].error_kind is None
    recovered = store.status(SERVICE, MIGRATION_ID)
    assert recovered is not None
    assert recovered.status == "monitoring"
    assert recovered.frontier_generation == 2


def test_pre_save_frontier_change_logs_warning_and_reschedules_without_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[tuple[str, dict[str, Any]]] = []

    class _CaptureLogger:
        def debug(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def info(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def warning(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def error(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

    monkeypatch.setattr(migration_module, "_logger", _CaptureLogger())

    class _PreSaveRacingStore(MemoryMigrationStore):
        def __init__(self) -> None:
            super().__init__()
            self.reads = 0

        def settled_watermark(self, service_id: str, domain: str) -> SettledWatermark | None:
            self.reads += 1
            if self.reads == 2:
                self.watermarks[service_id] = SettledWatermark(service_id, domain, NOW, 2)
            return super().settled_watermark(service_id, domain)

    store = _PreSaveRacingStore()
    assert store.desired_membership is not None
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(hours=23),
        membership_version=store.desired_membership.version,
        frontier_generation=1,
    )
    results = RollupMigrationWorker(
        MigrationClickHouse({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()

    assert results[SERVICE].error_kind == "StaleFrontierError"
    assert not any(name == "insights.rollup_migration.error" for name, _ in events)
    assert [name for name, _ in events if name == "insights.rollup_migration.frontier_changed"] == [
        "insights.rollup_migration.frontier_changed"
    ]
    rescheduled = store.status(SERVICE, MIGRATION_ID)
    assert rescheduled is not None
    assert rescheduled.status == "pending"
    assert rescheduled.lease_owner is None
    assert rescheduled.frontier_generation is None
    assert rescheduled.last_error is None


def test_save_lease_lost_race_logs_lease_lost_without_error(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, dict[str, Any]]] = []

    class _CaptureLogger:
        def debug(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def info(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def warning(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

        def error(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

    monkeypatch.setattr(migration_module, "_logger", _CaptureLogger())

    class _TakeoverOnSaveStore(MemoryMigrationStore):
        def save(self, lease: MigrationLease, state: MigrationState) -> None:
            self.force_takeover(state.service_id, state.migration_id, owner="pod-b", now=NOW)
            super().save(lease, state)

    store = _TakeoverOnSaveStore()
    assert store.desired_membership is not None
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=NOW - timedelta(hours=1),
        next_full_audit_at=NOW + timedelta(hours=23),
        membership_version=store.desired_membership.version,
        frontier_generation=1,
    )
    results = RollupMigrationWorker(
        MigrationClickHouse({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()

    assert results[SERVICE].error_kind == "LeaseLostError"
    assert not any(name == "insights.rollup_migration.error" for name, _ in events)
    assert [name for name, _ in events if name == "insights.rollup_migration.lease_lost"] == [
        "insights.rollup_migration.lease_lost"
    ]
    current = store.status(SERVICE, MIGRATION_ID)
    assert current is not None
    assert current.lease_owner == "pod-b"
    assert current.status != "failed"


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


def test_multi_tick_membership_change_audit_does_not_reset_audit_cursor() -> None:
    retention_start = NOW - timedelta(days=1)
    cutoff = NOW - timedelta(hours=2)
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=cutoff + timedelta(hours=1),
        audit_hour=NOW - timedelta(hours=10),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=None,
        membership_version=None,
    )
    config = _config(retention_days=1, max_hours_per_run=2, immutable_delay_hours=2)

    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: NOW).run_once()
    first = store.status(SERVICE, MIGRATION_ID)
    assert first is not None
    assert first.membership_version == store.desired_membership.version
    assert first.audit_completed_at is None
    assert first.audit_hour == retention_start + timedelta(hours=2)
    assert client.range_reads == [
        (SERVICE, retention_start, retention_start + timedelta(hours=1)),
        (SERVICE, retention_start, retention_start + timedelta(hours=1)),
        (SERVICE, retention_start + timedelta(hours=1), retention_start + timedelta(hours=2)),
        (SERVICE, retention_start + timedelta(hours=1), retention_start + timedelta(hours=2)),
    ]

    next_tick = NOW + timedelta(minutes=1)
    store.states[(SERVICE, MIGRATION_ID)] = replace(first, next_run_at=next_tick)
    client.range_reads.clear()
    RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=config, clock=lambda: next_tick).run_once()
    second = store.status(SERVICE, MIGRATION_ID)
    assert second is not None
    assert second.audit_hour == retention_start + timedelta(hours=4)
    assert second.audit_completed_at is None
    assert client.range_reads == [
        (SERVICE, retention_start + timedelta(hours=2), retention_start + timedelta(hours=3)),
        (SERVICE, retention_start + timedelta(hours=2), retention_start + timedelta(hours=3)),
        (SERVICE, retention_start + timedelta(hours=3), retention_start + timedelta(hours=4)),
        (SERVICE, retention_start + timedelta(hours=3), retention_start + timedelta(hours=4)),
    ]


def test_migration_error_logs_redacted_truncated_message(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights import rollup_migration

    events: list[tuple[str, dict[str, Any]]] = []

    class _CaptureLogger:
        def info(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def warning(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def error(self, event: str, **kwargs: Any) -> None:
            events.append((event, kwargs))

    monkeypatch.setattr(rollup_migration, "_logger", _CaptureLogger())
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

    secret = "super-secret-value-12345"
    padding = "x" * 600

    def _boom(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError(
            f"Insights repair source snapshot changed for {SERVICE} at {hour:%FT%TZ} token={secret} {padding}"
        )

    client.after_range_plan = _boom
    worker = RollupMigrationWorker(client, store, [SERVICE], owner="pod-a", config=_config(), clock=lambda: NOW)
    results = worker.run_once()
    assert results[SERVICE].error_kind == "RuntimeError"

    err_events = [kw for name, kw in events if name == "insights.rollup_migration.error"]
    assert len(err_events) == 1
    assert err_events[0]["error_kind"] == "RuntimeError"
    msg = err_events[0]["error_message"]
    assert f"{hour:%FT%TZ}" in msg
    assert secret not in msg
    assert len(msg) <= 500


def test_membership_version_bump_preserves_completed_audit_state() -> None:
    audit_cursor = NOW - timedelta(hours=8)
    audit_done = NOW - timedelta(hours=1)
    next_audit = NOW + timedelta(hours=23)
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.desired_membership = ConfiguredMembership("new-version", (SERVICE,))
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=audit_cursor,
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=audit_done,
        next_full_audit_at=next_audit,
        membership_version="old-version",
        frontier_generation=1,
    )
    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(),
        clock=lambda: NOW,
    ).run_once()
    assert results[SERVICE].error_kind is None
    assert client.range_reads == []
    saved = store.status(SERVICE, MIGRATION_ID)
    assert saved is not None
    assert saved.audit_completed_at == audit_done
    assert saved.audit_hour == audit_cursor
    assert saved.frontier_generation == 1
    assert saved.next_full_audit_at == next_audit
    assert saved.membership_version == "new-version"


def test_mid_audit_membership_version_bump_completes_and_stores_latest_version() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.desired_membership = ConfiguredMembership("v1", (SERVICE,))
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(hours=2),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=None,
        membership_version="v1",
    )
    client.after_range_plan = lambda: store.provision_desired_membership(
        MIGRATION_ID,
        membership_version="v2",
        service_ids=(SERVICE,),
    )
    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=2),
        clock=lambda: NOW,
    ).run_once()
    assert results[SERVICE].error_kind is None
    saved = store.status(SERVICE, MIGRATION_ID)
    assert saved is not None
    assert saved.audit_completed_at == NOW
    assert saved.frontier_generation == 1
    assert saved.audit_hour == NOW - timedelta(days=1)
    assert saved.next_full_audit_at == NOW + timedelta(seconds=86400)
    assert saved.membership_version == "v2"


def test_mid_audit_service_removal_raises_runtime_error() -> None:
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.desired_membership = ConfiguredMembership("v1", (SERVICE,))
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="monitoring",
        cursor_hour=NOW - timedelta(hours=1),
        audit_hour=NOW - timedelta(hours=2),
        next_run_at=NOW,
        initial_completed_at=NOW - timedelta(days=2),
        audit_completed_at=None,
        membership_version="v1",
    )
    client.after_range_plan = lambda: store.provision_desired_membership(
        MIGRATION_ID,
        membership_version="v2",
        service_ids=("other-svc",),
    )
    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=2),
        clock=lambda: NOW,
    ).run_once()
    assert results[SERVICE].error_kind == "RuntimeError"
    saved = store.status(SERVICE, MIGRATION_ID)
    assert saved is not None
    assert saved.audit_completed_at is None


def test_repair_hours_plans_in_one_hour_chunks() -> None:
    start_hour = NOW - timedelta(hours=5)
    expected_hours = [start_hour + timedelta(hours=offset) for offset in range(4)]
    client = MigrationClickHouse({})
    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=start_hour,
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
    )
    results = RollupMigrationWorker(
        client,
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(max_hours_per_run=4),
        clock=lambda: NOW,
    ).run_once()
    assert results[SERVICE].error_kind is None
    assert client.range_reads == [
        (SERVICE, hour, hour + timedelta(hours=1)) for hour in expected_hours for _ in range(2)
    ]


def test_worker_applies_exponential_backoff_on_repeated_failures_and_resets_on_success() -> None:
    now = [NOW]
    should_fail = [True]

    class _FlakyClient(MigrationClickHouse):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if should_fail[0] and params and "range_start" in params:
                raise TimeoutError("HTTP 408")
            return super().execute(sql, params, settings=settings)

    store = MemoryMigrationStore()
    store.states[(SERVICE, MIGRATION_ID)] = MigrationState(
        service_id=SERVICE,
        migration_id=MIGRATION_ID,
        status="pending",
        cursor_hour=NOW - timedelta(hours=2),
        audit_hour=NOW - timedelta(days=1),
        next_run_at=NOW,
    )
    worker = RollupMigrationWorker(
        _FlakyClient({}),
        store,
        [SERVICE],
        owner="pod-a",
        config=_config(interval_seconds=60.0),
        clock=lambda: now[0],
    )
    expected_delays = [60, 120, 240, 480, 960, 1800, 1800]
    for expected_delay in expected_delays:
        res = worker.run_once()[SERVICE]
        assert res.error_kind == "TimeoutError"
        failed = store.status(SERVICE, MIGRATION_ID)
        assert failed is not None
        assert failed.next_run_at == now[0] + timedelta(seconds=expected_delay)
        now[0] = failed.next_run_at

    # A successful tick clears the failure counter so the next failure starts back at interval_seconds.
    should_fail[0] = False
    ok = worker.run_once()[SERVICE]
    assert ok.error_kind is None
    saved = store.status(SERVICE, MIGRATION_ID)
    assert saved is not None
    now[0] = saved.next_run_at
    should_fail[0] = True
    res = worker.run_once()[SERVICE]
    assert res.error_kind == "TimeoutError"
    failed_again = store.status(SERVICE, MIGRATION_ID)
    assert failed_again is not None
    assert failed_again.next_run_at == now[0] + timedelta(seconds=60)
