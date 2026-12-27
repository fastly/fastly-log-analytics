from __future__ import annotations

import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from backend import config as service_config
from backend.high_scale.insights.rollup_migration import (
    MIGRATION_ID,
    LeaseLostError,
    PostgresMigrationStore,
    StaleFrontierError,
)
from backend.high_scale.postgres_control import AUTHORITATIVE_MEMBERSHIP_SYNC_DDL, PostgresControlPlane
from backend.high_scale.postgres_control.control_plane import SOURCE_FRONTIER_LOCK_SEED


def test_postgres_migration_claim_serializes_concurrent_pods() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    store = PostgresMigrationStore(control)
    service_id = f"migration-{uuid.uuid4().hex}"
    now = datetime.now(UTC)
    barrier = threading.Barrier(2)

    def claim(owner: str):
        barrier.wait()
        return store.claim(
            service_id,
            MIGRATION_ID,
            owner=owner,
            initial_cursor=now - timedelta(days=30),
            lease_seconds=300,
            now=now,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, ("pod-a", "pod-b")))

    assert sum(token is not None for token in claims) == 1


def test_postgres_complete_schema_and_authoritative_membership_provisioning() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    store = PostgresMigrationStore(control)
    now = datetime.now(UTC)
    suffix = uuid.uuid4().hex
    migration_id = MIGRATION_ID
    old_service = f"old-{suffix}"
    new_service = f"new-{suffix}"
    with control.transaction() as connection:
        connection.execute(
            "INSERT INTO service_configs (service_id, config_json, revision, updated_at) "
            "VALUES (%s, '{}', 1, clock_timestamp()), (%s, '{}', 1, clock_timestamp())",
            (old_service, new_service),
        )
        connection.execute(AUTHORITATIVE_MEMBERSHIP_SYNC_DDL)
    provisioned = store.configured_membership(migration_id, now=now)
    assert provisioned is not None
    first_version = provisioned.version
    assert service_config.mutate_config(new_service, lambda cfg: cfg.update({"name": "updated"})) is not None
    provisioned = store.configured_membership(migration_id, now=now)
    assert provisioned is not None
    assert provisioned.version != first_version
    stable = store.configured_membership(migration_id, now=now)
    assert stable is not None
    assert stable.version == provisioned.version
    assert stable.service_ids == tuple(sorted((old_service, new_service)))
    assert store.next_repair_generation() < store.next_repair_generation()


def test_postgres_settled_watermark_is_durable_and_monotonic() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    service_id = f"settled-{uuid.uuid4().hex}"
    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    first = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    with control.transaction() as connection:
        connection.execute(
            "INSERT INTO high_scale_source_objects "
            "(object_id, service_id, domain, object_key, checksum, size_bytes, status) "
            "VALUES (%s, %s, 'request', %s, 'checksum', 1, 'appended')",
            (f"object-{uuid.uuid4().hex}", service_id, f"key-{uuid.uuid4().hex}"),
        )
    assert (
        control.advance_settled_watermark(
            service_id,
            "request",
            settled_through=first,
            source_cursor="terminal:blocked",
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        is None
    )
    with control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_source_objects SET status='acknowledged' WHERE service_id=%s",
            (service_id,),
        )
    assert control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=first,
        source_cursor="terminal:first",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    ) == (first, 1)
    assert control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=first - timedelta(hours=1),
        source_cursor="terminal:older",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    ) == (first, 1)
    assert control.settled_watermark(service_id, "request") == (first, 1)


def test_postgres_late_discovery_and_publication_changes_invalidate_frontier() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    service_id = f"frontier-{uuid.uuid4().hex}"
    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    cutoff = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    assert control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:first",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    ) == (cutoff, 1)
    with control.transaction() as connection:
        connection.execute(
            "INSERT INTO high_scale_migration_state "
            "(service_id, migration_id, status, cursor_hour, audit_hour, next_run_at, "
            "initial_completed_at, audit_completed_at, next_full_audit_at, "
            "membership_version, frontier_generation) "
            "VALUES (%s, %s, 'monitoring', %s, %s, clock_timestamp(), "
            "clock_timestamp(), clock_timestamp(), clock_timestamp() + interval '1 day', "
            "'membership', 1)",
            (service_id, MIGRATION_ID, cutoff + timedelta(hours=1), cutoff),
        )

    key = f"raw/request/{cutoff:%Y-%m-%dT%H:%M:%S}/late.log"
    control.discover_source(
        service_id,
        "request",
        key,
        "late-checksum",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    assert control.settled_watermark(service_id, "request") is None
    with control.transaction() as connection:
        row = connection.execute(
            "SELECT generation, valid FROM high_scale_settled_watermarks WHERE service_id=%s AND domain='request'",
            (service_id,),
        ).fetchone()
        assert row is not None and (int(row[0]), bool(row[1])) == (2, False)
        migration = connection.execute(
            "SELECT status, audit_completed_at, next_full_audit_at, frontier_generation "
            "FROM high_scale_migration_state WHERE service_id=%s AND migration_id=%s",
            (service_id, MIGRATION_ID),
        ).fetchone()
        assert migration is not None
        assert (migration[0], migration[1], migration[2], migration[3]) == ("pending", None, None, None)
        connection.execute(
            "UPDATE high_scale_source_objects SET status='acknowledged' WHERE service_id=%s",
            (service_id,),
        )
    assert control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:second",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    ) == (cutoff, 4)

    with control.transaction() as connection:
        connection.execute(
            "INSERT INTO high_scale_publication_manifests "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, "
            "source_keys_json) VALUES (%s, %s, 'request', 1, 'digest', 1, 1, 'visible', %s)",
            (f"batch-{uuid.uuid4().hex}", service_id, f'["{key}"]'),
        )
    assert control.settled_watermark(service_id, "request") is None


def test_record_and_rollback_deployed_config_update_membership_version() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    store = PostgresMigrationStore(control)
    service_id = f"revision-{uuid.uuid4().hex}"
    service_config.save_config(service_id, {"service_id": service_id, "name": "first"})
    first = store.configured_membership(MIGRATION_ID, now=datetime.now(UTC))
    assert first is not None
    service_config.record_deployed_config(service_id, 1)
    deployed = store.configured_membership(MIGRATION_ID, now=datetime.now(UTC))
    assert deployed is not None and deployed.version != first.version
    service_config.mutate_config(service_id, lambda cfg: cfg.update({"name": "second"}))
    service_config.record_deployed_config(service_id, 2, previous_version=1)
    before_rollback = store.configured_membership(MIGRATION_ID, now=datetime.now(UTC))
    assert before_rollback is not None
    service_config.rollback_deployed_config(service_id)
    rolled_back = store.configured_membership(MIGRATION_ID, now=datetime.now(UTC))
    assert rolled_back is not None and rolled_back.version != before_rollback.version


def test_late_discovery_serializes_with_source_frontier_lock() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    service_id = f"frontier-lock-{uuid.uuid4().hex}"
    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    cutoff = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    assert control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:first",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    ) == (cutoff, 1)
    key = f"raw/request/{cutoff:%Y-%m-%dT%H:%M:%S}/racing.log"
    with ThreadPoolExecutor(max_workers=1) as pool:
        with control.transaction() as connection:
            connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s || chr(31) || 'request', %s))",
                (service_id, SOURCE_FRONTIER_LOCK_SEED),
            )
            discovery = pool.submit(
                control.discover_source,
                service_id,
                "request",
                key,
                "racing-checksum",
                expected_owner="high_scale",
                expected_owner_epoch=owner.owner_epoch,
            )
            time.sleep(0.05)
            assert not discovery.done()
        assert discovery.result(timeout=2).object_key == key
    assert control.settled_watermark(service_id, "request") is None


def test_postgres_migration_save_accepts_null_and_bigint_frontier_generation() -> None:
    from dataclasses import replace

    control = PostgresControlPlane()
    control.create_schema()
    store = PostgresMigrationStore(control)
    service_id = f"save-null-{uuid.uuid4().hex}"
    now = datetime.now(UTC)
    # Claims compare next_run_at with the database clock, which may trail this host's by milliseconds.
    due = now - timedelta(minutes=1)

    lease = store.claim(
        service_id,
        MIGRATION_ID,
        owner="pod-a",
        initial_cursor=now - timedelta(days=1),
        lease_seconds=300,
        now=now,
    )
    assert lease is not None
    store.save(lease, replace(lease.state, status="monitoring", next_run_at=due, frontier_generation=None))

    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    cutoff = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    settled = control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:gen1",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    assert settled is not None
    lease2 = store.claim(
        service_id,
        MIGRATION_ID,
        owner="pod-a",
        initial_cursor=now - timedelta(days=1),
        lease_seconds=300,
        now=now,
    )
    assert lease2 is not None
    store.save(lease2, replace(lease2.state, status="monitoring", next_run_at=due, frontier_generation=settled[1]))
    loaded = store.status(service_id, MIGRATION_ID)
    assert loaded is not None and loaded.frontier_generation == settled[1]


def test_postgres_migration_save_distinguishes_stale_frontier_from_lost_lease() -> None:
    from dataclasses import replace

    import pytest

    control = PostgresControlPlane()
    control.create_schema()
    store = PostgresMigrationStore(control)
    service_id = f"save-race-{uuid.uuid4().hex}"
    now = datetime.now(UTC)
    due = now - timedelta(minutes=1)
    cutoff = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)

    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    settled = control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:gen1",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    assert settled is not None

    lease = store.claim(
        service_id,
        MIGRATION_ID,
        owner="pod-a",
        initial_cursor=now - timedelta(days=1),
        lease_seconds=300,
        now=now,
    )
    assert lease is not None

    key = f"raw/request/{cutoff:%Y-%m-%dT%H:%M:%S}/late.log"
    control.discover_source(
        service_id,
        "request",
        key,
        "late-checksum",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    with pytest.raises(StaleFrontierError, match="stale Insights migration frontier"):
        store.save(
            lease,
            replace(lease.state, status="monitoring", next_run_at=due, frontier_generation=settled[1]),
        )

    store.save(
        lease,
        replace(lease.state, status="pending", next_run_at=due, frontier_generation=None),
    )

    with control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_source_objects SET status='acknowledged' WHERE service_id=%s",
            (service_id,),
        )
    advanced = control.advance_settled_watermark(
        service_id,
        "request",
        settled_through=cutoff,
        source_cursor="terminal:gen2",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    assert advanced is not None and advanced[1] > settled[1]

    lease2 = store.claim(
        service_id,
        MIGRATION_ID,
        owner="pod-a",
        initial_cursor=now - timedelta(days=1),
        lease_seconds=300,
        now=now,
    )
    assert lease2 is not None
    with pytest.raises(StaleFrontierError, match="stale Insights migration frontier"):
        store.save(
            lease2,
            replace(lease2.state, status="monitoring", next_run_at=due, frontier_generation=settled[1]),
        )

    with control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_migration_state SET lease_until = clock_timestamp() - interval '1 second' "
            "WHERE service_id=%s AND migration_id=%s",
            (service_id, MIGRATION_ID),
        )
    with pytest.raises(LeaseLostError, match="stale Insights migration lease"):
        store.save(
            lease2,
            replace(lease2.state, status="monitoring", next_run_at=due, frontier_generation=advanced[1]),
        )

    lease3 = store.claim(
        service_id,
        MIGRATION_ID,
        owner="pod-b",
        initial_cursor=now - timedelta(days=1),
        lease_seconds=300,
        now=now,
    )
    assert lease3 is not None
    with pytest.raises(LeaseLostError, match="stale Insights migration lease"):
        store.save(
            lease2,
            replace(lease2.state, status="monitoring", next_run_at=due, frontier_generation=advanced[1]),
        )
