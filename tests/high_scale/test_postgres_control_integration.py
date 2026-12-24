from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from psycopg_pool import ConnectionPool
from testcontainers.postgres import PostgresContainer

from backend.high_scale._common import visible_rollup_publication_fence_sql
from backend.high_scale.archive import (
    ArchiveArtifact,
    ArchiveManifest,
    ArchiveSourceObject,
    ArchiveState,
    ClickHousePublication,
    HighScaleBatch,
    InsertReceipt,
    PostgresBatchManifestStore,
    PublicationStatus,
)
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.high_scale.postgres_control.control_plane import SourceClaimToken, SourceObjectRecord
from tests.gates import require_gate

pytestmark = [
    pytest.mark.no_postgres,
    pytest.mark.postgres_integration,
]


@pytest.fixture(scope="module")
def disposable_postgres_dsn() -> Iterator[str]:
    require_gate("RUN_DISPOSABLE_POSTGRES_INTEGRATION")
    previous = os.environ.get("DOCKER_HOST"), os.environ.get("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE")
    colima_socket = Path.home() / ".colima/default/docker.sock"
    if previous[0] is None and colima_socket.exists():
        os.environ["DOCKER_HOST"] = f"unix://{colima_socket}"
    if str(colima_socket) in os.environ.get("DOCKER_HOST", "") and previous[1] is None:
        os.environ["TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"] = "/var/run/docker.sock"
    try:
        with PostgresContainer("postgres:16-alpine", driver="psycopg") as postgres:
            yield postgres.get_connection_url().replace("postgresql+psycopg://", "postgresql://", 1)
    finally:
        for name, value in zip(
            ("DOCKER_HOST", "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"),
            previous,
            strict=True,
        ):
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.fixture(scope="module")
def control(disposable_postgres_dsn: str) -> Iterator[PostgresControlPlane]:
    pool = ConnectionPool(conninfo=disposable_postgres_dsn, min_size=1, max_size=2, timeout=30, open=False)
    try:
        pool.open(wait=True)
        instance = PostgresControlPlane(pool=pool, pool_timeout=30)
        instance.create_schema()
        yield instance
    finally:
        pool.close()


def _initialize(control: PostgresControlPlane) -> tuple[str, int]:
    service_id = f"postgres-proof-{uuid4()}"
    owner = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial")
    return service_id, owner.owner_epoch


def _discover_claim(
    control: PostgresControlPlane,
    service_id: str,
    owner_epoch: int,
    object_key: str,
) -> SourceObjectRecord:
    control.discover_source(
        service_id,
        "request",
        object_key,
        f"sha256:{object_key}",
        size_bytes=10,
        version="v1",
        expected_owner="high_scale",
        expected_owner_epoch=owner_epoch,
    )
    return control.claim_sources_batch(
        service_id,
        [object_key],
        "worker-current",
        expected_owner="high_scale",
        expected_owner_epoch=owner_epoch,
    )[0]


def _committed_manifest(control: PostgresControlPlane, service_id: str, owner_epoch: int) -> ArchiveManifest:
    now = datetime(2026, 11, 21, 12, tzinfo=UTC)
    source = ArchiveSourceObject(service_id, "request", "raw/bind.log", "sha256:raw/bind.log", 10, "v1")
    artifact = ArchiveArtifact(
        f"s3://disposable/{uuid4()}.parquet",
        "sha256:artifact",
        100,
        1,
        10,
        "sha256:canonical",
        "archive.v1",
        "normalize.v1",
    )
    manifest = ArchiveManifest(
        f"manifest-{uuid4()}",
        source,
        artifact,
        now,
        now + timedelta(minutes=1),
        now + timedelta(days=1),
        now + timedelta(days=2),
        1,
    )
    control.register_archive_manifest(
        manifest,
        owner_epoch=owner_epoch,
        state=ArchiveState.MANIFEST_COMMITTED,
    )
    return manifest


def _source_state(source: SourceObjectRecord) -> tuple[Any, ...]:
    return (
        source.status,
        source.owner,
        source.lease_until,
        source.lease_generation,
        source.archive_manifest_id,
        source.owner_epoch,
        source.last_error,
    )


def test_request_size_sample_is_service_scoped_and_excludes_unmeasured_objects(control: PostgresControlPlane) -> None:
    service_id, epoch = _initialize(control)
    other_id, other_epoch = _initialize(control)
    for key in ("raw/request/a", "raw/request/b"):
        _discover_claim(control, service_id, epoch, key)
    _discover_claim(control, other_id, other_epoch, "raw/request/other")
    control.record_source_counts_batch(service_id, [("raw/request/a", 2, 0, 1000)], expected_owner_epoch=epoch)
    control.record_source_counts_batch(other_id, [("raw/request/other", 1, 0, 9000)], expected_owner_epoch=other_epoch)
    with control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_source_objects SET status='appended' WHERE service_id IN (%s, %s)",
            (service_id, other_id),
        )
    sample = control.request_log_size_sample(service_id)
    assert sample == (1000, 10, 2)


def test_request_size_sample_counts_only_recorded_decoded_bytes(control: PostgresControlPlane) -> None:
    service_id, epoch = _initialize(control)
    _discover_claim(control, service_id, epoch, "raw/request/old")
    assert control.source(service_id, "raw/request/old").status == "claimed"
    assert control.request_log_size_sample(service_id) is None
    control.record_source_counts(
        service_id, "raw/request/old", accepted_rows=1, malformed_rows=0, decoded_bytes=500, expected_owner_epoch=epoch
    )
    with control.transaction() as connection:
        connection.execute("UPDATE high_scale_source_objects SET status='appended' WHERE service_id=%s", (service_id,))
    assert control.request_log_size_sample(service_id) == (500, 10, 1)


def test_real_postgres_stale_claim_fences_affect_zero_rows(control: PostgresControlPlane) -> None:
    service_id, owner_epoch = _initialize(control)
    source = control.discover_source(
        service_id,
        "request",
        "raw/claim.log",
        "sha256:claim",
        expected_owner="high_scale",
        expected_owner_epoch=owner_epoch,
    )
    before = _source_state(source)

    attempts = (
        {
            "worker_id": "worker-current",
            "expected_owner": "high_scale-stale",
            "expected_owner_epoch": owner_epoch,
        },
        {
            "worker_id": "worker-current",
            "expected_owner": "high_scale",
            "expected_owner_epoch": owner_epoch + 1,
        },
    )
    for attempt in attempts:
        with pytest.raises((RuntimeError, ValueError)):
            control.claim_sources_batch(service_id, [source.object_key], **attempt)
        assert _source_state(control.source(service_id, source.object_key)) == before

    claimed = control.claim_sources_batch(
        service_id,
        [source.object_key],
        "worker-current",
        expected_owner="high_scale",
        expected_owner_epoch=owner_epoch,
    )
    assert len(claimed) == 1 and claimed[0].status == "claimed"
    assert claimed[0].lease_generation == source.lease_generation + 1


@pytest.mark.parametrize("operation", ["ack", "fail", "bind"])
def test_real_postgres_stale_transition_tokens_affect_zero_rows(
    control: PostgresControlPlane,
    operation: str,
) -> None:
    service_id, owner_epoch = _initialize(control)
    source = _discover_claim(control, service_id, owner_epoch, f"raw/{operation}.log")
    token = source.claim_token
    manifest = _committed_manifest(control, service_id, owner_epoch)
    before = _source_state(source)

    attempts = (
        (replace(token, owner="worker-stale"), owner_epoch),
        (replace(token, owner_epoch=owner_epoch + 1), owner_epoch),
        (replace(token, lease_generation=token.lease_generation + 1), owner_epoch),
        (token, owner_epoch + 1),
    )

    def transition(claim_token: SourceClaimToken, expected_epoch: int) -> None:
        common = {
            "expected_owner_epoch": expected_epoch,
            "claim_tokens": (claim_token,),
        }
        if operation == "ack":
            control.acknowledge_sources_batch(
                service_id,
                [source.object_key],
                manifest_id=manifest.manifest_id,
                **common,
            )
        elif operation == "fail":
            control.fail_sources_batch(
                service_id,
                [source.object_key],
                error="transient failure",
                **common,
            )
        else:
            control.bind_sources_to_archive_manifest(
                service_id,
                [source.object_key],
                manifest_id=manifest.manifest_id,
                error="publication failed",
                **common,
            )

    for stale_token, stale_epoch in attempts:
        with pytest.raises((RuntimeError, ValueError), match="stale|epoch"):
            transition(stale_token, stale_epoch)
        assert _source_state(control.source(service_id, source.object_key)) == before

    transition(token, owner_epoch)
    after = control.source(service_id, source.object_key)
    expected_status = {"ack": "acknowledged", "fail": "discovered", "bind": "archived"}[operation]
    assert after.status == expected_status


@pytest.mark.parametrize("operation", ["ack", "fail", "bind"])
def test_real_postgres_mixed_valid_and_stale_tokens_roll_back_the_whole_batch(
    control: PostgresControlPlane,
    operation: str,
) -> None:
    service_id, owner_epoch = _initialize(control)
    valid = _discover_claim(control, service_id, owner_epoch, f"raw/{operation}-valid.log")
    stale = _discover_claim(control, service_id, owner_epoch, f"raw/{operation}-stale.log")
    manifest = _committed_manifest(control, service_id, owner_epoch)
    before = {source.object_key: _source_state(source) for source in (valid, stale)}
    object_keys = [valid.object_key, stale.object_key]
    tokens = (valid.claim_token, replace(stale.claim_token, lease_generation=stale.lease_generation + 1))
    common = {"expected_owner_epoch": owner_epoch, "claim_tokens": tokens}

    with pytest.raises(RuntimeError, match="stale or missing claim"):
        if operation == "ack":
            control.acknowledge_sources_batch(
                service_id,
                object_keys,
                manifest_id=manifest.manifest_id,
                **common,
            )
        elif operation == "fail":
            control.fail_sources_batch(
                service_id,
                object_keys,
                error="transient failure",
                **common,
            )
        else:
            control.bind_sources_to_archive_manifest(
                service_id,
                object_keys,
                manifest_id=manifest.manifest_id,
                error="publication failed",
                **common,
            )

    assert {key: _source_state(control.source(service_id, key)) for key in object_keys} == before


def test_real_postgres_renew_and_verify_source_claims_fences_stale_leases(
    control: PostgresControlPlane,
) -> None:
    service_id, owner_epoch = _initialize(control)
    first = _discover_claim(control, service_id, owner_epoch, "raw/renew-a.log")
    second = _discover_claim(control, service_id, owner_epoch, "raw/renew-b.log")
    tokens = (first.claim_token, second.claim_token)
    t0 = datetime(2026, 12, 20, 20, 0, tzinfo=UTC)

    assert control.renew_and_verify_source_claims(
        service_id,
        "request",
        tokens,
        worker_id="worker-current",
        expected_owner_epoch=owner_epoch,
        lease_seconds=300.0,
        now=t0,
    )
    expected_lease = t0 + timedelta(seconds=300.0)
    assert control.source(service_id, first.object_key).lease_until == expected_lease
    assert control.source(service_id, second.object_key).lease_until == expected_lease

    assert not control.renew_and_verify_source_claims(
        service_id,
        "request",
        (),
        worker_id="worker-current",
        expected_owner_epoch=owner_epoch,
        lease_seconds=600.0,
        now=t0,
    )
    assert not control.renew_and_verify_source_claims(
        service_id,
        "request",
        tokens,
        worker_id="worker-other",
        expected_owner_epoch=owner_epoch,
        lease_seconds=600.0,
        now=t0,
    )
    assert not control.renew_and_verify_source_claims(
        service_id,
        "request",
        (replace(first.claim_token, owner_epoch=owner_epoch + 1), second.claim_token),
        worker_id="worker-current",
        expected_owner_epoch=owner_epoch,
        lease_seconds=600.0,
        now=t0,
    )

    with control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_source_objects SET owner='worker-thief', lease_generation=lease_generation + 1 "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, second.object_key),
        )
    assert not control.renew_and_verify_source_claims(
        service_id,
        "request",
        tokens,
        worker_id="worker-current",
        expected_owner_epoch=owner_epoch,
        lease_seconds=900.0,
        now=t0,
    )
    assert control.source(service_id, first.object_key).lease_until == expected_lease
    assert control.source(service_id, second.object_key).lease_until == expected_lease


class _ReceiptClient:
    def __init__(self, receipt: InsertReceipt) -> None:
        self.receipt = receipt
        self.calls = 0

    def insert(self, _batch: HighScaleBatch) -> InsertReceipt:
        self.calls += 1
        return self.receipt


@pytest.mark.parametrize(
    ("receipt", "error"),
    [
        (lambda batch: InsertReceipt("wrong-batch", len(batch.rows), batch.digest), "batch id mismatch"),
        (lambda batch: InsertReceipt(batch.batch_id, len(batch.rows), "sha256:wrong"), "digest mismatch"),
        (lambda batch: InsertReceipt(batch.batch_id, len(batch.rows) - 1, batch.digest), "partial ClickHouse insert"),
    ],
)
def test_real_postgres_receipt_fences_invalid_publications(
    control: PostgresControlPlane,
    receipt: Callable[[HighScaleBatch], InsertReceipt],
    error: str,
) -> None:
    service_id, _ = _initialize(control)
    batch = HighScaleBatch(
        f"batch-{uuid4()}",
        service_id,
        "request",
        "generation-1",
        ({"event_id": "event-1"},),
    )
    store = PostgresBatchManifestStore(control)
    publication = ClickHousePublication(store, _ReceiptClient(receipt(batch)))

    with pytest.raises((ValueError, RuntimeError), match=error):
        publication.publish(batch)

    pending = store.get(batch.batch_id)
    assert pending is not None
    assert pending.status is PublicationStatus.PENDING
    assert pending.visible_rows == 0

    client = _ReceiptClient(InsertReceipt(batch.batch_id, len(batch.rows), batch.digest))
    result = ClickHousePublication(store, client).publish(batch)
    assert result.status is PublicationStatus.VISIBLE
    assert result.rows_visible == 1
    assert store.get(batch.batch_id) == replace(pending, status=PublicationStatus.VISIBLE, visible_rows=1)

    cached = _ReceiptClient(InsertReceipt("must-not-be-used", 0, "sha256:unused"))
    repeated = ClickHousePublication(store, cached).publish(batch)
    assert repeated.duplicate
    assert cached.calls == 0


def test_hourly_rollup_fence_admits_only_published_receipts() -> None:
    fence = visible_rollup_publication_fence_sql("request_aggregate")

    assert fence == (
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain='request_aggregate' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )
