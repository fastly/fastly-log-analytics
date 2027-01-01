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


class _FakeBatchAdapterClient:
    def __init__(self, fail_batch_ids: set[str] | None = None) -> None:
        self.fail_batch_ids = fail_batch_ids or set()
        self.existing: dict[tuple[str, str], dict[str, Any]] = {}

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "FROM high_scale_batch_publications" in sql and params:
            return [
                row
                for (_, uid), row in self.existing.items()
                if row["service_id"] == params["service_id"] and row["generation"] == params["generation"]
            ]
        return []

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if table == "high_scale_batch_publications":
            for row in rows:
                batch_uuid, svc, domain, gen, digest, expected, visible, _is_vis, state, ver, _ts = row
                self.existing[(domain, batch_uuid)] = {
                    "batch_id": batch_uuid,
                    "service_id": svc,
                    "domain": domain,
                    "generation": gen,
                    "latest_batch_digest": digest,
                    "latest_expected_rows": expected,
                    "latest_visible_rows": visible,
                    "latest_publication_state": state,
                    "latest_manifest_version": ver,
                }
        return len(rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        pass


def test_real_postgres_batch_manifests_round_trip_conflicts_and_tx_count(
    control: PostgresControlPlane,
) -> None:
    from backend.high_scale.archive import BaseClickHouseBatchAdapter, BatchManifest

    service_id, _ = _initialize(control)
    other_service_id, _ = _initialize(control)
    keys = ("raw/request/b.log.gz", "raw/request/a.log.gz")
    sorted_keys = tuple(sorted(keys))
    ids = [f"batch-{uuid4()}" for _ in range(9)]

    assert control.get_batch_manifests([]) == {}
    control.put_batch_manifests([])

    pending = [
        BatchManifest(
            batch_id=bid,
            service_id=service_id,
            domain=f"d{i}",
            generation="gen-1",
            digest=f"sha256:{i}",
            expected_rows=i + 1,
            status=PublicationStatus.PENDING,
            visible_rows=0,
            source_keys=keys,
        )
        for i, bid in enumerate(ids)
    ]
    control.put_batch_manifests(pending)
    loaded = control.get_batch_manifests([*ids, f"missing-{uuid4()}", ids[0]])
    assert set(loaded) == set(ids)
    for i, bid in enumerate(ids):
        assert loaded[bid] == replace(pending[i], source_keys=sorted_keys)

    # Duplicate batch_id in one batch matches sequential ON CONFLICT semantics without CardinalityViolation.
    dup_id = ids[0]
    control.put_batch_manifests(
        [
            BatchManifest(
                batch_id=dup_id,
                service_id=other_service_id,
                domain="mutated",
                generation="gen-9",
                digest="sha256:mutated",
                expected_rows=999,
                status=PublicationStatus.PENDING,
                visible_rows=0,
                source_keys=("raw/request/c.log.gz",),
            ),
            BatchManifest(
                batch_id=dup_id,
                service_id=other_service_id,
                domain="mutated-2",
                generation="gen-10",
                digest="sha256:mutated-2",
                expected_rows=1000,
                status=PublicationStatus.VISIBLE,
                visible_rows=1,
                source_keys=(),
            ),
        ]
    )
    after_dup = control.get_batch_manifest(dup_id)
    assert after_dup is not None
    assert after_dup.service_id == service_id
    assert after_dup.domain == "d0"
    assert after_dup.generation == "gen-1"
    assert after_dup.digest == "sha256:0"
    assert after_dup.expected_rows == 1
    assert after_dup.status is PublicationStatus.VISIBLE
    assert after_dup.visible_rows == 1
    assert after_dup.source_keys == ("raw/request/c.log.gz",)

    # Lookup is by primary key so a cross-service batch_id collision remains visible to _validate_existing.
    cross = control.get_batch_manifests([dup_id])
    assert cross[dup_id].service_id == service_id

    # Publish 9 fresh batches through ClickHousePublication.publish_many and verify exactly 3 PG transactions.
    tx_count = 0
    orig_tx = control.transaction

    from contextlib import contextmanager

    @contextmanager
    def _counting_tx(*, read_only: bool = False) -> Iterator[Any]:
        nonlocal tx_count
        tx_count += 1
        with orig_tx(read_only=read_only) as conn:
            yield conn

    batches = [
        HighScaleBatch(
            f"pub-{uuid4()}",
            service_id,
            f"sub_{i}",
            "gen-2",
            ({"event_id": f"e-{i}"},),
            source_keys=sorted_keys,
        )
        for i in range(9)
    ]

    control.transaction = _counting_tx  # type: ignore[method-assign]
    try:

        class _RealAdapter(BaseClickHouseBatchAdapter):
            def insert_many(
                self,
                batches_in: Any,
                *,
                max_workers: int = 1,
                on_visible: Callable[[InsertReceipt], None] | None = None,
                new_pending_ids: frozenset[str] = frozenset(),
            ) -> list[InsertReceipt]:
                receipts = [InsertReceipt(b.batch_id, len(b.rows), b.digest) for b in batches_in]
                if on_visible is not None:
                    for r in receipts:
                        on_visible(r)
                return receipts

        pub = ClickHousePublication(PostgresBatchManifestStore(control), _RealAdapter(_FakeBatchAdapterClient()))  # type: ignore[arg-type]
        results = pub.publish_many(batches, max_workers=1)
        assert len(results) == 9
        assert all(r.status is PublicationStatus.VISIBLE and not r.duplicate for r in results)
        assert tx_count == 3

        tx_count = 0
        repeated = pub.publish_many(batches, max_workers=1)
        assert all(r.duplicate for r in repeated)
        assert tx_count == 1
    finally:
        control.transaction = orig_tx  # type: ignore[method-assign]

    stored = control.get_batch_manifests([b.batch_id for b in batches])
    assert len(stored) == 9
    assert all(m.status is PublicationStatus.VISIBLE and m.source_keys == sorted_keys for m in stored.values())


def test_real_postgres_fail_sources_batch_backoff_deferred_and_completion_reset(
    control: PostgresControlPlane,
) -> None:
    from backend.high_scale.ingest_controller import HighScaleWorkerCoordinator

    service_id, owner_epoch = _initialize(control)
    # Verify catalog-guarded migration adds failure_count and retry_after if dropped.
    with control.transaction() as conn:
        conn.execute(
            "ALTER TABLE high_scale_source_objects DROP COLUMN IF EXISTS failure_count, DROP COLUMN IF EXISTS retry_after"
        )
    control.create_schema()

    transient = _discover_claim(control, service_id, owner_epoch, "raw/request/transient.log")
    deferred = _discover_claim(control, service_id, owner_epoch, "raw/request/deferred.log")
    legacy_old = _discover_claim(control, service_id, owner_epoch, "raw/request/legacy-old.log")
    legacy_recent = _discover_claim(control, service_id, owner_epoch, "raw/request/legacy-recent.log")

    # 1. Transient errors increment failure_count and apply exponential backoff (30s, 60s, 120s, capped at 3600s).
    expected_delays = [30.0, 60.0, 120.0]
    for step, expected_delay in enumerate(expected_delays, start=1):
        rec = control.source(service_id, transient.object_key)
        if rec.status == "discovered":
            rec = control.claim_sources_batch(
                service_id, [transient.object_key], "w1", expected_owner_epoch=owner_epoch
            )[0]
        with control.transaction(read_only=True) as conn:
            before_ts = conn.execute("SELECT clock_timestamp()").fetchone()[0]
        control.fail_sources_batch(
            service_id,
            [transient.object_key],
            expected_owner_epoch=owner_epoch,
            error="transient clickhouse timeout",
            claim_tokens=[rec.claim_token],
        )
        after = control.source(service_id, transient.object_key)
        assert after.failure_count == step
        assert after.retry_after is not None
        delta_s = (after.retry_after - before_ts).total_seconds()
        assert expected_delay - 2.0 <= delta_s <= expected_delay + 5.0

    # Cap at 3600s even at high failure_count.
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET failure_count=20 WHERE service_id=%s AND object_key=%s",
            (service_id, transient.object_key),
        )
    rec = control.claim_sources_batch(service_id, [transient.object_key], "w1", expected_owner_epoch=owner_epoch)[0]
    with control.transaction(read_only=True) as conn:
        before_ts = conn.execute("SELECT clock_timestamp()").fetchone()[0]
    control.fail_sources_batch(
        service_id,
        [transient.object_key],
        expected_owner_epoch=owner_epoch,
        error="still failing",
        claim_tokens=[rec.claim_token],
    )
    capped = control.source(service_id, transient.object_key)
    assert capped.failure_count == 21
    assert capped.retry_after is not None
    assert 3595.0 <= (capped.retry_after - before_ts).total_seconds() <= 3605.0

    # 2. deferred: does not increment failure_count and uses a short non-exponential delay (~2s).
    for _ in range(3):
        rec = control.source(service_id, deferred.object_key)
        if rec.status == "discovered":
            rec = control.claim_sources_batch(
                service_id, [deferred.object_key], "w1", expected_owner_epoch=owner_epoch
            )[0]
        with control.transaction(read_only=True) as conn:
            before_ts = conn.execute("SELECT clock_timestamp()").fetchone()[0]
        control.fail_sources_batch(
            service_id,
            [deferred.object_key],
            expected_owner_epoch=owner_epoch,
            error="deferred: high-scale batch decoded byte budget reached",
            claim_tokens=[rec.claim_token],
        )
        after = control.source(service_id, deferred.object_key)
        assert after.failure_count == 0
        assert after.retry_after is not None
        delta_s = (after.retry_after - before_ts).total_seconds()
        assert 0.0 <= delta_s <= 10.0

    # 3. _queued_discovered_descriptors honors retry_after and keeps legacy retry_after IS NULL 30s fallback.
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET status='discovered', owner=NULL, lease_until=NULL, "
            "last_error='legacy err', retry_after=NULL, updated_at=clock_timestamp() - interval '60 seconds' "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, legacy_old.object_key),
        )
        conn.execute(
            "UPDATE high_scale_source_objects SET status='discovered', owner=NULL, lease_until=NULL, "
            "last_error='legacy err', retry_after=NULL, updated_at=clock_timestamp() "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, legacy_recent.object_key),
        )
    coord = HighScaleWorkerCoordinator(
        lister=object(),  # type: ignore[arg-type]
        reader=object(),  # type: ignore[arg-type]
        controller=object(),  # type: ignore[arg-type]
        ownership=control,
        ledger=control,
        worker_id="w1",
        control_plane=control,
        page_size=20,
    )
    queued_keys = {d.object_key for d in coord._queued_discovered_descriptors(service_id, "request")}
    assert queued_keys == {legacy_old.object_key}

    # Moving retry_after into the past unlocks the row across all workers.
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET retry_after=clock_timestamp() - interval '1 second' "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, deferred.object_key),
        )
    queued_keys = {d.object_key for d in coord._queued_discovered_descriptors(service_id, "request")}
    assert queued_keys == {legacy_old.object_key, deferred.object_key}

    # 4. Completion transitions reset failure_count=0 and retry_after=NULL.
    rec_appended = control.claim_sources_batch(
        service_id, [transient.object_key], "w1", expected_owner_epoch=owner_epoch
    )[0]
    control.mark_sources_appended_batch(
        service_id,
        [transient.object_key],
        expected_owner_epoch=owner_epoch,
        claim_tokens=[rec_appended.claim_token],
    )
    cleared_appended = control.source(service_id, transient.object_key)
    assert cleared_appended.failure_count == 0
    assert cleared_appended.retry_after is None

    # Also verify attach_archive_manifest_to_sources resets failure_count and retry_after.
    manifest = _committed_manifest(control, service_id, owner_epoch)
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET failure_count=4, retry_after=clock_timestamp() + interval '5 minutes' "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, transient.object_key),
        )
    control.attach_archive_manifest_to_sources(
        service_id,
        [transient.object_key],
        manifest_id=manifest.manifest_id,
        expected_owner_epoch=owner_epoch,
    )
    cleared_attached = control.source(service_id, transient.object_key)
    assert cleared_attached.failure_count == 0
    assert cleared_attached.retry_after is None

    # And verify acknowledge_sources_batch resets failure_count and retry_after.
    rec_ack = control.claim_sources_batch(service_id, [deferred.object_key], "w1", expected_owner_epoch=owner_epoch)[0]
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET failure_count=3, retry_after=clock_timestamp() + interval '5 minutes' "
            "WHERE service_id=%s AND object_key=%s",
            (service_id, deferred.object_key),
        )
    control.acknowledge_sources_batch(
        service_id,
        [deferred.object_key],
        manifest_id=manifest.manifest_id,
        expected_owner_epoch=owner_epoch,
        claim_tokens=[rec_ack.claim_token],
    )
    cleared_ack = control.source(service_id, deferred.object_key)
    assert cleared_ack.failure_count == 0
    assert cleared_ack.retry_after is None


def test_reaper_nonempty_cache_tombstone_race_and_prune(control: PostgresControlPlane) -> None:
    table = "request_facts"
    u_race = str(uuid4())
    u_expired_present = str(uuid4())
    u_expired_tombstone = str(uuid4())

    t_before_delete = control.reaper_db_now()
    assert control.mark_reaper_batches_present(table, [u_race.upper()], t_before_delete, ttl_s=21600.0) == 1
    assert control.reaper_nonempty_lookup(table, [u_race]) == {u_race}
    assert control.reaper_nonempty_lookup(table, [u_race.upper()]) == {u_race}

    # Delete clears expires_at and records deleted_at after t_before_delete.
    assert control.mark_reaper_batch_deleted((table,), u_race.upper()) == 1
    assert control.reaper_nonempty_lookup(table, [u_race]) == set()

    # In-flight probe started before deleted_at must NOT resurrect the row.
    assert control.mark_reaper_batches_present(table, [u_race], t_before_delete, ttl_s=21600.0) == 0
    assert control.reaper_nonempty_lookup(table, [u_race]) == set()

    # Fresh probe started after deleted_at persists again.
    t_after_delete = control.reaper_db_now()
    assert control.mark_reaper_batches_present(table, [u_race], t_after_delete, ttl_s=21600.0) == 1
    assert control.reaper_nonempty_lookup(table, [u_race]) == {u_race}

    # Exact-timestamp or older probes cannot resurrect after a second delete.
    assert control.mark_reaper_batch_deleted((table,), u_race) == 1
    with control.transaction(read_only=True) as conn:
        deleted_at = conn.execute(
            "SELECT deleted_at FROM high_scale_reaper_nonempty_batches WHERE table_name=%s AND batch_uuid=%s",
            (table, u_race),
        ).fetchone()[0]
    assert control.mark_reaper_batches_present(table, [u_race], deleted_at, ttl_s=21600.0) == 0
    assert control.reaper_nonempty_lookup(table, [u_race]) == set()

    # Expired active rows and expired tombstones are excluded and opportunistically pruned.
    with control.transaction() as conn:
        conn.execute(
            "INSERT INTO high_scale_reaper_nonempty_batches (table_name, batch_uuid, expires_at, deleted_at) VALUES "
            "(%s, %s, clock_timestamp() - interval '10 seconds', NULL), "
            "(%s, %s, NULL, clock_timestamp() - interval '2 hours')",
            (table, u_expired_present, table, u_expired_tombstone),
        )
    assert control.reaper_nonempty_lookup(table, [u_expired_present, u_expired_tombstone]) == set()
    control.mark_reaper_batches_present(table, [str(uuid4())], control.reaper_db_now(), ttl_s=60.0)
    with control.transaction(read_only=True) as conn:
        remaining = {
            row[0]
            for row in conn.execute(
                "SELECT batch_uuid FROM high_scale_reaper_nonempty_batches WHERE batch_uuid = ANY(%s::text[])",
                ([u_expired_present, u_expired_tombstone],),
            ).fetchall()
        }
    assert remaining == set()

    with pytest.raises(ValueError, match="timezone-aware"):
        control.mark_reaper_batches_present(table, [u_race], datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="positive"):
        control.mark_reaper_batches_present(table, [u_race], t_after_delete, ttl_s=0)
    with pytest.raises(ValueError, match="positive"):
        control.mark_reaper_batch_deleted((table,), u_race, tombstone_ttl_s=0)


def test_reaper_cross_pod_shared_present_cache_and_immediate_delete_invalidation(
    control: PostgresControlPlane,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import MagicMock

    from backend.high_scale import publication_reaper
    from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    sid = f"svc-r80-xpod-{uuid4().hex[:8]}"
    bid_present = f"b-present-{uuid4().hex[:6]}"
    bid_empty = f"b-empty-{uuid4().hex[:6]}"
    u_present = publication_batch_uuid(sid, "request", "1", bid_present)
    u_empty = publication_batch_uuid(sid, "request", "1", bid_empty)

    class _FakeCH:
        def __init__(self, present: set[str]) -> None:
            self.present = present
            self.queries: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings=None):  # noqa: ARG002
            self.queries.append(sql)
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": uid} for uid in sorted(self.present) if uid in raw_ids]

    present_set = {u_present}
    ch_a = _FakeCH(present_set)
    ch_b = _FakeCH(present_set)

    # Pod A probes ClickHouse once and records u_present in Postgres.
    pod_a = publication_reaper.reaper_from_environment(control, ch_a)
    assert pod_a is not None
    empty_a, checked_a = pod_a._zero_rows_for_batches(
        sid,
        [(bid_present, "request", "1"), (bid_empty, "request", "1")],
    )
    assert empty_a == {bid_empty}
    assert checked_a == {bid_present, bid_empty}
    assert len(ch_a.queries) == 1
    assert pod_a._zero_rows_nonempty_backoff == {}

    # Pod B (brand-new PublicationReaper with empty L1 caches) skips ClickHouse completely for u_present.
    pod_b = publication_reaper.reaper_from_environment(control, ch_b)
    assert pod_b is not None
    empty_b, checked_b = pod_b._zero_rows_for_batches(sid, [(bid_present, "request", "1")])
    assert empty_b == set()
    assert checked_b == {bid_present}
    assert ch_b.queries == []
    assert pod_b._zero_rows_nonempty_backoff == {}

    # Same skip applies inside _retire_ch_receipts on Pod B.
    retired: list[str] = []

    class _Retirer:
        def list_pending_receipts(self, _service_id: str, **_kwargs: Any):
            if u_present in retired:
                return [], None
            return [{"domain": "request", "generation": "1", "batch_id": u_present, "latest_manifest_version": 1}], None

        def retire_receipts(self, _service_id: str, refs, *, known_receipts=None):  # noqa: ARG002
            for _dom, _gen, uid in refs:
                retired.append(uid)
            return {"request": len(refs)} if refs else {}

    retire_control = MagicMock()
    retire_control.retired_publication_batch_uuids.return_value = frozenset({u_present})
    pod_b_retire = publication_reaper.PublicationReaper(
        control=retire_control,
        visible_receipts=lambda _s, _u: set(),
        zero_rows_checker=publication_reaper.clickhouse_batch_has_no_rows(ch_b, shared_present_store=control),
        receipt_retirer=_Retirer(),
        shared_present_store=control,
    )
    assert pod_b_retire._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert ch_b.queries == []
    assert pod_b_retire._retire_nonempty_backoff == {}

    # Cross-pod delete invalidates Pod B on its very next sweep (not masked for 6h by L1).
    present_set.discard(u_present)
    control.mark_reaper_batch_deleted(("request_facts",), u_present)
    empty_b2, checked_b2 = pod_b._zero_rows_for_batches(sid, [(bid_present, "request", "1")])
    assert empty_b2 == {bid_present}
    assert checked_b2 == {bid_present}
    assert len(ch_b.queries) == 1
    assert pod_b_retire._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert retired == [u_present]
    assert len(ch_b.queries) == 2
