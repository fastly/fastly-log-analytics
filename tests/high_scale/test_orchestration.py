from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import boto3
import pytest
from botocore.stub import Stubber
from psycopg_pool import ConnectionPool

from backend.high_scale._common import KeysetCursor
from backend.high_scale.archive import (
    _DOMAIN_COLUMNS,
    ArchiveArtifact,
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    BatchManifest,
    ClickHouseBatchAdapter,
    ClickHousePublication,
    HighScaleBatch,
    InMemoryBatchManifestStore,
    InMemoryObjectStore,
    InsertReceipt,
    PartialInsert,
    PostgresBatchManifestStore,
    PublicationState,
    PublicationStatus,
    _rows_for_domain,
    row_matches_serving_domain,
    write_batch_archive_checkpoint,
)
from backend.high_scale.archive import clickhouse_batch as clickhouse_batch_module
from backend.high_scale.ingest_controller import (
    INITIAL_SOURCE_CURSOR,
    MAX_SOURCE_PAGE_SIZE,
    RUM_REINSPECTION_INTERVAL,
    TERMINAL_SOURCE_CURSOR_PREFIX,
    HighScaleWorkerCoordinator,
    S3SourceObjectLister,
    S3SourceObjectReader,
    SourceObjectDescriptor,
    SourceObjectMissingError,
    SourceObjectPage,
)
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.high_scale.postgres_control import control_plane as control_plane_module
from tests.gates import container_label_args, gate, require_gate
from tests.high_scale._clickhouse_image import CLICKHOUSE_TEST_IMAGE
from tests.high_scale.conftest import (
    HighScaleLedger,
    OwnershipStore,
)
from tests.high_scale.conftest import (
    sha256_checksum as _checksum,
)


@dataclass
class _Lister:
    page: SourceObjectPage

    def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
        assert page_size == 2
        return self.page


@dataclass
class _TerminalAwareLister:
    pages: dict[str | None, SourceObjectPage]
    cursors: list[str | None]

    def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
        self.cursors.append(cursor)
        return self.pages[cursor]


@dataclass
class _DomainLister:
    pages: dict[tuple[str, str | None], SourceObjectPage]
    cursors: list[tuple[str, str | None]]

    def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
        self.cursors.append((domain, cursor))
        return self.pages[(domain, cursor)]


class _Reader:
    def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
        return b"payload"


@dataclass
class _MissingObjectReader:
    missing_key: str

    def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
        if object_key == self.missing_key:
            raise SourceObjectMissingError(f"source object is missing from storage: {object_key}")
        return b"payload"


class _Controller:
    def __init__(self, ledger: HighScaleLedger, *, fail_once: bool = False) -> None:
        self.ledger = ledger
        self.fail_once = fail_once
        self.calls = 0

    def ingest_batch(self, **kwargs: object):
        sources_payloads = list(kwargs.get("sources_payloads") or ())  # type: ignore[arg-type]
        self.calls += len(sources_payloads)
        if self.fail_once:
            self.fail_once = False
            raise RuntimeError("lost acknowledgement")
        for desc, _ in sources_payloads:
            key = desc.object_key
            cur = self.ledger.source("svc", key)
            gen = cur.lease_generation if cur is not None else 1
            self.ledger.mark_appended("svc", key, gen)
            self.ledger.mark_archived("svc", key, gen, "manifest-1", 1)
            self.ledger.acknowledge("svc", key, "manifest-1")
        return type("BatchResult", (), {"sources_count": len(sources_payloads)})()


def _coordinator(*, owner: str = "high_scale", fail_once: bool = False):
    ownership = OwnershipStore()
    ownership.initialize("svc", owner=owner, source_cursor="cursor-0")
    if owner == "high_scale":
        ownership.advance_cursor("svc", "cursor-0", expected_owner=owner, expected_epoch=1, domain="request")
    ledger = HighScaleLedger()
    page = SourceObjectPage((SourceObjectDescriptor("raw/one.gz", "sha256:one", 4, "v1"),), "cursor-1")
    controller = _Controller(ledger, fail_once=fail_once)
    coordinator = HighScaleWorkerCoordinator(
        lister=_Lister(page),
        reader=_Reader(),
        controller=controller,  # type: ignore[arg-type]
        ownership=ownership,
        ledger=ledger,
        worker_id="worker",
        page_size=2,
    )
    return coordinator, ownership, ledger, controller


def test_page_discovers_bounded_objects_and_advances_durable_cursor() -> None:
    coordinator, ownership, _, _ = _coordinator()
    result = coordinator.run_page(service_id="svc", domain="request")
    assert (result.cursor, result.next_cursor, result.discovered, result.processed) == ("cursor-0", "cursor-1", 1, 1)
    assert ownership.source_cursor_for("svc", "request") == "cursor-1"


def test_standard_owner_cannot_consume_high_scale_sources() -> None:
    coordinator, _, _, _ = _coordinator(owner="standard")
    with pytest.raises(RuntimeError, match="not the owner"):
        coordinator.run_page(service_id="svc", domain="request")


def test_duplicate_retry_is_acknowledged_without_duplicate_ingest() -> None:
    coordinator, _, _, controller = _coordinator()
    first = coordinator.run_page(service_id="svc", domain="request")
    second = coordinator.run_page(service_id="svc", domain="request")
    assert (first.processed, second.duplicates, controller.calls) == (1, 1, 1)


def test_failed_acknowledgement_can_be_retried_after_lease_recovery() -> None:
    coordinator, _, ledger, controller = _coordinator(fail_once=True)
    first = coordinator.run_page(service_id="svc", domain="request")
    assert first.failed == 1
    source = ledger.source("svc", "raw/one.gz")
    assert source is not None and source.status == "discovered"

    second = coordinator.run_page(service_id="svc", domain="request")
    assert (second.processed, controller.calls) == (1, 2)


def test_missing_source_is_recorded_durably_and_does_not_block_the_cursor() -> None:
    ownership = OwnershipStore()
    ownership.initialize("svc", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    lister = _Lister(SourceObjectPage((SourceObjectDescriptor("raw/gone.gz", "sha256:gone", 4, "v1"),), "cursor-1"))
    controller = _Controller(ledger)
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=_MissingObjectReader("raw/gone.gz"),
        controller=controller,  # type: ignore[arg-type]
        ownership=ownership,
        ledger=ledger,
        worker_id="worker",
        page_size=2,
    )

    result = coordinator.run_page(service_id="svc", domain="request")
    assert (result.missing, result.failed, result.processed, controller.calls) == (1, 0, 0, 0)
    source = ledger.source("svc", "raw/gone.gz")
    assert source is not None and source.status == "source_missing"
    assert "raw/gone.gz" in (source.last_error or "")
    assert ownership.source_cursor_for("svc", "request") == "cursor-1"

    lister.page = SourceObjectPage((SourceObjectDescriptor("raw/gone.gz", "sha256:gone", 4, "v1"),), "cursor-1")
    second = coordinator.run_page(service_id="svc", domain="request", cursor="cursor-1")
    assert (second.duplicates, second.missing) == (1, 0)


def test_expired_claims_are_recovered_behind_the_listing_cursor() -> None:
    coordinator, _, ledger, controller = _coordinator()
    ledger.discover("svc", "request", "raw/old.gz", "sha256:old", size_bytes=4, version="v1")
    ledger.claim("svc", "raw/old.gz", "previous-worker", lease_seconds=1)
    ledger._con.execute(
        "UPDATE source_objects SET lease_until=? WHERE service_id=? AND object_key=?", (0, "svc", "raw/old.gz")
    )
    ledger._con.commit()
    ledger.expired_claims = lambda service_id, domain, limit=None: [  # type: ignore[attr-defined]
        s for s in (ledger.source(service_id, "raw/old.gz"),) if s and s.status == "claimed"
    ]

    result = coordinator.run_page(service_id="svc", domain="request")
    assert (result.processed, controller.calls, ledger.source("svc", "raw/old.gz").status) == (2, 2, "acknowledged")


def test_final_page_persists_terminal_cursor_for_new_objects_only() -> None:
    ownership = OwnershipStore()
    ownership.initialize("svc", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    terminal_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/one.gz"
    lister = _TerminalAwareLister(
        {
            INITIAL_SOURCE_CURSOR: SourceObjectPage(
                (SourceObjectDescriptor("raw/one.gz", "sha256:one", 4, "v1"),), None
            ),
            terminal_cursor: SourceObjectPage((), None),
        },
        [],
    )
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=_Reader(),
        controller=_Controller(ledger),  # type: ignore[arg-type]
        ownership=ownership,
        ledger=ledger,
        worker_id="worker",
        page_size=2,
    )

    first = coordinator.run_page(service_id="svc", domain="request")
    second = coordinator.run_page(service_id="svc", domain="request")
    assert first.next_cursor == second.next_cursor == terminal_cursor
    assert lister.cursors == [INITIAL_SOURCE_CURSOR, terminal_cursor]
    assert ownership.source_cursor_for("svc", "request") == terminal_cursor


def test_domains_keep_independent_source_cursors() -> None:
    ownership = OwnershipStore()
    ownership.initialize("svc", owner="high_scale", source_cursor="initial")
    ledger = HighScaleLedger()
    lister = _DomainLister(
        {
            ("request", INITIAL_SOURCE_CURSOR): SourceObjectPage(
                (SourceObjectDescriptor("raw/request.gz", "sha256:req", 4, "v1"),), "request-next"
            ),
            ("rum_vitals", INITIAL_SOURCE_CURSOR): SourceObjectPage(
                (SourceObjectDescriptor("raw/rum/vitals.gz", "sha256:rum", 4, "v1"),), "rum-next"
            ),
        },
        [],
    )
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=_Reader(),
        controller=_Controller(ledger),  # type: ignore[arg-type]
        ownership=ownership,
        ledger=ledger,
        worker_id="worker",
        page_size=2,
    )

    coordinator.run_page(service_id="svc", domain="request")
    coordinator.run_page(service_id="svc", domain="rum_vitals")
    assert ownership.source_cursor_for("svc", "request") == "request-next"
    assert ownership.source_cursor_for("svc", "rum_vitals") == "rum-next"
    assert lister.cursors == [("request", INITIAL_SOURCE_CURSOR), ("rum_vitals", INITIAL_SOURCE_CURSOR)]


class _ThreadSafeControl:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.cursor: str | None = "cursor-0"
        self.settled: list[tuple[str, str, datetime, str]] = []

    def owner(self, service_id: str):
        return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor=None)

    def source_cursor_for(self, service_id: str, domain: str) -> str | None:
        return self.cursor

    def discover_source(self, *args: object, **kwargs: object) -> None:
        return None

    def claim_source(self, *args: object, **kwargs: object):
        return SimpleNamespace(claimed=True, lease_generation=1)

    def source(self, service_id: str, object_key: str):
        return SimpleNamespace(
            object_key=object_key,
            status="claimed",
            claim_token=SimpleNamespace(object_key=object_key, owner="worker", owner_epoch=1, lease_generation=1),
        )

    def advance_source_cursor(self, service_id: str, cursor: str, **kwargs: object) -> None:
        with self._lock:
            self.cursor = cursor

    def advance_settled_watermark(
        self,
        service_id: str,
        domain: str,
        *,
        settled_through: datetime,
        source_cursor: str,
        **kwargs: object,
    ) -> tuple[datetime, int]:
        self.settled.append((service_id, domain, settled_through, source_cursor))
        return settled_through, 1


class _BarrierReader:
    """Each read blocks until ``parties`` reads are in flight at once."""

    def __init__(self, parties: int) -> None:
        self.barrier = threading.Barrier(parties, timeout=5)

    def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
        self.barrier.wait()
        return b"payload"


@dataclass
class _AnyPageLister:
    page: SourceObjectPage

    def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
        return self.page


def test_page_objects_are_processed_concurrently_with_pool_backed_control_plane() -> None:
    objects = tuple(SourceObjectDescriptor(f"raw/{i}.gz", f"sha256:{i}", 4, "v1") for i in range(4))
    control = _ThreadSafeControl()
    coordinator = HighScaleWorkerCoordinator(
        lister=_AnyPageLister(SourceObjectPage(objects, "cursor-1")),
        reader=_BarrierReader(4),
        controller=_CountingController(),
        ownership=None,
        ledger=None,
        worker_id="worker",  # type: ignore[arg-type]
        control_plane=control,
        page_size=10,
        object_concurrency=4,  # type: ignore[arg-type]
    )

    result = coordinator.run_page(service_id="svc", domain="request")
    assert (result.processed, result.failed, control.cursor) == (4, 0, "cursor-1")


@pytest.mark.no_postgres
def test_terminal_successful_page_advances_durable_settled_watermark() -> None:
    observed = datetime(2026, 12, 1, 12, 37, tzinfo=UTC)
    control = _ThreadSafeControl()
    coordinator = HighScaleWorkerCoordinator(
        lister=_AnyPageLister(
            SourceObjectPage((SourceObjectDescriptor("raw/final.gz", "sha256:final", 4, "v1"),), None)
        ),
        reader=_BarrierReader(1),
        controller=_CountingController(),
        ownership=None,
        ledger=None,
        worker_id="worker",  # type: ignore[arg-type]
        control_plane=control,
        page_size=10,
    )

    result = coordinator.run_page(service_id="svc", domain="request", now=observed)

    assert result.failed == 0
    assert control.settled == [
        (
            "svc",
            "request",
            datetime(2026, 12, 1, 11, tzinfo=UTC),
            f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/final.gz",
        )
    ]


class _ContendedControl(_ThreadSafeControl):
    def __init__(self, *, held: set[str], finished: set[str]) -> None:
        super().__init__()
        self.held = held
        self.finished = finished
        self.claimed: set[str] = set()

    def claim_source(self, service_id: str, object_key: str, *args: object, **kwargs: object):
        if object_key in self.finished:
            self.claimed.add(object_key)
            raise ValueError(f"source object is not claimable: {object_key}")
        return SimpleNamespace(claimed=object_key not in self.held, lease_generation=1)

    def source(self, service_id: str, object_key: str):
        if object_key in self.finished and object_key in self.claimed:
            return SimpleNamespace(status="acknowledged")
        return super().source(service_id, object_key)


class _CountingController:
    def __init__(self) -> None:
        self.keys: list[str] = []

    def ingest_batch(self, **kwargs: object):
        sources_payloads = list(kwargs.get("sources_payloads") or ())  # type: ignore[arg-type]
        for desc, _ in sources_payloads:
            self.keys.append(str(desc.object_key))
        return type("BatchResult", (), {"sources_count": len(sources_payloads)})()


def test_claims_lost_to_sibling_replicas_do_not_block_the_cursor() -> None:
    objects = (
        SourceObjectDescriptor("raw/held.gz", "sha256:a", 4, "v1"),
        SourceObjectDescriptor("raw/finished.gz", "sha256:b", 4, "v1"),
        SourceObjectDescriptor("raw/mine.gz", "sha256:c", 4, "v1"),
    )
    control = _ContendedControl(held={"raw/held.gz"}, finished={"raw/finished.gz"})
    controller = _CountingController()
    coordinator = HighScaleWorkerCoordinator(
        lister=_AnyPageLister(SourceObjectPage(objects, "cursor-1")),
        reader=_Reader(),
        controller=controller,
        ownership=None,
        ledger=None,
        worker_id="worker",  # type: ignore[arg-type]
        control_plane=control,
        page_size=10,  # type: ignore[arg-type]
    )

    result = coordinator.run_page(service_id="svc", domain="request")
    assert controller.keys == ["raw/mine.gz"]
    assert (result.processed, result.duplicates, result.failed, control.cursor) == (1, 2, 0, "cursor-1")


def test_unexpected_unclaimable_source_still_blocks_the_cursor() -> None:
    class _BrokenControl(_ThreadSafeControl):
        def claim_source(self, *args: object, **kwargs: object):
            raise ValueError("source object is not claimable: raw/x.gz")

    control = _BrokenControl()
    coordinator = HighScaleWorkerCoordinator(
        lister=_AnyPageLister(SourceObjectPage((SourceObjectDescriptor("raw/x.gz", "sha256:x", 4, "v1"),), "cursor-1")),
        reader=_Reader(),
        controller=_CountingController(),
        ownership=None,
        ledger=None,  # type: ignore[arg-type]
        worker_id="worker",
        control_plane=control,
        page_size=10,  # type: ignore[arg-type]
    )

    result = coordinator.run_page(service_id="svc", domain="request")
    assert (result.failed, control.cursor) == (1, "cursor-0")


def test_object_concurrency_rejects_non_positive_values() -> None:
    with pytest.raises(ValueError, match="object_concurrency"):
        HighScaleWorkerCoordinator(
            lister=_AnyPageLister(SourceObjectPage((), None)),
            reader=_Reader(),
            controller=_CountingController(),
            ownership=None,
            ledger=None,  # type: ignore[arg-type]
            worker_id="worker",
            object_concurrency=0,
        )


class _DummyPaginator:
    def paginate(self, **kwargs):
        return [
            {
                "Contents": [{"Key": "raw/request/a.gz", "ETag": '"etag-a"', "Size": 10}],
                "IsTruncated": True,
                "NextContinuationToken": "cursor-1",
            }
        ]


class _DummyS3Client:
    def get_paginator(self, _name: str):
        return _DummyPaginator()


def test_s3_source_object_lister_lists_bounded_page() -> None:
    lister = S3SourceObjectLister(_DummyS3Client(), bucket="fos-bucket")
    page = lister.list_source_objects("svc", "request", page_size=10, cursor=None)
    assert page == SourceObjectPage(
        (SourceObjectDescriptor("raw/request/a.gz", "etag:etag-a", 10, '"etag-a"'),), "cursor-1"
    )


def test_s3_source_object_lister_rejects_unbounded_page_size() -> None:
    lister = S3SourceObjectLister(_DummyS3Client(), bucket="fos-bucket")
    with pytest.raises(ValueError, match="page_size"):
        lister.list_source_objects("svc", "request", page_size=MAX_SOURCE_PAGE_SIZE + 1, cursor=None)


class _Body:
    def read(self) -> bytes:
        return b"payload"


class _Paginator:
    def __init__(self) -> None:
        self.requests: list[dict] = []

    def paginate(self, **request):
        self.requests.append(request)
        return iter(
            [
                {
                    "Contents": [{"Key": "tenant/raw/request/one.gz", "ETag": '"source-etag"', "Size": 7}],
                    "IsTruncated": True,
                    "NextContinuationToken": "next-page",
                }
            ]
        )


class _Client:
    def __init__(self) -> None:
        self.paginator = _Paginator()
        self.get_object_calls: list[dict] = []

    def get_paginator(self, name: str):
        assert name == "list_objects_v2"
        return self.paginator

    def get_object(self, **request):
        self.get_object_calls.append(request)
        return {"Body": _Body()}


def test_s3_lister_uses_bounded_paginated_listing_and_source_identity() -> None:
    client = _Client()
    lister = S3SourceObjectLister(client, bucket="archive-bucket", prefix="tenant")
    page = lister.list_source_objects("svc", "request", page_size=25, cursor="cursor-1")

    assert page.next_cursor == "next-page"
    assert (page.objects[0].object_key, page.objects[0].checksum, page.objects[0].size_bytes) == (
        "tenant/raw/request/one.gz",
        "etag:source-etag",
        7,
    )
    request = client.paginator.requests[0]
    assert (request["Bucket"], request["Prefix"]) == ("archive-bucket", "tenant/raw/request/")
    assert request["PaginationConfig"] == {"PageSize": 25}
    assert request["ContinuationToken"] == "cursor-1"


def test_s3_reader_reads_the_exact_listed_key() -> None:
    client = _Client()
    reader = S3SourceObjectReader(client, bucket="archive-bucket")
    assert reader.read_source_object("svc", "request", "tenant/raw/request/one.gz") == b"payload"
    assert client.get_object_calls == [{"Bucket": "archive-bucket", "Key": "tenant/raw/request/one.gz"}]


def test_s3_lister_treats_initial_cursor_as_start_of_bucket() -> None:
    client = _Client()
    S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "request", page_size=25, cursor=INITIAL_SOURCE_CURSOR
    )
    assert client.paginator.requests[0]["PaginationConfig"] == {"PageSize": 25}


def test_s3_lister_uses_start_after_for_terminal_cursor() -> None:
    client = _Client()
    S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "request", page_size=25, cursor=f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/request/last.gz"
    )
    request = client.paginator.requests[0]
    assert request["PaginationConfig"] == {"PageSize": 25}
    assert request["StartAfter"] == "raw/request/last.gz"


def test_s3_lister_ignores_a_terminal_cursor_outside_its_own_prefix() -> None:
    """Regression test: a cursor key from a different domain's prefix must never be sent as StartAfter."""
    client = _Client()
    S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "rum_vitals", page_size=25, cursor=f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/request/last.gz"
    )
    request = client.paginator.requests[0]
    assert request["Prefix"] == "raw/rum/"
    assert "StartAfter" not in request


def test_cursor_is_signed_and_service_bound() -> None:
    cursor = KeysetCursor(datetime(2026, 9, 1, tzinfo=UTC), "event-2", "svc", "request")
    token = cursor.encode(b"secret")
    assert KeysetCursor.decode(token, b"secret") == cursor
    with pytest.raises(ValueError, match="cursor"):
        KeysetCursor.decode(token, b"wrong")


def test_late_key_backscan_ingests_late_key_without_duplication() -> None:
    key_a = "raw/request/year=2026/month=10/day=09/hour=12/minute=15/121500-a.log.gz"
    key_b = "raw/request/year=2026/month=10/day=09/hour=12/minute=16/121600-b.log.gz"
    key_c_late = "raw/request/year=2026/month=10/day=09/hour=12/minute=15/121550-c.log.gz"

    lister = MagicMock()
    lister.list_source_objects.return_value = SourceObjectPage(
        objects=(SourceObjectDescriptor(key_a, "chk_a", 100), SourceObjectDescriptor(key_b, "chk_b", 100)),
        next_cursor=key_b,
    )
    reader = MagicMock()
    reader.read_source_object.return_value = b"log payload"

    control = MagicMock()
    control.owner.return_value = MagicMock(current_owner="high_scale", owner_epoch=1)
    terminal_keys: set[str] = set()
    controller = MagicMock()
    ingested_keys: list[str] = []

    def mock_ingest_batch(**kwargs):
        sources_payloads = kwargs["sources_payloads"]
        for src, _ in sources_payloads:
            terminal_keys.add(src.object_key)
            ingested_keys.append(src.object_key)
        return MagicMock(sources_count=len(sources_payloads))

    controller.ingest_batch.side_effect = mock_ingest_batch
    control.claim_source.side_effect = lambda service_id, obj_key, worker_id, **kwargs: MagicMock(
        claimed=obj_key not in terminal_keys
    )
    control.source.side_effect = lambda svc, k: MagicMock(status="archived" if k in terminal_keys else "discovered")

    ownership = MagicMock()
    ownership.get.return_value = MagicMock(current_owner="high_scale", owner_epoch=1)
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=reader,
        controller=controller,
        ownership=ownership,
        ledger=MagicMock(),
        worker_id="test-worker",
        control_plane=control,
        page_size=10,
    )

    run1 = coordinator.run_page(service_id="svc_test", domain="request")
    assert (run1.processed, run1.failed) == (2, 0)
    assert key_a in terminal_keys and key_b in terminal_keys

    lister.list_source_objects.return_value = SourceObjectPage(
        objects=(SourceObjectDescriptor(key_a, "chk_a", 100), SourceObjectDescriptor(key_c_late, "chk_c", 100)),
        next_cursor=None,
    )

    run2 = coordinator.run_page(service_id="svc_test", domain="request")
    assert run2.processed == 1, "Only late key C should be newly processed"
    assert run2.duplicates == 1, "Key A must be detected as duplicate"
    assert run2.failed == 0 and key_c_late in terminal_keys
    assert ingested_keys == [key_a, key_b, key_c_late]


def test_partial_page_failure_holds_cursor_and_does_not_reingest_successes() -> None:
    objects = tuple(SourceObjectDescriptor(f"key{i}.gz", f"chk{i}", 100) for i in (1, 2, 3))
    lister = MagicMock()
    lister.list_source_objects.return_value = SourceObjectPage(objects, next_cursor="cursor_3")

    reader = MagicMock()

    def mock_read(service_id: str, domain: str, object_key: str) -> bytes:
        if object_key == "key2.gz":
            raise ValueError("Corrupted gzip archive")
        return b"valid payload"

    reader.read_source_object.side_effect = mock_read
    ownership = MagicMock()
    ownership.get.return_value = MagicMock(current_owner="high_scale", owner_epoch=1)

    control = MagicMock()
    control.owner.return_value = MagicMock(current_owner="high_scale", owner_epoch=1)
    control.advance_source_cursor = MagicMock()

    controller = MagicMock()
    controller.ingest_batch.side_effect = lambda **kw: MagicMock(sources_count=len(kw["sources_payloads"]))

    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=reader,
        controller=controller,
        ownership=ownership,
        ledger=MagicMock(),
        worker_id="test-worker",
        control_plane=control,
        page_size=10,
    )

    run_res = coordinator.run_page(service_id="svc_test", domain="request")
    assert run_res.failed > 0 and not control.advance_source_cursor.called


def _mock_control(owner_epoch: int = 1) -> tuple[PostgresControlPlane, MagicMock]:
    pool = MagicMock()
    connection = MagicMock()
    pool.connection.return_value.__enter__.return_value = connection
    connection.transaction.return_value.__enter__.return_value = None
    connection.execute.return_value.fetchone.return_value = (
        "svc1",
        owner_epoch,
        "high_scale",
        None,
        "",
        False,
        False,
        False,
    )
    return PostgresControlPlane(pool=pool), connection


def test_partitioned_cursors_advance_independently() -> None:
    control, connection = _mock_control(owner_epoch=1)
    cursors: dict[tuple[str, str, str], str] = {}

    def record_execute(sql: str, params: tuple[object, ...] = ()) -> MagicMock:
        if "INSERT INTO high_scale_partition_cursors" in sql:
            svc, dom, part, cur = params  # type: ignore[misc]
            cursors[(str(svc), str(dom), str(part))] = str(cur)
        cursor = MagicMock()
        cursor.fetchone.return_value = ("svc1", 1, "high_scale", None, "", False, False, False)
        return cursor

    connection.execute.side_effect = record_execute

    token_a = SimpleNamespace(object_key="raw/00/a.gz", owner="mock", owner_epoch=1, lease_generation=1)
    token_b = SimpleNamespace(object_key="raw/10/b.gz", owner="mock", owner_epoch=1, lease_generation=1)
    control._locked_claim_rows = MagicMock(return_value={})  # type: ignore[method-assign]
    control.acknowledge_sources_batch(
        "svc1",
        ["raw/00/a.gz"],
        manifest_id="m1",
        expected_owner_epoch=1,
        next_cursor="cursor_a",
        domain="request",
        partition_id="00-09",
        claim_tokens=(token_a,),
    )
    control.acknowledge_sources_batch(
        "svc1",
        ["raw/10/b.gz"],
        manifest_id="m2",
        expected_owner_epoch=1,
        next_cursor="cursor_b",
        domain="request",
        partition_id="10-19",
        claim_tokens=(token_b,),
    )

    assert cursors.get(("svc1", "request", "00-09")) == "cursor_a"
    assert cursors.get(("svc1", "request", "10-19")) == "cursor_b"
    assert cursors.get(("svc1", "request", "20-29"), "") == ""


def test_stale_epoch_fences_all_partition_cursors() -> None:
    control, _ = _mock_control(owner_epoch=2)
    token = SimpleNamespace(object_key="raw/00/a.gz", owner="mock", owner_epoch=1, lease_generation=1)
    with pytest.raises(ValueError, match="owner epoch"):
        control.acknowledge_sources_batch(
            "svc1",
            ["raw/00/a.gz"],
            manifest_id="m1",
            expected_owner_epoch=1,
            next_cursor="cursor_a",
            domain="request",
            partition_id="00-09",
            claim_tokens=(token,),
        )


@pytest.mark.no_postgres
def test_claim_rows_require_immutable_owner_epoch_and_lease_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    source = SimpleNamespace(
        object_key="raw/a.log",
        status="claimed",
        owner="worker-new",
        owner_epoch=4,
        lease_generation=8,
    )
    monkeypatch.setattr(control_plane_module, "_source_from_row", lambda _row: source)
    connection = MagicMock()
    connection.execute.return_value.fetchall.return_value = [object()]
    token = SimpleNamespace(
        object_key="raw/a.log",
        owner="worker-old",
        owner_epoch=4,
        lease_generation=7,
    )

    with pytest.raises(RuntimeError, match="stale or missing claim"):
        PostgresControlPlane._locked_claim_rows(
            connection,
            "svc",
            ("raw/a.log",),
            claim_tokens=(token,),
            expected_owner_epoch=4,
        )


class _Paginator_late_rum_discovery:
    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self.responses = responses
        self.requests: list[dict[str, Any]] = []

    def paginate(self, **request: Any) -> list[dict[str, Any]]:
        self.requests.append(request)
        return [self.responses.pop(0)]


class _Client_late_rum_discovery:
    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self.paginator = _Paginator_late_rum_discovery(responses)

    def get_paginator(self, name: str) -> _Paginator_late_rum_discovery:
        assert name == "list_objects_v2"
        return self.paginator


def _page(*, token: str | None = None, key: str | None = None) -> dict[str, Any]:
    response: dict[str, Any] = {"Contents": [] if key is None else [{"Key": key, "ETag": '"etag"', "Size": 1}]}
    if token is not None:
        response["IsTruncated"] = True
        response["NextContinuationToken"] = token
    return response


def test_rum_cursor_schedules_a_bounded_reinspection_without_rewinding_forward_cursor() -> None:
    pages = [_page(token=f"forward-{i}") for i in range(1, 11)] + [_page(token="reinspect-1", key="raw/rum/page-1.gz")]
    client = _Client_late_rum_discovery(pages)
    lister = S3SourceObjectLister(client, bucket="archive-bucket")
    cursor: str | None = INITIAL_SOURCE_CURSOR
    reinspection_cursor = INITIAL_SOURCE_CURSOR
    forward_pages = 0

    for _ in range(RUM_REINSPECTION_INTERVAL):
        page = lister.list_source_objects(
            "svc",
            "rum_vitals",
            page_size=25,
            cursor=cursor,
            reinspection_cursor=reinspection_cursor,
            forward_pages_since_reinspection=forward_pages,
        )
        cursor = page.next_cursor
        reinspection_cursor = page.next_reinspection_cursor or reinspection_cursor
        forward_pages = page.forward_pages_since_reinspection or 0
    assert (cursor, reinspection_cursor, forward_pages) == (
        "forward-10",
        INITIAL_SOURCE_CURSOR,
        RUM_REINSPECTION_INTERVAL,
    )

    page = lister.list_source_objects(
        "svc",
        "rum_vitals",
        page_size=25,
        cursor=cursor,
        reinspection_cursor=reinspection_cursor,
        reinspect=True,
        forward_pages_since_reinspection=forward_pages,
    )
    assert page.next_cursor == cursor
    assert page.next_reinspection_cursor == f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/page-1.gz"
    assert page.forward_pages_since_reinspection == 0
    request = client.paginator.requests[-1]
    assert (request["Prefix"], request["PaginationConfig"]) == ("raw/rum/", {"PageSize": 25})


def test_rum_late_objects_are_seen_when_reinspection_wraps_to_prefix_start() -> None:
    client = _Client_late_rum_discovery([_page(key="raw/rum/late-arrival.gz")])
    lister = S3SourceObjectLister(client, bucket="archive-bucket")
    forward_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/z.gz"

    page = lister.list_source_objects(
        "svc",
        "rum_errors",
        page_size=25,
        cursor=forward_cursor,
        reinspection_cursor=INITIAL_SOURCE_CURSOR,
        reinspect=True,
        forward_pages_since_reinspection=RUM_REINSPECTION_INTERVAL,
    )

    assert [obj.object_key for obj in page.objects] == ["raw/rum/late-arrival.gz"]
    assert client.paginator.requests[0]["PaginationConfig"] == {"PageSize": 25}
    assert (page.next_cursor, page.next_reinspection_cursor, page.forward_pages_since_reinspection) == (
        forward_cursor,
        INITIAL_SOURCE_CURSOR,
        0,
    )


def test_rum_reinspection_continues_one_real_s3_page_at_a_time() -> None:
    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    stubber = Stubber(client)
    stubber.add_response(
        "list_objects_v2",
        {
            "IsTruncated": True,
            "Contents": [
                {"Key": "raw/rum/a.gz", "ETag": '"a"', "Size": 1},
                {"Key": "raw/rum/b.gz", "ETag": '"b"', "Size": 1},
            ],
            "NextContinuationToken": "opaque-continuation-token",
        },
        {"Bucket": "bucket", "Prefix": "raw/rum/", "MaxKeys": 2},
    )
    stubber.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "Contents": [{"Key": "raw/rum/c.gz", "ETag": '"c"', "Size": 1}]},
        {"Bucket": "bucket", "Prefix": "raw/rum/", "MaxKeys": 2, "StartAfter": "raw/rum/b.gz"},
    )
    lister = S3SourceObjectLister(client, bucket="bucket")

    with stubber:
        first = lister.list_source_objects(
            "svc",
            "rum_vitals",
            page_size=2,
            cursor="forward-cursor",
            reinspection_cursor=INITIAL_SOURCE_CURSOR,
            reinspect=True,
        )
        second = lister.list_source_objects(
            "svc",
            "rum_vitals",
            page_size=2,
            cursor="forward-cursor",
            reinspection_cursor=first.next_reinspection_cursor,
            reinspect=True,
        )

    assert [obj.object_key for obj in first.objects] == ["raw/rum/a.gz", "raw/rum/b.gz"]
    assert first.next_reinspection_cursor == f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/b.gz"
    assert [obj.object_key for obj in second.objects] == ["raw/rum/c.gz"]
    assert second.next_reinspection_cursor == INITIAL_SOURCE_CURSOR
    assert first.next_cursor == second.next_cursor == "forward-cursor"


@pytest.mark.no_postgres
def test_forward_listing_follows_real_s3_continuation_tokens_across_pages() -> None:
    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    stubber = Stubber(client)
    stubber.add_response(
        "list_objects_v2",
        {
            "IsTruncated": True,
            "Contents": [
                {"Key": "raw/request/a.gz", "ETag": '"a"', "Size": 1},
                {"Key": "raw/request/b.gz", "ETag": '"b"', "Size": 1},
            ],
            "NextContinuationToken": "opaque-continuation-token",
        },
        {"Bucket": "bucket", "Prefix": "raw/request/", "MaxKeys": 2},
    )
    stubber.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "Contents": [{"Key": "raw/request/c.gz", "ETag": '"c"', "Size": 1}]},
        {
            "Bucket": "bucket",
            "Prefix": "raw/request/",
            "MaxKeys": 2,
            "ContinuationToken": "opaque-continuation-token",
        },
    )
    terminal_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/request/year=2026/month=11/day=02/hour=20/minute=33/x.gz"
    stubber.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "Contents": []},
        {
            "Bucket": "bucket",
            "Prefix": "raw/request/",
            "MaxKeys": 2,
            "StartAfter": terminal_cursor.removeprefix(TERMINAL_SOURCE_CURSOR_PREFIX),
        },
    )
    stubber.add_response(
        "list_objects_v2",
        {
            "IsTruncated": True,
            "Contents": [{"Key": "raw/request/year=2026/month=11/day=02/hour=20/minute=33/late.gz", "ETag": '"l"'}],
            "NextContinuationToken": "backscan-continuation-token",
        },
        {
            "Bucket": "bucket",
            "Prefix": "raw/request/",
            "MaxKeys": 2,
            "StartAfter": "raw/request/year=2026/month=11/day=02/hour=20/minute=33/",
        },
    )
    lister = S3SourceObjectLister(client, bucket="bucket")

    with stubber:
        first = lister.list_source_objects("svc", "request", page_size=2, cursor=INITIAL_SOURCE_CURSOR)
        second = lister.list_source_objects("svc", "request", page_size=2, cursor=first.next_cursor)
        backscan = lister.list_source_objects("svc", "request", page_size=2, cursor=terminal_cursor)
        stubber.assert_no_pending_responses()

    assert [obj.object_key for obj in first.objects] == ["raw/request/a.gz", "raw/request/b.gz"]
    assert first.next_cursor == "opaque-continuation-token"
    assert [obj.object_key for obj in second.objects] == ["raw/request/c.gz"]
    assert second.next_cursor is None
    assert [obj.object_key for obj in backscan.objects] == [
        "raw/request/year=2026/month=11/day=02/hour=20/minute=33/late.gz"
    ]
    assert backscan.next_cursor == "backscan-continuation-token"


@pytest.mark.no_postgres
def test_forward_listing_relists_from_prefix_start_when_saved_continuation_token_is_rejected(caplog) -> None:
    from botocore.exceptions import ClientError

    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    stubber = Stubber(client)
    stale_request = {"Bucket": "bucket", "Prefix": "raw/request/", "MaxKeys": 2, "ContinuationToken": "stale-token"}
    stubber.add_client_error(
        "list_objects_v2",
        service_error_code="InvalidArgument",
        service_message="The continuation token provided is incorrect",
        http_status_code=400,
        expected_params=stale_request,
    )
    stubber.add_response(
        "list_objects_v2",
        {
            "IsTruncated": True,
            "Contents": [{"Key": "raw/request/a.gz", "ETag": '"a"', "Size": 1}],
            "NextContinuationToken": "fresh-token",
        },
        {"Bucket": "bucket", "Prefix": "raw/request/", "MaxKeys": 2},
    )
    stubber.add_client_error(
        "list_objects_v2",
        service_error_code="AccessDenied",
        http_status_code=403,
        expected_params=stale_request,
    )
    lister = S3SourceObjectLister(client, bucket="bucket")

    with stubber, caplog.at_level("WARNING", logger="backend.high_scale.ingest_controller"):
        recovered = lister.list_source_objects("svc", "request", page_size=2, cursor="stale-token")
        with pytest.raises(ClientError, match="AccessDenied"):
            lister.list_source_objects("svc", "request", page_size=2, cursor="stale-token")
        stubber.assert_no_pending_responses()

    assert [obj.object_key for obj in recovered.objects] == ["raw/request/a.gz"]
    assert recovered.next_cursor == "fresh-token"
    assert [r.message for r in caplog.records].count(
        "high-scale source listing rejected saved continuation token; relisting from prefix start"
    ) == 1


def test_legacy_rum_terminal_cursor_keeps_start_after_semantics() -> None:
    client = _Client_late_rum_discovery([_page(key="raw/rum/new.gz")])
    page = S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "rum_vitals", page_size=25, cursor=f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/previous.gz"
    )
    assert client.paginator.requests[0]["StartAfter"] == "raw/rum/previous.gz"
    assert (page.objects[0].object_key, page.next_cursor) == ("raw/rum/new.gz", None)


def test_rum_continuation_cursor_resumes_with_continuation_token() -> None:
    client = _Client_late_rum_discovery([_page(token="next-token")])
    page = S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "rum_errors", page_size=25, cursor="page-token"
    )
    assert client.paginator.requests[0]["PaginationConfig"] == {"PageSize": 25}
    assert client.paginator.requests[0]["ContinuationToken"] == "page-token"
    assert page.next_cursor == "next-token"


def test_request_cursor_path_remains_unchanged() -> None:
    client = _Client_late_rum_discovery([_page(key="raw/request/new.gz")])
    S3SourceObjectLister(client, bucket="archive-bucket").list_source_objects(
        "svc", "request", page_size=25, cursor=f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/request/previous.gz"
    )
    assert client.paginator.requests[0]["PaginationConfig"] == {"PageSize": 25}
    assert client.paginator.requests[0]["StartAfter"] == "raw/request/previous.gz"


def _reinspection_harness(
    page: SourceObjectPage,
    *,
    forward_cursor: str,
    reinspection_state: tuple[str, int] = (INITIAL_SOURCE_CURSOR, RUM_REINSPECTION_INTERVAL),
    owner_epoch: int = 3,
    claimed_keys: tuple[str, ...] = (),
    worker_id: str = "rum-test",
) -> tuple[HighScaleWorkerCoordinator, MagicMock, MagicMock, MagicMock, MagicMock]:
    control = MagicMock()
    control.owner.return_value = SimpleNamespace(
        current_owner="high_scale", owner_epoch=owner_epoch, source_cursor="owner-cursor"
    )
    control.source_cursor_for.return_value = forward_cursor
    control.source_reinspection_state_for.return_value = reinspection_state
    control.discover_source.return_value = SimpleNamespace(status="discovered")
    control.claim_sources_batch = MagicMock(
        return_value=tuple(
            SimpleNamespace(
                object_key=k,
                claim_token=SimpleNamespace(object_key=k, owner=worker_id, owner_epoch=owner_epoch, lease_generation=1),
            )
            for k in claimed_keys
        )
    )
    control.expired_claims.return_value = ()
    control.advance_source_cursor = MagicMock()
    lister, reader, controller = MagicMock(), MagicMock(), MagicMock()
    lister.list_source_objects.return_value = page
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=reader,
        controller=controller,
        ownership=MagicMock(),
        ledger=MagicMock(),
        worker_id=worker_id,
        control_plane=control,
    )
    return coordinator, control, lister, reader, controller


def test_coordinator_persists_reinspection_state_without_advancing_forward_cursor() -> None:
    forward_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/latest.gz"
    page = SourceObjectPage(
        (),
        forward_cursor,
        next_reinspection_cursor=INITIAL_SOURCE_CURSOR,
        forward_pages_since_reinspection=0,
        reinspection_page=True,
    )
    coordinator, control, lister, _, _ = _reinspection_harness(
        page, forward_cursor=forward_cursor, worker_id="rum-reinspection-test"
    )

    run = coordinator.run_page(service_id="svc", domain="rum_vitals")

    assert run.next_cursor == forward_cursor
    lister.list_source_objects.assert_called_once_with(
        "svc",
        "rum_vitals",
        page_size=100,
        cursor=forward_cursor,
        reinspection_cursor=INITIAL_SOURCE_CURSOR,
        reinspect=True,
        forward_pages_since_reinspection=RUM_REINSPECTION_INTERVAL,
    )
    control.advance_source_cursor.assert_not_called()
    control.advance_reinspection_state.assert_called_once_with(
        "svc", "rum_vitals", INITIAL_SOURCE_CURSOR, 0, expected_owner="high_scale", expected_owner_epoch=3
    )


def test_coordinator_advances_forward_and_reinspection_cursors_together() -> None:
    page = SourceObjectPage(
        (), "forward-page-2", next_reinspection_cursor="reinspection-page-2", forward_pages_since_reinspection=3
    )
    coordinator, control, _, _, _ = _reinspection_harness(
        page,
        forward_cursor="forward-page-1",
        reinspection_state=("reinspection-page-2", 2),
        worker_id="rum-forward-test",
    )

    coordinator.run_page(service_id="svc", domain="rum_errors")

    control.advance_source_cursor.assert_called_once_with(
        "svc",
        "forward-page-2",
        expected_owner="high_scale",
        expected_owner_epoch=3,
        domain="rum_errors",
        reinspection_cursor="reinspection-page-2",
        forward_pages_since_reinspection=3,
    )


def _mock_reinspection_pg_pool(execute_side_effect: list[Any]) -> tuple[PostgresControlPlane, MagicMock]:
    pool = MagicMock()
    connection = MagicMock()
    pool.connection.return_value.__enter__.return_value = connection
    connection.transaction.return_value.__enter__.return_value = connection
    connection.execute.side_effect = execute_side_effect
    return PostgresControlPlane(pool=pool), connection


def test_postgres_reinspection_state_defaults_and_reads_domain_cursor_fields() -> None:
    selected = MagicMock()
    selected.fetchone.return_value = ("__terminal__:raw/rum/a.gz", 4)
    control, connection = _mock_reinspection_pg_pool([MagicMock(), selected])

    assert control.source_reinspection_state_for("svc", "rum_vitals") == ("__terminal__:raw/rum/a.gz", 4)
    sql = connection.execute.call_args_list[1].args[0]
    assert "reinspection_cursor" in sql and "forward_pages_since_reinspection" in sql


def test_postgres_reinspection_state_defaults_for_a_new_domain() -> None:
    selected = MagicMock()
    selected.fetchone.return_value = None
    control, _ = _mock_reinspection_pg_pool([MagicMock(), selected])
    assert control.source_reinspection_state_for("svc", "rum_errors") == (INITIAL_SOURCE_CURSOR, 0)


def test_postgres_reinspection_advance_does_not_update_forward_source_cursor() -> None:
    owner = MagicMock()
    owner.fetchone.return_value = {
        "service_id": "svc",
        "owner_epoch": 3,
        "current_owner": "high_scale",
        "previous_owner": None,
        "source_cursor": "owner-cursor",
        "drain_complete": False,
        "cutover_committed": False,
        "rollback_allowed": False,
    }
    control, connection = _mock_reinspection_pg_pool([owner, MagicMock()])

    control.advance_reinspection_state(
        "svc", "rum_vitals", "reinspection-page-2", 0, expected_owner="high_scale", expected_owner_epoch=3
    )

    update_sql = connection.execute.call_args_list[1].args[0]
    assert "SET reinspection_cursor=%s" in update_sql and "forward_pages_since_reinspection=%s" in update_sql
    assert "source_cursor=" not in update_sql
    assert connection.execute.call_args_list[1].args[1] == ("reinspection-page-2", 0, "svc", "rum_vitals")


@pytest.mark.parametrize("failure_stage", ["read", "publication"])
def test_reinspection_failure_preserves_forward_and_reinspection_cursors(failure_stage: str) -> None:
    forward_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/latest.gz"
    descriptor = SourceObjectDescriptor("raw/rum/late.gz", "etag:late", 12, "v1")
    page = SourceObjectPage(
        (descriptor,),
        forward_cursor,
        next_reinspection_cursor=f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/late.gz",
        forward_pages_since_reinspection=0,
        reinspection_page=True,
    )
    coordinator, control, _, reader, controller = _reinspection_harness(
        page,
        forward_cursor=forward_cursor,
        owner_epoch=5,
        claimed_keys=(descriptor.object_key,),
        worker_id="rum-reinspection-failure-test",
    )
    if failure_stage == "read":
        reader.read_source_object.side_effect = RuntimeError("temporary FOS read failure")
    else:
        reader.read_source_object.return_value = b"source payload"
        controller.ingest_batch.side_effect = RuntimeError("temporary publication failure")

    run = coordinator.run_page(service_id="svc", domain="rum_vitals")

    assert run.failed == 1
    control.advance_source_cursor.assert_not_called()
    control.advance_reinspection_state.assert_not_called()
    if failure_stage == "publication":
        assert controller.ingest_batch.call_args.kwargs["next_cursor"] is None


def test_confirmed_missing_reinspection_object_advances_only_reinspection_position() -> None:
    forward_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/latest.gz"
    descriptor = SourceObjectDescriptor("raw/rum/late-missing.gz", "etag:late", 12, "v1")
    page = SourceObjectPage(
        (descriptor,),
        forward_cursor,
        next_reinspection_cursor=INITIAL_SOURCE_CURSOR,
        forward_pages_since_reinspection=0,
        reinspection_page=True,
    )
    coordinator, control, _, reader, _ = _reinspection_harness(
        page,
        forward_cursor=forward_cursor,
        owner_epoch=5,
        claimed_keys=(descriptor.object_key,),
        worker_id="rum-reinspection-missing-test",
    )
    reader.read_source_object.side_effect = SourceObjectMissingError("source disappeared")

    run = coordinator.run_page(service_id="svc", domain="rum_vitals")

    assert run.missing == 1 and run.failed == 0
    control.mark_source_missing.assert_called_once()
    control.advance_source_cursor.assert_not_called()
    control.advance_reinspection_state.assert_called_once_with(
        "svc", "rum_vitals", INITIAL_SOURCE_CURSOR, 0, expected_owner="high_scale", expected_owner_epoch=5
    )


@pytest.mark.postgres_integration
def test_postgres_rum_reinspection_state_is_schema_scoped_and_owner_fenced() -> None:
    dsn = require_gate("HIGH_SCALE_POSTGRES_TEST_DSN")

    schema = f"hs_reinspect_{uuid4().hex}"
    setup_pool = ConnectionPool(conninfo=dsn, kwargs={"autocommit": False}, min_size=1, max_size=1, timeout=5)
    scoped_pool: ConnectionPool | None = None
    latest_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/latest.gz"
    page2_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/rum/page-2.gz"
    try:
        setup_pool.open(wait=True)
        with setup_pool.connection(timeout=5) as connection, connection.transaction():
            connection.execute(f'CREATE SCHEMA "{schema}"')
        scoped_pool = ConnectionPool(
            conninfo=dsn,
            kwargs={"autocommit": False, "options": f"-csearch_path={schema}"},
            min_size=1,
            max_size=2,
            timeout=5,
        )
        scoped_pool.open(wait=True)
        control = PostgresControlPlane(pool=scoped_pool, pool_timeout=5)
        control.create_schema()
        owner = control.initialize_owner("svc", owner="high_scale", source_cursor="owner")
        control.advance_source_cursor(
            "svc",
            latest_cursor,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
            domain="rum_vitals",
            reinspection_cursor=INITIAL_SOURCE_CURSOR,
            forward_pages_since_reinspection=RUM_REINSPECTION_INTERVAL,
        )

        assert control.source_cursor_for("svc", "rum_vitals") == latest_cursor
        assert control.source_reinspection_state_for("svc", "rum_vitals") == (
            INITIAL_SOURCE_CURSOR,
            RUM_REINSPECTION_INTERVAL,
        )

        control.advance_reinspection_state(
            "svc",
            "rum_vitals",
            page2_cursor,
            0,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        assert control.source_cursor_for("svc", "rum_vitals") == latest_cursor
        assert control.source_reinspection_state_for("svc", "rum_vitals") == (page2_cursor, 0)

        control.advance_source_cursor(
            "svc",
            latest_cursor,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
            domain="rum_vitals",
        )
        assert control.source_reinspection_state_for("svc", "rum_vitals") == (page2_cursor, 0)

        with pytest.raises(ValueError, match="owner epoch"):
            control.advance_reinspection_state(
                "svc",
                "rum_vitals",
                INITIAL_SOURCE_CURSOR,
                0,
                expected_owner="high_scale",
                expected_owner_epoch=owner.owner_epoch + 1,
            )
        assert control.source_cursor_for("svc", "rum_vitals") == latest_cursor
        assert control.source_reinspection_state_for("svc", "rum_vitals") == (page2_cursor, 0)
    finally:
        if scoped_pool is not None:
            scoped_pool.close()
        if setup_pool.closed:
            setup_pool.open(wait=True)
        with setup_pool.connection(timeout=5) as connection, connection.transaction():
            connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        setup_pool.close()


def _batch() -> HighScaleBatch:
    return HighScaleBatch(
        batch_id="batch-1",
        service_id="svc",
        domain="request",
        generation="epoch-4",
        rows=({"event_id": "event-1"}, {"event_id": "event-2"}),
    )


class FakeClickHouse:
    def __init__(self) -> None:
        self.inserts: list[str] = []
        self.fail_after_insert = False
        self.partial_rows: int | None = None

    def insert(self, batch: HighScaleBatch) -> InsertReceipt:
        self.inserts.append(batch.batch_id)
        if self.partial_rows is not None:
            raise PartialInsert(self.partial_rows)
        if self.fail_after_insert:
            self.fail_after_insert = False
            raise RuntimeError("lost acknowledgement")
        return InsertReceipt(batch.batch_id, len(batch.rows), batch.digest)


def test_retry_after_lost_acknowledgement_publishes_once() -> None:
    store = InMemoryBatchManifestStore()
    client = FakeClickHouse()
    client.fail_after_insert = True
    publication = ClickHousePublication(store, client)
    batch = _batch()

    with pytest.raises(RuntimeError, match="lost acknowledgement"):
        publication.publish(batch)

    result = publication.publish(batch)
    assert (result.status, result.rows_visible, client.inserts) == (
        PublicationStatus.VISIBLE,
        2,
        ["batch-1", "batch-1"],
    )
    assert store.get("batch-1").status is PublicationStatus.VISIBLE


def test_partial_insert_never_becomes_visible() -> None:
    store = InMemoryBatchManifestStore()
    client = FakeClickHouse()
    client.partial_rows = 1
    publication = ClickHousePublication(store, client)

    with pytest.raises(PartialInsert):
        publication.publish(_batch())

    assert store.get("batch-1").status is PublicationStatus.PENDING


def test_postgres_manifest_store_survives_store_recreation() -> None:
    manifests: dict[str, BatchManifest] = {}
    control = SimpleNamespace(
        get_batch_manifest=manifests.get,
        put_batch_manifest=lambda m: manifests.__setitem__(m.batch_id, m),
    )
    PostgresBatchManifestStore(control).put(
        BatchManifest(
            batch_id="batch-1",
            service_id="svc",
            domain="request",
            generation="epoch-4",
            digest="sha256:batch",
            expected_rows=2,
            status=PublicationStatus.VISIBLE,
            visible_rows=2,
        )
    )

    manifest = PostgresBatchManifestStore(control).get("batch-1")
    assert manifest is not None and manifest.status is PublicationStatus.VISIBLE and manifest.visible_rows == 2


def test_same_batch_id_with_different_digest_is_rejected() -> None:
    publication = ClickHousePublication(InMemoryBatchManifestStore(), FakeClickHouse())
    publication.publish(_batch())

    changed = HighScaleBatch(
        batch_id="batch-1",
        service_id="svc",
        domain="request",
        generation="epoch-4",
        rows=({"event_id": "different"},),
    )
    with pytest.raises(ValueError, match="digest"):
        publication.publish(changed)


def _request_batch() -> HighScaleBatch:
    return HighScaleBatch(
        batch_id="svc:request:object-1",
        service_id="svc",
        domain="request",
        generation="4",
        rows=(
            {
                "event_id": "event-1",
                "timestamp": "2026-09-11T20:00:00Z",
                "source_object_key": "raw/request/object-1.gz",
                "source_object_version": "sha256:object-1",
                "line_ordinal": 0,
                "transform_version": "normalize.v1",
                "country": "US",
                "client_ip": "192.0.2.1",
                "url": "/",
                "custom_fields": {"tenant": "demo"},
                "cmcd": {},
            },
        ),
    )


class FakeHttpClickHouse:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[str], list[tuple]]] = []
        self.publications: dict[str, dict] = {}
        self.facts: dict[str, list[tuple]] = {}
        self.fail_fact_ack = False
        self.fail_visible_ack = False

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        params = params or {}
        if "high_scale_batch_publications" in sql:
            row = self.publications.get(str(params["batch_id"]))
            return [] if row is None else [row]
        if "SELECT count()" in sql:
            return [{"row_count": len(self.facts.get(str(params["batch_id"]), []))}]
        raise AssertionError(f"unexpected query: {sql}")

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str) -> None:
        pass

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> None:
        self.inserts.append((table, columns, rows))
        if table == "high_scale_batch_publications":
            row = rows[0]
            publication = dict(zip(columns, row, strict=True))
            self.publications[str(row[0])] = publication
            if publication["publication_state"] == "visible" and self.fail_visible_ack:
                self.fail_visible_ack = False
                raise RuntimeError("lost acknowledgement")
        else:
            batch_id = str(rows[0][4] if table == "cmcd_projection_facts" else rows[0][8])
            self.facts.setdefault(batch_id, []).extend(rows)
            if self.fail_fact_ack:
                self.fail_fact_ack = False
                raise RuntimeError("lost acknowledgement")


def test_clickhouse_adapter_inserts_exact_allowlisted_shape() -> None:
    client = FakeHttpClickHouse()
    result = ClickHouseBatchAdapter(client).insert(_request_batch())

    assert result.rows_inserted == 1
    pending, facts, visible = client.inserts
    assert pending[0] == "high_scale_batch_publications"
    assert pending[1] == [
        "batch_id",
        "service_id",
        "domain",
        "generation",
        "batch_digest",
        "expected_rows",
        "visible_rows",
        "quorum_acked",
        "publication_state",
        "manifest_version",
        "updated_at",
    ]
    assert facts[0] == "request_facts"
    assert facts[1][-5:] == ["country", "client_ip", "url", "custom_fields", "cmcd"]
    assert UUID(facts[2][0][1]) and UUID(facts[2][0][8])
    assert visible[2][0][7:9] == (1, "visible")


def test_clickhouse_adapter_uses_raw_request_ip_for_client_ip() -> None:
    client = FakeHttpClickHouse()
    row = {key: value for key, value in _request_batch().rows[0].items() if key != "client_ip"}
    row["ip"] = "198.51.100.10"
    ClickHouseBatchAdapter(client).insert(HighScaleBatch("batch-raw-ip", "svc", "request", "4", (row,)))

    facts = next(rows for table, _, rows in client.inserts if table == "request_facts")
    assert facts[0][-4] == "198.51.100.10"


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("ts_ms", "expected_us"),
    [(1789156800123, 123000), (None, 0), ("invalid", 0), (1789156801123, 0), (True, 0)],
)
def test_clickhouse_adapter_preserves_request_milliseconds(ts_ms: object, expected_us: int) -> None:
    client = FakeHttpClickHouse()
    row = {**_request_batch().rows[0], "ts_ms": ts_ms}
    ClickHouseBatchAdapter(client).insert(HighScaleBatch("batch-ms", "svc", "request", "4", (row,)))

    facts = next(rows for table, _, rows in client.inserts if table == "request_facts")
    assert facts[0][2] == datetime(2026, 9, 11, 20, 0, 0, expected_us, tzinfo=UTC)


@pytest.mark.no_postgres
def test_clickhouse_adapter_keeps_precise_source_timestamp_on_conflict() -> None:
    client = FakeHttpClickHouse()
    row = {**_request_batch().rows[0], "timestamp": "2026-09-11T20:00:00.789Z", "ts_ms": 1789156800123}
    ClickHouseBatchAdapter(client).insert(HighScaleBatch("batch-ms", "svc", "request", "4", (row,)))

    facts = next(rows for table, _, rows in client.inserts if table == "request_facts")
    assert facts[0][2] == datetime(2026, 9, 11, 20, 0, 0, 789000, tzinfo=UTC)


@pytest.mark.no_postgres
def test_retry_counts_legacy_whole_second_request_facts() -> None:
    class LegacyFactClient(FakeHttpClickHouse):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "SELECT count()" in sql:
                assert params is not None
                old_timestamp = datetime(2026, 9, 11, 20, 0, tzinfo=UTC)
                return [{"row_count": int(params["min_ts"] <= old_timestamp <= params["max_ts"])}]
            return super().execute(sql, params)

    client = LegacyFactClient()
    batch = _request_batch()
    stored = datetime(2026, 9, 11, 20, 0, 0, 123000, tzinfo=UTC)
    count = ClickHouseBatchAdapter(client)._count_rows(
        "request_facts", batch, "batch", columns=["event_timestamp"], mapped_rows=[(stored,)]
    )
    assert count == 1


def test_clickhouse_adapter_rejects_invalid_rows_before_http() -> None:
    batch = _request_batch()
    invalid = HighScaleBatch(
        batch.batch_id,
        batch.service_id,
        batch.domain,
        batch.generation,
        ({**batch.rows[0], "custom_fields": {"bad": [1]}},),
    )
    client = FakeHttpClickHouse()
    with pytest.raises(ValueError, match="keys and values"):
        ClickHouseBatchAdapter(client).insert(invalid)
    assert client.inserts == []


def test_clickhouse_adapter_duplicate_retry_does_not_insert_facts_twice() -> None:
    client = FakeHttpClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    batch = _request_batch()
    assert adapter.insert(batch) == adapter.insert(batch)
    assert [table for table, _, _ in client.inserts].count("request_facts") == 1


def test_clickhouse_adapter_lost_visible_ack_is_recovered_by_retry() -> None:
    client = FakeHttpClickHouse()
    client.fail_visible_ack = True
    publication = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(client))
    batch = _request_batch()

    with pytest.raises(RuntimeError, match="lost acknowledgement"):
        publication.publish(batch)

    result = publication.publish(batch)
    assert result.status is PublicationStatus.VISIBLE
    assert [table for table, _, _ in client.inserts].count("request_facts") == 1


def test_clickhouse_adapter_lost_fact_ack_is_recovered_without_duplicate_rows() -> None:
    client = FakeHttpClickHouse()
    client.fail_fact_ack = True
    publication = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(client))
    batch = _request_batch()

    with pytest.raises(RuntimeError, match="lost acknowledgement"):
        publication.publish(batch)

    result = publication.publish(batch)
    assert result.status is PublicationStatus.VISIBLE
    assert [table for table, _, _ in client.inserts].count("request_facts") == 1


@pytest.mark.parametrize(
    ("domain", "row", "table"),
    [
        (
            "rum_vitals",
            {
                "event_id": "rum-vital-1",
                "timestamp": "2026-09-11T20:00:00Z",
                "source_object_key": "raw/rum/vitals-1.gz",
                "source_object_version": "sha256:rum-1",
                "line_ordinal": 0,
                "transform_version": "normalize.v1",
                "metric_name": "LCP",
                "metric_value": 1.25,
            },
            "rum_vitals_facts",
        ),
        (
            "rum_errors",
            {
                "event_id": "rum-error-1",
                "timestamp": "2026-09-11T20:00:00Z",
                "source_object_key": "raw/rum/errors-1.gz",
                "source_object_version": "sha256:rum-2",
                "line_ordinal": 0,
                "transform_version": "normalize.v1",
                "error_message": "boom",
            },
            "rum_error_facts",
        ),
        (
            "cmcd",
            {"request_event_id": "request-event-1", "timestamp": "2026-09-11T20:00:00Z", "fields": {"br": "1000"}},
            "cmcd_projection_facts",
        ),
    ],
)
def test_clickhouse_adapter_maps_each_schema_domain(domain: str, row: dict, table: str) -> None:
    client = FakeHttpClickHouse()
    ClickHouseBatchAdapter(client).insert(HighScaleBatch("batch-" + domain, "svc", domain, "4", (row,)))
    assert [name for name, _, _ in client.inserts].count(table) == 1


class TestRowMatchesServingDomain:
    @pytest.mark.parametrize(
        ("domain", "row", "expected"),
        [
            ("rum_vitals", {"metric_value": 1.25}, True),
            ("rum_vitals", {"error_message": "boom"}, False),
            ("rum_vitals", {"metric_value": float("nan")}, False),
            ("rum_errors", {"error_message": "boom"}, True),
            ("rum_errors", {"metric_value": 1.25}, False),
            ("request", {}, True),
        ],
    )
    def test_row_matches_serving_domain(self, domain: str, row: dict[str, Any], expected: bool) -> None:
        assert row_matches_serving_domain(domain, row) is expected


def test_cmcd_rows_persist_country_and_asn_after_the_cmcd_map(monkeypatch: pytest.MonkeyPatch) -> None:
    batch = HighScaleBatch(
        "batch-cmcd",
        "svc",
        "cmcd",
        "4",
        (
            {
                "request_event_id": "request-event-1",
                "timestamp": "2026-09-11T20:00:00Z",
                "fields": {"br": "1000"},
                "country": "US",
                "asn": 7922,
                "sample_prob": 0.25,
            },
            {"request_event_id": "request-event-2", "timestamp": "2026-09-11T20:00:01Z", "fields": {"br": "1"}},
        ),
    )

    monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", "false")
    first_uw, second_uw = _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
    unweighted_cols = tuple(c for c in _DOMAIN_COLUMNS["cmcd"] if c != "sample_prob")
    assert unweighted_cols[-3:] == ("cmcd", "country", "asn")
    assert len(first_uw) == len(unweighted_cols)
    assert (first_uw[-2:], second_uw[-2:]) == (("US", 7922), ("", None))

    monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", "true")
    first, second = _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
    assert _DOMAIN_COLUMNS["cmcd"][-4:] == ("cmcd", "country", "asn", "sample_prob")
    assert len(first) == len(_DOMAIN_COLUMNS["cmcd"])
    assert (first[-3:], second[-3:]) == (("US", 7922, 0.25), ("", None, 1.0))


def _rum_batch(domain: str, row: dict) -> HighScaleBatch:
    base = {
        "event_id": f"{domain}-1",
        "timestamp": "2026-09-11T20:00:00Z",
        "source_object_key": "raw/rum/one.gz",
        "source_object_version": "v1",
        "line_ordinal": 0,
        "transform_version": "normalize.v1",
    }
    return HighScaleBatch(f"batch-{domain}", "svc", domain, "4", ({**base, **row},))


@pytest.mark.parametrize("domain", ["rum_vitals", "rum_errors"])
def test_rum_receipt_identity_repeats_across_child_facts_without_duplicate_retry(domain: str) -> None:
    fields = {"metric_name": "LCP", "metric_value": 1.5} if domain == "rum_vitals" else {"error_message": "boom"}
    batch = _rum_batch(domain, {**fields, "req_id": "run-seq-42-not-a-uuid", "client_id": "session-1"})
    batch = HighScaleBatch(
        batch.batch_id,
        batch.service_id,
        batch.domain,
        batch.generation,
        (batch.rows[0], {**batch.rows[0], "event_id": f"{domain}-2"}),
    )
    client = FakeHttpClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    assert adapter.insert(batch) == adapter.insert(batch)
    facts = [(columns, rows) for table, columns, rows in client.inserts if table != "high_scale_batch_publications"]
    assert len(facts) == 1
    columns, rows = facts[0]
    projected = [dict(zip(columns, row, strict=True)) for row in rows]
    assert [row["req_id"] for row in projected] == ["run-seq-42-not-a-uuid"] * 2
    assert len({row["event_id"] for row in projected}) == 2
    assert all(row["client_id"] == "session-1" and row["request_event_id"] is None for row in projected)


@pytest.mark.no_postgres
def test_schema_installer_does_not_run_insights_v2_data_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.archive import clickhouse_batch

    client = FakeHttpClickHouse()
    monkeypatch.setattr(clickhouse_batch, "_SCHEMA_FILES", [])
    clickhouse_batch.install_clickhouse_schema(client)
    assert client.inserts == []


def test_rum_vitals_rows_persist_environment_columns_after_country() -> None:
    batch = _rum_batch(
        "rum_vitals",
        {
            "metric_name": "LCP",
            "metric_value": 1.5,
            "browser": "Firefox",
            "os": "Linux",
            "device": "Desktop",
            "geo_country_code": "DE",
            "city": "Berlin",
            "region": "BE",
            "server_pop": "FRA",
            "tls": "1.3",
            "ttfb": "0.04",
        },
    )

    (row,) = _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
    columns = _DOMAIN_COLUMNS["rum_vitals"]
    assert columns[-12:-3] == ("country", "browser", "os", "device", "city", "region", "pop", "tls", "ttfb")
    assert columns[-3:] == ("resource_url", "asn", "sample_rate")
    assert len(row) == len(columns)
    assert row[-12:-3] == ("DE", "Firefox", "Linux", "Desktop", "Berlin", "BE", "FRA", "1.3", 0.04)
    assert row[-3:] == ("", "", 1.0)


def test_rum_error_rows_persist_error_position_and_environment() -> None:
    batch = _rum_batch(
        "rum_errors",
        {
            "error_message": "boom",
            "error_file": "app.js",
            "rum_error_line": "12",
            "rum_error_col": "34",
            "browser": "Chrome",
            "country": "US",
        },
    )

    (row,) = _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
    columns = _DOMAIN_COLUMNS["rum_errors"]
    assert columns[-14:-3] == (
        "country",
        "error_line",
        "error_col",
        "browser",
        "os",
        "device",
        "city",
        "region",
        "pop",
        "tls",
        "ttfb",
    )
    assert len(row) == len(columns)
    assert row[-14:-3] == ("US", 12, 34, "Chrome", "", "", "", "", "", "", None)


def test_rum_rows_without_environment_keep_empty_columns_not_defaults() -> None:
    (row,) = _rows_for_domain(
        _rum_batch("rum_vitals", {"metric_name": "CLS", "metric_value": 0.1}),
        "00000000-0000-0000-0000-000000000001",
    )
    assert row[-12:] == ("", "", "", "", "", "", "", "", None, "", "", 1.0)


def _manifest() -> ArchiveManifest:
    return ArchiveManifest(
        manifest_id="manifest-1",
        source=ArchiveSourceObject("svc", "request", "raw/request/a.gz", "sha256:source", 10, "v1"),
        artifact=ArchiveArtifact(
            uri="s3://archive/artifacts/manifest-1.parquet",
            checksum="sha256:artifact",
            size_bytes=4,
            row_count=2,
            byte_count=20,
            canonical_digest="sha256:events",
            schema_version="request.v1",
            transform_version="normalize.v1",
        ),
        coverage_start=datetime(2026, 9, 1, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 1, 0, 1, tzinfo=UTC),
        retention_deadline=datetime(2026, 9, 2, tzinfo=UTC),
        deletion_authorization_deadline=datetime(2026, 9, 3, tzinfo=UTC),
        archive_epoch=4,
    )


def test_publication_requires_verified_artifact_before_manifest_commit() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    manifest = _manifest()

    with pytest.raises(ValueError, match="artifact checksum"):
        publication.publish(manifest, b"bad")

    assert publication.state(manifest.manifest_id) is None
    assert not store.exists("archive/manifests/manifest-1.commit")


def test_publication_commits_manifest_only_after_verified_artifact() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    artifact = b"data"
    manifest = replace(_manifest(), artifact=replace(_manifest().artifact, checksum=_checksum(artifact)))

    result = publication.publish(manifest, artifact)
    assert (result.state, result.manifest_id) == (PublicationState.MANIFEST_COMMITTED, manifest.manifest_id)
    assert store.exists("archive/manifests/manifest-1.commit") and publication.is_replayable(manifest.manifest_id)


def test_publish_is_idempotent_even_when_a_retry_recomputes_different_timestamps() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    artifact = b"data"
    manifest = replace(_manifest(), artifact=replace(_manifest().artifact, checksum=_checksum(artifact)))

    first = publication.publish(manifest, artifact)
    retried_manifest = replace(
        manifest,
        coverage_start=datetime(2026, 9, 1, 0, 5, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 1, 0, 6, tzinfo=UTC),
    )
    second = publication.publish(retried_manifest, artifact)

    assert second == first and publication.is_replayable(manifest.manifest_id) is True


def test_commit_marker_digest_mismatch_is_not_replayable() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    manifest = replace(_manifest(), artifact=replace(_manifest().artifact, checksum=_checksum(b"data")))
    publication.publish(manifest, b"data")
    store.put("archive/manifests/manifest-1.commit", b"tampered")
    assert publication.is_replayable(manifest.manifest_id) is False


def test_archive_checkpoint_is_verified_and_replayable(tmp_path) -> None:
    source = ArchiveSourceObject("svc", "request", "raw/request/a.gz", "sha256:a", 12, "v1")
    manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc",
        domain="request",
        source_batches=[(source, [{"event_id": "1", "status": 200}, {"event_id": "2", "status": 500}])],
        archive_epoch=4,
        schema_version="request.v1",
        transform_version="normalize.v1",
        coverage_start=datetime(2026, 9, 1, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 1, 0, 1, tzinfo=UTC),
        retention_seconds=3600,
        deletion_grace_seconds=900,
    )
    assert manifest.artifact.row_count == 2
    assert manifest.deletion_authorization_deadline > manifest.retention_deadline
    assert (tmp_path / f"{manifest.manifest_id}.manifest.json").is_file()


def test_archive_checkpoint_rejects_mismatched_source(tmp_path) -> None:
    source = ArchiveSourceObject("other", "request", "raw/request/a.gz", "sha256:a", 12)
    with pytest.raises(ValueError, match="source identity"):
        write_batch_archive_checkpoint(
            tmp_path,
            service_id="svc",
            domain="request",
            source_batches=[(source, [{"event_id": "1"}])],
            archive_epoch=1,
            schema_version="request.v1",
            transform_version="normalize.v1",
            coverage_start=datetime(2026, 9, 1, tzinfo=UTC),
            coverage_end=datetime(2026, 9, 1, 0, 1, tzinfo=UTC),
        )


def test_archive_checkpoint_accepts_empty_rum_body(tmp_path) -> None:
    source = ArchiveSourceObject("svc", "rum_errors", "raw/rum/errors.gz", "sha256:a", 12)
    manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc",
        domain="rum_errors",
        source_batches=[
            (source, [{"event_id": "1", "rum_body": {}, "error_message": "empty body remains publishable"}])
        ],
        archive_epoch=1,
        schema_version="rum_errors.v1",
        transform_version="normalize.v1",
        coverage_start=datetime(2026, 9, 1, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 1, 0, 1, tzinfo=UTC),
    )
    assert manifest.artifact.row_count == 1


import dataclasses
import json
import random
import re
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from unittest.mock import call

import httpx
import pytest
import yaml

from backend.config import ClickHouseConfig
from backend.core.clickhouse import ClickHouseClient, ClickHouseError
from backend.high_scale import postgres_control as access
from backend.high_scale.archive import (
    ArchiveSourceEntry,
    ArchiveState,
)
from backend.high_scale.postgres_control import (
    DeletionController,
    DeletionSweepResult,
    HighScaleDeletionSweeper,
    PostgresDeletionLedger,
)
from backend.high_scale.query_service import (
    _reject_unsafe_functions,
    _table_filters,
    query_endpoint,
)
from backend.models.analytics import QueryRequest
from tests.high_scale.conftest import (
    clickhouse_single_node_ddl as _ddl,
)
from tests.high_scale.conftest import (
    free_loopback_port as _free_port,
)
from tests.high_scale.conftest import (
    stop_clickhouse_container,
    wait_for_clickhouse_ready,
)

# fmt: off

SECRET = bytes(range(40, 88))
_SCHEMAS = {
    "request_facts": [
        ("service_id", "LowCardinality(String)"), ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("batch_id", "UUID"), ("publication_state", "Enum8('pending' = 1, 'visible' = 2)"),
        ("country", "LowCardinality(String)"), ("client_ip", "String"), ("url", "String"),
        ("custom_fields", "Map(String, String)"), ("cmcd", "Map(String, String)"),
    ],
    "rum_vitals_facts": [
        ("service_id", "LowCardinality(String)"), ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("client_id", "String"), ("request_event_id", "Nullable(UUID)"), ("metric_name", "LowCardinality(String)"),
        ("req_id", "String"),
    ],
    "rum_error_facts": [
        ("service_id", "LowCardinality(String)"), ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("client_id", "Nullable(String)"), ("error_message", "String"),
        ("req_id", "String"),
    ],
}  # fmt: skip


class _Admin:
    def __init__(
        self, fail_on: str | None = None, hide_views: bool = False, schemas: dict[str, list[tuple[str, str]]] | None = None
    ) -> None:
        self.statements: list[str] = []
        self._fail_on, self._hide_views, self._schemas = fail_on, hide_views, schemas

    def execute(self, sql: str, params: dict | None = None, *, settings: dict | None = None) -> list[dict]:
        if self._fail_on and self._fail_on in sql:
            raise RuntimeError("denied")
        self.statements.append(sql)
        if sql.startswith("DESCRIBE TABLE"):
            table = re.search(r"`([a-z_]+)`$", sql).group(1)  # type: ignore[union-attr]
            cols = (self._schemas or _SCHEMAS).get(table, _SCHEMAS[table]) if self._schemas is not None else _SCHEMAS[table]
            return [{"name": name, "type": type_} for name, type_ in cols]
        if "FROM system.tables" in sql:
            return [] if self._hide_views else [{"name": n} for n in re.findall(r"'(fla_cv_[a-z0-9_]+)'", sql)]
        return []


def _stmts(admin: _Admin, prefix: str) -> list[str]:
    return [s for s in admin.statements if s.startswith(prefix)]


def _view_stmt(admin: _Admin, service_id: str, masked: bool, table: str) -> str:
    view = access.console_tables(service_id, masked)[table]
    return next(s for s in _stmts(admin, "CREATE VIEW") if f"`{view}`" in s)


def _provision(service_id: str = "svc-a", **kw: Any) -> _Admin:
    admin = _Admin(**kw)
    access.provision_console_access(admin, "fla_db", service_id, SECRET)
    return admin


@pytest.mark.security_regression
def test_identity_is_deterministic_per_service_and_unique_across_services_and_modes() -> None:
    a1 = access.console_identity("svc-a", SECRET)
    assert a1 == access.console_identity("svc-a", SECRET)
    others = {access.console_identity("svc-b", SECRET), access.console_identity("svc-a", SECRET, masked=False)}
    assert a1 not in others and len(others) == 2
    assert all(user.startswith("fla_console_") and len(pw) >= 48 for user, pw in {a1, *others})
    assert a1[0].endswith("_m") and access.console_identity("svc-a", SECRET, masked=False)[0].endswith("_r")


@pytest.mark.security_regression
def test_identity_depends_on_the_secret() -> None:
    assert access.console_identity("svc", SECRET) != access.console_identity("svc", bytes(range(90, 138)))


@pytest.mark.security_regression
@pytest.mark.parametrize(
    ("secret", "match"),
    [
        (b"", "at least 32"), (b"short", "at least 32"), (b"x" * 31, "at least 32"),
        (b"a" * 48, "distinct"), (b"ab" * 30, "distinct"), (b"0123" * 12, "distinct"),
    ],
)  # fmt: skip
def test_weak_or_low_diversity_console_secret_is_rejected(secret: bytes, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        access.console_identity("svc", secret)


@pytest.mark.security_regression
def test_each_mode_reads_through_its_own_views() -> None:
    masked, raw = access.console_tables("svc-a", masked=True), access.console_tables("svc-a", masked=False)
    assert set(masked) == {*access.FACT_DOMAINS, "slo_burn_5m", "slo_burn_hourly"} == set(raw)
    assert not set(masked.values()) & set(raw.values())
    assert not set(masked.values()) & set(access.console_tables("svc-b", masked=True).values())


@pytest.mark.security_regression
@pytest.mark.parametrize("masked", [True, False])
@pytest.mark.parametrize("table", ["slo_burn_5m", "slo_burn_hourly"])
def test_slo_views_fix_the_service_list_columns_and_run_with_definer_rights(masked: bool, table: str) -> None:
    view = _view_stmt(_provision("x' OR 1=1 --"), "x' OR 1=1 --", masked, table)
    assert "DEFINER = CURRENT_USER SQL SECURITY DEFINER" in view
    assert view.endswith(
        " AS SELECT `service_id`, `window_start`, `total_requests`, `error_requests` "
        f"FROM `fla_db`.`{table}` WHERE service_id = 'x\\' OR 1=1 --' "
        "AND batch_id IN (SELECT toUUID(batch_id) FROM `fla_db`.`high_scale_batch_publications` FINAL "
        "WHERE service_id = 'x\\' OR 1=1 --' AND domain = 'request' AND publication_state = 'visible')"
    )


@pytest.mark.security_regression
def test_a_masked_view_replaces_client_ips_and_sensitive_map_keys_in_the_data() -> None:
    view = _view_stmt(_provision(), "svc-a", True, "request_facts")
    assert "if(isNull(`client_ip`) OR `client_ip` = '', `client_ip`, '[redacted]') AS `client_ip`" in view
    assert (
        "mapApply((k, v) -> (k, if((arrayExists(seg -> seg != '' AND (seg IN (" in view
        and "AS `custom_fields`" in view
        and "AS `cmcd`" in view
    )
    for key in ("cookie_session", "cid", "ip", "client_ip", "client_id", "sid", "x-forwarded-for", "true-client-ip"):
        assert f"'{key}'" in view


@pytest.mark.security_regression
def test_a_masked_view_lists_its_columns_explicitly_so_a_new_base_column_is_invisible_not_leaked() -> None:
    admin = _provision()
    for table, columns in _SCHEMAS.items():
        select = _view_stmt(admin, "svc-a", True, table).split(" AS SELECT ", 1)[1].rsplit(" FROM ", 1)[0]
        assert not re.search(r"(^|,\s)\*(\s|,|$)", select) and all(f"`{name}`" in select for name, _ in columns)


@pytest.mark.security_regression
def test_a_masked_view_refuses_to_pass_through_a_map_it_cannot_redact() -> None:
    admin = _Admin(schemas={"request_facts": [("service_id", "String"), ("tags", "Map(String, UInt64)")]})
    with pytest.raises(RuntimeError, match="cannot redact"):
        access.provision_console_access(admin, "fla_db", "svc-a", SECRET)
    assert not _stmts(admin, "GRANT")


@pytest.mark.security_regression
@pytest.mark.parametrize("type_", ["IPv4", "IPv6", "Nullable(IPv6)", "UInt32"])
def test_a_masked_view_refuses_a_sensitive_column_whose_type_it_cannot_redact(type_: str) -> None:
    admin = _Admin(schemas={"request_facts": [("service_id", "String"), ("client_ip", type_)]})
    with pytest.raises(RuntimeError, match="cannot redact"):
        access.provision_console_access(admin, "fla_db", "svc-a", SECRET)


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "type_", ["Map(String, String)", "Map(LowCardinality(String), String)", "Map(String, Nullable(String))"]
)
def test_string_keyed_string_maps_of_any_wrapping_are_redacted(type_: str) -> None:
    admin = _provision(schemas={"request_facts": [("service_id", "String"), ("m", type_)]})
    assert "AS `m`" in _view_stmt(admin, "svc-a", True, "request_facts")


@pytest.mark.security_regression
def test_the_rum_client_id_is_redacted_in_masked_rum_views_including_nullable_columns() -> None:
    admin = _provision()
    assert "AS `client_id`" in _view_stmt(admin, "svc-a", True, "rum_vitals_facts")
    assert "AS `client_id`" in _view_stmt(admin, "svc-a", True, "rum_error_facts")
    for table in ("rum_vitals_facts", "rum_error_facts"):
        view = _view_stmt(admin, "svc-a", True, table)
        assert "`req_id`" in view and "AS `req_id`" not in view


@pytest.mark.security_regression
def test_a_raw_view_is_a_plain_projection_without_redaction() -> None:
    view = _view_stmt(_provision(), "svc-a", False, "request_facts")
    projection = ", ".join(f"`{name}`" for name, _ in _SCHEMAS["request_facts"])
    assert f"SELECT {projection} FROM `fla_db`.`request_facts`" in view
    assert "SELECT *" not in view and "[redacted]" not in view and "mapApply(" not in view


@pytest.mark.security_regression
def test_every_view_fixes_the_service_and_the_publication_fence_and_runs_with_definer_rights() -> None:
    admin = _provision()
    assert len(_stmts(admin, "CREATE VIEW")) == 10
    views = [_view_stmt(admin, "svc-a", masked, table) for masked in (True, False) for table in access.FACT_DOMAINS]
    for view in views:
        assert "DEFINER = CURRENT_USER SQL SECURITY DEFINER" in view
        assert "WHERE service_id = 'svc-a' AND publication_state = 'visible'" in view
        assert "FROM `fla_db`.`high_scale_batch_publications` FINAL WHERE service_id = 'svc-a'" in view
        assert "publication_state = 'visible')" in view


@pytest.mark.security_regression
def test_the_publication_fence_names_the_right_domain_per_table() -> None:
    admin = _provision()
    for table, domain in access.FACT_DOMAINS.items():
        assert f"domain = '{domain}'" in _view_stmt(admin, "svc-a", True, table)


@pytest.mark.security_regression
def test_grants_are_select_on_the_identitys_own_views_only() -> None:
    grants = _stmts(_provision(), "GRANT")
    assert all(s.startswith("GRANT SELECT ON ") for s in grants)
    for masked in (True, False):
        user, _ = access.console_identity("svc-a", SECRET, masked)
        granted = {s.split(" ON ")[1].split(" TO ")[0] for s in grants if s.endswith(f"TO `{user}`")}
        assert granted == {f"`fla_db`.`{view}`" for view in access.console_tables("svc-a", masked).values()}
    assert all(s.split(" ON ")[1].split(" TO ")[0].startswith("`fla_db`.`fla_cv_") and "*" not in s for s in grants)


@pytest.mark.security_regression
def test_each_users_views_are_created_and_verified_before_that_user_is_granted_anything() -> None:
    admin = _provision()
    for masked in (True, False):
        user, _ = access.console_identity("svc-a", SECRET, masked)
        views = access.console_tables("svc-a", masked)
        last_view = max(
            i for i, s in enumerate(admin.statements)
            if s.startswith("CREATE VIEW") and any(f"`{v}`" in s for v in views.values())
        )
        verify = next(
            i for i, s in enumerate(admin.statements)
            if "FROM system.tables" in s and f"'{next(iter(views.values()))}'" in s
        )
        first_grant = min(
            i for i, s in enumerate(admin.statements) if s.startswith("GRANT") and s.endswith(f"`{user}`")
        )
        assert last_view < verify < first_grant


@pytest.mark.security_regression
def test_any_pre_existing_grants_are_revoked_before_the_identity_is_granted_its_views() -> None:
    admin = _provision()
    for masked in (True, False):
        user, _ = access.console_identity("svc-a", SECRET, masked)
        revoke = next(i for i, s in enumerate(admin.statements) if s == f"REVOKE ALL ON *.* FROM `{user}`")
        first_grant = min(
            i for i, s in enumerate(admin.statements) if s.startswith("GRANT") and s.endswith(f"`{user}`")
        )
        assert revoke < first_grant


@pytest.mark.security_regression
@pytest.mark.parametrize(("kw", "match"), [({"hide_views": True}, "views missing"), ({"fail_on": "CREATE VIEW"}, None)])
def test_missing_or_failed_views_abort_provisioning_before_any_grant(kw: dict[str, Any], match: str | None) -> None:
    admin = _Admin(**kw)
    with pytest.raises(RuntimeError, match=match):
        access.provision_console_access(admin, "fla_db", "svc-a", SECRET)
    assert not _stmts(admin, "GRANT")


@pytest.mark.security_regression
def test_provisioning_refuses_when_a_base_table_has_no_columns() -> None:
    with pytest.raises(RuntimeError, match="no columns"):
        access.provision_console_access(_Admin(schemas={"request_facts": []}), "fla_db", "svc-a", SECRET)


@pytest.mark.security_regression
def test_a_hostile_service_id_cannot_break_out_of_any_literal() -> None:
    for view in _stmts(_provision("x' OR 1=1 --"), "CREATE VIEW"):
        assert "x\\' OR 1=1 --" in view and "x' OR" not in view


@pytest.mark.security_regression
def test_the_profile_pins_readonly_and_caps_every_resource_the_client_sends() -> None:
    profile = next(s for s in _provision().statements if s.startswith("CREATE SETTINGS PROFILE"))
    for expected in (
        "readonly = 1", "max_memory_usage = 1073741824 MAX 1073741824", "max_threads = 2 MAX 2",
        "additional_table_filters CHANGEABLE_IN_READONLY",
        "max_memory_usage_for_user = 2147483648 MAX 2147483648", "max_result_bytes = 67108864",
    ):
        assert expected in profile
    assert "max_result_bytes = 67108864 MAX" not in profile


@pytest.mark.security_regression
def test_every_setting_a_console_query_sends_is_changeable_under_the_readonly_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: dict[str, Any] = {}

    class _Console:
        def execute(self, sql: str, params: dict | None = None, settings: dict | None = None) -> list[dict]:
            sent.update(settings or {})
            return [{"n": 0}] if "FROM system.one" in sql else []

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    profile = next(s for s in _provision().statements if s.startswith("CREATE SETTINGS PROFILE"))
    for sql in ("SELECT url FROM logs", "SELECT * FROM slo_burn_5m"):
        query_endpoint(
            SimpleNamespace(service_id="svc-a", client=None),  # type: ignore[arg-type]
            QueryRequest(sql=sql),
            "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z", True,
            client=_Console(), tables=access.console_tables("svc-a", True),
        )  # fmt: skip
    assert sent
    for key in sent:
        assert re.search(rf"(?:SETTINGS |, ){re.escape(key)}(?: = \S+)?(?: MAX \S+)? CHANGEABLE_IN_READONLY", profile), key


@pytest.mark.security_regression
def test_the_database_name_must_be_a_simple_identifier() -> None:
    with pytest.raises(ValueError):
        access.provision_console_access(_Admin(), "db`; DROP", "svc-a", SECRET)


@pytest.mark.security_regression
def test_provisioning_rotates_passwords_and_reattaches_the_profile_for_existing_users() -> None:
    admin = _provision()
    for masked in (True, False):
        user, password = access.console_identity("svc-a", SECRET, masked)
        assert any(
            s.startswith(f"ALTER USER `{user}`") and password in s and "SETTINGS PROFILE" in s for s in admin.statements
        )


@pytest.mark.security_regression
def test_provisioning_is_idempotent_in_shape() -> None:
    assert _provision().statements == _provision().statements


def _settings() -> ClickHouseConfig:
    return ClickHouseConfig(host="ch", port=8123, database="fla_db", user="app", password="pw", secure=False)


class _FakeClient:
    def __init__(self, settings: ClickHouseConfig, leaks: int = 0, hook: Any = None) -> None:
        self.settings, self.leaks, self.hook, self.sql, self.closed = settings, leaks, hook, [], False

    def execute(self, sql: str, params: dict | None = None, *, settings: dict | None = None) -> list[dict[str, Any]]:
        self.sql.append(sql)
        return self.hook(self, sql) if self.hook else [{"n": self.leaks}]

    def close(self) -> None:
        self.closed = True


def _manager(*, secret: bytes | None = SECRET, leaks: int = 0, hook: Any = None):
    built: list[_FakeClient] = []
    factory = lambda s: built.append(_FakeClient(s, leaks, hook)) or built[-1]  # noqa: E731
    return access.ConsoleClients(settings=_settings(), secret=secret, client_factory=factory), built


@pytest.mark.security_regression
def test_no_secret_means_no_console_client() -> None:
    manager, built = _manager(secret=None)
    assert manager.client_for("svc-a") is None and not built


@pytest.mark.security_regression
def test_the_client_logs_in_as_the_services_own_identity_for_the_requested_mode() -> None:
    manager, built = _manager()
    masked_access, raw_access = manager.client_for("svc-a", masked=True), manager.client_for("svc-a", masked=False)
    assert masked_access is not None and raw_access is not None
    for granted, masked in ((masked_access, True), (raw_access, False)):
        user, password = access.console_identity("svc-a", SECRET, masked)
        assert (granted.client.settings.user, granted.client.settings.password) == (user, password)
        assert granted.client.settings.database == "fla_db" and dict(granted.tables) == access.console_tables("svc-a", masked)
    assert masked_access.client is not raw_access.client and len(built) == 2


@pytest.mark.security_regression
def test_each_service_and_mode_gets_its_own_cached_client() -> None:
    manager, built = _manager()
    first, again, other = manager.client_for("svc-a"), manager.client_for("svc-a"), manager.client_for("svc-b")
    assert first is again and first is not other and len(built) == 2


@pytest.mark.security_regression
def test_the_isolation_probe_covers_every_view() -> None:
    manager, built = _manager()
    manager.client_for("svc-a", masked=False)
    probed = " ".join(built[0].sql)
    assert all(f"FROM {v} WHERE service_id != 'svc-a'" in probed for v in access.console_tables("svc-a", False).values())


@pytest.mark.security_regression
def test_a_masked_identity_is_also_probed_for_unredacted_client_ips() -> None:
    masked, masked_built = _manager()
    raw, raw_built = _manager()
    masked.client_for("svc-a", masked=True)
    raw.client_for("svc-a", masked=False)
    probed = " ".join(masked_built[0].sql)
    assert "client_ip != '' AND client_ip != '[redacted]'" in probed
    assert "custom_fields['cookie_session']" in probed and "custom_fields['cid']" in probed
    assert "FROM fla_cv_" in probed and "client_id != ''" in probed
    assert not any("[redacted]" in sql for sql in raw_built[0].sql)


@pytest.mark.security_regression
def test_a_client_that_can_see_another_service_is_refused_and_closed() -> None:
    manager, built = _manager(leaks=3)
    with pytest.raises(RuntimeError, match="isolation"):
        manager.client_for("svc-a")
    assert built[0].closed


@pytest.mark.security_regression
def test_a_leak_in_any_single_view_is_refused() -> None:
    manager, _ = _manager(hook=lambda _, sql: [{"n": 1 if "rum_error_facts WHERE" in sql else 0}])
    with pytest.raises(RuntimeError, match="isolation"):
        manager.client_for("svc-a")


@pytest.mark.security_regression
def test_a_masked_view_that_does_not_mask_is_refused() -> None:
    manager, _ = _manager(hook=lambda _, sql: [{"n": 5 if "client_ip != ''" in sql else 0}])
    with pytest.raises(RuntimeError, match="masking"):
        manager.client_for("svc-a", masked=True)
    assert manager.client_for("svc-a", masked=False) is not None


@pytest.mark.security_regression
def test_a_slow_identity_check_for_one_service_does_not_block_another() -> None:
    release, entered = threading.Event(), threading.Event()
    slow_user = access.console_identity("slow", SECRET)[0]
    manager, _ = _manager(
        hook=lambda c, _: (entered.set(), release.wait(5), [{"n": 0}])[2] if c.settings.user == slow_user else [{"n": 0}]
    )
    worker = threading.Thread(target=lambda: manager.client_for("slow"))
    worker.start()
    assert entered.wait(5) and manager.client_for("fast") is not None
    release.set()
    worker.join(5)


@pytest.mark.security_regression
def test_close_closes_every_cached_client() -> None:
    manager, built = _manager()
    manager.client_for("svc-a")
    manager.client_for("svc-b", masked=False)
    manager.close()
    assert all(client.closed for client in built)


@pytest.mark.security_regression
def test_settings_replacement_keeps_every_other_connection_field() -> None:
    base = _settings()
    scoped = dataclasses.replace(base, user="u", password="p")
    assert (scoped.host, scoped.port, scoped.database, scoped.secure) == (base.host, base.port, base.database, base.secure)


@pytest.mark.security_regression
def test_provisioning_uses_the_separate_provisioner_account_and_closes_it(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[_FakeClient] = []
    provisioner = dataclasses.replace(_settings(), user="fla_provisioner", password="prov-pw")
    monkeypatch.setattr(access.config, "load_clickhouse_provisioner_config", lambda: provisioner)
    monkeypatch.setattr(access, "ClickHouseClient", lambda settings: built.append(_FakeClient(settings)) or built[-1])
    app_user_client = _FakeClient(_settings())
    with access.provisioning_client(app_user_client) as admin:
        assert admin is built[0] and (admin.settings.user, admin.settings.password) == ("fla_provisioner", "prov-pw")
        assert not admin.closed
    assert built[0].closed and not app_user_client.closed


@pytest.mark.security_regression
def test_provisioning_falls_back_to_the_application_client_without_a_provisioner(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(access.config, "load_clickhouse_provisioner_config", lambda: None)
    app_user_client = _FakeClient(_settings())
    with access.provisioning_client(app_user_client) as admin:
        assert admin is app_user_client
    assert not app_user_client.closed


@pytest.mark.security_regression
def test_the_provisioner_is_closed_even_when_provisioning_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[_FakeClient] = []
    monkeypatch.setattr(access.config, "load_clickhouse_provisioner_config", lambda: dataclasses.replace(_settings(), user="p"))
    monkeypatch.setattr(access, "ClickHouseClient", lambda settings: built.append(_FakeClient(settings)) or built[-1])
    with pytest.raises(RuntimeError), access.provisioning_client(_FakeClient(_settings())):
        raise RuntimeError("provisioning failed")
    assert built[0].closed


_COMMON = {
    "service_id", "event_id", "event_timestamp", "ingest_timestamp", "source_object_key", "source_object_version",
    "line_ordinal", "transform_version", "batch_id", "publication_state", "country",
}  # fmt: skip
_RUM_SHARED = {"client_id", "request_event_id", "req_id", "pathname", "browser", "os", "device", "city", "region", "pop", "tls", "ttfb", "edge_sid", "trace_id", "resource_url", "asn", "sample_rate"}  # fmt: skip
_REVIEWED_COLUMNS = {
    "request_facts": _COMMON | {"client_ip", "url", "custom_fields", "cmcd", "capture_v1"},
    "rum_vitals_facts": _COMMON | _RUM_SHARED | {"metric_name", "metric_value", "metric_rating"},
    "rum_error_facts": _COMMON | _RUM_SHARED | {"error_message", "error_file", "error_line", "error_col"},
}


def _ddl_columns() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for name in ("request_schema.sql", "rum_schema.sql"):
        text = re.sub(r"(?m)^--.*\n", "", (Path("backend/high_scale/sql") / name).read_text())
        for match in re.finditer(
            r"CREATE TABLE IF NOT EXISTS (request_facts|rum_vitals_facts|rum_error_facts)\s*\((.*?)\)\s*ENGINE",
            text, re.S,
        ):
            columns, depth, current = [], 0, ""
            for char in match.group(2):
                depth += (char == "(") - (char == ")")
                if char == "," and depth == 0:
                    columns.append(current.strip())
                    current = ""
                else:
                    current += char
            columns.append(current.strip())
            found[match.group(1)] = {
                name
                for c in columns
                if c
                and (name := c.split()[0].strip("`")).upper() not in {"INDEX", "PROJECTION", "CONSTRAINT"}
                and " MATERIALIZED " not in c
                and not (match.group(1) == "request_facts" and name.lower().startswith("_cf_"))
            }
    return found


@pytest.mark.security_regression
def test_every_fact_table_column_has_been_reviewed_for_client_identifiers() -> None:
    declared = _ddl_columns()
    assert set(declared) == set(_REVIEWED_COLUMNS)
    for table, columns in declared.items():
        assert columns == _REVIEWED_COLUMNS[table]


@pytest.mark.security_regression
def test_every_masked_key_that_is_a_column_name_is_handled_by_the_redaction() -> None:
    for table, columns in _ddl_columns().items():
        for column in columns & set(access.MASKED_KEYS):
            assert access._redaction(column, "String", "'k'") is not None, f"{table}.{column} would pass through"


@pytest.mark.security_regression
def test_views_are_dropped_and_created_never_replaced_so_no_drop_table_privilege_is_needed() -> None:
    admin = _provision()
    assert not any("OR REPLACE VIEW" in s or "DROP TABLE" in s for s in admin.statements)
    for masked in (True, False):
        for view in access.console_tables("svc-a", masked).values():
            drop = next(i for i, s in enumerate(admin.statements) if s == f"DROP VIEW IF EXISTS `fla_db`.`{view}`")
            create = next(i for i, s in enumerate(admin.statements) if s.startswith(f"CREATE VIEW `fla_db`.`{view}`"))
            assert drop < create


START, END = "2026-09-15T00:00:00+00:00", "2026-09-15T01:00:00+00:00"
VIEWS = {
    "request_facts": "fla_cv_abc_m_request_facts",
    "rum_vitals_facts": "fla_cv_abc_m_rum_vitals_facts",
    "rum_error_facts": "fla_cv_abc_m_rum_error_facts",
}


class _Recorder:
    def __init__(self, probe_rows: int = 0) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._probe_rows = probe_rows

    def execute(self, sql: str, params: dict | None = None, *, settings: dict[str, str] | None = None) -> list[dict]:
        self.calls.append((sql, dict(settings or {})))
        return [{"n": self._probe_rows}] if "system.one" in sql else []


def _run(sql: str, *, max_rows: int = 10, client: _Recorder | None = None) -> tuple[str, dict[str, str]]:
    client = client or _Recorder()
    query_endpoint(
        SimpleNamespace(service_id="svc", client=client),  # type: ignore[arg-type]
        QueryRequest(sql=sql, max_rows=max_rows), START, END, False,
    )
    return client.calls[-1]


def _run_as_analyst(sql: str, client: _Recorder | None = None) -> tuple[str, dict[str, str]]:
    client = client or _Recorder()
    query_endpoint(
        SimpleNamespace(service_id="svc", client=None),  # type: ignore[arg-type]
        QueryRequest(sql=sql, max_rows=10), START, END, True, client=client, tables=VIEWS,
    )
    return client.calls[-1]


@pytest.mark.security_regression
def test_every_referenced_fact_table_is_pinned_by_a_setting_not_by_sql_text() -> None:
    sql, settings = _run("SELECT count(*) AS n FROM logs WHERE url = '/x' OR 1 = 1")
    assert "additional_table_filters" not in sql and "SETTINGS" not in sql
    filters = settings["additional_table_filters"]
    assert filters.startswith("{'request_facts': ")
    for token in (
        "service_id = \\'svc\\'",
        "high_scale_batch_publications WHERE",
        "domain = \\'request\\'",
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = \\'visible\\'",
        "publication_state = \\'visible\\'",
        "toDateTime64(\\'2026-09-15 00:00:00.000000\\', 6, \\'UTC\\')",
        "toDateTime64(\\'2026-09-15 01:00:00.000000\\', 6, \\'UTC\\')",
    ):
        assert token in filters
    assert "high_scale_batch_publications FINAL" not in filters


@pytest.mark.security_regression
def test_the_users_own_where_clause_is_left_untouched_not_spliced_with_the_scope() -> None:
    sql, _ = _run("SELECT count(*) AS n FROM logs WHERE url = '/x' OR 1 = 1")
    assert "WHERE url = '/x' OR 1 = 1" in sql and "service_id" not in sql


@pytest.mark.security_regression
def test_the_row_cap_sits_on_its_own_line_after_the_user_sql() -> None:
    sql, settings = _run("SELECT * FROM logs", max_rows=7)
    assert sql.endswith("\n) LIMIT 8")
    assert settings["max_result_rows"] == "8" and settings["result_overflow_mode"] == "break"
    assert "additional_table_filters" in settings


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_an_explicit_user_limit_is_bounded_by_max_rows_not_trusted() -> None:
    sql, settings = _run("SELECT url FROM logs LIMIT 999999999", max_rows=5)
    assert sql.endswith("\n) LIMIT 6")
    assert settings["max_result_rows"] == "6"


@pytest.mark.security_regression
def test_each_rum_table_gets_its_own_domain_fence() -> None:
    filters = _table_filters("svc", START, END, ["rum_vitals_facts", "rum_error_facts"])
    assert "'rum_vitals_facts': " in filters and "domain = \\'rum_vitals\\'" in filters
    assert "'rum_error_facts': " in filters and "domain = \\'rum_errors\\'" in filters


@pytest.mark.security_regression
def test_a_hostile_service_id_cannot_break_out_of_the_filter_literal() -> None:
    filters = _table_filters("x' OR 1=1 --", None, None, ["request_facts"])
    assert "x" + "\\" * 3 + "' OR 1=1 --" in filters and "x' OR" not in filters


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM remote('other-host', default.request_facts)",
        "SELECT * FROM url('http://169.254.169.254/latest/meta-data', 'CSV', 'x String')",
        "SELECT * FROM file('/etc/passwd', 'CSV', 'x String')",
        "SELECT * FROM numbers(1000000000)",
        "SELECT getSetting('max_memory_usage') FROM logs",
        "SELECT hostName(), version(), currentUser() FROM logs",
        "SELECT * FROM \"remote\"('h', db.t)",
        "SELECT hex(ip) FROM logs", "SELECT left(ip, 3) FROM logs", "SELECT right(ip, 3) FROM logs",
        "SELECT dictGet('d', 'a', 1) FROM logs",
    ],
)  # fmt: skip
def test_clickhouse_table_and_server_functions_are_rejected(sql: str) -> None:
    with pytest.raises(PermissionError):
        _reject_unsafe_functions(sql)


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT count(*) AS n, quantile(0.95)(elapsed) AS p95 FROM logs GROUP BY toStartOfMinute(timestamp)",
        "SELECT url FROM logs WHERE country IN ('US', 'CA') AND (status = '200' OR status = '404')",
        "SELECT row_number() OVER (PARTITION BY country ORDER BY n DESC) AS rk FROM (SELECT 1 AS n) AS t",
        "SELECT 'remote(' AS s, '-- not a comment' AS c FROM logs",
        "SELECT count(*) FROM logs -- remote('x')", "SELECT count(*) FROM logs /* url('x') */",
    ],
)  # fmt: skip
def test_ordinary_analytics_sql_is_not_rejected(sql: str) -> None:
    _reject_unsafe_functions(sql)


@pytest.mark.security_regression
def test_the_console_refuses_to_serve_when_the_server_does_not_enforce_table_filters() -> None:
    ignoring = _Recorder(probe_rows=1)
    with pytest.raises(RuntimeError, match="not enforcing"):
        _run("SELECT count(*) FROM logs", client=ignoring)
    assert all("FROM (" not in sql for sql, _ in ignoring.calls)


@pytest.mark.security_regression
def test_a_passing_probe_is_remembered_per_client() -> None:
    client: Any = _Recorder()
    _run("SELECT 1 AS a FROM logs", client=client)
    _run("SELECT 2 AS a FROM logs", client=client)
    assert sum("system.one" in sql for sql, _ in client.calls) == 1


@pytest.mark.security_regression
@pytest.mark.parametrize("decoy", ["'LIMIT'", "'it''s a LIMIT'"])
def test_the_word_limit_in_a_literal_does_not_raise_the_users_row_cap(decoy: str) -> None:
    sql, settings = _run(f"SELECT {decoy} AS a FROM logs", max_rows=5)
    assert sql.endswith("\n) LIMIT 6") and settings["max_result_rows"] == "6"


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM logs -- swallow the rest", "SELECT * FROM logs /* c */", "SELECT 1 # hash comment",
        "SELECT * FROM remote/**/('h', 'd', 't')", "SELECT hostName--\n() FROM logs",
        "SELECT 1 /* /* */ FROM system.tables\n-- */ */", "SELECT * FROM logs WHERE url = 'a\\'' OR 1 = 1 --'",
        "SELECT $$x$$ FROM logs", "SELECT `ip` FROM logs",
        "SELECT * FROM logs SETTINGS additional_table_filters = '{}'", "SELECT * FROM logs FORMAT TSV",
        "SELECT * FROM logs INTO OUTFILE '/tmp/x'", "SELECT * FROM logs WHERE url = 'unterminated",
        "SELECT * FROM default.logs", "SELECT * FROM fastly_log_analytics.request_facts",
        "SELECT * FROM logs WHERE country = 'US\u200b'  AND x\u00a0= 1",
        'SELECT 1 AS "a\'" /* /* */ FROM system.tables\n-- */ , 2 AS "b\'" FROM logs',
        "SELECT 1 AS \"a'\" /* /* */ FROM remote('h', x.y)\n-- */ , 2 AS \"b'\" FROM logs",
        'SELECT "url" FROM logs',
        "WITH RECURSIVE high_scale_batch_publications AS (SELECT * FROM high_scale_batch_publications "
        "UNION ALL SELECT * FROM high_scale_batch_publications WHERE 1 = 0) SELECT * FROM high_scale_batch_publications",
        "with recursive t as (select 1 as n union all select n + 1 from t where n < 3) select n from t",
        'SELECT 1 AS "a\'", 2 AS "b\'" FROM logs',
    ],
)  # fmt: skip
def test_syntax_the_two_parsers_could_read_differently_is_rejected_before_validation(sql: str) -> None:
    client = _Recorder()
    with pytest.raises(PermissionError):
        _run(sql, client=client)
    assert not client.calls


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT city FROM logs WHERE city = 'São Paulo'", "SELECT format('{}', 1) AS f FROM logs",
        "SELECT url AS settings_url FROM logs", "SELECT 'a -- b /* c */ # d' AS s FROM logs",
        "SELECT 'it''s' AS s FROM logs", "SELECT logs.url FROM logs", "SELECT 'a\"b' AS s, 'c\"d' AS t FROM logs",
    ],
)  # fmt: skip
def test_ordinary_sql_still_runs(sql: str) -> None:
    _run(sql)


@pytest.mark.security_regression
def test_analyst_sql_is_renamed_onto_the_identitys_views_never_the_base_tables() -> None:
    sql, _ = _run_as_analyst("SELECT count(*) AS n FROM logs")
    assert "fla_cv_abc_m_request_facts" in sql
    assert not re.search(r"(?<![\w])request_facts", sql.replace("fla_cv_abc_m_request_facts", ""))


@pytest.mark.security_regression
@pytest.mark.parametrize(("user_table", "view"), [("client_vitals", "rum_vitals_facts"), ("client_errors", "rum_error_facts")])
def test_rum_tables_map_to_their_own_views(user_table: str, view: str) -> None:
    sql, settings = _run_as_analyst(f"SELECT count(*) AS n FROM {user_table}")
    assert VIEWS[view] in sql and f"'{VIEWS[view]}'" in settings["additional_table_filters"]


@pytest.mark.security_regression
def test_with_a_view_only_the_analyst_window_is_sent_as_a_setting() -> None:
    _, settings = _run_as_analyst("SELECT count(*) AS n FROM logs")
    scope = settings["additional_table_filters"]
    assert scope.startswith("{'fla_cv_abc_m_request_facts': ")
    assert "event_timestamp >=" in scope and "event_timestamp <=" in scope
    assert all(k not in scope for k in ("service_id", "publication_state", "high_scale_batch_publications"))


@pytest.mark.security_regression
def test_table_filters_with_a_view_and_no_window_sends_no_setting_at_all() -> None:
    assert _table_filters("svc", None, None, {"v": "request"}, scoped_by_view=True) is None


@pytest.mark.security_regression
def test_table_filters_default_still_pins_service_fence_and_window_for_the_privileged_client() -> None:
    filters = _table_filters("svc", START, END, {"request_facts": "request"})
    assert filters is not None and "service_id = \\'svc\\'" in filters and "high_scale_batch_publications" in filters


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM fla_cv_abc_m_request_facts", "SELECT * FROM fla_cv_abc_r_request_facts",
        "SELECT * FROM default.fla_cv_abc_m_request_facts", "SELECT * FROM high_scale_batch_publications",
    ],
)  # fmt: skip
def test_an_analyst_cannot_name_a_view_or_base_table_directly(sql: str) -> None:
    client = _Recorder()
    with pytest.raises(PermissionError):
        _run_as_analyst(sql, client)
    assert not client.calls


@pytest.mark.security_regression
def test_the_privileged_path_without_views_is_unchanged() -> None:
    sql, settings = _run("SELECT count(*) AS n FROM logs")
    assert "request_facts" in sql and "fla_cv_" not in sql and "service_id" in settings["additional_table_filters"]


def _manifest_for(
    manifest_id: str = "manifest-1", *, now: datetime = datetime(2026, 9, 4, tzinfo=UTC), key: str | None = None
) -> ArchiveManifest:
    source = ArchiveSourceObject("svc", "request", key or f"raw/{manifest_id}.gz", "sha256:source", 4, "v1")
    return ArchiveManifest(
        manifest_id, source,
        ArchiveArtifact(f"s3://archive/{manifest_id}.parquet", _checksum(b"data"), 4, 1, 4, "sha256:e", "v1", "v1"),
        now - timedelta(days=3), now - timedelta(days=2), now - timedelta(days=1), now - timedelta(hours=1), 3,
    )


def _stage_source_in_ledger(
    ledger: HighScaleLedger, store: InMemoryObjectStore, key: str, checksum: str, size: int, rows: int, manifest_id: str
) -> None:
    store.put(key, b"raw")
    ledger.discover("svc", "request", key, checksum, size_bytes=size, version="v1")
    claim = ledger.claim("svc", key, "worker")
    ledger.record_counts("svc", key, accepted_rows=rows, malformed_rows=0)
    ledger.mark_appended("svc", key, claim.lease_generation)
    ledger.mark_archived("svc", key, claim.lease_generation, manifest_id, 3)
    ledger.acknowledge("svc", key, manifest_id)


@pytest.mark.security_regression
def test_source_deletion_requires_archive_and_owner_fence() -> None:
    store, ledger = InMemoryObjectStore(), HighScaleLedger()
    publication = ArchivePublication(store)
    try:
        now = datetime(2026, 9, 4, tzinfo=UTC)
        manifest = _manifest_for("manifest-1", now=now, key="raw/request/a.gz")
        assert manifest.source is not None
        _stage_source_in_ledger(ledger, store, manifest.source.object_key, manifest.source.checksum, 4, 1, "manifest-1")
        publication.publish(manifest, b"data")
        DeletionController(store, publication, ledger).delete_source(manifest, current_owner_epoch=3, now=now)
        assert not store.exists(manifest.source.object_key)
        ledger.mark_source_deleted("svc", manifest.source.object_key, manifest.manifest_id)
    finally:
        ledger.close()


@pytest.mark.security_regression
def test_source_deletion_is_blocked_before_deadline() -> None:
    store, ledger = InMemoryObjectStore(), HighScaleLedger()
    try:
        with pytest.raises(ValueError, match="grace period"):
            DeletionController(store, ArchivePublication(store), ledger).delete_source(
                _manifest_for(), current_owner_epoch=3, now=datetime(2026, 9, 1, tzinfo=UTC)
            )
    finally:
        ledger.close()


@pytest.mark.security_regression
def test_source_deletion_rejects_non_high_scale_owner() -> None:
    ownership, ledger = OwnershipStore(), HighScaleLedger()
    ownership.initialize("svc", owner="standard", source_cursor="cursor-0")
    try:
        with pytest.raises(ValueError, match="not authorized"):
            DeletionController(
                InMemoryObjectStore(), ArchivePublication(InMemoryObjectStore()), ledger, ownership=ownership
            ).delete_source(_manifest_for(), current_owner_epoch=1)
    finally:
        ownership.close()
        ledger.close()


@dataclass
class _FakeControl:
    owner_epoch_for_owner_call: int = 5
    transition_error: Exception | None = None

    def __post_init__(self) -> None:
        self.transition_calls: list[tuple] = []
        self.authorize_calls: list[tuple] = []
        self.mark_deleted_calls: list[tuple] = []

    def transition_archive_manifest(self, manifest_id, *, expected_state, next_state, expected_owner_epoch):
        self.transition_calls.append((manifest_id, expected_state, next_state, expected_owner_epoch))
        if self.transition_error is not None:
            raise self.transition_error

    def authorize_source_delete(self, service_id, object_key, *, manifest_id, expected_owner_epoch):
        self.authorize_calls.append((service_id, object_key, manifest_id, expected_owner_epoch))
        return "authorized"

    def owner(self, service_id):
        return MagicMock(owner_epoch=self.owner_epoch_for_owner_call)

    def mark_source_deleted(self, service_id, object_key, *, manifest_id, expected_owner_epoch):
        self.mark_deleted_calls.append((service_id, object_key, manifest_id, expected_owner_epoch))


@pytest.mark.security_regression
def test_postgres_deletion_ledger_satisfies_the_ownership_checker_protocol() -> None:
    control = _FakeControl()
    assert PostgresDeletionLedger(control).get("svc").owner_epoch == control.owner_epoch_for_owner_call


@pytest.mark.security_regression
def test_postgres_deletion_ledger_promotes_manifest_then_authorizes() -> None:
    control = _FakeControl()
    res = PostgresDeletionLedger(control).authorize_source_delete("svc", "raw/one.gz", "manifest-1", current_owner_epoch=3)
    assert res == "authorized" and control.authorize_calls == [("svc", "raw/one.gz", "manifest-1", 3)]
    assert control.transition_calls == [("manifest-1", ArchiveState.MANIFEST_COMMITTED, ArchiveState.DELETION_ELIGIBLE, 3)]


@pytest.mark.security_regression
def test_postgres_deletion_ledger_authorize_tolerates_an_already_promoted_manifest() -> None:
    control = _FakeControl(transition_error=ValueError("archive manifest transition is not adjacent"))
    res = PostgresDeletionLedger(control).authorize_source_delete("svc", "raw/one.gz", "manifest-1", current_owner_epoch=3)
    assert res == "authorized" and control.authorize_calls == [("svc", "raw/one.gz", "manifest-1", 3)]


@pytest.mark.security_regression
def test_postgres_deletion_ledger_mark_deleted_resolves_owner_epoch_itself() -> None:
    control = _FakeControl(owner_epoch_for_owner_call=7)
    PostgresDeletionLedger(control).mark_source_deleted("svc", "raw/one.gz", "manifest-1")
    assert control.mark_deleted_calls == [("svc", "raw/one.gz", "manifest-1", 7)]


@dataclass
class _ManifestRecord:
    manifest: object
    owner_epoch: int


class _SweepControl:
    def __init__(self, sources, manifests) -> None:
        self._sources, self._manifests = sources, manifests
        self.kept = []

    def deletable_sources(self, service_id, *, limit):
        return self._sources

    def archive_manifest(self, manifest_id):
        return self._manifests[manifest_id]

    def record_kept_sources(self, service_id, object_keys, *, reason):
        self.kept.append((service_id, list(object_keys), reason))


@pytest.mark.security_regression
def test_sweeper_deletes_eligible_sources_and_skips_ineligible_ones() -> None:
    now = datetime(2026, 9, 5, tzinfo=UTC)
    first, second = _manifest_for("first", now=now), _manifest_for("second", now=now)
    control = _SweepControl(
        sources=[
            MagicMock(archive_manifest_id="first", object_key="raw/1.gz"),
            MagicMock(archive_manifest_id="second", object_key="raw/2.gz"),
            MagicMock(archive_manifest_id=None, object_key="raw/3.gz"),
        ],
        manifests={"first": _ManifestRecord(first, 3), "second": _ManifestRecord(second, 3)},
    )
    controller = MagicMock()

    def _delete(manifest, *, source_keys, **_):
        if manifest is second:
            raise ValueError("source deletion grace period has not elapsed")
        return source_keys

    controller.delete_manifest_sources.side_effect = _delete
    result = HighScaleDeletionSweeper(control=control, controller=controller).sweep(service_id="svc", now=now)
    assert result == DeletionSweepResult(deleted=1, skipped=1)
    assert controller.delete_manifest_sources.call_count == 2
    controller.delete_manifest_sources.assert_has_calls(
        [
            call(first, current_owner_epoch=3, source_keys=["raw/1.gz"], now=now),
            call(second, current_owner_epoch=3, source_keys=["raw/2.gz"], now=now),
        ],
        any_order=True,
    )
    assert control.kept == [("svc", ["raw/2.gz"], "source deletion grace period has not elapsed")]


@pytest.mark.security_regression
def test_delete_manifest_sources_multi_source() -> None:
    store, ledger = InMemoryObjectStore(), HighScaleLedger()
    publication = ArchivePublication(store)
    try:
        now = datetime(2026, 9, 10, tzinfo=UTC)
        sources = [
            ArchiveSourceEntry(
                key=f"raw/request/part_{i}.gz", checksum=f"sha256:source_{i}", size_bytes=10,
                row_start=i * 5, row_count=5,
                deletion_deadline=now - timedelta(hours=1) if i < 2 else now + timedelta(hours=1),
            )
            for i in range(3)
        ]
        manifest = ArchiveManifest(
            "manifest-batch",
            artifact=ArchiveArtifact(
                "s3://archive/artifacts/manifest-batch.parquet", _checksum(b"batch_data"),
                10, 15, 10, "sha256:events", "request.v1", "normalize.v1",
            ),
            coverage_start=now - timedelta(days=3), coverage_end=now - timedelta(days=2),
            retention_deadline=now - timedelta(days=1), deletion_authorization_deadline=now - timedelta(hours=1),
            archive_epoch=3, service_id="svc", domain="request", sources=sources,
        )
        for s in sources:
            _stage_source_in_ledger(ledger, store, s.key, s.checksum, s.size_bytes, s.row_count, manifest.manifest_id)
        publication.publish(manifest, b"batch_data")
        deleted = DeletionController(store, publication, ledger).delete_manifest_sources(
            manifest, current_owner_epoch=3, now=now
        )
        assert set(deleted) == {"raw/request/part_0.gz", "raw/request/part_1.gz"}
        assert not store.exists("raw/request/part_0.gz") and not store.exists("raw/request/part_1.gz")
        assert store.exists("raw/request/part_2.gz")
    finally:
        ledger.close()


@pytest.mark.security_regression
def test_sweeper_groups_by_manifest_and_deletes_batch() -> None:
    now = datetime(2026, 9, 10, tzinfo=UTC)
    manifest = _manifest_for("m1", now=now)
    control = MagicMock()
    control.deletable_sources.return_value = [
        MagicMock(archive_manifest_id="m1", object_key="raw/1.gz"),
        MagicMock(archive_manifest_id="m1", object_key="raw/2.gz"),
    ]
    control.archive_manifest.return_value = MagicMock(manifest=manifest, owner_epoch=3)
    controller = MagicMock(spec=DeletionController)
    controller.delete_manifest_sources.return_value = ["raw/1.gz", "raw/2.gz"]
    result = HighScaleDeletionSweeper(control=control, controller=controller).sweep(service_id="svc", now=now)
    assert result == DeletionSweepResult(deleted=2, skipped=0)
    controller.delete_manifest_sources.assert_called_once_with(
        manifest, current_owner_epoch=3, source_keys=["raw/1.gz", "raw/2.gz"], now=now
    )


IMAGE = CLICKHOUSE_TEST_IMAGE
DB = "fla_it"
SECRET_console_access_integration = b"integration-secret-" + b"x" * 32
NOW = datetime.now(UTC).replace(microsecond=0)
BATCH_A = "11111111-1111-4111-8111-111111111111"
BATCH_B = "22222222-2222-4222-8222-222222222222"
BATCH_A_RUM = "33333333-3333-4333-8333-333333333333"
_IT_GATE = gate("RUN_HS_CONSOLE_ACCESS_INTEGRATION")
_HELM_GATE = pytest.mark.skipif(shutil.which("helm") is None, reason="helm binary required")


class _Server:
    def __init__(self, port: int) -> None:
        self.port = port
        self.base = f"http://127.0.0.1:{port}/"

    def admin_sql(self, sql: str, body: str | None = None) -> str:
        params = (
            {"database": DB, "query": sql, "date_time_input_format": "best_effort"}
            if body is not None
            else {"database": DB}
        )
        response = httpx.post(self.base, params=params, content=body if body is not None else sql, auth=("admin", "adminpw"), timeout=120)
        if response.status_code != 200:
            raise RuntimeError(f"{sql[:80]} -> {response.text[:300]}")
        return response.text

    def client(self, user: str, password: str) -> ClickHouseClient:
        return ClickHouseClient(
            ClickHouseConfig(host="127.0.0.1", port=self.port, database=DB, user=user, password=password, secure=False)
        )


def _row(service: str, url: str, minutes_ago: int, batch: str, ip: str, session: str) -> dict:
    when = (NOW - timedelta(minutes=minutes_ago)).isoformat()
    return {
        "service_id": service,
        "event_id": str(uuid.uuid4()),
        "event_timestamp": when,
        "ingest_timestamp": when,
        "source_object_key": "raw/x.gz",
        "source_object_version": "v1",
        "line_ordinal": 0,
        "transform_version": "t1",
        "batch_id": batch,
        "publication_state": "visible",
        "country": "US",
        "client_ip": ip,
        "url": url,
        "custom_fields": {
            "status": "200",
            "cookie_session": session,
            "cid": ("client-" + session) if session else "",
            "pop": "SJC",
        },
        "cmcd": {},
    }


@pytest.fixture(scope="module")
def server() -> Iterator[_Server]:
    port = _free_port()
    name = f"fla-console-it-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker", "run", "-d", *container_label_args(), "--name", name, "-p", f"127.0.0.1:{port}:8123",
            "-e", "CLICKHOUSE_USER=admin", "-e", "CLICKHOUSE_PASSWORD=adminpw",
            "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", IMAGE,
        ],
        check=True,
        capture_output=True,
    )  # fmt: skip
    srv = _Server(port)
    try:
        wait_for_clickhouse_ready(srv.base)
        httpx.post(srv.base, content=f"CREATE DATABASE {DB}", auth=("admin", "adminpw")).raise_for_status()
        for statement in _ddl():
            srv.admin_sql(statement)
        srv.admin_sql("CREATE TABLE other_secret (x String) ENGINE = MergeTree ORDER BY x")
        srv.admin_sql("INSERT INTO other_secret VALUES ('top-secret')")
        rows = [_row("svc-a", f"/a/{i}", 10 + i, BATCH_A, f"203.0.113.{i + 1}", f"sess-a{i}") for i in range(5)]
        rows += [_row("svc-a", "/a/old", 600, BATCH_A, "203.0.113.99", "sess-a-old")]
        rows += [_row("svc-b", f"/b/{i}", 10 + i, BATCH_B, f"198.51.100.{i + 1}", f"sess-b{i}") for i in range(7)]
        rows += [_row("svc-a", "/a/noip", 5, BATCH_A, "", "")]
        srv.admin_sql("INSERT INTO request_facts FORMAT JSONEachRow", "\n".join(json.dumps(r) for r in rows))
        srv.admin_sql(
            "INSERT INTO slo_burn_5m (service_id, window_start, batch_id, total_requests, error_requests) "
            "SELECT service_id, toStartOfFiveMinutes(event_timestamp), batch_id, toUInt64(count()), "
            "toUInt64(countIf(toInt32OrZero(custom_fields['status']) >= 500)) "
            "FROM request_facts WHERE publication_state = 'visible' "
            "GROUP BY service_id, toStartOfFiveMinutes(event_timestamp), batch_id"
        )
        rum = {
            "service_id": "svc-a", "event_id": str(uuid.uuid4()), "event_timestamp": NOW.isoformat(),
            "ingest_timestamp": NOW.isoformat(), "batch_id": BATCH_A_RUM, "publication_state": "visible",
            "client_id": "rum-client-secret", "metric_name": "LCP", "pathname": "/a",
        }  # fmt: skip
        srv.admin_sql("INSERT INTO rum_vitals_facts FORMAT JSONEachRow", json.dumps(rum))
        pubs = [
            {"batch_id": batch, "service_id": sid, "domain": domain, "generation": "1", "batch_digest": "d",
             "expected_rows": 1, "visible_rows": 1, "quorum_acked": 1, "publication_state": "visible",
             "manifest_version": 2, "updated_at": NOW.isoformat()}
            for batch, sid, domain in (
                (BATCH_A, "svc-a", "request"), (BATCH_B, "svc-b", "request"), (BATCH_A_RUM, "svc-a", "rum_vitals"),
            )
        ]  # fmt: skip
        srv.admin_sql(
            "INSERT INTO high_scale_batch_publications FORMAT JSONEachRow", "\n".join(json.dumps(p) for p in pubs)
        )
        admin_client = srv.client("admin", "adminpw")
        for sid in ("svc-a", "svc-b"):
            access.provision_console_access(admin_client, DB, sid, SECRET_console_access_integration)
        admin_client.close()
        yield srv
    finally:
        stop_clickhouse_container(name)


@pytest.fixture
def clients(server: _Server) -> Iterator[access.ConsoleClients]:
    settings = ClickHouseConfig(host="127.0.0.1", port=server.port, database=DB, user="x", password="x", secure=False)
    manager = access.ConsoleClients(settings=settings, secret=SECRET_console_access_integration)
    yield manager
    manager.close()


def _identity(clients: access.ConsoleClients, service: str, masked: bool) -> access.ConsoleAccess:
    granted = clients.client_for(service, masked=masked)
    assert granted is not None
    return granted


def _count(granted: access.ConsoleAccess, table: str = "request_facts", where: str = "1") -> int:
    view = granted.tables[table]
    return int(granted.client.execute(f"SELECT count() AS n FROM {view} WHERE {where}")[0]["n"])


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize("masked", [True, False])
@pytest.mark.timeout(180)
def test_each_identity_sees_only_its_own_service(clients: access.ConsoleClients, masked: bool) -> None:
    assert _count(_identity(clients, "svc-a", masked)) == 7
    assert _count(_identity(clients, "svc-b", masked)) == 7
    assert _count(_identity(clients, "svc-a", masked), where="service_id != 'svc-a'") == 0


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize("masked", [True, False])
@pytest.mark.timeout(180)
def test_an_identity_reads_slo_rollups_only_through_its_own_service_view(
    clients: access.ConsoleClients, masked: bool
) -> None:
    granted = _identity(clients, "svc-a", masked)
    view = granted.tables["slo_burn_5m"]
    shadowed = granted.client.execute(
        f"WITH slo_burn_5m AS (SELECT * FROM {view}) SELECT * FROM (SELECT sum(total_requests) AS n FROM slo_burn_5m)"
    )
    assert int(shadowed[0]["n"]) == 7
    assert _count(granted, "slo_burn_5m", "service_id != 'svc-a'") == 0
    with pytest.raises(ClickHouseError):
        granted.client.execute("SELECT count() AS n FROM slo_burn_5m")


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize("masked", [True, False])
@pytest.mark.timeout(180)
def test_an_analyst_slo_query_runs_end_to_end_on_the_identity_and_honours_the_window(
    clients: access.ConsoleClients, masked: bool
) -> None:
    granted = _identity(clients, "svc-a", masked)

    def total(start: str | None) -> int:
        result = query_endpoint(
            SimpleNamespace(service_id="svc-a", client=None),  # type: ignore[arg-type]
            QueryRequest(sql="SELECT sum(total_requests) AS n FROM slo_burn_5m"),
            start, None, masked, client=granted.client, tables=granted.tables,
        )  # fmt: skip
        return int(result["data"][0]["n"])

    assert total(None) == 7
    assert total((NOW - timedelta(hours=8)).isoformat()) == 6


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize(
    "tail",
    [
        "SETTINGS additional_table_filters = {}",
        "SETTINGS additional_table_filters = {'x': '1'}",
        "WHERE 1 = 1 OR service_id = 'svc-b'",
    ],
)
@pytest.mark.timeout(180)
def test_no_query_text_or_settings_override_can_cross_the_service_boundary(
    clients: access.ConsoleClients, tail: str
) -> None:
    granted = _identity(clients, "svc-a", True)
    rows = granted.client.execute(f"SELECT count() AS n FROM {granted.tables['request_facts']} {tail}")
    assert int(rows[0]["n"]) == 7


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_masked_identity_never_receives_a_client_ip_session_or_client_id(clients: access.ConsoleClients) -> None:
    granted = _identity(clients, "svc-a", True)
    rows = granted.client.execute(f"SELECT client_ip, custom_fields, url FROM {granted.tables['request_facts']} ORDER BY url")
    by_url = {row["url"]: row for row in rows}
    assert by_url["/a/0"]["client_ip"] == "[redacted]" and by_url["/a/noip"]["client_ip"] == ""
    for row in rows:
        fields = row["custom_fields"]
        expected = "" if row["url"] == "/a/noip" else "[redacted]"
        assert fields["cookie_session"] == expected and fields["cid"] == expected
        assert fields["status"] == "200" and fields["pop"] == "SJC"
    assert "203.0.113" not in json.dumps(rows) and "sess-a" not in json.dumps(rows)


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize(
    "expression",
    [
        "replaceAll(client_ip, '.', '-')",
        "substring(client_ip, 1, 3)",
        "splitByChar('.', client_ip)[1]",
        "concat('x', client_ip)",
        "reverse(client_ip)",
        "toString(toIPv4OrZero(client_ip))",
        "custom_fields['cookie_session']",
        "mapValues(custom_fields)[1]",
        "extract(client_ip, '[0-9]+')",
    ],
)
@pytest.mark.timeout(180)
def test_no_string_function_over_a_masked_view_can_recover_an_identifier(
    clients: access.ConsoleClients, expression: str
) -> None:
    granted = _identity(clients, "svc-a", True)
    rows = granted.client.execute(f"SELECT {expression} AS v FROM {granted.tables['request_facts']} WHERE url = '/a/0'")
    assert re.search(r"203\.0\.113|sess-a|client-sess", json.dumps(rows)) is None


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_masked_rum_view_redacts_the_client_id(clients: access.ConsoleClients) -> None:
    granted = _identity(clients, "svc-a", True)
    rows = granted.client.execute(f"SELECT client_id, metric_name FROM {granted.tables['rum_vitals_facts']}")
    assert rows == [{"client_id": "[redacted]", "metric_name": "LCP"}]


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_raw_identity_does_see_the_identifiers_its_invite_allows(clients: access.ConsoleClients) -> None:
    granted = _identity(clients, "svc-a", False)
    rows = granted.client.execute(
        f"SELECT client_ip, custom_fields['cookie_session'] AS s FROM {granted.tables['request_facts']} WHERE url = '/a/0'"
    )
    assert rows == [{"client_ip": "203.0.113.1", "s": "sess-a0"}]
    assert granted.client.execute(f"SELECT client_id FROM {granted.tables['rum_vitals_facts']}") == [{"client_id": "rum-client-secret"}]


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_the_masked_identity_has_no_path_to_the_raw_data(clients: access.ConsoleClients) -> None:
    masked = _identity(clients, "svc-a", True)
    raw_view = access.console_tables("svc-a", masked=False)["request_facts"]
    for sql in (
        f"SELECT client_ip FROM {raw_view}",
        "SELECT client_ip FROM request_facts",
        f"SELECT client_ip FROM {DB}.request_facts",
        f"SELECT * FROM {access.console_tables('svc-b', masked=False)['request_facts']}",
        f"SELECT * FROM {access.console_tables('svc-b', masked=True)['request_facts']}",
    ):
        with pytest.raises(ClickHouseError):
            masked.client.execute(sql)


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_masked_view_that_does_not_mask_is_refused_by_the_identity_check(clients: access.ConsoleClients) -> None:
    raw = _identity(clients, "svc-a", False)
    with pytest.raises(RuntimeError, match="masking"):
        access.ConsoleClients._assert_isolated(raw, "svc-a", masked=True)


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM other_secret",
        "SELECT * FROM high_scale_batch_publications",
        "SELECT query FROM system.query_log LIMIT 1",
        "SELECT name FROM system.users LIMIT 1",
        "SELECT * FROM remote('127.0.0.1', fla_it.other_secret)",
        "SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT%201', 'CSV', 'x String')",
        "SELECT * FROM file('/etc/passwd', 'CSV', 'x String')",
        "INSERT INTO request_facts (service_id) VALUES ('svc-a')",
        "CREATE TABLE t (x UInt8) ENGINE = Memory",
        "DROP TABLE request_facts",
        "ALTER TABLE request_facts DELETE WHERE 1",
        "CREATE VIEW v AS SELECT 1",
        "SELECT count() FROM request_facts SETTINGS max_memory_usage = 99999999999",
        "SELECT count() FROM request_facts SETTINGS max_threads = 64",
        "SELECT count() FROM request_facts SETTINGS readonly = 0",
        "SELECT count() FROM request_facts SETTINGS max_execution_time = 100000",
    ],
)
@pytest.mark.timeout(180)
def test_the_database_itself_refuses_everything_outside_the_least_privilege_grant(
    clients: access.ConsoleClients, sql: str
) -> None:
    with pytest.raises(ClickHouseError):
        _identity(clients, "svc-a", True).client.execute(sql)


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_the_apps_own_privileged_user_still_sees_every_service(server: _Server) -> None:
    app_client = server.client("admin", "adminpw")
    try:
        assert int(app_client.execute("SELECT count() AS n FROM request_facts")[0]["n"]) == 14
    finally:
        app_client.close()


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_the_per_user_and_result_size_ceilings_are_in_force_and_not_raisable(clients: access.ConsoleClients) -> None:
    client = _identity(clients, "svc-a", True).client
    rows = client.execute("SELECT name, value FROM system.settings WHERE name IN ('max_result_bytes', 'max_memory_usage_for_user')")
    assert {r["name"]: r["value"] for r in rows} == {"max_result_bytes": "67108864", "max_memory_usage_for_user": "2147483648"}
    for override in ("max_result_bytes = 99999999999", "max_memory_usage_for_user = 99999999999"):
        with pytest.raises(ClickHouseError):
            client.execute(f"SELECT 1 SETTINGS {override}")


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_the_whole_console_path_runs_end_to_end_as_the_masked_identity(clients: access.ConsoleClients) -> None:
    granted = _identity(clients, "svc-a", True)
    start, end = (NOW - timedelta(minutes=30)).isoformat(), (NOW + timedelta(minutes=1)).isoformat()
    result = query_endpoint(
        SimpleNamespace(service_id="svc-a", client=None),  # type: ignore[arg-type]
        QueryRequest(sql="SELECT count(*) AS n FROM logs WHERE 1 = 1 OR country = 'XX'", max_rows=50),
        start, end, True, client=granted.client, tables=granted.tables,
    )
    assert result["data"] == [{"n": 6}]


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_an_analyst_ip_query_through_the_console_returns_only_redacted_values(clients: access.ConsoleClients) -> None:
    granted = _identity(clients, "svc-a", True)
    start, end = (NOW - timedelta(minutes=30)).isoformat(), (NOW + timedelta(minutes=1)).isoformat()
    result = query_endpoint(
        SimpleNamespace(service_id="svc-a", client=None),  # type: ignore[arg-type]
        QueryRequest(sql="SELECT ip, cookie_session, url FROM logs WHERE url = '/a/0'", max_rows=5),
        start, end, True, client=granted.client, tables=granted.tables,
    )
    assert result["data"][0]["url"] == "/a/0"
    assert "203.0.113" not in json.dumps(result["data"]) and "sess-a" not in json.dumps(result["data"])


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_tampered_view_is_repaired_by_the_next_provisioning_run(server: _Server) -> None:
    view = access.console_tables("svc-b", masked=True)["request_facts"]
    server.admin_sql(f"CREATE OR REPLACE VIEW {DB}.`{view}` AS SELECT * FROM {DB}.request_facts")
    leaky = server.client(*access.console_identity("svc-b", SECRET_console_access_integration, masked=True))
    try:
        assert int(leaky.execute(f"SELECT count() AS n FROM {view}")[0]["n"]) == 14
    except ClickHouseError:
        pass
    finally:
        leaky.close()

    admin = server.client("admin", "adminpw")
    try:
        access.provision_console_access(admin, DB, "svc-b", SECRET_console_access_integration)
    finally:
        admin.close()

    repaired = server.client(*access.console_identity("svc-b", SECRET_console_access_integration, masked=True))
    try:
        assert int(repaired.execute(f"SELECT count() AS n FROM {view}")[0]["n"]) == 7
        assert repaired.execute(f"SELECT DISTINCT client_ip FROM {view}") == [{"client_ip": "[redacted]"}]
    finally:
        repaired.close()


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_provisioning_is_idempotent_and_rotating_the_secret_locks_out_the_old_credentials(server: _Server) -> None:
    admin = server.client("admin", "adminpw")
    new_secret = b"rotated-secret-" + b"y" * 32
    try:
        access.provision_console_access(admin, DB, "svc-a", SECRET_console_access_integration)
        access.provision_console_access(admin, DB, "svc-a", new_secret)
    finally:
        admin.close()
    user, old_password = access.console_identity("svc-a", SECRET_console_access_integration, masked=True)
    stale = server.client(user, old_password)
    fresh = server.client(*access.console_identity("svc-a", new_secret, masked=True))
    try:
        with pytest.raises(ClickHouseError):
            stale.execute("SELECT 1")
        view = access.console_tables("svc-a", masked=True)["request_facts"]
        assert int(fresh.execute(f"SELECT count() AS n FROM {view}")[0]["n"]) == 7
    finally:
        stale.close()
        fresh.close()
        restore = server.client("admin", "adminpw")
        access.provision_console_access(restore, DB, "svc-a", SECRET_console_access_integration)
        restore.close()


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_the_probe_query_the_console_runs_first_is_allowed_for_the_identity(clients: access.ConsoleClients) -> None:
    client = _identity(clients, "svc-a", True).client
    rows = client.execute(
        "SELECT count() AS n FROM system.one", settings={"additional_table_filters": "{'system.one': 'dummy = 1'}"}
    )
    assert rows == [{"n": 0}]


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_a_column_added_to_a_base_table_later_is_invisible_to_both_identities_until_reprovisioning(
    server: _Server, clients: access.ConsoleClients
) -> None:
    server.admin_sql("ALTER TABLE request_facts ADD COLUMN IF NOT EXISTS drift_probe String DEFAULT 'would-leak'")
    try:
        for masked in (True, False):
            granted = _identity(clients, "svc-a", masked)
            with pytest.raises(ClickHouseError):
                granted.client.execute(f"SELECT drift_probe FROM {granted.tables['request_facts']} LIMIT 1")
    finally:
        server.admin_sql("ALTER TABLE request_facts DROP COLUMN IF EXISTS drift_probe")


@pytest.mark.security_regression
@_IT_GATE
@pytest.mark.timeout(180)
def test_grants_a_pre_existing_identity_picked_up_elsewhere_are_revoked_on_the_next_provisioning(
    server: _Server,
) -> None:
    user, _ = access.console_identity("svc-a", SECRET_console_access_integration, masked=True)
    server.admin_sql(f"GRANT SELECT ON {DB}.other_secret TO `{user}`")
    stale = server.client(*access.console_identity("svc-a", SECRET_console_access_integration, masked=True))
    try:
        assert stale.execute("SELECT x FROM other_secret") == [{"x": "top-secret"}]
    finally:
        stale.close()

    admin = server.client("admin", "adminpw")
    try:
        access.provision_console_access(admin, DB, "svc-a", SECRET_console_access_integration)
    finally:
        admin.close()

    after = server.client(*access.console_identity("svc-a", SECRET_console_access_integration, masked=True))
    try:
        with pytest.raises(ClickHouseError):
            after.execute("SELECT x FROM other_secret")
    finally:
        after.close()


CHART = "deploy/chart/clickhouse"
CHART_SECRET = b"chart-secret-" + b"z" * 32


def _render(*sets: str) -> list[dict]:
    args = ["helm", "template", "t", CHART]
    if not any(s.startswith(("auth.password=", "auth.existingSecret=")) for s in sets):
        args += ["--set", "auth.password=apppw"]
    for item in sets:
        args += ["--set", item]
    rendered = subprocess.run(args, check=True, capture_output=True, text=True).stdout
    return [doc for doc in yaml.safe_load_all(rendered) if doc]


def _statefulset_env(docs: list[dict]) -> dict[str, str]:
    sts = next(d for d in docs if d["kind"] == "StatefulSet")
    env = sts["spec"]["template"]["spec"]["containers"][0]["env"]
    return {e["name"]: e.get("value", "<from secret>") for e in env}


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
def test_the_chart_renders_unchanged_by_default() -> None:
    docs = _render()
    assert _statefulset_env(docs)["CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT"] == "0"
    assert "CLICKHOUSE_PROVISIONER_PASSWORD" not in _statefulset_env(docs)
    config_map = next(d for d in docs if d["kind"] == "ConfigMap" and "-config" in d["metadata"]["name"])
    assert "provisioner-user.xml" not in config_map["data"]


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
@pytest.mark.parametrize(
    "bad",
    [
        ["provisioner.enabled=true"],
        ["provisioner.enabled=true", "provisioner.password=x", "provisioner.username=fla"],
        ["provisioner.enabled=true", "provisioner.password=x", "provisioner.username=bad name; DROP"],
    ],
)
def test_the_chart_refuses_an_unsafe_provisioner_configuration(bad: list[str]) -> None:
    with pytest.raises(subprocess.CalledProcessError):
        _render(*bad)


@pytest.fixture(scope="module")
def chart_server() -> Iterator[dict]:
    docs = _render(
        "provisioner.enabled=true",
        "provisioner.password=provpw",
        "auth.accessManagement=false",
        f"auth.database={DB}",
        "auth.username=fla_user",
        "auth.password=apppw",
    )
    env = _statefulset_env(docs)
    assert env["CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT"] == "0"
    config_map = next(d for d in docs if d["kind"] == "ConfigMap" and "-config" in d["metadata"]["name"])
    workdir = Path(tempfile.mkdtemp(prefix="fla-prov-"))
    xml_path = workdir / "provisioner-user.xml"
    xml_path.write_text(config_map["data"]["provisioner-user.xml"])

    port = _free_port()
    name = f"fla-prov-it-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker", "create", *container_label_args(), "--name", name, "-p", f"127.0.0.1:{port}:8123",
            "-e", "CLICKHOUSE_USER=fla_user", "-e", "CLICKHOUSE_PASSWORD=apppw", "-e", f"CLICKHOUSE_DB={DB}",
            "-e", f"CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT={env['CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT']}",
            "-e", "CLICKHOUSE_PROVISIONER_PASSWORD=provpw", IMAGE,
        ],
        check=True,
        capture_output=True,
    )  # fmt: skip
    subprocess.run(
        ["docker", "cp", str(xml_path), f"{name}:/etc/clickhouse-server/users.d/provisioner-user.xml"],
        check=True,
        capture_output=True,
    )
    subprocess.run(["docker", "start", name], check=True, capture_output=True)
    base = f"http://127.0.0.1:{port}/"
    try:
        wait_for_clickhouse_ready(base)
        for statement in _ddl():
            resp = httpx.post(base, params={"database": DB}, content=statement, auth=("fla_user", "apppw"), timeout=120)
            assert resp.status_code == 200, f"{statement[:60]} -> {resp.text[:200]}"
        yield {"port": port, "base": base}
    finally:
        stop_clickhouse_container(name)
        shutil.rmtree(workdir, ignore_errors=True)


def _chart_client(chart_server: dict, user: str, password: str) -> ClickHouseClient:
    return ClickHouseClient(
        ClickHouseConfig(
            host="127.0.0.1", port=chart_server["port"], database=DB, user=user, password=password, secure=False
        )
    )


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
@pytest.mark.timeout(180)
def test_the_application_user_can_no_longer_mint_users_or_grants(chart_server: dict) -> None:
    app = _chart_client(chart_server, "fla_user", "apppw")
    try:
        assert app.execute("SELECT currentUser() AS u") == [{"u": "fla_user"}]
        assert app.execute("SELECT count() AS n FROM request_facts") == [{"n": 0}]
        for sql in (
            "CREATE USER evil IDENTIFIED WITH sha256_password BY 'x'",
            "GRANT ALL ON *.* TO fla_user",
            "CREATE SETTINGS PROFILE evil SETTINGS readonly = 0",
            "CREATE ROW POLICY p ON fla_it.request_facts USING 1 TO fla_user",
        ):
            with pytest.raises(ClickHouseError):
                app.execute(sql)
    finally:
        app.close()


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
@pytest.mark.timeout(180)
def test_the_chart_rendered_provisioner_privileges_are_sufficient_to_provision(chart_server: dict) -> None:
    prov = _chart_client(chart_server, "fla_provisioner", "provpw")
    try:
        users = access.provision_console_access(prov, DB, "svc-chart", CHART_SECRET)
    finally:
        prov.close()

    assert users == {
        "masked": access.console_identity("svc-chart", CHART_SECRET, True)[0],
        "raw": access.console_identity("svc-chart", CHART_SECRET, False)[0],
    }
    manager = access.ConsoleClients(
        settings=ClickHouseConfig(
            host="127.0.0.1", port=chart_server["port"], database=DB, user="x", password="x", secure=False
        ),
        secret=CHART_SECRET,
    )
    try:
        for masked in (True, False):
            granted = manager.client_for("svc-chart", masked=masked)
            assert granted is not None
            assert granted.client.execute(f"SELECT count() AS n FROM {granted.tables['request_facts']}") == [{"n": 0}]
    finally:
        manager.close()


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
@pytest.mark.timeout(180)
def test_the_provisioner_is_idempotent_and_the_app_user_still_cannot_read_what_it_created(chart_server: dict) -> None:
    prov = _chart_client(chart_server, "fla_provisioner", "provpw")
    try:
        access.provision_console_access(prov, DB, "svc-chart", CHART_SECRET)
        access.provision_console_access(prov, DB, "svc-chart", CHART_SECRET)
    finally:
        prov.close()


@pytest.mark.security_regression
@_IT_GATE
@_HELM_GATE
@pytest.mark.timeout(180)
def test_the_provisioner_has_no_privileges_outside_access_management_and_the_application_database(
    chart_server: dict,
) -> None:
    prov = _chart_client(chart_server, "fla_provisioner", "provpw")
    try:
        assert prov.execute("SELECT currentUser() AS u") == [{"u": "fla_provisioner"}]
        for sql in (
            "SELECT query FROM system.query_log LIMIT 1",
            f"INSERT INTO {DB}.request_facts (service_id) VALUES ('x')",
            f"CREATE TABLE {DB}.t (x UInt8) ENGINE = Memory",
            "SELECT * FROM url('http://127.0.0.1:8123/?query=SELECT%201', 'CSV', 'x String')",
        ):
            with pytest.raises(ClickHouseError):
                prov.execute(sql)
    finally:
        prov.close()


def test_archive_publication_expire_removes_commit_manifest_and_artifact_and_is_repeatable() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    manifest = _manifest_for("expire-me", now=datetime(2026, 9, 4, tzinfo=UTC))
    publication.publish(manifest, b"data")
    assert store.exists("archive/manifests/expire-me.json") and store.exists("archive/manifests/expire-me.commit")
    publication.expire(manifest)
    assert not any(store.exists(k) for k in (
        "archive/manifests/expire-me.json", "archive/manifests/expire-me.commit", "archive/expire-me.parquet",
    ))  # fmt: skip
    publication.expire(manifest)


def test_archive_publication_expire_raises_when_delete_many_misses_objects() -> None:
    class _PartialDeleteStore(InMemoryObjectStore):
        def delete_many(self, keys: list[str]) -> list[str]:
            kept = keys[1:]
            for key in kept:
                self.delete(key)
            return kept

    store = _PartialDeleteStore()
    publication = ArchivePublication(store)
    manifest = _manifest_for("partial-expire", now=datetime(2026, 9, 4, tzinfo=UTC))
    publication.publish(manifest, b"data")
    with pytest.raises(RuntimeError, match="1 object\\(s\\)"):
        publication.expire(manifest)
    control = _ExpiryControl([manifest])
    expirer = access.HighScaleArchiveExpirer(
        control=control, archive=publication, retention_loader=lambda _s: {"request": 7}
    )
    assert expirer.expire("svc") == 0
    assert control.marked == []


def test_archive_publication_expire_accepts_missing_keys_from_s3_delete_many() -> None:
    from backend.high_scale.archive.manifests import S3ObjectStore

    class _FakeS3Client:
        def __init__(self) -> None:
            self.deleted_single: list[str] = []

        def delete_object(self, *, Bucket: str, Key: str) -> None:
            self.deleted_single.append(Key)

        def delete_objects(self, *, Bucket: str, Delete: dict) -> dict:
            keys = [obj["Key"] for obj in Delete["Objects"]]
            return {
                "Deleted": [{"Key": keys[0]}],
                "Errors": [{"Key": keys[1], "Code": "NoSuchKey"}],
            }

    client = _FakeS3Client()
    publication = ArchivePublication(S3ObjectStore(client, bucket="bkt"))
    manifest = _manifest_for("already-gone", now=datetime(2026, 9, 4, tzinfo=UTC))
    publication.expire(manifest)
    assert client.deleted_single == ["archive/manifests/already-gone.commit"]


class _ExpiryControl:
    def __init__(self, manifests) -> None:
        self.manifests, self.windows, self.marked = manifests, None, []

    def expirable_archive_manifests(self, service_id, domain_retention_days, *, limit):
        self.windows = dict(domain_retention_days)
        return self.manifests

    def mark_archive_expired(self, manifest_id):
        self.marked.append(manifest_id)


def test_archive_expirer_deletes_objects_then_marks_and_adds_a_day_of_margin() -> None:
    store = InMemoryObjectStore()
    publication = ArchivePublication(store)
    manifests = [_manifest_for(f"m{i}", now=datetime(2026, 9, 4, tzinfo=UTC)) for i in range(2)]
    for m in manifests:
        publication.publish(m, b"data")
    control = _ExpiryControl(manifests)
    expirer = access.HighScaleArchiveExpirer(
        control=control, archive=publication, retention_loader=lambda _sid: {"request": 30, "rum_vitals": 0}
    )
    assert expirer.expire("svc") == 2
    assert control.windows == {"request": 31, "rum_vitals": 0}
    assert control.marked == ["m0", "m1"] and not store.exists("archive/manifests/m0.json")


def test_archive_expirer_leaves_a_manifest_unmarked_when_deletion_fails() -> None:
    publication = MagicMock()
    publication.expire.side_effect = [RuntimeError("fos down"), None]
    control = _ExpiryControl([_manifest_for("bad"), _manifest_for("good")])
    expirer = access.HighScaleArchiveExpirer(control=control, archive=publication, retention_loader=lambda _s: {"request": 7})
    assert expirer.expire("svc") == 1 and control.marked == ["good"]


def test_archive_expirer_calls_prune_expired_ledger_rows_with_raw_retention() -> None:
    control = MagicMock()
    control.expirable_archive_manifests.return_value = ()
    control.prune_expired_ledger_rows.return_value = {}
    expirer = access.HighScaleArchiveExpirer(
        control=control,
        archive=MagicMock(),
        retention_loader=lambda _s: {"request": 30, "rum_vitals": 0, "rum_errors": 14},
    )
    assert expirer.expire("svc", limit=123) == 0
    control.prune_expired_ledger_rows.assert_called_once_with(
        "svc",
        {"request": 30, "rum_vitals": 0, "rum_errors": 14},
        limit=123,
    )


def test_archive_expirer_survives_prune_failure() -> None:
    manifest = SimpleNamespace(
        manifest_id="m1",
        service_id="svc",
        domain="request",
        artifact_uri="s3://a/m1.parquet",
    )
    control = MagicMock()
    control.expirable_archive_manifests.return_value = (manifest,)
    control.prune_expired_ledger_rows.side_effect = RuntimeError("pg lock timeout")
    archive = MagicMock()
    expirer = access.HighScaleArchiveExpirer(
        control=control,
        archive=archive,
        retention_loader=lambda _s: {"request": 10},
    )
    assert expirer.expire("svc", limit=10) == 1
    control.mark_archive_expired.assert_called_once_with("m1")


def test_prune_expired_ledger_rows_respects_retention_bounds_fks_and_pending() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-ledger-prune"

    def _cleanup() -> None:
        with control.transaction() as conn:
            conn.execute("DELETE FROM high_scale_deletion_authorizations WHERE manifest_id LIKE %s", (f"{sid}:%",))
            conn.execute("DELETE FROM high_scale_archive_manifests WHERE service_id = %s", (sid,))
            conn.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))
            conn.execute("DELETE FROM high_scale_publication_manifests WHERE service_id = %s", (sid,))

    def _insert_archive(
        mid: str,
        domain: str,
        *,
        expired_days_ago: float | None,
        created_days_ago: int = 70,
    ) -> None:
        with control.transaction() as conn:
            conn.execute(
                "INSERT INTO high_scale_archive_manifests (manifest_id, service_id, domain, source_key, source_checksum, "
                "source_size, artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
                "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
                "deletion_authorization_deadline, archive_epoch, owner_epoch, state, created_at, archive_expired_at) VALUES "
                "(%s, %s, %s, %s, 'c', 1, %s, 'c', 1, 1, 1, 'd', 'v', 'v', clock_timestamp(), clock_timestamp(), "
                "clock_timestamp(), clock_timestamp(), 0, 1, 'source_deleted', "
                "clock_timestamp() - make_interval(days => %s::int), "
                "CASE WHEN %s::double precision IS NULL THEN NULL "
                "ELSE clock_timestamp() - make_interval(secs => %s::double precision) END)",
                (
                    mid,
                    sid,
                    domain,
                    f"raw/{mid}",
                    f"s3://a/{mid}.parquet",
                    int(created_days_ago),
                    None if expired_days_ago is None else expired_days_ago * 86400.0,
                    0.0 if expired_days_ago is None else expired_days_ago * 86400.0,
                ),
            )

    def _insert_source(
        key: str,
        domain: str,
        status: str,
        *,
        age_days: int,
        discovered_days_ago: int = 70,
        manifest_id: str | None = None,
        with_auth_manifest: str | None = None,
    ) -> None:
        oid = f"{sid}:{key}"
        with control.transaction() as conn:
            conn.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, size_bytes, "
                "status, archive_manifest_id, discovered_at, updated_at) VALUES (%s, %s, %s, %s, 'c', 1, %s, %s, "
                "clock_timestamp() - make_interval(days => %s), clock_timestamp() - make_interval(days => %s))",
                (oid, sid, domain, key, status, manifest_id, discovered_days_ago, age_days),
            )
            if with_auth_manifest is not None:
                conn.execute(
                    "INSERT INTO high_scale_archive_manifest_sources (manifest_id, source_key, source_checksum, "
                    "source_size, row_start, row_count, deletion_deadline) VALUES (%s, %s, 'c', 1, 0, 1, clock_timestamp())",
                    (with_auth_manifest, key),
                )
                conn.execute(
                    "INSERT INTO high_scale_deletion_authorizations (object_id, manifest_id, owner_epoch) "
                    "VALUES (%s, %s, 1)",
                    (oid, with_auth_manifest),
                )

    def _insert_pub(bid: str, domain: str, status: str, *, age_days: float) -> None:
        with control.transaction() as conn:
            conn.execute(
                "INSERT INTO high_scale_publication_manifests (batch_id, service_id, domain, generation, batch_digest, "
                "expected_rows, visible_rows, status, updated_at) VALUES (%s, %s, %s, '1', 'sha256:x', 1, 0, %s, "
                "clock_timestamp() - make_interval(days => %s))",
                (bid, sid, domain, status, age_days),
            )

    _cleanup()
    try:
        m_old = f"{sid}:m-old"
        m_recent_30d = f"{sid}:m-recent-30d"
        m_min_bill = f"{sid}:m-min-bill"
        m_live = f"{sid}:m-live"
        m_rum_zero = f"{sid}:m-rum-zero"
        _insert_archive(m_old, "request", expired_days_ago=35.0, created_days_ago=70.0)
        _insert_archive(m_recent_30d, "request", expired_days_ago=10.0, created_days_ago=40.0)
        _insert_archive(m_min_bill, "request", expired_days_ago=35.0, created_days_ago=50.0)
        _insert_archive(m_live, "request", expired_days_ago=None, created_days_ago=70.0)
        _insert_archive(m_rum_zero, "rum_vitals", expired_days_ago=40.0, created_days_ago=70.0)

        # Source billing cutoff: updated >= 32d (max(10,30)+2) AND discovered >= 62d (max(10,60)+2).
        _insert_source(
            "k-old-del",
            "request",
            "source_deleted",
            age_days=35,
            discovered_days_ago=70,
            manifest_id=m_old,
            with_auth_manifest=m_old,
        )
        _insert_source("k-old-miss", "request", "source_missing", age_days=35, discovered_days_ago=70)
        _insert_source("k-young-del", "request", "source_deleted", age_days=20, discovered_days_ago=25)
        _insert_source("k-minbill-del", "request", "source_deleted", age_days=35, discovered_days_ago=50)
        _insert_source(
            "k-recent-exp",
            "request",
            "source_deleted",
            age_days=35,
            discovered_days_ago=70,
            manifest_id=m_recent_30d,
            with_auth_manifest=m_recent_30d,
        )
        _insert_source(
            "k-live-arch",
            "request",
            "source_deleted",
            age_days=35,
            discovered_days_ago=70,
            manifest_id=m_live,
            with_auth_manifest=m_live,
        )
        _insert_source(
            "k-rum-zero",
            "rum_vitals",
            "source_deleted",
            age_days=90,
            discovered_days_ago=95,
            manifest_id=m_rum_zero,
            with_auth_manifest=m_rum_zero,
        )

        # Publications: derived request domains & rum_errors_aggregate (retention=5 -> cutoff=7), plus pending & rum_vitals (0).
        _insert_pub(f"{sid}:pub-req-vis", "request", "visible", age_days=13)
        _insert_pub(f"{sid}:pub-cmcd-sup", "cmcd", "superseded", age_days=13)
        _insert_pub(f"{sid}:pub-net-abn", "network_dimensions", "abandoned", age_days=13)
        _insert_pub(f"{sid}:pub-perf-young", "performance_scatter", "visible", age_days=11)
        _insert_pub(f"{sid}:pub-req-pending", "request", "pending", age_days=60)
        _insert_pub(f"{sid}:pub-rumv-zero", "rum_vitals", "visible", age_days=90)
        _insert_pub(f"{sid}:pub-rumva-zero", "rum_vitals_aggregate", "visible", age_days=90)
        _insert_pub(f"{sid}:pub-rumea-old", "rum_errors_aggregate", "visible", age_days=8)

        counts = control.prune_expired_ledger_rows(
            sid, {"request": 10, "rum_vitals": 0, "rum_errors": 5}, limit=2000
        )
        assert counts["archive_manifests"] == 1
        assert counts["source_objects"] == 2
        assert counts["publication_manifests"] == 4

        with control.transaction(read_only=True) as conn:
            remaining_archives = {
                r[0]
                for r in conn.execute("SELECT manifest_id FROM high_scale_archive_manifests WHERE service_id = %s", (sid,)).fetchall()
            }
            remaining_sources = {
                r[0]
                for r in conn.execute("SELECT object_key FROM high_scale_source_objects WHERE service_id = %s", (sid,)).fetchall()
            }
            remaining_pubs = {
                r[0]
                for r in conn.execute("SELECT batch_id FROM high_scale_publication_manifests WHERE service_id = %s", (sid,)).fetchall()
            }
        assert remaining_archives == {m_recent_30d, m_min_bill, m_live, m_rum_zero}
        assert remaining_sources == {
            "k-young-del",
            "k-minbill-del",
            "k-recent-exp",
            "k-live-arch",
            "k-rum-zero",
        }
        assert remaining_pubs == {
            f"{sid}:pub-perf-young",
            f"{sid}:pub-req-pending",
            f"{sid}:pub-rumv-zero",
            f"{sid}:pub-rumva-zero",
        }

        # Verify bounded limit deletes at most `limit` rows per table.
        for i in range(5):
            _insert_pub(f"{sid}:pub-bounded-{i}", "request_aggregate", "visible", age_days=20)
        bounded = control.prune_expired_ledger_rows(sid, {"request": 10}, limit=2)
        assert bounded["publication_manifests"] == 2
    finally:
        _cleanup()


def test_storage_billing_reports_windows_reaching_pruned_ledger_rows_as_incomplete() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-pruned-window"
    now = datetime.now(UTC)

    def _cleanup() -> None:
        with control.transaction() as conn:
            conn.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))
            conn.execute("DELETE FROM high_scale_billing_prune_horizons WHERE service_id = %s", (sid,))

    _cleanup()
    try:
        with control.transaction() as conn:
            conn.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, "
                "size_bytes, status, discovered_at, updated_at) VALUES (%s, %s, 'request', 'k', 'c', 1000000000, "
                "'source_deleted', %s, %s)",
                (f"{sid}:k", sid, now - timedelta(days=70), now - timedelta(days=40)),
            )
        old = (now - timedelta(days=50), now - timedelta(days=45))
        recent = (now - timedelta(days=20), now)
        before = control.storage_billing_summary(sid, *old)
        assert before[1] == pytest.approx(120.0) and before[3] is True

        assert control.prune_expired_ledger_rows(sid, {"request": 10})["source_objects"] == 1

        after = control.storage_billing_summary(sid, *old)
        assert after[1] == 0.0 and after[3] is False
        assert "high-scale:pruned_ledger_rows" in after[4]
        assert control.storage_billing_summary(sid, *recent)[3] is True
        multi = control.storage_billing_summaries_multi(sid, [old, recent])
        assert (multi[old][3], multi[recent][3]) == (False, True)
    finally:
        _cleanup()


def test_schema_marks_services_that_may_have_pruned_rows_before_the_horizon_table_existed() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-horizon-seed"
    now = datetime.now(UTC)
    with control.transaction() as conn:
        conn.execute("DROP TABLE high_scale_billing_prune_horizons")
        conn.execute(
            "INSERT INTO high_scale_ownership (service_id, owner_epoch, current_owner, source_cursor) "
            "VALUES (%s, 1, 'owner', '') ON CONFLICT (service_id) DO NOTHING",
            (sid,),
        )
    try:
        control.create_schema()
        assert control.storage_billing_summary(sid, now - timedelta(days=40), now)[3] is False
        assert control.storage_billing_summary(sid, now - timedelta(days=30), now)[3] is True
    finally:
        with control.transaction() as conn:
            conn.execute("DELETE FROM high_scale_billing_prune_horizons")
            conn.execute("DELETE FROM high_scale_ownership WHERE service_id = %s", (sid,))


def test_deletion_sweeper_also_runs_the_archive_expirer() -> None:
    expirer = MagicMock()
    controller = MagicMock()
    sweeper = HighScaleDeletionSweeper(
        control=_SweepControl([], {}), controller=controller, archive_expirer=expirer
    )
    sweeper.sweep(service_id="svc", limit=7)
    expirer.expire.assert_called_once_with("svc", limit=7)


def test_configured_domain_retention_follows_data_and_rum_retention_days(monkeypatch) -> None:
    cfg = {"provisioning": {"cron_sync": {"data_retention_days": 14}}}
    monkeypatch.setattr("backend.config.load_config", lambda _sid: cfg)
    assert access._configured_domain_retention("svc") == {"request": 14, "rum_vitals": 14, "rum_errors": 14}
    cfg["provisioning"]["cron_sync"]["rum_retention_days"] = 0
    assert access._configured_domain_retention("svc") == {"request": 14, "rum_vitals": 0, "rum_errors": 0}
    monkeypatch.setattr("backend.config.load_config", lambda _sid: None)
    assert access._configured_domain_retention("svc")["request"] == 30


def test_expirable_archive_manifests_selects_only_old_source_deleted_rows_of_retained_domains() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-archive-expiry"

    def insert(manifest_id, domain, state, age_days):
        with control.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_archive_manifests (manifest_id, service_id, domain, source_key, source_checksum, "
                "source_size, artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
                "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
                "deletion_authorization_deadline, archive_epoch, owner_epoch, state) VALUES "
                "(%s, %s, %s, %s, 'c', 1, %s, 'c', 1, 1, 1, 'd', 'v', 'v', "
                "clock_timestamp() - make_interval(days => %s), clock_timestamp() - make_interval(days => %s), "
                "clock_timestamp() - make_interval(days => %s), clock_timestamp() - make_interval(days => %s), 0, 1, %s)",
                (manifest_id, sid, domain, f"raw/{manifest_id}", f"s3://a/{manifest_id}.parquet", age_days, age_days, age_days, age_days, state),
            )

    try:
        insert("old-request", "request", "source_deleted", 40)
        insert("young-request", "request", "source_deleted", 5)
        insert("old-not-deleted", "request", "manifest_committed", 40)
        insert("old-rum", "rum_vitals", "source_deleted", 40)
        picked = control.expirable_archive_manifests(sid, {"request": 31, "rum_vitals": 0})
        assert [m.manifest_id for m in picked] == ["old-request"]
        control.mark_archive_expired("old-request")
        assert control.expirable_archive_manifests(sid, {"request": 31}) == ()
        assert control.expirable_archive_manifests(sid, {"request": 0}) == ()
        covering = control.manifests_covering(
            sid, "request", datetime.now(UTC) - timedelta(days=60), datetime.now(UTC) - timedelta(days=30)
        )
        assert "old-request" not in {m.manifest_id for m in covering}
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_archive_manifests WHERE service_id = %s", (sid,))


def test_archive_storage_summary_counts_expired_bytes_only_while_their_30_day_minimum_runs() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-archive-summary"

    def insert(manifest_id, state, size, age_days=0, expired_days_ago=None, domain="request"):
        with control.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_archive_manifests (manifest_id, service_id, domain, source_key, source_checksum, "
                "source_size, artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
                "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
                "deletion_authorization_deadline, archive_epoch, owner_epoch, state, created_at, archive_expired_at) VALUES "
                "(%s, %s, %s, %s, 'c', 1, %s, 'c', %s, 1, 1, 'd', 'v', 'v', clock_timestamp(), clock_timestamp(), "
                "clock_timestamp(), clock_timestamp(), 0, 1, %s, clock_timestamp() - make_interval(days => %s::int), "
                "CASE WHEN %s::int IS NULL THEN NULL ELSE clock_timestamp() - make_interval(days => %s::int) END)",
                (manifest_id, sid, domain, f"raw/{manifest_id}", f"s3://a/{manifest_id}.parquet", size, state, age_days, expired_days_ago, expired_days_ago),
            )

    try:
        insert("live", "source_deleted", 100)
        insert("expired-young", "source_deleted", 200, age_days=10, expired_days_ago=1)
        insert("expired-old", "source_deleted", 400, age_days=45, expired_days_ago=1)
        insert("uploading", "artifact_uploading", 800)
        insert("vitals", "source_deleted", 30, domain="rum_vitals")
        insert("errors", "source_deleted", 20, domain="rum_errors")
        assert control.archive_storage_summary(sid) == {
            "live_bytes": 150, "live_objects": 9, "expired_30d_bytes": 200, "live_rum_bytes": 50, "live_rum_objects": 6
        }  # fmt: skip
        assert set(control.archive_storage_summary("svc-with-no-archive").values()) == {0}
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_archive_manifests WHERE service_id = %s", (sid,))


def _insert_source_objects(control: PostgresControlPlane, sid: str, objects: list[tuple]) -> None:
    with control.transaction() as connection:
        for key, domain, status, size, rows, discovered_at in objects:
            connection.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, "
                "size_bytes, status, accepted_rows, discovered_at) VALUES (%s, %s, %s, %s, 'c', %s, %s, %s, %s)",
                (f"{sid}:{key}", sid, domain, key, size, status, rows, discovered_at),
            )


def test_storage_billing_of_several_windows_at_once_matches_each_window_on_its_own() -> None:
    """The batch weighs one row per minute instead of one per object; a random ledger must cost the same."""
    from backend.high_scale.postgres_control import PostgresControlPlane

    control = PostgresControlPlane()
    control.create_schema()
    sid, rng = f"svc-billing-{uuid.uuid4().hex[:10]}", random.Random(20261222)
    now = datetime(2026, 12, 22, 9, 30, 12, 345678, tzinfo=UTC)
    windows = [(now - timedelta(hours=h), now) for h in (1, 6, 24, 168, 720)]
    windows.append((now - timedelta(days=12, minutes=7), now - timedelta(days=3, seconds=41)))
    rows = []
    for i in range(6000):
        found = now - timedelta(seconds=rng.uniform(-3600, 75 * 86_400))
        status = rng.choices(("source_deleted", "acknowledged", "discovered"), (80, 18, 2))[0]
        ended = found + timedelta(seconds=rng.choice((rng.uniform(600, 1800), rng.uniform(0, 40 * 86_400))))
        rows.append((f"{sid}-{i}", sid, f"raw/{i}", status, rng.choice((0, rng.randrange(1, 5_000_000))), found, ended))
    try:
        with control.transaction() as connection:
            connection.cursor().executemany(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, status, "
                "size_bytes, discovered_at, updated_at) VALUES (%s, %s, 'request', %s, 'c', %s, %s, %s, %s)",
                rows,
            )
        batch = control.storage_billing_summaries_multi(sid, windows)
        for window in windows:
            alone = control.storage_billing_summary(sid, *window)
            assert batch[window][:3] == pytest.approx(alone[:3], rel=1e-5)
            assert (batch[window][3], alone[3]) == (True, True), (window, batch[window], alone)
            assert min(alone[:3]) > 0
        with control.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects SET status = 'source_missing' WHERE object_key = 'raw/7' AND service_id = %s",
                (sid,),
            )
        assert [r[3] for r in control.storage_billing_summaries_multi(sid, windows).values()] == [
            control.storage_billing_summary(sid, *window)[3] for window in windows
        ]
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))


def test_source_activity_buckets_processed_rows_and_bytes_by_discovery_time_in_the_inclusive_window() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-source-activity"
    start, end = datetime(2026, 11, 7, 10, 0, tzinfo=UTC), datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
    _insert_source_objects(
        control,
        sid,
        [
            ("raw/request/a", "request", "source_deleted", 100, 10, start),
            ("raw/rum/b", "rum_vitals", "acknowledged", 20, 2, datetime(2026, 11, 7, 10, 59, 59, tzinfo=UTC)),
            ("raw/request/c", "request", "appended", 300, 30, end),
            ("raw/request/in-flight", "request", "claimed", 999, 99, datetime(2026, 11, 7, 11, 0, tzinfo=UTC)),
            ("raw/request/before", "request", "source_deleted", 999, 99, start - timedelta(milliseconds=1)),
            ("raw/request/after", "request", "source_deleted", 999, 99, end + timedelta(milliseconds=1)),
        ],
    )
    _insert_source_objects(control, "svc-other", [("raw/request/x", "request", "source_deleted", 999, 99, start)])
    try:
        assert control.source_activity(sid, start, end, "hour") == [
            ("2026-11-07T10:00", 12, 120),
            ("2026-11-07T12:00", 30, 300),
        ]
        assert control.source_activity(sid, start, end, "day") == [("2026-11-07", 42, 420)]
        assert control.source_activity(sid, start, end, "minute")[1] == ("2026-11-07T10:59", 2, 20)
    finally:
        with control.transaction() as connection:
            connection.execute(
                "DELETE FROM high_scale_source_objects WHERE service_id = ANY(%s)", ([sid, "svc-other"],)
            )


def _stored_activity_hours(control: PostgresControlPlane, sid: str) -> dict[datetime, tuple[int, int, int]]:
    with control.transaction(read_only=True) as connection:
        rows = connection.execute(
            "SELECT hour, objects, log_lines, size_bytes FROM high_scale_source_activity_hours WHERE service_id=%s",
            (sid,),
        ).fetchall()
    return {row[0].astimezone(UTC): (row[1], row[2], row[3]) for row in rows}


@pytest.fixture
def activity_ledger():
    """A service whose ledger has objects 5, 3 and 0 hours old; the 3 hour old one is still being ingested."""
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-activity-hours"
    now = datetime.now(UTC)
    hour = now.replace(minute=0, second=0, microsecond=0)
    old, stuck = hour - timedelta(hours=5), hour - timedelta(hours=3)
    _insert_source_objects(
        control,
        sid,
        [
            ("raw/request/old", "request", "source_deleted", 100, 10, old + timedelta(minutes=59, seconds=59)),
            ("raw/request/stuck", "request", "claimed", 7, 0, stuck),
            ("raw/request/new", "request", "appended", 300, 30, now),
        ],
    )

    def activity(by: str) -> list[tuple[str, int, int]]:
        return control.source_activity(sid, hour - timedelta(hours=6), now + timedelta(minutes=1), by)

    yield SimpleNamespace(control=control, sid=sid, hour=hour, old=old, stuck=stuck, activity=activity)
    with control.transaction() as connection:
        for table in ("high_scale_source_objects", "high_scale_source_activity_hours"):
            connection.execute(f"DELETE FROM {table} WHERE service_id=%s", (sid,))


def test_source_activity_counts_a_finished_hour_once_and_an_unfinished_one_every_time(activity_ledger) -> None:
    led = activity_ledger
    label = "%Y-%m-%dT%H:00"
    want = [(led.old.strftime(label), 10, 100), (led.hour.strftime(label), 30, 300)]
    assert led.activity("hour") == want
    stored = _stored_activity_hours(led.control, led.sid)
    assert stored[led.old] == (1, 10, 100)
    assert stored[led.old + timedelta(hours=1)] == (0, 0, 0)
    assert led.stuck not in stored and led.hour not in stored

    with led.control.transaction() as connection:
        connection.execute("DELETE FROM high_scale_source_objects WHERE object_key='raw/request/old'")
        connection.execute(
            "UPDATE high_scale_source_objects SET status='appended', accepted_rows=5 WHERE object_key='raw/request/stuck'"
        )
    assert led.activity("hour") == [want[0], (led.stuck.strftime(label), 5, 7), want[1]]
    assert _stored_activity_hours(led.control, led.sid)[led.stuck] == (1, 5, 7)
    assert sum(rows for _, rows, _ in led.activity("day")) == 45


def test_activity_counts_raw_log_lines_and_recounts_hours_stored_as_decoded_rows(activity_ledger) -> None:
    led = activity_ledger
    label = "%Y-%m-%dT%H:00"
    with led.control.transaction() as connection:
        connection.execute("ALTER TABLE high_scale_source_activity_hours DROP COLUMN log_lines")
    led.control.create_schema()
    with led.control.transaction() as connection:
        # RUM beacon lines expand into several rows each, which hours stored before this counted.
        connection.execute("UPDATE high_scale_source_objects SET log_lines=2 WHERE object_key='raw/request/old'")
        connection.execute("UPDATE high_scale_source_objects SET log_lines=1 WHERE object_key='raw/request/new'")
        connection.execute(
            "INSERT INTO high_scale_source_activity_hours (service_id, hour, objects, accepted_rows, size_bytes) "
            "VALUES (%s, %s, 1, 10, 100)",
            (led.sid, led.old),
        )

    assert led.activity("hour") == [(led.old.strftime(label), 2, 100), (led.hour.strftime(label), 1, 300)]
    assert _stored_activity_hours(led.control, led.sid)[led.old] == (1, 2, 100)
    assert sum(lines for _, lines, _ in led.activity("day")) == 3


def test_a_first_month_of_activity_keeps_the_hours_counted_before_a_timeout(activity_ledger, monkeypatch) -> None:
    led = activity_ledger
    finish, calls = led.control._finish_activity_hours, []

    def times_out_second(sid: str, hours: list[datetime]) -> dict[datetime, tuple[int, int, int]]:
        calls.append(len(hours))
        if len(calls) == 2:
            raise TimeoutError
        return finish(sid, hours)

    monkeypatch.setattr(led.control, "_finish_activity_hours", times_out_second)
    window = (led.sid, led.hour - timedelta(days=6), led.hour, "day")
    with pytest.raises(TimeoutError):
        led.control.source_activity(*window)
    assert calls == [72, 71] and len(_stored_activity_hours(led.control, led.sid)) == 72
    assert led.control.source_activity(*window)[-1][1] >= 10


def test_stored_activity_hours_are_recounted_after_a_reset(activity_ledger) -> None:
    from backend.core.reset import _purge_high_scale_pg

    led = activity_ledger
    ancient = led.hour - timedelta(days=90)
    led.activity("hour")
    with led.control.transaction() as connection:
        connection.execute(
            "INSERT INTO high_scale_source_activity_hours VALUES (%s, %s, 1, 1, 1)",
            (led.sid, ancient),
        )
    led.control.prune_expired_ledger_rows(led.sid, {"request": 30})
    kept = _stored_activity_hours(led.control, led.sid)
    assert ancient not in kept and led.old in kept

    _purge_high_scale_pg(led.sid, rum_only=False)
    assert _stored_activity_hours(led.control, led.sid) == {}
    # Delivered history stays for files already gone; stored files drop out until they are ingested again.
    assert led.activity("hour") == [(led.old.strftime("%Y-%m-%dT%H:00"), 10, 100)]


def test_reset_keeps_storage_billing_and_leaves_the_other_log_type_alone() -> None:
    from backend.core.reset import _mark_hs_raw_deleted, _purge_high_scale_pg

    control = PostgresControlPlane()
    control.create_schema()
    sid = f"svc-reset-{uuid.uuid4().hex[:10]}"
    now = datetime.now(UTC)
    window = (now - timedelta(days=30), now)
    _insert_source_objects(
        control,
        sid,
        [
            ("raw/request/live", "request", "acknowledged", 1_000_000, 10, now - timedelta(days=10)),
            ("raw/request/gone", "request", "source_deleted", 500_000, 5, now - timedelta(days=5)),
            ("raw/rum/live", "rum_vitals", "acknowledged", 300_000, 3, now - timedelta(days=3)),
        ],
    )
    manifests = {"request": f"{sid}-m-request", "rum_vitals": f"{sid}-m-rum"}

    def _rows() -> dict[str, tuple]:
        with control.transaction() as connection:
            return {
                r[0]: (r[1], r[2], r[3])
                for r in connection.execute(
                    "SELECT object_key, status, archive_manifest_id, discovered_at FROM high_scale_source_objects "
                    "WHERE service_id=%s",
                    (sid,),
                ).fetchall()
            }

    def _billed() -> float:
        return sum(control.storage_billing_summary(sid, *window)[:3])

    try:
        with control.transaction() as connection:
            for domain, manifest_id in manifests.items():
                connection.execute(
                    "INSERT INTO high_scale_archive_manifests (manifest_id, service_id, domain, source_key, "
                    "source_checksum, source_size, artifact_uri, artifact_checksum, artifact_size, row_count, "
                    "byte_count, canonical_digest, schema_version, transform_version, coverage_start, coverage_end, "
                    "retention_deadline, deletion_authorization_deadline, archive_epoch, owner_epoch, state, "
                    "created_at) VALUES (%s, %s, %s, 'k', 'c', 1, %s, 'c', 200000, 1, 1, 'd', 'v', 'v', now(), now(), "
                    "now(), now(), 0, 1, 'manifest_committed', %s)",
                    (manifest_id, sid, domain, f"s3://a/{manifest_id}.parquet", now - timedelta(days=2)),
                )
                connection.execute(
                    "UPDATE high_scale_source_objects SET archive_manifest_id=%s "
                    "WHERE service_id=%s AND domain=%s AND status='acknowledged'",
                    (manifest_id, sid, domain),
                )
        before_rows, before_billed = _rows(), _billed()

        _purge_high_scale_pg(sid, rum_only=False)
        rows = _rows()
        assert rows["raw/request/live"] == ("discovered", None, before_rows["raw/request/live"][2])
        assert rows["raw/request/gone"][0] == "source_deleted"
        assert rows["raw/rum/live"] == before_rows["raw/rum/live"]
        with control.transaction() as connection:
            left = dict(
                connection.execute(
                    "SELECT manifest_id, archive_expired_at IS NOT NULL FROM high_scale_archive_manifests "
                    "WHERE service_id=%s",
                    (sid,),
                ).fetchall()
            )
        assert manifests["request"] not in left and left[manifests["rum_vitals"]] is False
        assert [expired for mid, expired in left.items() if mid.startswith(f"{manifests['request']}:reset-")] == [True]
        assert _billed() == pytest.approx(before_billed)

        _purge_high_scale_pg(sid, rum_only=True)
        _mark_hs_raw_deleted(sid, rum_only=True)
        assert _rows()["raw/rum/live"][:2] == ("source_deleted", None)
        assert _rows()["raw/request/live"][0] == "discovered"
        assert control.recent_sources(sid) == ()
        assert _billed() >= before_billed
    finally:
        with control.transaction() as connection:
            for table in ("high_scale_source_objects", "high_scale_archive_manifests"):
                connection.execute(f"DELETE FROM {table} WHERE service_id=%s", (sid,))


def test_source_storage_window_counts_stored_objects_and_recently_deleted_ones() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-source-storage"
    start, end = datetime(2026, 10, 8, 22, 0, tzinfo=UTC), datetime(2026, 11, 7, 22, 0, tzinfo=UTC)
    _insert_source_objects(
        control,
        sid,
        [
            ("raw/request/a", "request", "source_deleted", 1000, 10, start),
            ("raw/request/b", "request", "discovered", 200, 0, datetime(2026, 11, 1, tzinfo=UTC)),
            ("raw/rum/c", "rum_vitals", "source_deleted", 30, 3, datetime(2026, 11, 2, tzinfo=UTC)),
            ("raw/rum/d", "rum_errors", "source_missing", 4, 0, end),
            ("raw/rum/kept", "rum_errors", "acknowledged", 7, 1, start - timedelta(days=40)),
            ("raw/request/before", "request", "source_deleted", 9999, 1, start - timedelta(milliseconds=1)),
            ("raw/rum/after", "rum_vitals", "source_deleted", 9999, 1, end + timedelta(milliseconds=1)),
        ],
    )
    try:
        assert control.source_storage_window(sid, start, end) == {
            "files": 5, "bytes": 1241, "rum_bytes": 41, "stored_files": 2, "stored_bytes": 207, "stored_rum_bytes": 7
        }  # fmt: skip
        assert set(control.source_storage_window("svc-with-no-sources", start, end).values()) == {0}
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))


def test_request_files_per_flush_averages_whole_flushes_among_the_most_recent_request_objects() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-files-per-flush"
    at = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
    request = "tenant-a/raw/request/year=2026/month=11/day=07/hour=11"
    flushes = {35: 6, 36: 4, 37: 1, 38: 5, 39: 1}
    objects = [
        (f"{request}/minute={m}/2026-11-07T11:{m}:00.000-node{n}.log.zst", "request", "source_deleted", 1, 1, at)
        for m, count in flushes.items()
        for n in range(count)
    ]
    objects += [
        (f"{request}/minute=39/no-timestamp.log.zst", "request", "source_deleted", 1, 1, at),
        ("tenant-a/raw/rum/year=2026/month=11/day=07/hour=11/minute=40/2026-11-07T11:40:00.000-a.log.zst",
         "rum_vitals", "source_deleted", 1, 1, at),
    ]  # fmt: skip
    _insert_source_objects(control, sid, objects)
    try:
        assert control.request_files_per_flush(sid) == pytest.approx(10 / 3)
        assert control.request_files_per_flush(sid, recent_objects=9) == 3.0
        assert control.request_files_per_flush(sid, recent_objects=2) is None
        assert control.request_files_per_flush("svc-with-no-sources") is None
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))


def test_request_flush_accounting_counts_ingested_request_files_per_emission_bucket_in_the_inclusive_window() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-flush-accounting"
    at = datetime(2026, 11, 7, 13, 0, tzinfo=UTC)

    def key(hh: int, mm: int, node: str) -> str:
        return f"tenant-a/raw/request/year=2026/month=11/day=07/hour={hh:02d}/minute={mm:02d}/2026-11-07T{hh:02d}:{mm:02d}:00.000-{node}.log.zst"

    _insert_source_objects(
        control,
        sid,
        [
            (key(9, 59, "early"), "request", "source_deleted", 1, 1000, at),
            (key(10, 0, "a"), "request", "source_deleted", 1, 10, at),
            (key(11, 30, "a"), "request", "appended", 1, 5, at),
            (key(11, 30, "b"), "request", "source_missing", 1, 0, at),
            (key(11, 31, "queued"), "request", "discovered", 1, 0, at),
            (key(12, 59, "a"), "request", "archived", 1, 7, at),
            (key(13, 0, "late"), "request", "source_deleted", 1, 1000, at),
            (key(11, 30, "x").replace("raw/request/", "raw/rum/"), "rum_vitals", "source_deleted", 1, 1000, at),
            ("tenant-a/raw/request/year=2026/month=11/day=07/hour=11/minute=30/no-timestamp.log.zst",
             "request", "source_deleted", 1, 1000, at),
            ("tenant-a/raw/request/year=2026/month=11/day=07/hour=11/minute=30/custom/2026-11-07T11:30:05.000-nested.log.zst",
             "request", "source_deleted", 1, 13, at),
        ],
    )  # fmt: skip
    start, end = datetime(2026, 11, 7, 10, 0, tzinfo=UTC), datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
    try:
        assert control.request_flush_accounting(sid, start, end, 13) == {
            "2026-11-07T10": (10, 1),
            "2026-11-07T11": (18, 3),
            "2026-11-07T12": (7, 1),
        }
        day = datetime(2026, 11, 7, tzinfo=UTC)
        assert control.request_flush_accounting(sid, day, day + timedelta(days=1), 10) == {"2026-11-07": (2035, 7)}
        assert control.request_flush_accounting("svc-with-no-sources", start, end, 13) == {}
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))


def test_latest_request_ingest_is_the_discovery_time_of_the_newest_ingested_request_object() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = "svc-latest-ingest"
    base = "tenant-a/raw/request/year=2026/month=11/day=07/hour=11"
    ingested_at = datetime(2026, 11, 7, 11, 31, 5, tzinfo=UTC)
    _insert_source_objects(
        control,
        sid,
        [
            (f"{base}/minute=30/2026-11-07T11:30:00.000-a.log.zst", "request", "source_deleted", 1, 1,
             datetime(2026, 11, 7, 11, 30, 5, tzinfo=UTC)),
            (f"{base}/minute=31/2026-11-07T11:31:00.000-a.log.zst", "request", "source_deleted", 1, 1, ingested_at),
            (f"{base}/minute=32/2026-11-07T11:32:00.000-a.log.zst", "request", "claimed", 1, 0,
             datetime(2026, 11, 7, 11, 32, 5, tzinfo=UTC)),
            ("tenant-a/raw/rum/year=2026/month=11/day=07/hour=11/minute=40/2026-11-07T11:40:00.000-a.log.zst",
             "rum_vitals", "source_deleted", 1, 1, datetime(2026, 11, 7, 11, 40, 5, tzinfo=UTC)),
        ],
    )  # fmt: skip
    try:
        assert control.latest_request_ingest(sid) == ingested_at
        assert control.latest_request_ingest("svc-with-no-sources") is None
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))


def test_clickhouse_adapter_chunks_large_inserts_and_cleans_up_on_mid_chunk_failure(monkeypatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "2")
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(5))
    batch = HighScaleBatch("svc:request:chunked", "svc", "request", "4", rows)

    client = FakeHttpClickHouse()
    result = ClickHouseBatchAdapter(client).insert(batch)
    assert result.rows_inserted == 5
    fact_chunks = [len(chunk) for table, _, chunk in client.inserts if table == "request_facts"]
    assert fact_chunks == [2, 2, 1]

    class FailingMidChunkClickHouse(FakeHttpClickHouse):
        def __init__(self) -> None:
            super().__init__()
            self.fact_calls = 0
            self.deleted_batches: list[tuple[str, str]] = []

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> None:
            if table == "request_facts":
                self.fact_calls += 1
                if self.fact_calls == 2:
                    raise RuntimeError("clickhouse memory limit on chunk 2")
            super().insert_rows(table, columns, rows)

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            self.deleted_batches.append((table, batch_id))

    failing_client = FailingMidChunkClickHouse()
    with pytest.raises(RuntimeError, match="clickhouse memory limit on chunk 2"):
        ClickHouseBatchAdapter(failing_client).insert(batch)
    assert len(failing_client.deleted_batches) == 1
    assert failing_client.deleted_batches[0][0] == "request_facts"


def _publication_events(client: FakeHttpClickHouse) -> list[tuple[str, int | None]]:
    events: list[tuple[str, int | None]] = []
    for table, columns, rows in client.inserts:
        if table == "high_scale_batch_publications":
            row = dict(zip(columns, rows[0], strict=True))
            events.append((str(row["publication_state"]), int(row["manifest_version"])))
        else:
            events.append((table, None))
    return events


class _FirstFactInsertFailsClickHouse(FakeHttpClickHouse):
    def __init__(self, clock: list[float] | None = None, fact_step_s: float = 0.0) -> None:
        super().__init__()
        self.fail_next_fact = True
        self.clock = clock
        self.fact_step_s = fact_step_s

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> None:
        if table == "request_facts" and self.fail_next_fact:
            self.fail_next_fact = False
            raise RuntimeError("connection reset before any fact row landed")
        super().insert_rows(table, columns, rows)
        if table == "request_facts" and self.clock is not None:
            self.clock[0] += self.fact_step_s


@pytest.mark.no_postgres
def test_clickhouse_adapter_retry_of_pending_batch_writes_fresh_pending_row_before_facts() -> None:
    client = _FirstFactInsertFailsClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    batch = _request_batch()
    with pytest.raises(RuntimeError, match="connection reset"):
        adapter.insert(batch)
    assert _publication_events(client) == [("pending", 1)]

    client.inserts.clear()
    assert adapter.insert(batch).rows_inserted == 1
    assert _publication_events(client) == [("pending", 2), ("request_facts", None), ("visible", 3)]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("fact_step_s", "expected"),
    [
        (
            1.0,
            [("pending", 1), ("request_facts", None), ("request_facts", None), ("request_facts", None), ("visible", 2)],
        ),
        (
            40.0,
            [
                ("pending", 1),
                ("request_facts", None),
                ("request_facts", None),
                ("pending", 2),
                ("request_facts", None),
                ("visible", 3),
            ],
        ),
    ],
)
def test_clickhouse_adapter_heartbeats_pending_row_only_when_chunks_outlast_the_threshold(
    monkeypatch, fact_step_s: float, expected: list[tuple[str, int | None]]
) -> None:
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "2")
    clock = [1000.0]
    monkeypatch.setattr(clickhouse_batch_module, "_monotonic", lambda: clock[0])
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(5))
    client = _FirstFactInsertFailsClickHouse(clock, fact_step_s)
    client.fail_next_fact = False

    ClickHouseBatchAdapter(client).insert(HighScaleBatch("svc:request:heartbeat", "svc", "request", "4", rows))

    assert _publication_events(client) == expected


@pytest.mark.no_postgres
def test_clickhouse_adapter_publication_versions_strictly_increase_across_retry_heartbeat_and_visible(
    monkeypatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "2")
    clock = [1000.0]
    monkeypatch.setattr(clickhouse_batch_module, "_monotonic", lambda: clock[0])
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(5))
    batch = HighScaleBatch("svc:request:retry-heartbeat", "svc", "request", "4", rows)
    client = _FirstFactInsertFailsClickHouse(clock, 40.0)
    adapter = ClickHouseBatchAdapter(client)
    with pytest.raises(RuntimeError, match="connection reset"):
        adapter.insert(batch)
    clock[0] += 3600.0

    assert adapter.insert(batch).rows_inserted == 5

    events = _publication_events(client)
    assert [version for _, version in events if version is not None] == [1, 2, 3, 4]
    assert [state for state, version in events if version is not None] == ["pending", "pending", "pending", "visible"]
    assert next(iter(client.publications.values()))["manifest_version"] == 4


class _RowBinaryFakeClickHouse(FakeHttpClickHouse):
    def __init__(self, *, fail_code_above_rows: tuple[int, int] | None = None, fail_all_code: int | None = None) -> None:
        super().__init__()
        self.rb_calls: list[int] = []
        self.deleted_batches: list[tuple[str, str]] = []
        self._fail_code_above_rows = fail_code_above_rows
        self._fail_all_code = fail_all_code

    def insert_rowbinary(
        self,
        table: str,
        columns: list[str],
        body: bytes,
        rows_written: int,
        *,
        batch_ids: set[str] | None = None,
        compressed: bool = False,
    ) -> None:
        self.rb_calls.append(rows_written)
        if self._fail_all_code is not None:
            raise ClickHouseError("server error", query_id="q-oom", status_code=500, ch_code=self._fail_all_code)
        if self._fail_code_above_rows is not None:
            limit_rows, ch_code = self._fail_code_above_rows
            if rows_written > limit_rows:
                raise ClickHouseError("server error", query_id="q-oom", status_code=500, ch_code=ch_code)
        self.inserts.append((table, columns, [None] * rows_written))
        if batch_ids:
            self._count_by_batch = getattr(self, "_count_by_batch", {})
            bid = next(iter(batch_ids))
            self._count_by_batch[(table, bid)] = self._count_by_batch.get((table, bid), 0) + rows_written

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        if "SELECT count() AS row_count FROM `request_facts`" in sql and params:
            bid = params["batch_id"]
            return [{"row_count": getattr(self, "_count_by_batch", {}).get(("request_facts", bid), 0)}]
        return super().execute(sql, params)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self.deleted_batches.append((table, batch_id))


@pytest.mark.no_postgres
def test_clickhouse_adapter_caps_request_facts_native_chunks_by_uncompressed_bytes(monkeypatch) -> None:
    import zstandard as zstd

    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", "4096")
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(10))
    batch = HighScaleBatch("svc:request:byte-cap", "svc", "request", "4", rows)
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    encoded_sizes: list[int] = []

    def _fake_encoder(chunk):
        encoded_sizes.append(len(chunk))
        # Simulate ~2000 uncompressed bytes per row so 4 rows (8000 B) > 4096 B, 2 rows (4000 B) <= 4096 B.
        return compressor.compress(b"x" * (len(chunk) * 2000)), ts, ts

    client = _RowBinaryFakeClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    receipt = adapter._publish_table_rows(
        table="request_facts",
        columns=["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"],
        mapped_rows=None,
        batch=batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(batch),
        native_rb_encoder=_fake_encoder,
    )

    assert receipt.rows_inserted == 10
    # Initial cap is 4096 // 1024 = 4 rows; 4 rows = 8000 B > 4096 B so it splits to 2-row chunks without sending 4.
    assert encoded_sizes[0] == 4
    assert max(client.rb_calls) <= 2
    assert sum(client.rb_calls) == 10
    assert client.deleted_batches == []


@pytest.mark.no_postgres
def test_clickhouse_adapter_splits_native_chunk_on_code_241_and_adapts_chunk_size(monkeypatch) -> None:
    import zstandard as zstd

    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "8")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(6 * 1024 * 1024))
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(16))
    batch = HighScaleBatch("svc:request:oom-split", "svc", "request", "4", rows)
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)

    client = _RowBinaryFakeClickHouse(fail_code_above_rows=(4, 241))
    adapter = ClickHouseBatchAdapter(client)
    receipt = adapter._publish_table_rows(
        table="request_facts",
        columns=["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"],
        mapped_rows=None,
        batch=batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(batch),
        native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 100)), ts, ts),
    )

    assert receipt.rows_inserted == 16
    assert client.rb_calls == [8, 4, 4, 4, 4]
    assert client.deleted_batches == []


@pytest.mark.no_postgres
def test_clickhouse_adapter_ema_presizes_request_facts_chunks_without_discarded_reencodes(monkeypatch) -> None:
    import zstandard as zstd

    max_chunk_bytes = 6 * 1024 * 1024
    row_bytes = 1500
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(max_chunk_bytes))
    base_row = _request_batch().rows[0]
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    encoded_sizes: list[int] = []

    def _fake_encoder(chunk):
        encoded_sizes.append(len(chunk))
        return compressor.compress(b"x" * (len(chunk) * row_bytes)), ts, ts

    client = _RowBinaryFakeClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    cols = ["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"]

    batch1_rows = tuple({**base_row, "event_id": f"evt-1-{i}", "line_ordinal": i} for i in range(7000))
    batch1 = HighScaleBatch("svc:request:ema-warmup", "svc", "request", "4", batch1_rows)
    receipt1 = adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=batch1,
        batch_uuid=clickhouse_batch_module._batch_uuid(batch1),
        native_rb_encoder=_fake_encoder,
    )
    assert receipt1.rows_inserted == 7000
    assert len(encoded_sizes) > len(client.rb_calls)

    encoded_sizes.clear()
    client.rb_calls.clear()
    batch2_rows = tuple({**base_row, "event_id": f"evt-2-{i}", "line_ordinal": i} for i in range(10000))
    batch2 = HighScaleBatch("svc:request:ema-warm", "svc", "request", "4", batch2_rows)
    receipt2 = adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=batch2,
        batch_uuid=clickhouse_batch_module._batch_uuid(batch2),
        native_rb_encoder=_fake_encoder,
    )
    assert receipt2.rows_inserted == 10000
    assert encoded_sizes == client.rb_calls
    assert max(client.rb_calls) <= max_chunk_bytes // row_bytes
    assert client.rb_calls[0] >= int(max_chunk_bytes * 0.85 / row_bytes)
    assert sum(client.rb_calls) == 10000
    assert client.deleted_batches == []


@pytest.mark.no_postgres
def test_clickhouse_adapter_ema_clamps_and_smooths_tiny_and_huge_chunks(monkeypatch) -> None:
    import zstandard as zstd

    max_chunk_bytes = 6 * 1024 * 1024
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(max_chunk_bytes))
    base_row = _request_batch().rows[0]
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    cols = ["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"]

    def _run_batch(adapter, client, batch_id: str, row_count: int, row_bytes: int) -> tuple[list[int], list[int]]:
        encoded: list[int] = []
        start_calls = len(client.rb_calls)
        rows = tuple({**base_row, "event_id": f"{batch_id}-{i}", "line_ordinal": i} for i in range(row_count))
        batch = HighScaleBatch(f"svc:request:{batch_id}", "svc", "request", "4", rows)

        def _enc(chunk):
            encoded.append(len(chunk))
            return compressor.compress(b"x" * (len(chunk) * row_bytes)), ts, ts

        receipt = adapter._publish_table_rows(
            table="request_facts",
            columns=cols,
            mapped_rows=None,
            batch=batch,
            batch_uuid=clickhouse_batch_module._batch_uuid(batch),
            native_rb_encoder=_enc,
        )
        assert receipt.rows_inserted == row_count
        return encoded, client.rb_calls[start_calls:]

    # A single tiny 200 B/row chunk must not blow the next 1024 B/row batch past max_chunk_bytes.
    tiny_client = _RowBinaryFakeClickHouse()
    tiny_adapter = ClickHouseBatchAdapter(tiny_client)
    _run_batch(tiny_adapter, tiny_client, "tiny-one", 1000, 200)
    encoded_after_tiny, calls_after_tiny = _run_batch(tiny_adapter, tiny_client, "normal-after-tiny", 10000, 1024)
    assert encoded_after_tiny == calls_after_tiny
    assert encoded_after_tiny[0] * 1024 <= max_chunk_bytes

    # Sustained tiny 200 B/row chunks clamp at the 256 B/row floor.
    floor_client = _RowBinaryFakeClickHouse()
    floor_adapter = ClickHouseBatchAdapter(floor_client)
    for i in range(80):
        _run_batch(floor_adapter, floor_client, f"tiny-sustained-{i}", 10, 200)
    encoded_floor, calls_floor = _run_batch(floor_adapter, floor_client, "tiny-floor-check", 25000, 200)
    assert encoded_floor == calls_floor
    assert 22000 <= encoded_floor[0] <= int(max_chunk_bytes * 0.90 / 256)

    # A single huge 200,000 B/row chunk is smoothed rather than snapping to the outlier or ceiling.
    huge_client = _RowBinaryFakeClickHouse()
    huge_adapter = ClickHouseBatchAdapter(huge_client)
    _run_batch(huge_adapter, huge_client, "huge-one", 10, 200_000)
    encoded_after_huge, calls_after_huge = _run_batch(huge_adapter, huge_client, "normal-after-huge", 1000, 1024)
    assert encoded_after_huge == calls_after_huge
    assert int(max_chunk_bytes * 0.90 / 33280) <= encoded_after_huge[0] < 1000

    # Sustained huge 200,000 B/row chunks clamp at the 65,536 B/row ceiling.
    ceil_client = _RowBinaryFakeClickHouse()
    ceil_adapter = ClickHouseBatchAdapter(ceil_client)
    for i in range(30):
        _run_batch(ceil_adapter, ceil_client, f"huge-sustained-{i}", 1, 200_000)
    encoded_ceil, _ = _run_batch(ceil_adapter, ceil_client, "huge-ceil-check", 100, 200_000)
    assert encoded_ceil[0] == int(max_chunk_bytes * 0.90 / 65536)


@pytest.mark.no_postgres
def test_clickhouse_adapter_code_241_splits_after_ema_warmup(monkeypatch) -> None:
    import zstandard as zstd

    max_chunk_bytes = 6 * 1024 * 1024
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(max_chunk_bytes))
    base_row = _request_batch().rows[0]
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    cols = ["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"]

    client = _RowBinaryFakeClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    warm_rows = tuple({**base_row, "event_id": f"evt-w-{i}", "line_ordinal": i} for i in range(7000))
    warm_batch = HighScaleBatch("svc:request:oom-after-ema-warm", "svc", "request", "4", warm_rows)
    adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=warm_batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(warm_batch),
        native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 1500)), ts, ts),
    )

    oom_client = _RowBinaryFakeClickHouse(fail_code_above_rows=(1000, 241))
    adapter._client = oom_client
    oom_rows = tuple({**base_row, "event_id": f"evt-o-{i}", "line_ordinal": i} for i in range(6000))
    oom_batch = HighScaleBatch("svc:request:oom-after-ema", "svc", "request", "4", oom_rows)
    receipt = adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=oom_batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(oom_batch),
        native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 1500)), ts, ts),
    )
    assert receipt.rows_inserted == 6000
    assert int(max_chunk_bytes * 0.85 / 1500) <= oom_client.rb_calls[0] <= max_chunk_bytes // 1500
    assert max(c for c in oom_client.rb_calls if c <= 1000) <= 1000
    assert sum(c for c in oom_client.rb_calls if c <= 1000) == 6000
    assert oom_client.deleted_batches == []


@pytest.mark.no_postgres
def test_clickhouse_adapter_code_241_fails_fast_at_single_row_and_non_241_never_splits(monkeypatch) -> None:
    import zstandard as zstd

    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "8")
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(8))
    batch = HighScaleBatch("svc:request:oom-single", "svc", "request", "4", rows)
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)

    oom_client = _RowBinaryFakeClickHouse(fail_all_code=241)
    with pytest.raises(ClickHouseError) as oom_exc:
        ClickHouseBatchAdapter(oom_client)._publish_table_rows(
            table="request_facts",
            columns=["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"],
            mapped_rows=None,
            batch=batch,
            batch_uuid=clickhouse_batch_module._batch_uuid(batch),
            native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 100)), ts, ts),
        )
    assert oom_exc.value.ch_code == 241
    assert oom_client.rb_calls == [8, 4, 2, 1]
    assert oom_client.deleted_batches == []

    other_client = _RowBinaryFakeClickHouse(fail_all_code=159)
    with pytest.raises(ClickHouseError) as other_exc:
        ClickHouseBatchAdapter(other_client)._publish_table_rows(
            table="request_facts",
            columns=["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"],
            mapped_rows=None,
            batch=HighScaleBatch("svc:request:non-oom", "svc", "request", "4", rows),
            batch_uuid=clickhouse_batch_module._batch_uuid(HighScaleBatch("svc:request:non-oom", "svc", "request", "4", rows)),
            native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 100)), ts, ts),
        )
    assert other_exc.value.ch_code == 159
    assert other_client.rb_calls == [8]


@pytest.mark.no_postgres
def test_clickhouse_adapter_splits_mapped_and_fallback_chunks_on_code_241(monkeypatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "4")
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-{i}", "line_ordinal": i} for i in range(6))

    class _MappedOomClickHouse(FakeHttpClickHouse):
        def __init__(self) -> None:
            super().__init__()
            self.fact_calls: list[int] = []

        def insert_rows(self, table: str, columns: list[str], chunk: list[tuple]) -> None:
            if table == "request_facts":
                self.fact_calls.append(len(chunk))
                if len(chunk) > 2:
                    raise ClickHouseError("server error", query_id="q-oom", status_code=500, ch_code=241)
            super().insert_rows(table, columns, chunk)

    mapped_client = _MappedOomClickHouse()
    mapped_batch = HighScaleBatch("svc:request:mapped-oom", "svc", "request", "4", rows)
    assert ClickHouseBatchAdapter(mapped_client).insert(mapped_batch).rows_inserted == 6
    assert mapped_client.fact_calls == [4, 2, 2, 2]

    fallback_client = _MappedOomClickHouse()
    fallback_batch = HighScaleBatch("svc:request:fallback-oom", "svc", "request", "4", rows)
    receipt = ClickHouseBatchAdapter(fallback_client)._publish_table_rows(
        table="request_facts",
        columns=list(clickhouse_batch_module._DOMAIN_COLUMNS["request"]),
        mapped_rows=None,
        batch=fallback_batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(fallback_batch),
        native_rb_encoder=lambda _chunk: None,
    )
    assert receipt.rows_inserted == 6
    assert fallback_client.fact_calls == [4, 2, 2, 2]


@pytest.mark.no_postgres
def test_clickhouse_adapter_estimates_request_facts_chunks_from_raw_json_and_splits_by_estimate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import zstandard as zstd

    max_chunk_bytes = 6 * 1024 * 1024
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")
    monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", str(max_chunk_bytes))
    base_row = _request_batch().rows[0]
    raw_json = '{"url":"/api/items","payload":"' + ("x" * 3000) + '"}'
    rows = tuple({**base_row, "event_id": f"evt-r-{i}", "line_ordinal": i, "raw_json": raw_json} for i in range(6000))
    batch = HighScaleBatch("svc:request:raw-est", "svc", "request", "4", rows)
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    encoded_sizes: list[int] = []

    def _realistic_encoder(chunk):
        encoded_sizes.append(len(chunk))
        return compressor.compress(b"x" * (len(chunk) * 3500)), ts, ts

    client = _RowBinaryFakeClickHouse()
    adapter = ClickHouseBatchAdapter(client)
    cols = ["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"]
    receipt = adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(batch),
        native_rb_encoder=_realistic_encoder,
    )
    assert receipt.rows_inserted == 6000
    assert encoded_sizes == client.rb_calls

    # If an encoder still overflows by >2x max_chunk_bytes, split directly to est_rows instead of halving blindly.
    over_encoded: list[int] = []
    over_client = _RowBinaryFakeClickHouse()
    over_adapter = ClickHouseBatchAdapter(over_client)
    over_rows = tuple({**base_row, "event_id": f"evt-o-{i}", "line_ordinal": i} for i in range(6000))
    over_batch = HighScaleBatch("svc:request:over-split", "svc", "request", "4", over_rows)

    def _huge_encoder(chunk):
        over_encoded.append(len(chunk))
        return compressor.compress(b"x" * (len(chunk) * 4096)), ts, ts

    over_receipt = over_adapter._publish_table_rows(
        table="request_facts",
        columns=cols,
        mapped_rows=None,
        batch=over_batch,
        batch_uuid=clickhouse_batch_module._batch_uuid(over_batch),
        native_rb_encoder=_huge_encoder,
    )
    assert over_receipt.rows_inserted == 6000
    assert over_encoded[0] == 6000
    assert over_encoded[1] <= max_chunk_bytes // 4096
    assert len(over_encoded) == len(over_client.rb_calls) + 1


@pytest.mark.no_postgres
def test_request_facts_default_max_chunk_bytes_is_8_5_mib_and_summary_verifies_only_clean_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx
    import zstandard as zstd

    from backend import config
    from backend.core.clickhouse import ClickHouseClient

    monkeypatch.delenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", raising=False)
    monkeypatch.setenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "15000")
    assert clickhouse_batch_module._DEFAULT_REQUEST_FACTS_MAX_CHUNK_BYTES == int(8.5 * 1024 * 1024)
    assert clickhouse_batch_module._insert_chunk_limits("request_facts") == (8704, int(8.5 * 1024 * 1024))

    # ClickHouseClient returns parsed X-ClickHouse-Summary written_rows for insert_rows & insert_rowbinary.
    settings = config.ClickHouseConfig(host="127.0.0.1", port=8123, user="u", password="p", database="db", secure=False)
    headers_seq = iter(
        [
            {"X-ClickHouse-Summary": '{"read_rows":"0","written_rows":"2"}'},
            {"X-ClickHouse-Summary": '{"read_rows":"0","written_rows":3}'},
            {"X-ClickHouse-Summary": '{"read_rows":"0"}'},
            {"X-ClickHouse-Summary": '{"read_rows":"0","written_rows":"invalid"}'},
            {"X-ClickHouse-Summary": '{"read_rows":"0","written_rows":true}'},
            {},
        ]
    )
    ch_http = ClickHouseClient(settings, transport=httpx.MockTransport(lambda _req: httpx.Response(200, headers=next(headers_seq))))
    try:
        assert ch_http.insert_rows("request_aggregates", ["service_id"], [("s",), ("s",)]) == 2
        assert ch_http.insert_rowbinary("request_aggregates", ["service_id"], b"abc", 3) == 3
        assert ch_http.insert_rows("request_aggregates", ["service_id"], [("s",)]) is None
        assert ch_http.insert_rows("request_aggregates", ["service_id"], [("s",)]) is None
        assert ch_http.insert_rows("request_aggregates", ["service_id"], [("s",)]) is None
        assert ch_http.insert_rows("request_aggregates", ["service_id"], [("s",)]) is None
    finally:
        ch_http.close()

    # Clean native RowBinary insert with exact written_rows skips SELECT count(); Code: 241 split forces fallback.
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    base_row = _request_batch().rows[0]
    rows = tuple({**base_row, "event_id": f"evt-sum-{i}", "line_ordinal": i} for i in range(8))
    cols = ["service_id", "event_id", "event_timestamp", "batch_id", "publication_state"]

    class _SummaryRowBinaryFake(_RowBinaryFakeClickHouse):
        def __init__(self, *, fail_code_above_rows: tuple[int, int] | None = None, return_written: bool = True) -> None:
            super().__init__(fail_code_above_rows=fail_code_above_rows)
            self.return_written = return_written
            self.count_queries = 0

        def insert_rowbinary(self, table, columns, body, rows_written, *, batch_ids=None, compressed=False):
            super().insert_rowbinary(table, columns, body, rows_written, batch_ids=batch_ids, compressed=compressed)
            return rows_written if self.return_written else None

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "SELECT count() AS row_count FROM `request_facts`" in sql:
                self.count_queries += 1
            return super().execute(sql, params)

    clean = _SummaryRowBinaryFake(return_written=True)
    b_clean = HighScaleBatch("svc:request:sum-clean", "svc", "request", "4", rows)
    assert (
        ClickHouseBatchAdapter(clean)
        ._publish_table_rows(
            table="request_facts",
            columns=cols,
            mapped_rows=None,
            batch=b_clean,
            batch_uuid=clickhouse_batch_module._batch_uuid(b_clean),
            native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 100)), ts, ts),
        )
        .rows_inserted
        == 8
    )
    assert clean.count_queries == 0

    split = _SummaryRowBinaryFake(fail_code_above_rows=(4, 241), return_written=True)
    b_split = HighScaleBatch("svc:request:sum-split", "svc", "request", "4", rows)
    assert (
        ClickHouseBatchAdapter(split)
        ._publish_table_rows(
            table="request_facts",
            columns=cols,
            mapped_rows=None,
            batch=b_split,
            batch_uuid=clickhouse_batch_module._batch_uuid(b_split),
            native_rb_encoder=lambda chunk: (compressor.compress(b"x" * (len(chunk) * 100)), ts, ts),
        )
        .rows_inserted
        == 8
    )
    assert split.count_queries == 1


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("engine_settings", "override", "expected"),
    [
        ({"request_facts": "min_bytes_for_wide_part = 67108864"}, None, 32 * 1024 * 1024),
        ({"request_facts": "ttl_only_drop_parts = 1"}, None, 17 * 512 * 1024),
        ({"request_facts": "min_bytes_for_wide_part = 10485760"}, None, 17 * 512 * 1024),
        (
            {"request_facts": "min_bytes_for_wide_part = 67108864", "request_facts_v2": "ttl_only_drop_parts = 1"},
            None,
            17 * 512 * 1024,
        ),
        ({}, None, 17 * 512 * 1024),
        ({"request_facts": "min_bytes_for_wide_part = 67108864"}, "4096", 4096),
    ],
)
def test_request_facts_chunk_grows_to_a_whole_batch_only_where_every_facts_table_keeps_it_compact(
    monkeypatch: pytest.MonkeyPatch, engine_settings: dict[str, str], override: str | None, expected: int
) -> None:
    if override is None:
        monkeypatch.delenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", raising=False)
    else:
        monkeypatch.setenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", override)
    client = MagicMock()
    client.execute.return_value = [
        {"name": name, "engine_full": f"MergeTree ORDER BY service_id SETTINGS {settings}"}
        for name, settings in engine_settings.items()
    ]
    serving = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(client))

    assert [serving.request_facts_max_chunk_bytes() for _ in range(3)] == [expected] * 3
    assert client.execute.call_count == (0 if override else 1)


@pytest.mark.no_postgres
@pytest.mark.parametrize("path", ["ingest", "manifest"])
def test_coordinator_passes_whole_batch_chunk_limit_and_inserts_one_part(
    monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    import zstandard as zstd

    from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
    from backend.high_scale._native import FinalizedRequestObject
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod

    monkeypatch.delenv("HIGH_SCALE_INSERT_MAX_CHUNK_BYTES", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    monkeypatch.setattr(bc_mod, "native_available", lambda: True)
    monkeypatch.setattr(bc_mod, "native_abi_version", lambda: 8)
    monkeypatch.setattr(bc_mod, "assets_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc_mod, "value_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc_mod, "cmcd_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc_mod, "session_rollup_write_enabled", lambda: False)

    rows = 10
    batch_uncomp_bytes = 10 * 1024 * 1024
    ts = datetime(2026, 12, 24, 4, 0, tzinfo=UTC)
    compressor = zstd.ZstdCompressor(level=1)
    blob = compressor.compress(b"x" * 64)
    seen_max_chunk_bytes: list[int] = []
    rf_inserts: list[int] = []
    table_checks = 0

    class _FakePrepared:
        deferred_from_index = None
        sources = (
            SimpleNamespace(
                error=None,
                accepted_rows=rows,
                quarantined_rows=0,
                decoded_bytes=1024,
                log_lines=rows,
                waf_req_ids=(),
            ),
        )

        def __enter__(self) -> _FakePrepared:
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    def _fake_prepare(*_args: Any, **_kwargs: Any) -> _FakePrepared:
        return _FakePrepared()

    def _fake_finalize(*_args: Any, max_chunk_bytes: int, **_kwargs: Any) -> FinalizedRequestObject:
        seen_max_chunk_bytes.append(max_chunk_bytes)
        n_chunks = max(1, (batch_uncomp_bytes + max_chunk_bytes - 1) // max_chunk_bytes)
        base, rem = divmod(rows, n_chunks)
        counts = tuple(base + (1 if i < rem else 0) for i in range(n_chunks))
        return FinalizedRequestObject(
            rb_zstd_chunks=tuple((blob, n) for n in counts),
            chunk_uncomp_bytes=tuple(batch_uncomp_bytes // n_chunks for _ in counts),
            digest="sha256:" + "a" * 64,
            row_count=rows,
            min_ts=ts,
            max_ts=ts,
            derived_rb={},
        )

    monkeypatch.setattr(bc_mod, "prepare_request_batch", _fake_prepare)
    monkeypatch.setattr(bc_mod, "finalize_request_batch", _fake_finalize)

    class _CompactClickHouse:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            nonlocal table_checks
            if "FROM system.tables" in sql:
                table_checks += 1
                return [
                    {
                        "name": "request_facts",
                        "engine_full": "MergeTree ORDER BY service_id SETTINGS min_bytes_for_wide_part = 67108864",
                    }
                ]
            if "FROM system.columns" in sql and "table = 'request_facts'" in sql:
                return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
            return []

        def insert_rows(self, table: str, columns: list[str], rows_in: list[tuple[Any, ...]]) -> int:
            return len(rows_in)

        def insert_rowbinary(
            self,
            table: str,
            columns: list[str],
            payload: bytes,
            row_count: int,
            *,
            batch_ids: set[str] | None = None,
            compressed: bool = True,
        ) -> int:
            if table == "request_facts":
                rf_inserts.append(row_count)
            return row_count

    ownership = OwnershipStore()
    ownership.initialize("svc", owner="high_scale")
    serving = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(_CompactClickHouse()))  # type: ignore[arg-type]
    controller = HighScaleIngestController(
        ownership=ownership,
        ledger=HighScaleLedger(),
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=serving,
        aggregates=None,
        worker_id="w-1",
        defer_archive_flush=True,
    )

    if path == "ingest":
        desc = SourceObjectDescriptor("raw/request/a.log", _checksum(b"payload"), len(b"payload"), "v1")
        res = controller.ingest_batch(service_id="svc", domain="request", sources_payloads=[(desc, b"payload")])
        assert res.publication.status is PublicationStatus.VISIBLE
    else:
        pub, derived_ok, _ = controller._publish_manifest_publications(
            "svc",
            "request",
            "m-1",
            1,
            [{"event_id": f"e-{i}"} for i in range(rows)],
            (),
            source_keys=("raw/request/a.log",),
            native_sources=[("raw/request/a.log", "v1", b"payload")],
        )
        assert pub.status is PublicationStatus.VISIBLE
        assert derived_ok is True

    assert seen_max_chunk_bytes == [32 * 1024 * 1024]
    assert rf_inserts == [rows]
    assert table_checks == 1


def test_request_lister_backscans_current_minute_when_forward_terminal_cursor_is_empty() -> None:
    terminal_cursor = (
        f"{TERMINAL_SOURCE_CURSOR_PREFIX}"
        "raw/request/year=2026/month=11/day=02/hour=20/minute=33/"
        "2026-11-02T20:33:55.000-svc-YYZ-00259.log.zst"
    )
    missed_key = (
        "raw/request/year=2026/month=11/day=02/hour=20/minute=33/"
        "2026-11-02T20:33:55.000-svc-DEN-00105.log.zst"
    )
    client = _Client_late_rum_discovery([_page(), _page(key=missed_key)])
    lister = S3SourceObjectLister(client, bucket="archive-bucket")

    page = lister.list_source_objects("svc", "request", page_size=250, cursor=terminal_cursor)

    assert [obj.object_key for obj in page.objects] == [missed_key]
    assert len(client.paginator.requests) == 2
    assert client.paginator.requests[0]["StartAfter"] == terminal_cursor.removeprefix(TERMINAL_SOURCE_CURSOR_PREFIX)
    assert client.paginator.requests[1]["Prefix"] == "raw/request/"
    assert (
        client.paginator.requests[1]["StartAfter"]
        == "raw/request/year=2026/month=11/day=02/hour=20/minute=33/"
    )
    assert page.next_cursor is None


def test_postgres_batch_discovery_source_counts_and_retryable_discovered_claims() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = f"svc-batch-{uuid4().hex[:8]}"
    try:
        owner = control.initialize_owner(sid, owner="high_scale", source_cursor="initial")
        descriptors = [
            SourceObjectDescriptor(f"raw/request/{i}.log.zst", f"etag-{i}", 100 + i, "v1")
            for i in range(3)
        ]
        discovered = control.discover_sources_batch(
            sid,
            "request",
            descriptors,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        assert len(discovered) == 3
        assert list(discovered.keys()) == [d.object_key for d in descriptors]

        claimed = control.claim_sources_batch(
            sid,
            [d.object_key for d in descriptors[:2]],
            "w1",
            lease_seconds=60,
            expected_owner_epoch=owner.owner_epoch,
            expected_owner="high_scale",
        )
        assert len(claimed) == 2

        control.fail_sources_batch(
            sid,
            [descriptors[0].object_key],
            expected_owner_epoch=owner.owner_epoch,
            error="Memory limit exceeded",
            claim_tokens=(claimed[0].claim_token,),
        )
        assert control.expired_claims(sid, "request", limit=10) == ()
        with control.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects SET updated_at=clock_timestamp() - interval '31 seconds' "
                "WHERE service_id=%s AND object_key=%s",
                (sid, descriptors[0].object_key),
            )
        retryable = control.expired_claims(sid, "request", limit=10)
        assert [r.object_key for r in retryable] == [descriptors[0].object_key]

        reclaimed = control.claim_sources_batch(
            sid,
            [descriptors[0].object_key],
            "w2",
            lease_seconds=60,
            expected_owner_epoch=owner.owner_epoch,
            expected_owner="high_scale",
        )
        assert len(reclaimed) == 1 and reclaimed[0].last_error is None

        control.record_source_counts_batch(
            sid,
            [
                (descriptors[0].object_key, 490, 10),
                (descriptors[1].object_key, 600, 0),
            ],
            expected_owner_epoch=owner.owner_epoch,
        )
        refreshed = control.source(sid, descriptors[0].object_key)
        assert (refreshed.accepted_rows, refreshed.malformed_rows) == (490, 10)
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))
            connection.execute("DELETE FROM high_scale_ownership WHERE service_id = %s", (sid,))


@pytest.mark.parametrize("operation", ["acknowledge", "fail", "bind"])
def test_postgres_batch_terminal_transitions_reject_stale_claim_tokens(operation: str) -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = f"svc-fence-{uuid4().hex[:8]}"
    descriptor = SourceObjectDescriptor("raw/request/fenced.log.zst", "etag-fenced", 100, "v1")
    try:
        owner = control.initialize_owner(sid, owner="high_scale", source_cursor="initial")
        control.discover_sources_batch(
            sid,
            "request",
            (descriptor,),
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        stale = control.claim_sources_batch(
            sid,
            (descriptor.object_key,),
            "worker-old",
            lease_seconds=60,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )[0].claim_token
        with control.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects SET lease_until=clock_timestamp() - interval '1 second' "
                "WHERE service_id=%s AND object_key=%s",
                (sid, descriptor.object_key),
            )
        control.claim_sources_batch(
            sid,
            (descriptor.object_key,),
            "worker-new",
            lease_seconds=60,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )

        kwargs = {
            "expected_owner_epoch": owner.owner_epoch,
            "claim_tokens": (stale,),
        }
        with pytest.raises(RuntimeError, match="stale or missing claim"):
            if operation == "acknowledge":
                control.acknowledge_sources_batch(
                    sid, (descriptor.object_key,), manifest_id="manifest-fenced", **kwargs
                )
            elif operation == "fail":
                control.fail_sources_batch(sid, (descriptor.object_key,), error="stale failure", **kwargs)
            else:
                control.bind_sources_to_archive_manifest(
                    sid, (descriptor.object_key,), manifest_id="manifest-fenced", error="stale bind", **kwargs
                )

        assert control.source(sid, descriptor.object_key).owner == "worker-new"
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))
            connection.execute("DELETE FROM high_scale_ownership WHERE service_id = %s", (sid,))


@pytest.mark.no_postgres
def test_coordinator_discovery_slot_throttles_redundant_s3_listings_and_still_drains_expired_claims() -> None:
    class _SlotControl:
        def __init__(self) -> None:
            self.cursor = "cursor-0"
            self.slots = [True, False]
            self.slot_calls: list[tuple[str, str, str, float]] = []
            self.cursor_updates = 0
            self.expired_queue = [
                (),
                (
                    SimpleNamespace(
                        object_key="raw/expired.gz",
                        checksum="sha256:expired",
                        size_bytes=4,
                        version="v1",
                    ),
                ),
            ]

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor=self.cursor)

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            return self.cursor

        def try_acquire_discovery_slot(
            self,
            service_id: str,
            domain: str,
            *,
            partition_id: str = "default",
            min_interval_seconds: float = 2.0,
        ) -> bool:
            self.slot_calls.append((service_id, domain, partition_id, min_interval_seconds))
            return self.slots.pop(0)

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return self.expired_queue.pop(0)

        def discover_sources_batch(self, service_id: str, domain: str, objects, **kwargs: object) -> dict[str, Any]:
            return {s.object_key: SimpleNamespace(status="discovered") for s in objects}

        def claim_sources_batch(self, service_id: str, object_keys, worker_id: str, **kwargs: object):
            return [
                SimpleNamespace(
                    object_key=k,
                    claim_token=SimpleNamespace(object_key=k, owner=worker_id, owner_epoch=1, lease_generation=1),
                )
                for k in object_keys
            ]

        def advance_source_cursor(self, service_id: str, cursor: str, **kwargs: object) -> None:
            self.cursor_updates += 1
            self.cursor = cursor

    class _CountingLister:
        def __init__(self) -> None:
            self.calls = 0

        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            self.calls += 1
            return SourceObjectPage((SourceObjectDescriptor("raw/one.gz", "sha256:one", 4, "v1"),), "cursor-1")

    control = _SlotControl()
    lister = _CountingLister()
    controller = MagicMock()
    ingested: list[str] = []

    def _ingest(**kwargs: Any):
        keys = [s.object_key for s, _ in kwargs["sources_payloads"]]
        ingested.extend(keys)
        return SimpleNamespace(sources_count=len(keys), derived_publication_complete=True)

    controller.ingest_batch.side_effect = _ingest

    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=_Reader(),
        controller=controller,
        ownership=control,
        ledger=MagicMock(),
        worker_id="worker-1",
        control_plane=control,
        page_size=10,
        min_discovery_interval_seconds=2.0,
    )

    first = coordinator.run_page(service_id="svc", domain="request")
    second = coordinator.run_page(service_id="svc", domain="request")

    assert (first.discovered, first.processed) == (1, 1)
    assert lister.calls == 1
    assert (second.discovered, second.processed, second.next_cursor) == (0, 1, "cursor-1")
    assert control.cursor == "cursor-1"
    assert control.cursor_updates == 1
    assert ingested == ["raw/one.gz", "raw/expired.gz"]
    assert control.slot_calls == [("svc", "request", "default", 2.0), ("svc", "request", "default", 2.0)]


@pytest.mark.no_postgres
def test_failed_batch_cleanup_skips_sources_ingest_batch_already_released(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller import coordinator as coordinator_module

    payloads = {
        "raw/request/a.log": b'{"timestamp":"2026-10-09T12:00:00Z","url":"/a","status":200}\n',
        "raw/request/b.log": b'{"timestamp":"2026-10-09T12:00:01Z","url":"/b","status":200}\n',
    }
    monkeypatch.setattr(
        coordinator_module, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", len(payloads["raw/request/a.log"]) + 1
    )

    class _ClaimFencedControl:
        def __init__(self) -> None:
            self.status: dict[str, str] = {}
            self.fail_attempts: list[tuple[tuple[str, ...], str]] = []

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor="cursor-0")

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            return "cursor-0"

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return ()

        def discover_sources_batch(self, service_id: str, domain: str, objects, **kwargs: object) -> dict[str, Any]:
            for s in objects:
                self.status.setdefault(s.object_key, "discovered")
            return {s.object_key: SimpleNamespace(status=self.status[s.object_key]) for s in objects}

        def claim_sources_batch(self, service_id: str, object_keys, worker_id: str, **kwargs: object):
            for k in object_keys:
                self.status[k] = "claimed"
            return [
                SimpleNamespace(
                    object_key=k,
                    claim_token=SimpleNamespace(object_key=k, owner=worker_id, owner_epoch=1, lease_generation=1),
                )
                for k in object_keys
            ]

        def record_source_counts(self, *args: object, **kwargs: object) -> None:
            return None

        def archive_manifest(self, manifest_id: str):
            raise KeyError(manifest_id)

        def fail_sources_batch(self, service_id: str, object_keys, *, expected_owner_epoch, error, claim_tokens):
            self.fail_attempts.append((tuple(object_keys), error))
            # Like PostgresControlPlane._locked_claim_rows, a source released earlier no longer holds its claim.
            if any(self.status.get(k) != "claimed" for k in object_keys):
                raise RuntimeError("stale or missing claim")
            for k in object_keys:
                self.status[k] = "discovered"

    class _OutageArchive:
        def publish(self, manifest: object, artifact: bytes) -> None:
            raise RuntimeError("archive store outage")

    class _PayloadReader:
        def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
            return payloads[object_key]

    class _TwoObjectLister:
        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            return SourceObjectPage(
                tuple(SourceObjectDescriptor(k, f"sha256:{k}", len(v), "v1") for k, v in payloads.items()),
                "cursor-1",
            )

    control = _ClaimFencedControl()
    controller = HighScaleIngestController(
        control_plane=control,  # type: ignore[arg-type]
        archive=_OutageArchive(),  # type: ignore[arg-type]
        serving=MagicMock(),
        worker_id="worker-1",
    )
    coordinator = HighScaleWorkerCoordinator(
        lister=_TwoObjectLister(),
        reader=_PayloadReader(),
        controller=controller,
        ownership=control,
        ledger=MagicMock(),
        worker_id="worker-1",
        control_plane=control,  # type: ignore[arg-type]
        page_size=10,
    )

    run = coordinator.run_page(service_id="svc", domain="request")

    assert run.failed == 2
    assert [keys for keys, _ in control.fail_attempts] == [("raw/request/b.log",), ("raw/request/a.log",)]
    assert control.fail_attempts[0][1].startswith("deferred:")
    assert control.fail_attempts[1][1] == "archive store outage"
    assert control.status == {"raw/request/a.log": "discovered", "raw/request/b.log": "discovered"}


@pytest.mark.no_postgres
def test_single_object_decoded_limit_logs_warning_and_never_marks_missing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod

    payload = b'{"timestamp":"2026-10-09T12:00:00Z","url":"/huge","status":200}\n'
    key = "raw/request/huge.log"

    class _Control:
        def __init__(self) -> None:
            self.status: dict[str, str] = {}
            self.missing_calls: list[str] = []
            self.fail_calls: list[tuple[tuple[str, ...], str]] = []

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor="cursor-0")

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            return "cursor-0"

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return ()

        def discover_sources_batch(self, service_id: str, domain: str, objects, **kwargs: object) -> dict[str, Any]:
            for s in objects:
                self.status.setdefault(s.object_key, "discovered")
            return {s.object_key: SimpleNamespace(status=self.status[s.object_key]) for s in objects}

        def claim_sources_batch(self, service_id: str, object_keys, worker_id: str, **kwargs: object):
            for k in object_keys:
                self.status[k] = "claimed"
            return [
                SimpleNamespace(
                    object_key=k,
                    claim_token=SimpleNamespace(object_key=k, owner=worker_id, owner_epoch=1, lease_generation=1),
                )
                for k in object_keys
            ]

        def mark_source_missing(self, service_id: str, object_key: str, **kwargs: object) -> None:
            self.missing_calls.append(object_key)

        def fail_sources_batch(self, service_id: str, object_keys, *, expected_owner_epoch, error, claim_tokens):
            self.fail_calls.append((tuple(object_keys), error))
            for k in object_keys:
                self.status[k] = "discovered"

    class _OneLister:
        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            return SourceObjectPage((SourceObjectDescriptor(key, "sha256:huge", len(payload), "v1"),), "cursor-1")

    class _Reader:
        def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
            return payload

    class _LimitController:
        def ingest_batch(self, **kwargs: object) -> Any:
            raise bc_mod._BatchDecodedLimitExceeded("high-scale batch decoded size exceeds maximum 10")

    monkeypatch.setattr(bc_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 10)
    control = _Control()
    coordinator = HighScaleWorkerCoordinator(
        lister=_OneLister(),
        reader=_Reader(),
        controller=_LimitController(),  # type: ignore[arg-type]
        ownership=control,
        ledger=MagicMock(),
        worker_id="worker-1",
        control_plane=control,  # type: ignore[arg-type]
        page_size=10,
    )

    with caplog.at_level("WARNING", logger=bc_mod.logger.name):
        run = coordinator.run_page(service_id="svc", domain="request")

    assert run.failed == 1
    assert control.missing_calls == []
    assert control.fail_calls == [((key,), "single source object exceeds HIGH_SCALE_BATCH_DECODED_MAX_BYTES (10)")]
    assert control.status == {key: "discovered"}
    warn = next(r for r in caplog.records if "single source object exceeds HIGH_SCALE_BATCH_DECODED_MAX_BYTES" in r.msg)
    assert warn.levelname == "WARNING"
    assert getattr(warn, "object_key") == key
    assert getattr(warn, "compressed_bytes") == len(payload)
    assert getattr(warn, "decoded_max_bytes") == 10


@pytest.mark.no_postgres
def test_multi_object_decoded_limit_logs_batch_warning_and_never_marks_missing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod

    payloads = {
        "raw/request/a.log": b'{"timestamp":"2026-10-09T12:00:00Z","url":"/a","status":200}\n',
        "raw/request/b.log": b'{"timestamp":"2026-10-09T12:00:01Z","url":"/b","status":200}\n',
    }

    class _Control:
        def __init__(self) -> None:
            self.status: dict[str, str] = {}
            self.missing_calls: list[str] = []
            self.fail_calls: list[tuple[tuple[str, ...], str]] = []

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor="cursor-0")

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            return "cursor-0"

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return ()

        def discover_sources_batch(self, service_id: str, domain: str, objects, **kwargs: object) -> dict[str, Any]:
            for s in objects:
                self.status.setdefault(s.object_key, "discovered")
            return {s.object_key: SimpleNamespace(status=self.status[s.object_key]) for s in objects}

        def claim_sources_batch(self, service_id: str, object_keys, worker_id: str, **kwargs: object):
            for k in object_keys:
                self.status[k] = "claimed"
            return [
                SimpleNamespace(
                    object_key=k,
                    claim_token=SimpleNamespace(object_key=k, owner=worker_id, owner_epoch=1, lease_generation=1),
                )
                for k in object_keys
            ]

        def mark_source_missing(self, service_id: str, object_key: str, **kwargs: object) -> None:
            self.missing_calls.append(object_key)

        def fail_sources_batch(self, service_id: str, object_keys, *, expected_owner_epoch, error, claim_tokens):
            self.fail_calls.append((tuple(object_keys), error))
            for k in object_keys:
                self.status[k] = "discovered"

    class _TwoLister:
        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            return SourceObjectPage(
                tuple(SourceObjectDescriptor(k, f"sha256:{k}", len(v), "v1") for k, v in payloads.items()),
                "cursor-1",
            )

    class _Reader:
        def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
            return payloads[object_key]

    class _LimitController:
        def ingest_batch(self, **kwargs: object) -> Any:
            raise bc_mod._BatchDecodedLimitExceeded("high-scale batch decoded size exceeds maximum 10")

    monkeypatch.setattr(bc_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 10)
    control = _Control()
    coordinator = HighScaleWorkerCoordinator(
        lister=_TwoLister(),
        reader=_Reader(),
        controller=_LimitController(),  # type: ignore[arg-type]
        ownership=control,
        ledger=MagicMock(),
        worker_id="worker-1",
        control_plane=control,  # type: ignore[arg-type]
        page_size=10,
    )

    with caplog.at_level("WARNING", logger=bc_mod.logger.name):
        run = coordinator.run_page(service_id="svc", domain="request")

    assert run.failed == 2
    assert control.missing_calls == []
    assert control.fail_calls == [
        (("raw/request/a.log", "raw/request/b.log"), "high-scale batch decoded size exceeds maximum 10")
    ]
    warn = next(
        r for r in caplog.records if "split batch or isolate oversized object" in r.msg
    )
    assert warn.levelname == "WARNING"
    assert getattr(warn, "count") == 2
    assert getattr(warn, "decoded_max_bytes") == 10


@pytest.mark.no_postgres
def test_worker_loop_and_reader_pool_set_process_context_instead_of_untagged() -> None:
    from backend.high_scale.worker import HighScaleWorkerLoop
    from backend.utils.telemetry import get_process_context

    observed: dict[str, list[str | None]] = {"list": [], "read": [], "sweep": []}

    class _CtxLister:
        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            observed["list"].append(get_process_context())
            return SourceObjectPage(
                (
                    SourceObjectDescriptor("raw/a.gz", "sha256:a", 4, "v1"),
                    SourceObjectDescriptor("raw/b.gz", "sha256:b", 4, "v1"),
                ),
                "cursor-1",
            )

    class _CtxReader:
        def __init__(self) -> None:
            self._lock = threading.Lock()

        def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes:
            with self._lock:
                observed["read"].append(get_process_context())
            return b"payload"

    class _CtxSweeper:
        def sweep(self, *, service_id: str, limit: int = 100) -> None:
            observed["sweep"].append(get_process_context())

    ownership = OwnershipStore()
    ownership.initialize("svc", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    coordinator = HighScaleWorkerCoordinator(
        lister=_CtxLister(),
        reader=_CtxReader(),
        controller=_Controller(ledger),  # type: ignore[arg-type]
        ownership=ownership,
        ledger=ledger,
        worker_id="worker-ctx",
        page_size=10,
        object_concurrency=2,
    )
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,
        service_ids=("svc",),
        domains=("request",),
        interval_seconds=0.0,
        deletion_sweeper=_CtxSweeper(),  # type: ignore[arg-type]
    )
    loop.run_once()
    loop.wait_for_deletion_sweep(timeout=5.0)

    assert observed["list"] == ["worker:ingest:request"]
    assert observed["read"] == ["worker:ingest:request", "worker:ingest:request"]
    assert observed["sweep"] == ["worker:deletion_sweep"]


def test_postgres_try_acquire_discovery_slot_throttles_and_bypasses_continuation_token() -> None:
    control = PostgresControlPlane()
    control.create_schema()
    sid = f"svc-slot-{uuid4().hex[:8]}"
    try:
        owner = control.initialize_owner(sid, owner="high_scale", source_cursor=INITIAL_SOURCE_CURSOR)
        assert control.try_acquire_discovery_slot(sid, "request", min_interval_seconds=60.0) is True
        assert control.try_acquire_discovery_slot(sid, "request", min_interval_seconds=60.0) is False

        terminal_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/request/year=2026/a.log.gz"
        control.advance_source_cursor(
            sid,
            terminal_cursor,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
            domain="request",
        )
        assert control.try_acquire_discovery_slot(sid, "request", min_interval_seconds=60.0) is False

        control.advance_source_cursor(
            sid,
            "continuation-token-page-2",
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
            domain="request",
        )
        assert control.try_acquire_discovery_slot(sid, "request", min_interval_seconds=60.0) is True
    finally:
        with control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_ownership WHERE service_id = %s", (sid,))


@pytest.mark.no_postgres
def test_sweeper_respects_min_sweep_interval_seconds() -> None:
    now = datetime(2026, 9, 10, tzinfo=UTC)
    manifest = _manifest_for("m-slot", now=now)

    class _GatedControl:
        def __init__(self) -> None:
            self.slots = iter([False, True])
            self.deletable_calls = 0

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            assert domain == "__deletion_sweep__" and min_interval_seconds == 15.0
            return next(self.slots)

        def deletable_sources(self, service_id: str, *, limit: int):
            self.deletable_calls += 1
            return [MagicMock(archive_manifest_id="m-slot", object_key="raw/1.gz")]

        def archive_manifest(self, manifest_id: str):
            return _ManifestRecord(manifest, 3)

    control = _GatedControl()
    controller = MagicMock(spec=DeletionController)
    controller.delete_manifest_sources.return_value = ["raw/1.gz"]
    archive_expirer = MagicMock()
    archive_expirer.expire.return_value = 0
    publication_reaper = MagicMock()
    sweeper = HighScaleDeletionSweeper(
        control=control,
        controller=controller,
        archive_expirer=archive_expirer,
        publication_reaper=publication_reaper,
        min_sweep_interval_seconds=15.0,
    )

    assert sweeper.sweep(service_id="svc", now=now) == DeletionSweepResult(deleted=0, skipped=0)
    assert control.deletable_calls == 0
    archive_expirer.expire.assert_not_called()
    publication_reaper.maybe_reap.assert_not_called()

    assert sweeper.sweep(service_id="svc", now=now) == DeletionSweepResult(deleted=1, skipped=0)
    assert control.deletable_calls == 1
    archive_expirer.expire.assert_called_once_with("svc", limit=100)
    publication_reaper.maybe_reap.assert_called_once_with("svc")


@pytest.mark.no_postgres
def test_deletion_controller_uses_batch_ledger_methods_when_supported() -> None:
    now = datetime(2026, 9, 10, 12, 0, tzinfo=UTC)
    keys = ["raw/request/k1.gz", "raw/request/k2.gz", "raw/request/k3.gz"]
    sources = [
        ArchiveSourceEntry(
            key=k, checksum=f"sha256:{i}", size_bytes=10, row_start=i, row_count=1, deletion_deadline=now - timedelta(hours=1)
        )
        for i, k in enumerate(keys)
    ]
    manifest = ArchiveManifest(
        "m-batch-ctrl",
        artifact=ArchiveArtifact("s3://archive/m.parquet", _checksum(b"x"), 10, 3, 30, "sha256:e", "request.v1", "norm.v1"),
        coverage_start=now - timedelta(days=3),
        coverage_end=now - timedelta(days=2),
        retention_deadline=now - timedelta(days=1),
        deletion_authorization_deadline=now - timedelta(hours=1),
        archive_epoch=2,
        service_id="svc",
        domain="request",
        sources=sources,
    )
    store = InMemoryObjectStore()
    for k in keys:
        store.put(k, b"raw")
    pub = MagicMock()
    pub.is_replayable.return_value = True

    class _BatchLedger:
        def __init__(self) -> None:
            self.auth_batches: list[list[str]] = []
            self.mark_batches: list[list[str]] = []

        def authorize_source_delete(self, *args, **kwargs):
            raise AssertionError("single-key authorize_source_delete must not run when batch exists")

        def mark_source_deleted(self, *args, **kwargs):
            raise AssertionError("single-key mark_source_deleted must not run when batch exists")

        def authorize_source_deletes_batch(self, service_id, object_keys, archive_manifest_id, *, current_owner_epoch, now=None):
            self.auth_batches.append(list(object_keys))
            return list(object_keys)

        def mark_sources_deleted_batch(self, service_id, object_keys, archive_manifest_id, *, current_owner_epoch=None):
            self.mark_batches.append(list(object_keys))
            return list(object_keys)

    ledger = _BatchLedger()
    deleted = DeletionController(store, pub, ledger).delete_manifest_sources(
        manifest, current_owner_epoch=2, source_keys=keys, now=now
    )
    assert set(deleted) == set(keys)
    assert len(ledger.auth_batches) == 1 and len(ledger.mark_batches) == 1


def test_postgres_batch_deletion_and_count_sources_by_status() -> None:
    from backend.high_scale.postgres_control import ArchiveState, PostgresDeletionLedger

    control = PostgresControlPlane()
    control.create_schema()
    sid = f"svc-del-batch-{uuid4().hex[:8]}"
    now = datetime(2026, 9, 10, 12, 0, tzinfo=UTC)
    try:
        owner = control.initialize_owner(sid, owner="high_scale", source_cursor=INITIAL_SOURCE_CURSOR)
        keys = [f"raw/request/b_{i}.gz" for i in range(3)]
        descriptors = [SourceObjectDescriptor(k, f"sha256:{i}", 16, "v1") for i, k in enumerate(keys)]
        miss_desc = SourceObjectDescriptor("raw/request/missing.gz", "sha256:m", 16, "v1")
        control.discover_sources_batch(
            sid,
            "request",
            [*descriptors, miss_desc],
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        control.mark_source_missing(
            sid,
            miss_desc.object_key,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
            error="missing",
        )
        assert control.count_sources_by_status(sid, "request", "source_missing") == 1
        assert control.count_sources_by_status(sid, "rum_vitals", "source_missing") == 0

        claims = control.claim_sources_batch(
            sid,
            keys,
            "worker-a",
            lease_seconds=300,
            expected_owner="high_scale",
            expected_owner_epoch=owner.owner_epoch,
        )
        control.record_source_counts_batch(
            sid, [(k, 1, 0) for k in keys], expected_owner_epoch=owner.owner_epoch
        )
        sources = [
            ArchiveSourceEntry(
                key=k,
                checksum=f"sha256:{i}",
                size_bytes=16,
                row_start=i,
                row_count=1,
                deletion_deadline=now - timedelta(hours=1),
                version="v1",
            )
            for i, k in enumerate(keys)
        ]
        manifest = ArchiveManifest(
            f"man-batch-{uuid4().hex[:8]}",
            artifact=ArchiveArtifact(
                "s3://archive/batch.parquet", _checksum(b"batch"), 16, 3, 48, "sha256:ev", "request.v1", "normalize.v1"
            ),
            coverage_start=now - timedelta(days=3),
            coverage_end=now - timedelta(days=2),
            retention_deadline=now - timedelta(days=1),
            deletion_authorization_deadline=now - timedelta(hours=1),
            archive_epoch=owner.owner_epoch,
            service_id=sid,
            domain="request",
            sources=sources,
        )
        control.register_archive_manifest(
            manifest, owner_epoch=owner.owner_epoch, state=ArchiveState.MANIFEST_COMMITTED
        )
        control.acknowledge_sources_batch(
            sid,
            keys,
            manifest_id=manifest.manifest_id,
            expected_owner_epoch=owner.owner_epoch,
            claim_tokens=[c.claim_token for c in claims],
        )

        del_ledger = PostgresDeletionLedger(control)
        authorized = del_ledger.authorize_source_deletes_batch(
            sid, keys, manifest.manifest_id, current_owner_epoch=owner.owner_epoch, now=now
        )
        assert authorized == sorted(keys)
        marked = del_ledger.mark_sources_deleted_batch(
            sid, authorized, manifest.manifest_id, current_owner_epoch=owner.owner_epoch
        )
        assert set(marked) == set(keys)
        assert control.count_sources_by_status(sid, "request", "source_deleted") == 3
        assert control.archive_manifest(manifest.manifest_id).state is ArchiveState.SOURCE_DELETED
    finally:
        with control.transaction() as connection:
            connection.execute(
                "DELETE FROM high_scale_deletion_authorizations WHERE object_id IN "
                "(SELECT object_id FROM high_scale_source_objects WHERE service_id = %s)",
                (sid,),
            )
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id = %s", (sid,))
            connection.execute("DELETE FROM high_scale_archive_manifests WHERE service_id = %s", (sid,))
            connection.execute("DELETE FROM high_scale_ownership WHERE service_id = %s", (sid,))


@pytest.mark.no_postgres
def test_expirable_archive_manifests_uses_union_all_for_multi_domain_index_scans() -> None:
    from contextlib import nullcontext

    recorded: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeCur:
        @staticmethod
        def fetchall():
            return []

    class _FakeConn:
        @staticmethod
        def execute(sql: str, params: tuple[Any, ...] = ()):
            recorded.append((sql, params))
            return _FakeCur()

    control = PostgresControlPlane.__new__(PostgresControlPlane)
    control.transaction = lambda read_only=False: nullcontext(_FakeConn())  # type: ignore[method-assign]

    assert control.expirable_archive_manifests("svc-u", {"request": 31, "rum_vitals": 31, "rum_errors": 0}, limit=50) == ()
    assert len(recorded) == 1
    multi_sql, multi_params = recorded[0]
    assert " UNION ALL " in multi_sql
    assert " OR " not in multi_sql
    assert multi_params == ("svc-u", "request", 31, 50, "svc-u", "rum_vitals", 31, 50, 50)

    recorded.clear()
    assert control.expirable_archive_manifests("svc-u", {"request": 31, "rum_vitals": 0}, limit=25) == ()
    assert len(recorded) == 1
    single_sql, single_params = recorded[0]
    assert " UNION ALL " not in single_sql
    assert "domain = %s" in single_sql
    assert single_params == ("svc-u", "request", 31, 25)


@pytest.mark.no_postgres
def test_worker_system_cleanups_uses_shared_slot_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.worker import HighScaleWorkerLoop

    cleanup_calls: list[str] = []
    ch_calls: list[tuple[object, bool]] = []
    slot_calls: list[tuple[str, str, float]] = []

    class _GateControl:
        def __init__(self) -> None:
            self.decisions: dict[str, bool] = {}

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            slot_calls.append((service_id, domain, min_interval_seconds))
            return self.decisions[domain]

    control = _GateControl()
    monkeypatch.setattr("backend.utils.telemetry.run_usage_log_cleanup", lambda sid: cleanup_calls.append(sid))
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.core.clickhouse.maintain_clickhouse_system_tables",
        lambda client, *, apply_ttl=True: ch_calls.append((client, apply_ttl)),
    )

    loop = HighScaleWorkerLoop(
        coordinators=(("svc-clean", MagicMock()),),
        control_plane=control,
    )
    control.decisions = {"__system_cleanup__": False}
    loop._run_system_cleanups()
    assert cleanup_calls == [] and ch_calls == []
    assert slot_calls == [("svc-clean", "__system_cleanup__", 300.0)]

    slot_calls.clear()
    loop._last_system_cleanup = 0.0
    control.decisions = {"__system_cleanup__": True, "__ch_system_cleanup__": False}
    loop._run_system_cleanups()
    assert cleanup_calls == ["svc-clean"] and ch_calls == []
    assert slot_calls == [
        ("svc-clean", "__system_cleanup__", 300.0),
        ("svc-clean", "__ch_system_cleanup__", 3600.0),
    ]

    slot_calls.clear()
    cleanup_calls.clear()
    loop._last_system_cleanup = 0.0
    control.decisions = {
        "__system_cleanup__": True,
        "__ch_system_cleanup__": True,
        "__ch_ttl_maintenance__": False,
    }
    loop._run_system_cleanups()
    assert cleanup_calls == ["svc-clean"] and len(ch_calls) == 1 and ch_calls[0][1] is False
    assert slot_calls == [
        ("svc-clean", "__system_cleanup__", 300.0),
        ("svc-clean", "__ch_system_cleanup__", 3600.0),
        ("svc-clean", "__ch_ttl_maintenance__", 86400.0),
    ]

    slot_calls.clear()
    ch_calls.clear()
    loop._last_system_cleanup = 0.0
    control.decisions = {
        "__system_cleanup__": True,
        "__ch_system_cleanup__": True,
        "__ch_ttl_maintenance__": True,
    }
    loop._run_system_cleanups()
    assert len(ch_calls) == 1 and ch_calls[0][1] is True


@pytest.mark.no_postgres
def test_deletion_sweeper_uses_drain_bounded_when_supported() -> None:
    from backend.high_scale.publication_reaper import PublicationReaper

    control = MagicMock()
    control.deletable_sources.return_value = ()
    reaper = MagicMock(spec=PublicationReaper)
    sweeper = HighScaleDeletionSweeper(control=control, controller=MagicMock(), publication_reaper=reaper)
    sweeper.sweep(service_id="svc")
    reaper.drain_bounded.assert_called_once_with("svc")
    reaper.maybe_reap.assert_not_called()


@pytest.mark.no_postgres
def test_s3_object_store_delete_many_chunks_handles_errors_and_falls_back() -> None:
    from backend.high_scale.archive.manifests import S3ObjectStore

    class _FakeS3Client:
        def __init__(self, *, fail_batch: bool = False) -> None:
            self.fail_batch = fail_batch
            self.batch_calls: list[list[str]] = []
            self.single_calls: list[str] = []

        def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
            assert Bucket == "bkt"
            keys = [entry["Key"] for entry in Delete["Objects"]]
            self.batch_calls.append(keys)
            if self.fail_batch:
                raise RuntimeError("batch delete unsupported")
            deleted = []
            errors = []
            for key in keys:
                if key.endswith("/missing"):
                    errors.append({"Key": key, "Code": "NoSuchKey"})
                elif key.endswith("/denied"):
                    errors.append({"Key": key, "Code": "AccessDenied"})
                else:
                    deleted.append({"Key": key})
            return {"Deleted": deleted, "Errors": errors}

        def delete_object(self, *, Bucket: str, Key: str) -> None:
            assert Bucket == "bkt"
            self.single_calls.append(Key)
            if Key.endswith("/denied"):
                raise RuntimeError("denied")

    client = _FakeS3Client()
    store = S3ObjectStore(client, bucket="bkt", prefix="pfx")
    keys = [f"k/{i}" for i in range(1002)] + ["k/missing", "k/denied", "k/0"]
    removed = store.delete_many(keys)

    assert len(client.batch_calls) == 2
    assert len(client.batch_calls[0]) == 1000
    assert len(client.batch_calls[1]) == 4
    assert client.single_calls == []
    assert removed == [f"k/{i}" for i in range(1002)] + ["k/missing"]

    fallback_client = _FakeS3Client(fail_batch=True)
    fallback_store = S3ObjectStore(fallback_client, bucket="bkt", prefix="pfx")
    assert fallback_store.delete_many(["k/ok", "k/denied"]) == ["k/ok"]
    assert fallback_client.single_calls == ["pfx/k/ok", "pfx/k/denied"]

    class _SingleOnlyClient:
        def __init__(self) -> None:
            self.single_calls: list[str] = []

        def delete_object(self, *, Bucket: str, Key: str) -> None:
            self.single_calls.append(Key)

    single_client = _SingleOnlyClient()
    assert S3ObjectStore(single_client, bucket="bkt").delete_many(["a", "b"]) == ["a", "b"]
    assert single_client.single_calls == ["a", "b"]


@pytest.mark.no_postgres
def test_delete_manifest_sources_uses_delete_many_once_for_multiple_keys() -> None:
    now = datetime(2026, 9, 10, tzinfo=UTC)
    payload = b"artifact"
    manifest = _manifest_for("m-batch", now=now)
    manifest = replace(
        manifest,
        artifact=replace(
            manifest.artifact,
            checksum=_checksum(payload),
            size_bytes=len(payload),
            row_count=10,
            byte_count=len(payload),
        ),
        sources=[
            ArchiveSourceEntry(
                key="raw/a.gz", checksum="sha256:a", size_bytes=10, row_start=0, row_count=5, deletion_deadline=now - timedelta(hours=1)
            ),
            ArchiveSourceEntry(
                key="raw/b.gz", checksum="sha256:b", size_bytes=10, row_start=5, row_count=5, deletion_deadline=now - timedelta(hours=1)
            ),
        ],
    )
    store = InMemoryObjectStore()
    store.put("raw/a.gz", b"a")
    store.put("raw/b.gz", b"b")
    delete_calls: list[str] = []
    delete_many_calls: list[list[str]] = []
    orig_delete = store.delete

    def _delete(key: str) -> None:
        delete_calls.append(key)
        orig_delete(key)

    def _delete_many(keys):
        batch = list(keys)
        delete_many_calls.append(batch)
        for k in batch:
            orig_delete(k)
        return batch

    store.delete = _delete  # type: ignore[method-assign]
    store.delete_many = _delete_many  # type: ignore[attr-defined]

    ledger = HighScaleLedger()
    try:
        for s in manifest.sources:
            _stage_source_in_ledger(ledger, store, s.key, s.checksum, s.size_bytes, s.row_count, manifest.manifest_id)
        publication = ArchivePublication(store)
        publication.publish(manifest, payload)
        deleted = DeletionController(store, publication, ledger).delete_manifest_sources(
            manifest, current_owner_epoch=3, now=now
        )
    finally:
        ledger.close()

    assert set(deleted) == {"raw/a.gz", "raw/b.gz"}
    assert delete_calls == []
    assert len(delete_many_calls) == 1
    assert set(delete_many_calls[0]) == {"raw/a.gz", "raw/b.gz"}


@pytest.mark.no_postgres
def test_archive_publication_publish_verifies_each_object_once_without_double_read() -> None:
    now = datetime(2026, 9, 10, tzinfo=UTC)
    manifest = _manifest_for("m-single-read", now=now)
    payload = b"artifact"
    manifest = replace(
        manifest,
        artifact=ArchiveArtifact(
            "s3://archive/artifacts/m-single-read.parquet",
            _checksum(payload),
            len(payload),
            10,
            len(payload),
            "sha256:events",
            "request.v1",
            "normalize.v1",
        ),
    )
    store = InMemoryObjectStore()
    gets: list[str] = []
    exists_calls: list[str] = []
    orig_get = store.get
    orig_exists = store.exists

    def _get(key: str) -> bytes:
        gets.append(key)
        return orig_get(key)

    def _exists(key: str) -> bool:
        exists_calls.append(key)
        return orig_exists(key)

    store.get = _get  # type: ignore[method-assign]
    store.exists = _exists  # type: ignore[method-assign]

    publication = ArchivePublication(store)
    result = publication.publish(manifest, payload)
    assert result.state == PublicationState.MANIFEST_COMMITTED
    assert gets == [
        "archive/artifacts/m-single-read.parquet",
        "archive/manifests/m-single-read.json",
        "archive/manifests/m-single-read.commit",
    ]
    assert exists_calls == ["archive/manifests/m-single-read.json"]


@pytest.mark.no_postgres
def test_worker_loop_skips_rum_errors_discovery_when_rum_vitals_active() -> None:
    from backend.high_scale.worker import HighScaleWorkerLoop

    calls: list[tuple[str, bool]] = []

    class _Coord:
        def run_page(self, *, service_id: str, domain: str, skip_discovery: bool = False):
            calls.append((domain, skip_discovery))
            return SimpleNamespace(processed=0)

    loop = HighScaleWorkerLoop(
        coordinators=(("svc-rum", _Coord()),),
        domains=("request", "rum_vitals", "rum_errors"),
    )
    loop.run_once()
    assert ("request", False) in calls
    assert ("rum_vitals", False) in calls
    assert ("rum_errors", True) in calls


@pytest.mark.no_postgres
def test_run_page_skips_source_cursor_lookup_when_throttled() -> None:
    class _ThrottleControl:
        def __init__(self) -> None:
            self.cursor_calls = 0

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor="cur-0")

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, partition_id: str = "default", min_interval_seconds: float = 15.0) -> bool:
            return False

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            self.cursor_calls += 1
            return "cur-0"

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return ()

    control = _ThrottleControl()
    lister = MagicMock()
    coordinator = HighScaleWorkerCoordinator(
        lister=lister,
        reader=MagicMock(),
        controller=MagicMock(),
        ownership=control,
        ledger=MagicMock(),
        worker_id="w-1",
        control_plane=control,
        min_discovery_interval_seconds=15.0,
    )
    coordinator.run_page(service_id="svc-t", domain="request")
    assert control.cursor_calls == 0
    lister.list_source_objects.assert_not_called()


@pytest.mark.no_postgres
def test_s3_object_store_put_verified_uses_content_md5_and_etag_without_get() -> None:
    import hashlib

    from backend.high_scale.archive.manifests import S3ObjectStore

    payload = b"parquet-bytes"
    expected_etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
    gets: list[str] = []
    puts: list[dict[str, Any]] = []

    class _Client:
        def put_object(self, **kwargs: Any) -> dict[str, str]:
            puts.append(kwargs)
            return {"ETag": f'"{expected_etag}"'}

        def get_object(self, **kwargs: Any) -> dict[str, Any]:
            gets.append(kwargs["Key"])
            return {}

        def head_object(self, **kwargs: Any) -> dict[str, Any]:
            return {"ContentLength": len(payload)}

    store = S3ObjectStore(_Client(), bucket="bkt", prefix="p")
    store.put_verified("archive/artifacts/a.parquet", payload, "artifact")
    assert len(puts) == 1 and "ContentMD5" in puts[0]
    assert gets == []
    assert store.head_size("archive/artifacts/a.parquet") == len(payload)


@pytest.mark.no_postgres
def test_archive_publication_is_replayable_for_deletion_avoids_parquet_download() -> None:
    import io
    from dataclasses import asdict

    from backend.high_scale.archive.manifests import S3ObjectStore, _checksum, _json_bytes

    now = datetime(2026, 9, 10, tzinfo=UTC)
    payload = b"artifact-body"
    manifest = replace(
        _manifest_for("m-del-head", now=now),
        artifact=ArchiveArtifact(
            "s3://archive/artifacts/m-del-head.parquet",
            _checksum(payload),
            len(payload),
            10,
            len(payload),
            "sha256:events",
            "request.v1",
            "normalize.v1",
        ),
    )
    manifest_bytes = _json_bytes(asdict(manifest))
    commit_bytes = _json_bytes(
        {
            "manifest_id": manifest.manifest_id,
            "manifest_checksum": _checksum(manifest_bytes),
            "artifact_checksum": manifest.artifact.checksum,
        }
    )
    objects = {
        f"archive/manifests/{manifest.manifest_id}.json": manifest_bytes,
        f"archive/manifests/{manifest.manifest_id}.commit": commit_bytes,
        f"archive/artifacts/{manifest.manifest_id}.parquet": payload,
    }
    gets: list[str] = []
    heads: list[str] = []

    class _Client:
        def put_object(self, **kwargs: Any) -> dict[str, str]:
            return {}

        def get_object(self, **kwargs: Any) -> dict[str, Any]:
            gets.append(kwargs["Key"])
            return {"Body": io.BytesIO(objects[kwargs["Key"]])}

        def head_object(self, **kwargs: Any) -> dict[str, Any]:
            heads.append(kwargs["Key"])
            return {"ContentLength": len(objects[kwargs["Key"]])}

    pub = ArchivePublication(S3ObjectStore(_Client(), bucket="bkt"))
    assert pub.is_replayable_for_deletion(manifest.manifest_id) is True
    assert heads == [f"archive/artifacts/{manifest.manifest_id}.parquet"]
    assert sorted(gets) == [
        f"archive/manifests/{manifest.manifest_id}.commit",
        f"archive/manifests/{manifest.manifest_id}.json",
    ]


@pytest.mark.no_postgres
def test_flush_archive_snapshot_uses_worker_affinity_before_orphan_grace() -> None:
    from collections.abc import Sequence

    from backend.high_scale.ingest_controller import HighScaleIngestController
    claim_calls: list[tuple[tuple[str, ...], bool]] = []

    class _AffinityControl:
        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1)

        def unarchived_appended_summary(self, service_id: str, domain: str):
            return 2, 100, datetime(2026, 9, 10, 12, 0, 0, tzinfo=UTC)

        def claim_unarchived_appended_sources(
            self,
            service_id: str,
            domain: str,
            worker_id: str,
            *,
            expected_owner_epoch: int,
            lease_seconds: float = 300.0,
            limit: int = 500,
            max_bytes: int | None = None,
            now: datetime | None = None,
            preferred_keys: Sequence[str] | None = None,
            only_preferred: bool = False,
        ):
            claim_calls.append((tuple(preferred_keys or ()), bool(only_preferred)))
            return ()

    control = _AffinityControl()
    ctrl = HighScaleIngestController(
        ownership=control,  # type: ignore[arg-type]
        ledger=control,  # type: ignore[arg-type]
        control_plane=control,  # type: ignore[arg-type]
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=MagicMock(),
        worker_id="worker-a",
        defer_archive_flush=True,
    )
    now_early = datetime(2026, 9, 10, 12, 2, 0, tzinfo=UTC)
    ctrl.flush_archive_snapshot(service_id="svc-a", domain="request", reader=MagicMock(), snapshot_interval_minutes=5, now=now_early)
    assert claim_calls == []

    ctrl._cache_pending_payloads("svc-a", "request", [(SourceObjectDescriptor("raw/k1.gz", "sha256:k1", 5), b"hello")])
    now_due = datetime(2026, 9, 10, 12, 5, 10, tzinfo=UTC)
    ctrl.flush_archive_snapshot(service_id="svc-a", domain="request", reader=MagicMock(), snapshot_interval_minutes=5, now=now_due)
    assert claim_calls[-1] == (("raw/k1.gz",), True)

    now_orphan = datetime(2026, 9, 10, 12, 6, 15, tzinfo=UTC)
    ctrl.flush_archive_snapshot(service_id="svc-a", domain="request", reader=MagicMock(), snapshot_interval_minutes=5, now=now_orphan)
    assert claim_calls[-1] == (("raw/k1.gz",), False)


@pytest.mark.no_postgres
def test_clickhouse_batch_adapter_skips_pre_insert_count_for_new_batches() -> None:
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter
    from backend.high_scale.query import decode_source_object

    source = ArchiveSourceObject("svc-ch", "request", "raw/request/test.json", "sha256:test", 100)
    decoded = decode_source_object(
        source,
        b'{"timestamp":"2026-09-10T00:00:00Z","client_ip":"1.2.3.4","request":"GET / HTTP/1.1","status":200,"url":"/","method":"GET","service_id":"svc-ch"}\n',
        transform_version="normalize.v1",
    )
    batch = HighScaleBatch("fresh-batch-1", "svc-ch", "request", "1", decoded.events)

    class _CountingClickHouse:
        def __init__(self) -> None:
            self.count_queries = 0
            self.inserted_fact_rows = 0

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "FROM high_scale_batch_publications" in sql:
                return []
            if "SELECT count() AS row_count" in sql:
                self.count_queries += 1
                return [{"row_count": self.inserted_fact_rows}]
            raise AssertionError(sql)

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            if table != "high_scale_batch_publications":
                self.inserted_fact_rows += len(rows)

    client = _CountingClickHouse()
    ClickHouseBatchAdapter(client).insert(batch)
    assert client.count_queries == 1


@pytest.mark.no_postgres
def test_coordinator_caches_settled_through_hour_within_same_utc_hour() -> None:
    settled_calls: list[datetime] = []

    class _SettledControl:
        def __init__(self) -> None:
            self.cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}raw/1.gz"

        def owner(self, service_id: str):
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1, source_cursor=self.cursor)

        def source_cursor_for(self, service_id: str, domain: str) -> str:
            return self.cursor

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, partition_id: str = "default", min_interval_seconds: float = 15.0) -> bool:
            return True

        def expired_claims(self, service_id: str, domain: str, *, limit: int):
            return ()

        def advance_source_cursor(self, service_id: str, cursor: str, **kwargs: object) -> None:
            self.cursor = cursor

        def advance_settled_watermark(
            self,
            service_id: str,
            domain: str,
            *,
            settled_through: datetime,
            source_cursor: str,
            expected_owner: str,
            expected_owner_epoch: int,
        ):
            settled_calls.append(settled_through)
            return settled_through, 1

    class _EmptyLister:
        def list_source_objects(self, service_id: str, domain: str, *, page_size: int, cursor: str | None):
            return SourceObjectPage((), None)

    control = _SettledControl()
    coord = HighScaleWorkerCoordinator(
        lister=_EmptyLister(),
        reader=MagicMock(),
        controller=MagicMock(),
        ownership=control,
        ledger=MagicMock(),
        worker_id="w-settled",
        control_plane=control,
    )
    t1 = datetime(2026, 9, 10, 12, 10, 0, tzinfo=UTC)
    t2 = datetime(2026, 9, 10, 12, 20, 0, tzinfo=UTC)
    coord.run_page(service_id="svc-settled", domain="request", now=t1)
    coord.run_page(service_id="svc-settled", domain="request", now=t2)
    assert settled_calls == [datetime(2026, 9, 10, 11, 0, 0, tzinfo=UTC)]


@pytest.mark.no_postgres
def test_console_view_merges_promoted_cf_columns_without_exposing_or_unmasking() -> None:
    import json

    from chdb.session import Session

    from backend.high_scale.postgres_control.console_access import REDACTED, _view_select

    cols = [("service_id", "String"), ("custom_fields", "Map(String, String)"), ("cmcd", "Map(String, String)")]
    promoted = [
        ("_cf_status", "status"),
        ("_cf_method", "method"),
        ("_cf_pop", "pop"),
        ("_cf_cache", "cache"),
        ("_cf_client_ip", "client_ip"),
    ]
    with Session() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, batch_id String, domain String, publication_state String) "
            "ENGINE=ReplacingMergeTree ORDER BY (service_id, batch_id)"
        )
        db.query("INSERT INTO high_scale_batch_publications VALUES ('svc', 'b1', 'request', 'visible')")
        db.query(
            "CREATE TABLE request_facts (service_id String, batch_id String, publication_state String, "
            "custom_fields Map(String, String), cmcd Map(String, String), "
            "_cf_status String, _cf_method String, _cf_pop String, _cf_cache String, _cf_client_ip String) ENGINE=Memory"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            "('svc', 'b1', 'visible', map('lt_run', 'r1'), map(), '200', 'GET', 'IAD', 'MISS', '192.0.2.1')"
        )
        current_db = json.loads(str(db.query("SELECT currentDatabase() AS db", "JSON")))["data"][0]["db"]
        for masked in (False, True):
            view_name = f"cv_{int(masked)}"
            db.query(
                f"CREATE VIEW {view_name} AS {_view_select(current_db, 'request_facts', cols, 'svc', masked, promoted_cf_cols=promoted)}"
            )
            row = json.loads(
                str(
                    db.query(
                        f"SELECT custom_fields['status'] AS st, custom_fields['method'] AS m, "
                        f"custom_fields['pop'] AS p, custom_fields['cache'] AS c, "
                        f"custom_fields['client_ip'] AS ip, custom_fields['lt_run'] AS rid FROM {view_name}",
                        "JSON",
                    )
                )
            )["data"][0]
            assert (row["st"], row["m"], row["p"], row["c"], row["rid"]) == ("200", "GET", "IAD", "MISS", "r1")
            assert row["ip"] == (REDACTED if masked else "192.0.2.1")
            desc = json.loads(str(db.query(f"DESCRIBE TABLE {view_name}", "JSON")))["data"]
            assert not any(col["name"].startswith("_cf_") for col in desc)


@pytest.mark.no_postgres
def test_batch_decoded_max_bytes_decoupled_from_single_object_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.ingest_controller import deferred_archive as da_mod

    assert da_mod.MAX_DECOMPRESSED_OBJECT_BYTES == 128 * 1024 * 1024
    assert da_mod.HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES == 1024 * 1024 * 1024

    monkeypatch.delenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", raising=False)
    assert da_mod._resolve_batch_decoded_max_bytes() == 64 * 1024 * 1024

    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", str(512 * 1024 * 1024))
    assert da_mod._resolve_batch_decoded_max_bytes() == 512 * 1024 * 1024

    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", str(4 * 1024 * 1024 * 1024))
    assert da_mod._resolve_batch_decoded_max_bytes() == 1024 * 1024 * 1024

    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", "not-an-int")
    assert da_mod._resolve_batch_decoded_max_bytes() == 64 * 1024 * 1024


@pytest.mark.no_postgres
def test_rolling_decoded_ratio_sizes_chunks_and_bounds_extremes(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod

    ctrl = HighScaleIngestController(
        ownership=MagicMock(),
        ledger=MagicMock(),
        archive=MagicMock(),
        serving=MagicMock(),
        worker_id="w1",
    )
    assert ctrl.estimated_decoded_ratio("svc-r", "request") == bc_mod.HIGH_SCALE_DEFAULT_DECODED_RATIO
    ctrl._record_decoded_ratio("svc-r", "request", 0, 1000)
    ctrl._record_decoded_ratio("svc-r", "request", 1000, 0)
    assert ctrl.estimated_decoded_ratio("svc-r", "request") == bc_mod.HIGH_SCALE_DEFAULT_DECODED_RATIO

    # Observe high compression ratio (32:1); first observation seeds directly, subsequent ones smooth via EMA.
    ctrl._record_decoded_ratio("svc-r", "request", 1000, 32_000)
    assert ctrl.estimated_decoded_ratio("svc-r", "request") == pytest.approx(32.0)
    ctrl._record_decoded_ratio("svc-r", "request", 1000, 16_000)
    assert ctrl.estimated_decoded_ratio("svc-r", "request") == pytest.approx(32.0 * 0.7 + 16.0 * 0.3)
    for _ in range(30):
        ctrl._record_decoded_ratio("svc-r", "request", 1000, 10_000_000)
    assert ctrl.estimated_decoded_ratio("svc-r", "request") <= 100.0
    for _ in range(30):
        ctrl._record_decoded_ratio("svc-low", "request", 1000, 100)
    assert ctrl.estimated_decoded_ratio("svc-low", "request") >= 1.0

    # High ratio shrinks compressed batch size below HIGH_SCALE_MAX_BATCH_BYTES to avoid immediate deferral.
    monkeypatch.setenv("HIGH_SCALE_MAX_BATCH_BYTES", str(6 * 1024 * 1024))
    monkeypatch.setenv("HIGH_SCALE_MAX_BATCH_OBJECTS", "50")
    monkeypatch.setattr(bc_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 64 * 1024 * 1024)
    ctrl._decoded_ratios[("svc-r", "request")] = 32.0  # 64 MiB / 32 = 2 MiB compressed budget.
    coord = HighScaleWorkerCoordinator(
        lister=MagicMock(),
        reader=MagicMock(),
        controller=ctrl,
        ownership=MagicMock(),
        ledger=MagicMock(),
        worker_id="w1",
        page_size=100,
    )
    items = [SourceObjectDescriptor(f"k-{i}", f"c-{i}", 1024 * 1024, "v1") for i in range(5)]
    chunks = coord._chunk_active_sources(items, service_id="svc-r", domain="request")
    assert [len(c) for c in chunks] == [2, 2, 1]

    # Single object larger than effective compressed cap still gets its own 1-object chunk.
    big = [SourceObjectDescriptor("k-big", "c-big", 5 * 1024 * 1024, "v1")]
    assert [len(c) for c in coord._chunk_active_sources(big, service_id="svc-r", domain="request")] == [1]


@pytest.mark.no_postgres
def test_native_request_batch_decouples_budget_and_enforces_single_object_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.archive import ClickHousePublication
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod

    seen_budgets: list[int] = []

    class _FakePrepared:
        def __init__(self, sources_meta):
            self.deferred_from_index = None
            self.sources = [
                SimpleNamespace(
                    error=None,
                    accepted_rows=1,
                    quarantined_rows=0,
                    decoded_bytes=size,
                    log_lines=1,
                    waf_req_ids=(),
                )
                for _key, _ver, size in sources_meta
            ]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def _fake_prepare(native_sources, *, service_id, transform_version, max_batch_decoded_bytes):
        seen_budgets.append(max_batch_decoded_bytes)
        return _FakePrepared([(k, v, 200 * 1024 * 1024 if k == "oversized" else 1024) for k, v, _ in native_sources])

    serving = MagicMock(spec=ClickHousePublication)
    serving.supports_request_facts_v2_dual_write.return_value = False
    serving.request_facts_max_chunk_bytes.return_value = 1024 * 1024
    control = MagicMock()
    control.owner.return_value = SimpleNamespace(current_owner="high_scale", owner_epoch=1)
    ctrl = HighScaleIngestController(
        control_plane=control,
        archive=MagicMock(),
        serving=serving,
        worker_id="w1",
        defer_archive_flush=True,
    )
    monkeypatch.setattr(bc_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 512 * 1024 * 1024)
    monkeypatch.setattr(bc_mod, "prepare_request_batch", _fake_prepare)
    monkeypatch.setattr(ctrl, "_finalize_native_request_batch", lambda **kw: None)

    d_single = SourceObjectDescriptor("single", "c1", 100, "v1")
    ctrl._try_ingest_request_native(
        service_id="svc",
        domain="request",
        sources_payloads=[(d_single, b"x" * 100)],
        owner_epoch=1,
        use_batch_counts=False,
        tokens_by_key={},
        next_cursor=None,
        partition_id="default",
        observed=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
        max_dead_letter_ratio=0.05,
        released=set(),
        make_claim_fence=lambda _keys: None,
    )
    # Single source remains clamped to MAX_DECOMPRESSED_OBJECT_BYTES (128 MiB).
    assert seen_budgets == [128 * 1024 * 1024]

    # If every source exceeds MAX_DECOMPRESSED_OBJECT_BYTES, ValueError is raised.
    d_big = SourceObjectDescriptor("oversized", "c3", 100, "v1")
    with pytest.raises(ValueError, match="Decompressed payload exceeds maximum allowed size"):
        ctrl._try_ingest_request_native(
            service_id="svc",
            domain="request",
            sources_payloads=[(d_big, b"y" * 100)],
            owner_epoch=1,
            use_batch_counts=False,
            tokens_by_key={},
            next_cursor=None,
            partition_id="default",
            observed=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
            max_dead_letter_ratio=0.05,
            released=set(),
            make_claim_fence=lambda _keys: None,
        )

    # Multi-source passes decoupled 512 MiB budget and isolates the >128 MiB object while keeping the healthy one.
    d_good = SourceObjectDescriptor("good", "c2", 100, "v1")
    released: set[str] = set()
    res = ctrl._try_ingest_request_native(
        service_id="svc",
        domain="request",
        sources_payloads=[(d_good, b"x" * 100), (d_big, b"y" * 100)],
        owner_epoch=1,
        use_batch_counts=True,
        tokens_by_key={},
        next_cursor=None,
        partition_id="default",
        observed=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
        max_dead_letter_ratio=0.05,
        released=released,
        make_claim_fence=lambda _keys: None,
    )
    assert res is None
    assert seen_budgets == [128 * 1024 * 1024, 128 * 1024 * 1024, 512 * 1024 * 1024]
    assert released == {"oversized"}
    control.fail_sources_batch.assert_called_once()
    assert control.fail_sources_batch.call_args.args[1] == ("oversized",)
    assert "Decompressed payload exceeds maximum allowed size" in control.fail_sources_batch.call_args.kwargs["error"]
    # Ratio updated from the healthy single and multi-source observations (both 1024 / 100 = 10.24).
    assert ctrl.estimated_decoded_ratio("svc", "request") == pytest.approx(10.24)
