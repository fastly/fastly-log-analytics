from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from typing import Any

import pytest

from backend.high_scale.archive import (
    BaseClickHouseBatchAdapter,
    BatchManifest,
    ClickHousePublication,
    HighScaleBatch,
    InsertReceipt,
    PostgresBatchManifestStore,
    PublicationStatus,
)
from backend.high_scale.archive.clickhouse_batch import SupersededPublication
from backend.high_scale.postgres_control import PostgresControlPlane

pytestmark = pytest.mark.no_postgres


class _RecordingConnection:
    def __init__(self, rows: dict[str, BatchManifest]) -> None:
        self._rows = rows
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _RecordingConnection:
        self.executed.append((sql, params))
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        sql, params = self.executed[-1]
        if "WHERE batch_id = ANY(%s)" in sql:
            wanted = set(params[0])
            return [
                (
                    m.batch_id,
                    m.service_id,
                    m.domain,
                    m.generation,
                    m.digest,
                    m.expected_rows,
                    m.visible_rows,
                    m.status.value,
                    json.dumps(sorted(m.source_keys)) if m.source_keys else None,
                )
                for bid, m in self._rows.items()
                if bid in wanted
            ]
        return []


class _FakePoolControlPlane(PostgresControlPlane):
    """PostgresControlPlane backed by an in-memory map to count real transaction boundaries."""

    def __init__(self) -> None:
        super().__init__(pool=object())
        self.rows: dict[str, BatchManifest] = {}
        self.tx_calls: list[bool] = []
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    @contextmanager
    def transaction(self, *, read_only: bool = False):  # type: ignore[override]
        self.tx_calls.append(read_only)
        conn = _RecordingConnection(self.rows)
        yield conn
        self.executed.extend(conn.executed)
        for sql, params in conn.executed:
            if sql.startswith("INSERT INTO high_scale_publication_manifests"):
                stride = 9
                for offset in range(0, len(params), stride):
                    bid, svc, dom, gen, dig, exp, vis, status, keys_json = params[offset : offset + stride]
                    keys = tuple(str(k) for k in json.loads(keys_json)) if keys_json else ()
                    prior = self.rows.get(bid)
                    if prior is None:
                        self.rows[bid] = BatchManifest(
                            bid, svc, dom, gen, dig, exp, PublicationStatus(status), vis, keys
                        )
                    else:
                        self.rows[bid] = BatchManifest(
                            prior.batch_id,
                            prior.service_id,
                            prior.domain,
                            prior.generation,
                            prior.digest,
                            prior.expected_rows,
                            PublicationStatus(status),
                            vis,
                            keys or prior.source_keys,
                        )


class _LegacyControlPlane:
    """Control plane implementing only single-row get_batch_manifest / put_batch_manifest."""

    def __init__(self) -> None:
        self.rows: dict[str, BatchManifest] = {}
        self.get_calls = 0
        self.put_calls = 0

    def get_batch_manifest(self, batch_id: str) -> BatchManifest | None:
        self.get_calls += 1
        return self.rows.get(batch_id)

    def put_batch_manifest(self, manifest: BatchManifest) -> None:
        self.put_calls += 1
        self.rows[manifest.batch_id] = manifest


class _LegacyManifestStore:
    """Manifest store implementing only the minimal BatchManifestStore protocol."""

    def __init__(self) -> None:
        self.rows: dict[str, BatchManifest] = {}
        self.get_calls = 0
        self.put_calls = 0

    def get(self, batch_id: str) -> BatchManifest | None:
        self.get_calls += 1
        return self.rows.get(batch_id)

    def put(self, manifest: BatchManifest) -> None:
        self.put_calls += 1
        self.rows[manifest.batch_id] = manifest


class _FakeInsertManyAdapter(BaseClickHouseBatchAdapter):
    def __init__(
        self,
        *,
        pre_visible_ids: set[str] | None = None,
        fail_ids: set[str] | None = None,
    ) -> None:
        super().__init__(client=object())  # type: ignore[arg-type]
        self.pre_visible_ids = pre_visible_ids or set()
        self.fail_ids = fail_ids or set()
        self.insert_many_calls = 0

    def insert_many(
        self,
        batches: Sequence[HighScaleBatch],
        *,
        max_workers: int = 1,
        on_visible: Callable[[InsertReceipt], None] | None = None,
    ) -> list[InsertReceipt]:
        self.insert_many_calls += 1
        receipts: list[InsertReceipt] = []
        pending: list[HighScaleBatch] = []
        for batch in batches:
            if batch.batch_id in self.pre_visible_ids:
                receipt = InsertReceipt(batch.batch_id, len(batch.rows), batch.digest)
                receipts.append(receipt)
                if on_visible is not None:
                    on_visible(receipt)
            else:
                pending.append(batch)
        failed = False
        for batch in pending:
            if batch.batch_id in self.fail_ids:
                failed = True
                continue
            receipt = InsertReceipt(batch.batch_id, len(batch.rows), batch.digest)
            receipts.append(receipt)
            if on_visible is not None:
                on_visible(receipt)
        if failed:
            raise RuntimeError("clickhouse partial failure")
        return receipts


def _batches(count: int, *, source_keys: tuple[str, ...] = ("raw/a.log.gz", "raw/b.log.gz")) -> list[HighScaleBatch]:
    return [
        HighScaleBatch(
            batch_id=f"b-{i}",
            service_id="svc-1",
            domain=f"sub_{i}",
            generation="1",
            rows=({"id": f"r-{i}"},),
            source_keys=source_keys,
        )
        for i in range(count)
    ]


def test_publish_many_uses_three_pg_transactions_for_nine_batches() -> None:
    ctrl = _FakePoolControlPlane()
    adapter = _FakeInsertManyAdapter()
    pub = ClickHousePublication(PostgresBatchManifestStore(ctrl), adapter)
    batches = _batches(9)

    results = pub.publish_many(batches, max_workers=2)

    assert len(results) == 9
    assert all(r.status is PublicationStatus.VISIBLE and not r.duplicate for r in results)
    assert ctrl.tx_calls == [True, False, False]
    assert adapter.insert_many_calls == 1
    assert all(m.status is PublicationStatus.VISIBLE for m in ctrl.rows.values())

    ctrl.tx_calls.clear()
    pending_batches = _batches(9)
    for b in pending_batches:
        ctrl.rows[b.batch_id] = BatchManifest(
            b.batch_id, b.service_id, b.domain, b.generation, b.digest, 1, PublicationStatus.PENDING, 0, b.source_keys
        )
    pub.publish_many(pending_batches, max_workers=2)
    assert ctrl.tx_calls == [True, False]

    ctrl.tx_calls.clear()
    repeated = pub.publish_many(pending_batches, max_workers=2)
    assert all(r.duplicate for r in repeated)
    assert ctrl.tx_calls == [True]


def test_put_batch_manifests_serializes_shared_source_keys_once(monkeypatch: pytest.MonkeyPatch) -> None:
    ctrl = _FakePoolControlPlane()
    shared_keys = ("raw/b.log.gz", "raw/a.log.gz")
    manifests = [
        BatchManifest(
            batch_id=f"m-{i}",
            service_id="svc-1",
            domain=f"d-{i}",
            generation="1",
            digest=f"sha256:{i}",
            expected_rows=1,
            status=PublicationStatus.PENDING,
            source_keys=shared_keys,
        )
        for i in range(9)
    ]
    real_dumps = json.dumps
    calls = 0

    def _counting_dumps(obj: Any, *args: Any, **kwargs: Any) -> str:
        nonlocal calls
        calls += 1
        return real_dumps(obj, *args, **kwargs)

    monkeypatch.setattr("backend.high_scale.postgres_control.control_plane.json.dumps", _counting_dumps)
    ctrl.put_batch_manifests(manifests)

    assert calls == 1
    assert ctrl.tx_calls == [False]
    assert all(m.source_keys == ("raw/a.log.gz", "raw/b.log.gz") for m in ctrl.rows.values())


def test_empty_batch_manifest_calls_open_no_transactions() -> None:
    ctrl = _FakePoolControlPlane()
    assert ctrl.get_batch_manifests([]) == {}
    ctrl.put_batch_manifests([])
    assert ctrl.tx_calls == []


def test_put_batch_manifests_deduplicates_preserving_first_identity_and_nonempty_keys() -> None:
    ctrl = _FakePoolControlPlane()
    ctrl.put_batch_manifests(
        [
            BatchManifest(
                "dup", "svc-1", "d1", "1", "sha256:orig", 5, PublicationStatus.PENDING, 0, ("raw/k1.log.gz",)
            ),
            BatchManifest("dup", "svc-2", "d2", "2", "sha256:new", 9, PublicationStatus.VISIBLE, 5, ()),
        ]
    )

    assert ctrl.tx_calls == [False]
    _, params = ctrl.executed[0]
    assert len(params) == 9
    assert ctrl.rows["dup"] == BatchManifest(
        "dup", "svc-1", "d1", "1", "sha256:orig", 5, PublicationStatus.VISIBLE, 5, ("raw/k1.log.gz",)
    )


def test_publish_many_partial_failure_and_pre_visible_flush_in_one_txn() -> None:
    ctrl = _FakePoolControlPlane()
    adapter = _FakeInsertManyAdapter(pre_visible_ids={"b-0"}, fail_ids={"b-2"})
    pub = ClickHousePublication(PostgresBatchManifestStore(ctrl), adapter)

    with pytest.raises(RuntimeError, match="clickhouse partial failure"):
        pub.publish_many(_batches(4), max_workers=2)

    assert ctrl.tx_calls == [True, False, False]
    assert ctrl.rows["b-0"].status is PublicationStatus.VISIBLE
    assert ctrl.rows["b-1"].status is PublicationStatus.VISIBLE
    assert ctrl.rows["b-2"].status is PublicationStatus.PENDING
    assert ctrl.rows["b-3"].status is PublicationStatus.VISIBLE


def test_publish_many_preserves_insert_error_when_visibility_flush_fails() -> None:
    ctrl = _FakePoolControlPlane()
    adapter = _FakeInsertManyAdapter(fail_ids={"b-1"})
    store = PostgresBatchManifestStore(ctrl)
    pub = ClickHousePublication(store, adapter)
    put_calls = 0
    orig_put_many = ctrl.put_batch_manifests

    def _fail_second_put(manifests: Sequence[BatchManifest]) -> None:
        nonlocal put_calls
        put_calls += 1
        if put_calls == 2:
            raise RuntimeError("pg down on visible")
        orig_put_many(manifests)

    ctrl.put_batch_manifests = _fail_second_put  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="clickhouse partial failure"):
        pub.publish_many(_batches(3), max_workers=1)
    assert put_calls == 2


def test_publish_many_validates_all_existing_before_writing_pending() -> None:
    ctrl = _FakePoolControlPlane()
    batches = _batches(3)
    ctrl.rows["b-2"] = BatchManifest(
        "b-2", "svc-1", "sub_2", "1", batches[2].digest, 1, PublicationStatus.SUPERSEDED, 0
    )
    pub = ClickHousePublication(PostgresBatchManifestStore(ctrl), _FakeInsertManyAdapter())

    with pytest.raises(SupersededPublication, match="b-2"):
        pub.publish_many(batches, max_workers=1)

    assert ctrl.tx_calls == [True]
    assert "b-0" not in ctrl.rows and "b-1" not in ctrl.rows

    dup_a = HighScaleBatch("same", "svc-1", "sub_0", "1", ({"id": "1"},))
    dup_b = HighScaleBatch("same", "svc-1", "sub_0", "1", ({"id": "2"},))
    ctrl.tx_calls.clear()
    with pytest.raises(ValueError, match="digest does not match"):
        pub.publish_many([dup_a, dup_b], max_workers=1)
    assert ctrl.tx_calls == [True]
    assert "same" not in ctrl.rows


def test_publish_many_falls_back_for_single_row_control_plane_and_store() -> None:
    legacy_ctrl = _LegacyControlPlane()
    pub_ctrl = ClickHousePublication(PostgresBatchManifestStore(legacy_ctrl), _FakeInsertManyAdapter())
    results_ctrl = pub_ctrl.publish_many(_batches(3), max_workers=1)
    assert len(results_ctrl) == 3
    assert legacy_ctrl.get_calls == 3
    assert legacy_ctrl.put_calls == 6

    legacy_store = _LegacyManifestStore()
    pub_store = ClickHousePublication(legacy_store, _FakeInsertManyAdapter())
    results_store = pub_store.publish_many(_batches(3), max_workers=1)
    assert len(results_store) == 3
    assert legacy_store.get_calls == 3
    assert legacy_store.put_calls == 6


def test_publish_many_preflight_rejects_unallowlisted_v2_column_before_any_pending_manifest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
    from backend.high_scale.archive import clickhouse_batch as cb
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter, PreEncodedRequestFacts
    from backend.high_scale.request_facts_v2_migration import REQUEST_FACTS_V2_COLUMN_TYPES, REQUEST_FACTS_V2_COLUMNS

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
    monkeypatch.setattr(
        cb,
        "REQUEST_FACTS_V2_COLUMNS",
        (*REQUEST_FACTS_V2_COLUMNS, "unallowlisted_probe_col"),
    )

    events: list[str] = []

    class _RecordingClient:
        def execute(self, sql: str, *_a: object, **_kw: object) -> list[dict]:
            if "table = 'request_facts'" in sql:
                return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
            if "table = 'request_facts_v2'" in sql:
                return [{"name": col, "type": REQUEST_FACTS_V2_COLUMN_TYPES[col]} for col in REQUEST_FACTS_V2_COLUMNS]
            events.append(f"exec:{sql[:40]}")
            return []

        def insert_rows(self, table: str, *_a: object, **_kw: object) -> int:
            events.append(f"insert_rows:{table}")
            return 1

        def insert_rowbinary(self, table: str, *_a: object, **_kw: object) -> int:
            events.append(f"insert_rb:{table}")
            return 1

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            events.append(f"delete:{table}:{batch_id}")

    ctrl = _FakePoolControlPlane()
    adapter = ClickHouseBatchAdapter(_RecordingClient())  # type: ignore[arg-type]
    pub = ClickHousePublication(PostgresBatchManifestStore(ctrl), adapter)
    now = datetime.now(UTC)
    req = HighScaleBatch("b-req", "svc-1", "request", "1", ())
    sib = HighScaleBatch(
        "b-cmcd",
        "svc-1",
        "cmcd",
        "1",
        ({"request_event_id": "evt-1", "timestamp": now.isoformat(), "fields": {}},),
    )
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=((b"v1", 1),),
        digest="sha256:req",
        row_count=1,
        min_ts=now,
        max_ts=now,
        rb_zstd_chunks_v2=((b"v2", 1),),
    )

    with pytest.raises(ValueError, match="ClickHouse columns must be unique internal identifiers"):
        pub.publish_many(
            [req, sib],
            max_workers=1,
            pre_encoded_by_batch_id={"b-req": pre},
            required_batch_ids=frozenset({"b-req"}),
        )

    assert ctrl.rows == {}
    assert events == []

    # Direct insert_many with an unallowlisted v2 column also fails before writing CH pending receipts.
    with pytest.raises(ValueError, match="ClickHouse columns must be unique internal identifiers"):
        adapter.insert_many([req, sib], max_workers=1, pre_encoded_by_batch_id={"b-req": pre})
    assert events == []


@pytest.mark.no_postgres
def test_execute_table_insert_cleans_up_v1_rows_when_sync_request_facts_v2_fails() -> None:
    import time
    from datetime import UTC, datetime

    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter, PreEncodedRequestFacts
    from backend.high_scale.archive.manifests import HighScaleBatch
    from backend.high_scale.request_facts_v2_migration import REQUEST_FACTS_V2_COLUMNS

    deletes: list[tuple[str, str]] = []
    now = datetime.now(UTC)

    class _RecordingClient:
        def insert_rows(self, _table: str, _columns: list[str], rows: list[tuple]) -> int:
            return len(rows)

        def insert_rowbinary(self, table: str, *_a: object, **_kw: object) -> int:
            if table == "request_facts_v2":
                raise RuntimeError("v2 insert boom")
            return 1

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            deletes.append((table, batch_id))

        def execute(self, sql: str, *_a: object, **_kw: object) -> list[dict]:
            if "SELECT count() AS row_count FROM `request_facts`" in sql:
                return [{"row_count": 1}]
            if "SELECT count() AS row_count FROM `request_facts_v2`" in sql:
                return [{"row_count": 0}]
            return []

    adapter = ClickHouseBatchAdapter(_RecordingClient())  # type: ignore[arg-type]
    batch = HighScaleBatch("b-req", "svc-1", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=((b"v1", 1),),
        digest="sha256:req",
        row_count=1,
        min_ts=now,
        max_ts=now,
        rb_zstd_chunks_v2=((b"v2", 1),),
    )

    # Fresh insert (existing_rows == 0) cleans up v1 table when v2 sync fails.
    with pytest.raises(RuntimeError, match="v2 insert boom"):
        adapter._execute_table_insert(
            table="request_facts",
            columns=["service_id"],
            mapped_rows=None,
            batch=batch,
            batch_uuid="00000000-0000-0000-0000-000000000001",
            existing=None,
            version=1,
            last_publication_at=time.monotonic(),
            pre_encoded=pre,
            v2_columns=REQUEST_FACTS_V2_COLUMNS,
        )
    assert deletes == [("request_facts", "00000000-0000-0000-0000-000000000001")]

    # Retry with pre-existing full v1 rows does not delete v1 rows on transient v2 error.
    deletes.clear()
    with pytest.raises(RuntimeError, match="v2 insert boom"):
        adapter._execute_table_insert(
            table="request_facts",
            columns=["service_id"],
            mapped_rows=None,
            batch=batch,
            batch_uuid="00000000-0000-0000-0000-000000000001",
            existing={"manifest_version": 1},
            version=1,
            last_publication_at=time.monotonic(),
            pre_encoded=pre,
            v2_columns=REQUEST_FACTS_V2_COLUMNS,
        )
    assert deletes == []
