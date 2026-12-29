from __future__ import annotations

import json
import threading
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.high_scale import _native
from backend.high_scale import hourly_rollup as hr
from backend.high_scale.archive import (
    ArchivePublication,
    BatchManifest,
    ClickHouseBatchAdapter,
    ClickHousePublication,
    HighScaleBatch,
    InMemoryBatchManifestStore,
    InMemoryObjectStore,
    PostgresBatchManifestStore,
    PublicationStatus,
)
from backend.high_scale.ingest_controller import (
    HighScaleIngestController,
    SourceObjectDescriptor,
)
from backend.high_scale.ingest_controller.batch_coordinator import (
    HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS,
    _publish_max_workers,
    _StaleSourceClaimError,
)
from backend.high_scale.ingest_controller.service import AggregateBatchAdapter
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.high_scale.request_facts_v2_migration import (
    REQUEST_FACTS_V2_COLUMN_TYPES,
    REQUEST_FACTS_V2_COLUMNS,
)

pytestmark = pytest.mark.no_postgres

_NOW = (datetime.now(UTC) - timedelta(hours=3)).replace(minute=15, second=0, microsecond=0)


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


class _FakeControlPlane(PostgresControlPlane):
    """In-memory control plane counting real PG manifest transactions and tracking claim/source outcomes."""

    def __init__(self, *, fail_fence_on_call: int | None = None) -> None:
        super().__init__(pool=object())
        self.rows: dict[str, BatchManifest] = {}
        self.tx_calls: list[bool] = []
        self.fence_calls = 0
        self.fail_fence_on_call = fail_fence_on_call
        self.events: list[str] = []
        self.appended: list[tuple[str, ...]] = []
        self.failed_sources: list[tuple[tuple[str, ...], str]] = []
        self.pinned_manifests: list[Any] = []
        self._lock = threading.Lock()
        self.fail_visible_put = False
        self._put_calls = 0

    def owner(self, service_id: str) -> Any:
        return type("Owner", (), {"current_owner": "high_scale", "owner_epoch": 1})()

    @contextmanager
    def transaction(self, *, read_only: bool = False):  # type: ignore[override]
        with self._lock:
            self.tx_calls.append(read_only)
        conn = _RecordingConnection(self.rows)
        yield conn
        with self._lock:
            for sql, params in conn.executed:
                if sql.startswith("INSERT INTO high_scale_publication_manifests"):
                    self._put_calls += 1
                    if self.fail_visible_put and b"visible" in [
                        str(params[o + 7]).encode() for o in range(0, len(params), 9)
                    ]:
                        raise RuntimeError("pg down on visible")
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

    def renew_and_verify_source_claims(
        self,
        service_id: str,
        domain: str,
        claim_tokens: Sequence[Any],
        *,
        worker_id: str,
        expected_owner_epoch: int,
        lease_seconds: float,
        now: datetime | None = None,
    ) -> bool:
        with self._lock:
            self.fence_calls += 1
            call_num = self.fence_calls
            self.events.append(f"fence:{call_num}")
        if self.fail_fence_on_call is not None and call_num == self.fail_fence_on_call:
            return False
        return True

    def record_source_counts_batch(
        self,
        service_id: str,
        rows: Sequence[tuple[str, int, int, int, int]],
        *,
        expected_owner_epoch: int,
    ) -> None:
        return None

    def mark_sources_appended_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        claim_tokens: Sequence[Any],
        next_cursor: str | None = None,
        domain: str = "request",
        partition_id: str = "default",
    ) -> None:
        self.appended.append(tuple(object_keys))

    def fail_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        error: str,
        claim_tokens: Sequence[Any],
    ) -> None:
        self.failed_sources.append((tuple(object_keys), error))

    def register_archive_manifest(self, manifest: Any, *, owner_epoch: int, state: Any = None) -> Any:
        self.pinned_manifests.append(manifest)
        return type("Rec", (), {"state": state})()

    def bind_sources_to_archive_manifest(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        claim_tokens: Sequence[Any],
        error: str,
        now: datetime | None = None,
    ) -> None:
        return None

    def archive_manifest(self, manifest_id: str) -> Any:
        raise KeyError(manifest_id)


class _SharedClickHouseClient:
    """Thread-safe fake ClickHouse client tracking publication SELECT/INSERT queries and table mutations."""

    def __init__(
        self,
        events: list[str] | None = None,
        *,
        barrier: threading.Barrier | None = None,
        barrier_tables: frozenset[str] = frozenset(),
        fail_tables: dict[str, Exception] | None = None,
        on_insert: Callable[[str], None] | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self.events = events if events is not None else []
        self.barrier = barrier
        self.barrier_tables = barrier_tables
        self.fail_tables = fail_tables or {}
        self.on_insert = on_insert
        self.pub_selects: list[str] = []
        self.pub_inserts: list[tuple[str, list[tuple[Any, ...]]]] = []
        self.pub_latest: dict[tuple[str, str], dict[str, Any]] = {}
        self.data_inserts: list[str] = []
        self.deleted: list[tuple[str, str]] = []
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self._seen_barrier_tables: set[str] = set()

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        p = dict(params or {})
        with self._lock:
            self.executed.append((sql, p))
        if "FROM system.columns" in sql and "table = 'request_facts_v2'" in sql:
            return [{"name": col, "type": REQUEST_FACTS_V2_COLUMN_TYPES[col]} for col in REQUEST_FACTS_V2_COLUMNS]
        if "FROM system.columns" in sql and "table = 'request_facts'" in sql:
            return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
        if "FROM high_scale_batch_publications" in sql:
            with self._lock:
                self.pub_selects.append(sql)
                self.events.append("ch_pub_select")
                wanted = {v for k, v in p.items() if k.startswith("bid_")}
                if not wanted and "batch_id" in p:
                    wanted = {p["batch_id"]}
                return [
                    dict(row)
                    for (_, bid), row in self.pub_latest.items()
                    if bid in wanted
                    and (row["service_id"] == p.get("service_id"))
                    and (row["generation"] == p.get("generation"))
                ]
        if "SELECT count() AS row_count FROM" in sql:
            return [{"row_count": 0}]
        return []

    def _maybe_enter_barrier(self, table: str) -> None:
        if self.barrier is None or table not in self.barrier_tables:
            return
        with self._lock:
            if table in self._seen_barrier_tables:
                return
            self._seen_barrier_tables.add(table)
        self.barrier.wait()

    def insert_rowbinary(
        self,
        table: str,
        columns: Sequence[str],
        payload: bytes,
        row_count: int,
        *,
        batch_ids: set[str] | None = None,
        compressed: bool = True,
    ) -> int:
        if self.on_insert is not None:
            self.on_insert(table)
        with self._lock:
            self.data_inserts.append(table)
            self.events.append(f"insert:{table}")
        self._maybe_enter_barrier(table)
        if table in self.fail_tables:
            raise self.fail_tables[table]
        return row_count

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int:
        if table == "high_scale_batch_publications":
            states = sorted({str(r[8]) for r in rows})
            tag = states[0] if len(states) == 1 else "mixed"
            with self._lock:
                self.pub_inserts.append((tag, list(rows)))
                self.events.append(f"ch_pub_insert:{tag}:{len(rows)}")
                for r in rows:
                    key = (str(r[2]), str(r[0]))
                    prior = self.pub_latest.get(key)
                    if prior is None or int(r[9]) >= int(prior["manifest_version"]):
                        self.pub_latest[key] = {
                            "batch_id": r[0],
                            "service_id": r[1],
                            "domain": r[2],
                            "generation": r[3],
                            "batch_digest": r[4],
                            "expected_rows": r[5],
                            "visible_rows": r[6],
                            "publication_state": r[8],
                            "manifest_version": int(r[9]),
                            "latest_batch_digest": r[4],
                            "latest_expected_rows": r[5],
                            "latest_visible_rows": r[6],
                            "latest_publication_state": r[8],
                            "latest_manifest_version": int(r[9]),
                        }
            return len(rows)
        if self.on_insert is not None:
            self.on_insert(table)
        with self._lock:
            self.data_inserts.append(table)
            self.events.append(f"insert:{table}")
        self._maybe_enter_barrier(table)
        if table in self.fail_tables:
            raise self.fail_tables[table]
        return len(rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        with self._lock:
            self.deleted.append((table, batch_id))

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str | None = None) -> None:
        return None


def _claim_token(object_key: str) -> Any:
    return SimpleNamespace(object_key=object_key, lease_generation=1)


def _request_payload() -> tuple[SourceObjectDescriptor, bytes]:
    lines = [
        {
            "timestamp": _NOW.isoformat(),
            "service_id": "svc-1",
            "host": "example.com",
            "url": "/seg/1.m4s",
            "status": 200,
            "cache": "HIT",
            "country": "US",
            "resp_bytes": 512,
            "ttfb": 12.0,
            "elapsed": 24.0,
            "asn": "15169",
            "cmcd_br": "1200",
            "cmcd_bl": "5000",
            "cmcd_ot": "v",
        },
        {
            "timestamp": (_NOW + timedelta(seconds=1)).isoformat(),
            "service_id": "svc-1",
            "host": "example.com",
            "url": "/api/items",
            "status": 404,
            "cache": "MISS",
            "country": "CA",
            "resp_bytes": 128,
            "ttfb": 30.0,
            "elapsed": 45.0,
            "asn": 7922,
        },
    ]
    payload = ("\n".join(json.dumps(line) for line in lines) + "\n").encode("utf-8")
    desc = SourceObjectDescriptor(
        object_key="raw/request/a.log",
        checksum="sha256:abc",
        size_bytes=len(payload),
        version="v1",
    )
    return desc, payload


def _build_controller(
    ctrl: _FakeControlPlane,
    ch: _SharedClickHouseClient,
    *,
    separate_agg_store: bool = False,
) -> tuple[HighScaleIngestController, Any, Any]:
    serving_store = InMemoryBatchManifestStore() if separate_agg_store else PostgresBatchManifestStore(ctrl)
    agg_store = InMemoryBatchManifestStore() if separate_agg_store else PostgresBatchManifestStore(ctrl)
    serving = ClickHousePublication(serving_store, ClickHouseBatchAdapter(ch))  # type: ignore[arg-type]
    aggregates = ClickHousePublication(agg_store, AggregateBatchAdapter(ch))  # type: ignore[arg-type]
    controller = HighScaleIngestController(
        control_plane=ctrl,  # type: ignore[arg-type]
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=serving,
        aggregates=aggregates,
        worker_id="w-1",
        defer_archive_flush=True,
    )
    return controller, serving_store, agg_store


def _require_native() -> None:
    if not _native.native_available():
        pytest.skip("native hs_fast encoder not built")


def test_native_ingest_coalesces_request_agg_and_cmcd_to_one_lookup_pending_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient(events=ctrl.events)
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is True
    assert res.publication.status is PublicationStatus.VISIBLE
    assert res.publication.rows_visible == 2
    assert len(ch.pub_selects) == 1
    assert [tag for tag, _ in ch.pub_inserts] == ["pending", "visible"]
    pending_domains = {str(r[2]) for r in ch.pub_inserts[0][1]}
    visible_domains = {str(r[2]) for r in ch.pub_inserts[1][1]}
    assert "request" in pending_domains
    assert "cmcd" in pending_domains
    assert "request_aggregate" in pending_domains
    assert pending_domains == visible_domains
    assert ctrl.tx_calls == [True, False, False]
    assert len(ctrl.rows) == len(pending_domains)
    assert all(m.status is PublicationStatus.VISIBLE for m in ctrl.rows.values())
    assert ctrl.appended == [(desc.object_key,)]

    # Second run is a clean idempotent duplicate from PG in a single read-only txn.
    ctrl.tx_calls.clear()
    ch.pub_selects.clear()
    ch.pub_inserts.clear()
    repeat = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )
    assert repeat.publication.duplicate is True
    assert repeat.derived_publication_complete is True
    assert ctrl.tx_calls == [True]
    assert ch.pub_selects == []
    assert ch.pub_inserts == []


def test_native_ingest_with_v2_dual_write_keeps_single_pub_cycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient(events=ctrl.events)
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is True
    assert "request_facts" in ch.data_inserts
    assert "request_facts_v2" in ch.data_inserts
    assert "cmcd_projection_facts" in ch.data_inserts
    assert len(ch.pub_selects) == 1
    assert [tag for tag, _ in ch.pub_inserts] == ["pending", "visible"]
    assert ctrl.tx_calls == [True, False, False]


def test_native_ingest_overlaps_request_agg_and_cmcd_inserts_between_fences(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    barrier = threading.Barrier(3, timeout=5.0)
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient(
        events=ctrl.events,
        barrier=barrier,
        barrier_tables=frozenset({"request_facts", "request_aggregates", "cmcd_projection_facts"}),
    )
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is True
    assert ctrl.fence_calls == 2
    idx_f1 = ctrl.events.index("fence:1")
    idx_pending = next(i for i, e in enumerate(ctrl.events) if e.startswith("ch_pub_insert:pending:"))
    idx_f2 = ctrl.events.index("fence:2")
    idx_visible = next(i for i, e in enumerate(ctrl.events) if e.startswith("ch_pub_insert:visible:"))
    assert idx_f1 < idx_pending < idx_f2 < idx_visible
    for tbl in ("request_facts", "request_aggregates", "cmcd_projection_facts"):
        idx_ins = ctrl.events.index(f"insert:{tbl}")
        assert idx_pending < idx_ins < idx_f2


def test_native_ingest_partial_failure_on_agg_or_cmcd_keeps_failed_domain_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    for fail_table, expected_domain in (
        ("network_minute_dimensions", "network_dimensions"),
        ("cmcd_projection_facts", "cmcd"),
    ):
        ctrl = _FakeControlPlane()
        ch = _SharedClickHouseClient(fail_tables={fail_table: RuntimeError(f"boom:{fail_table}")})
        controller, _, _ = _build_controller(ctrl, ch)
        desc, payload = _request_payload()

        res = controller.ingest_batch(
            service_id="svc-1",
            domain="request",
            sources_payloads=[(desc, payload)],
            claim_tokens=(_claim_token(desc.object_key),),
        )

        assert res.derived_publication_complete is False
        assert res.publication.status is PublicationStatus.VISIBLE
        assert ctrl.failed_sources == []
        assert len(ctrl.pinned_manifests) == 1
        by_domain = {m.domain: m.status for m in ctrl.rows.values()}
        assert by_domain["request"] is PublicationStatus.VISIBLE
        assert by_domain[expected_domain] is PublicationStatus.PENDING
        vis_domains = {str(r[2]) for r in ch.pub_inserts[1][1]}
        assert "request" in vis_domains
        assert expected_domain not in vis_domains


def test_native_ingest_request_failure_flips_no_domain_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient(fail_tables={"request_facts": RuntimeError("request down")})
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    with pytest.raises(RuntimeError, match="request down"):
        controller.ingest_batch(
            service_id="svc-1",
            domain="request",
            sources_payloads=[(desc, payload)],
            claim_tokens=(_claim_token(desc.object_key),),
        )

    assert [tag for tag, _ in ch.pub_inserts] == ["pending"]
    assert all(m.status is PublicationStatus.PENDING for m in ctrl.rows.values())
    assert len(ctrl.failed_sources) == 1
    assert ctrl.appended == []


def test_native_ingest_post_insert_fence_failure_cleans_up_and_flips_nothing_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane(fail_fence_on_call=2)
    ch = _SharedClickHouseClient(events=ctrl.events)
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()
    released: set[str] = set()

    with pytest.raises(_StaleSourceClaimError):
        controller.ingest_batch(
            service_id="svc-1",
            domain="request",
            sources_payloads=[(desc, payload)],
            claim_tokens=(_claim_token(desc.object_key),),
            released_source_keys=released,
        )

    assert released == {desc.object_key}
    assert ctrl.failed_sources == []
    assert [tag for tag, _ in ch.pub_inserts] == ["pending"]
    assert all(m.status is PublicationStatus.PENDING for m in ctrl.rows.values())
    deleted_tables = {tbl for tbl, _ in ch.deleted}
    assert "request_facts" in deleted_tables
    assert "request_facts_v2" in deleted_tables
    assert "cmcd_projection_facts" in deleted_tables
    assert "request_aggregates" in deleted_tables


def test_native_ingest_pg_visible_flush_failure_with_agg_error_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ctrl.fail_visible_put = True
    ch = _SharedClickHouseClient(fail_tables={"network_minute_dimensions": RuntimeError("net boom")})
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    with pytest.raises(RuntimeError, match="net boom"):
        controller.ingest_batch(
            service_id="svc-1",
            domain="request",
            sources_payloads=[(desc, payload)],
            claim_tokens=(_claim_token(desc.object_key),),
        )
    assert ctrl.pinned_manifests == []
    assert len(ctrl.failed_sources) == 1


def test_native_ingest_dirty_hook_failure_keeps_request_aggregate_pending_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient(fail_tables={hr.HOURLY_V2_DIRTY_TABLE: RuntimeError("dirty down")})
    controller, _, _ = _build_controller(ctrl, ch)
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is False
    by_domain = {m.domain: m.status for m in ctrl.rows.values()}
    assert by_domain["request"] is PublicationStatus.VISIBLE
    assert by_domain["cmcd"] is PublicationStatus.VISIBLE
    assert by_domain["request_aggregate"] is PublicationStatus.PENDING


def test_native_ingest_separate_inmemory_stores_still_coalesce_ch_publications(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient()
    controller, serving_store, agg_store = _build_controller(ctrl, ch, separate_agg_store=True)
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is True
    assert len(ch.pub_selects) == 1
    assert [tag for tag, _ in ch.pub_inserts] == ["pending", "visible"]
    assert {m.domain for m in serving_store._manifests.values()} == {"request", "cmcd"}
    assert "request" not in {m.domain for m in agg_store._manifests.values()}
    assert "request_aggregate" in {m.domain for m in agg_store._manifests.values()}


def test_publish_max_workers_default_and_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", raising=False)
    assert HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS == 3
    assert _publish_max_workers(1) == 1
    assert _publish_max_workers(2) == 2
    assert _publish_max_workers(6) == 3
    assert _publish_max_workers(12) == 3

    monkeypatch.setenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", "5")
    assert _publish_max_workers(10) == 5
    monkeypatch.setenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", "12")
    assert _publish_max_workers(10) == 10
    monkeypatch.setenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", "0")
    assert _publish_max_workers(10) == 1
    monkeypatch.setenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", "not-an-int")
    assert _publish_max_workers(10) == 3

    monkeypatch.delenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", raising=False)
    ctrl = _FakeControlPlane()
    ch = _SharedClickHouseClient()
    serving = ClickHousePublication(PostgresBatchManifestStore(ctrl), ClickHouseBatchAdapter(ch))  # type: ignore[arg-type]
    aggregates = ClickHousePublication(PostgresBatchManifestStore(ctrl), AggregateBatchAdapter(ch))  # type: ignore[arg-type]
    seen_workers: list[int] = []
    orig_publish_many = aggregates.publish_many

    def _spy(batches: Sequence[HighScaleBatch], **kwargs: Any) -> Any:
        seen_workers.append(int(kwargs["max_workers"]))
        return orig_publish_many(batches, **kwargs)

    monkeypatch.setattr(aggregates, "publish_many", _spy)
    controller = HighScaleIngestController(
        control_plane=ctrl,  # type: ignore[arg-type]
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=serving,
        aggregates=aggregates,
        worker_id="w-1",
    )
    events = [
        {
            "event_id": "e-1",
            "timestamp": _NOW.isoformat(),
            "url": "/home",
            "status": 200,
            "cache": "HIT",
            "country": "US",
            "resp_bytes": 100,
            "ttfb": 10,
            "elapsed": 15,
            "asn": "15169",
        }
    ]
    ok, err = controller._publish_aggregates_batch("svc-1", "request", "m-1", 1, events, row_count=2000)
    assert (ok, err) == (True, None)
    assert len(seen_workers) == 1
    assert seen_workers[0] == 3


def test_count_rows_truncates_min_ts_for_request_facts_v2_only() -> None:
    ch = _SharedClickHouseClient()
    adapter = ClickHouseBatchAdapter(ch)  # type: ignore[arg-type]
    batch = HighScaleBatch("b-1", "svc-1", "request", "1", ())
    t_min = datetime(2026, 12, 25, 18, 0, 1, 789000, tzinfo=UTC)
    t_max = datetime(2026, 12, 25, 18, 0, 2, 123000, tzinfo=UTC)

    adapter._count_rows(
        "request_facts_v2",
        batch,
        "00000000-0000-4000-8000-000000000001",
        columns=("event_timestamp",),
        ts_bounds=(t_min, t_max),
    )
    assert ch.executed[-1][1]["min_ts"] == t_min.replace(microsecond=0)

    adapter._count_rows(
        "request_facts_v2",
        batch,
        "00000000-0000-4000-8000-000000000001",
        columns=("event_timestamp",),
        mapped_rows=((t_min,), (t_max,)),
    )
    assert ch.executed[-1][1]["min_ts"] == t_min.replace(microsecond=0)

    adapter._count_rows(
        "cmcd_projection_facts",
        batch,
        "00000000-0000-4000-8000-000000000001",
        columns=("event_timestamp",),
        ts_bounds=(t_min, t_max),
    )
    assert ch.executed[-1][1]["min_ts"] == t_min


def test_native_ingest_fallback_when_agg_adapter_uses_different_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_native()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControlPlane()
    serving_ch = _SharedClickHouseClient()
    agg_ch = _SharedClickHouseClient()
    serving = ClickHousePublication(PostgresBatchManifestStore(ctrl), ClickHouseBatchAdapter(serving_ch))  # type: ignore[arg-type]
    aggregates = ClickHousePublication(PostgresBatchManifestStore(ctrl), AggregateBatchAdapter(agg_ch))  # type: ignore[arg-type]
    controller = HighScaleIngestController(
        control_plane=ctrl,  # type: ignore[arg-type]
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=serving,
        aggregates=aggregates,
        worker_id="w-1",
        defer_archive_flush=True,
    )
    desc, payload = _request_payload()

    res = controller.ingest_batch(
        service_id="svc-1",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(_claim_token(desc.object_key),),
    )

    assert res.derived_publication_complete is True
    assert len(serving_ch.pub_selects) == 1
    assert [tag for tag, _ in serving_ch.pub_inserts] == ["pending", "visible"]
    assert {str(r[2]) for r in serving_ch.pub_inserts[0][1]} == {"request", "cmcd"}
    assert len(agg_ch.pub_selects) == 1
    assert [tag for tag, _ in agg_ch.pub_inserts] == ["pending", "visible"]
