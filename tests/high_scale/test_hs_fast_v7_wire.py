"""End-to-end wiring tests for hs_fast ABI v7 derived RowBinary+zstd ingestion."""

from __future__ import annotations

import json
import threading
from collections.abc import Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
import zstandard as zstd

from backend.core.clickhouse import rowbinary as rb_mod
from backend.core.clickhouse.constants import (
    PERFORMANCE_DIMENSIONS_V2_TABLE,
    PROMOTED_CF_COLUMNS,
    REQUEST_AGGREGATES_V2_TABLE,
)
from backend.high_scale import _native
from backend.high_scale import cmcd as cmcd_mod
from backend.high_scale import hourly_rollup as hr
from backend.high_scale import request_projections as rp_mod
from backend.high_scale.archive import (
    ArchivePublication,
    BatchManifest,
    ClickHouseBatchAdapter,
    ClickHousePublication,
    HighScaleBatch,
    InMemoryObjectStore,
    PostgresBatchManifestStore,
    PublicationStatus,
)
from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid
from backend.high_scale.ingest_controller import (
    AggregateBatchAdapter,
    HighScaleIngestController,
    SourceObjectDescriptor,
)
from backend.high_scale.ingest_controller import batch_coordinator as bc_mod
from backend.high_scale.ingest_controller.service import _AGGREGATE_TABLES, _ORIGIN_COLUMNS
from backend.high_scale.postgres_control import PostgresControlPlane

pytestmark = pytest.mark.no_postgres

_CLOSED_TS = (datetime.now(UTC) - timedelta(hours=3)).replace(minute=10, second=5, microsecond=0)
_ALL_DERIVED_DOMAINS = (
    "request_aggregate",
    "origin_summary",
    "origin_dimensions",
    "performance_dimensions",
    "performance_summary",
    "performance_scatter",
    "security_dimensions",
    "network_dimensions",
    "assets_dims",
    "assets_hotspots",
    "cmcd",
)


class _Conn:
    def __init__(self, rows: dict[str, BatchManifest]) -> None:
        self._rows = rows
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Conn:
        self.executed.append((sql, params))
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        sql, params = self.executed[-1]
        if "WHERE batch_id=%s" in sql:
            m = self._rows.get(params[0])
            if m is None:
                return None
            return (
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
        return None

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


class _FakeControl(PostgresControlPlane):
    def __init__(self) -> None:
        super().__init__(pool=object())
        self.rows: dict[str, BatchManifest] = {}
        self.tx_calls: list[bool] = []
        self.appended: list[tuple[str, ...]] = []
        self._lock = threading.Lock()

    def owner(self, service_id: str) -> Any:
        return SimpleNamespace(current_owner="high_scale", owner_epoch=1)

    @contextmanager
    def transaction(self, *, read_only: bool = False):  # type: ignore[override]
        with self._lock:
            self.tx_calls.append(read_only)
        conn = _Conn(self.rows)
        yield conn
        with self._lock:
            for sql, params in conn.executed:
                if sql.startswith("INSERT INTO high_scale_publication_manifests"):
                    for offset in range(0, len(params), 9):
                        bid, svc, dom, gen, dig, exp, vis, status, keys_json = params[offset : offset + 9]
                        keys = tuple(str(k) for k in json.loads(keys_json)) if keys_json else ()
                        prior = self.rows.get(bid)
                        self.rows[bid] = BatchManifest(
                            bid,
                            svc,
                            dom,
                            gen,
                            dig,
                            exp,
                            PublicationStatus(status),
                            vis,
                            keys or (prior.source_keys if prior is not None else ()),
                        )

    def renew_and_verify_source_claims(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def record_source_counts_batch(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def mark_sources_appended_batch(
        self,
        _service_id: str,
        object_keys: Sequence[str],
        **_kwargs: Any,
    ) -> None:
        self.appended.append(tuple(object_keys))

    def fail_sources_batch(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def register_archive_manifest(self, manifest: Any, *, owner_epoch: int, state: Any = None) -> Any:
        return SimpleNamespace(state=state)

    def bind_sources_to_archive_manifest(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def archive_manifest(self, manifest_id: str) -> Any:
        raise KeyError(manifest_id)


class _RecordingClickHouse:
    def __init__(self, *, fail_tables: dict[str, Exception] | None = None, count_rows: int = 0) -> None:
        self._lock = threading.Lock()
        self.fail_tables = fail_tables or {}
        self.count_rows = count_rows
        self.pub_selects: list[str] = []
        self.pub_inserts: list[tuple[str, list[tuple[Any, ...]]]] = []
        self.pub_latest: dict[tuple[str, str], dict[str, Any]] = {}
        self.rb_inserts: list[tuple[str, list[str], bytes, int, set[str], bool]] = []
        self.row_inserts: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
        self.deleted: list[tuple[str, str]] = []
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.inserted_counts: dict[tuple[str, str], int] = {}

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        p = dict(params or {})
        with self._lock:
            self.executed.append((sql, p))
        if "FROM system.columns" in sql and "table = 'request_facts'" in sql:
            return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
        if "FROM high_scale_batch_publications" in sql:
            with self._lock:
                self.pub_selects.append(sql)
                wanted = {v for k, v in p.items() if k.startswith("bid_")}
                if not wanted and "batch_id" in p:
                    wanted = {p["batch_id"]}
                return [
                    dict(row)
                    for (_, bid), row in self.pub_latest.items()
                    if bid in wanted
                    and row["service_id"] == p.get("service_id")
                    and row["generation"] == p.get("generation")
                ]
        if "SELECT count() AS row_count FROM" in sql:
            table_name = sql.split("FROM `", 1)[1].split("`", 1)[0]
            bid = str(p.get("batch_id") or "")
            return [{"row_count": self.inserted_counts.get((table_name, bid), self.count_rows)}]
        return []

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
        with self._lock:
            self.rb_inserts.append((table, list(columns), payload, row_count, set(batch_ids or ()), compressed))
            if table not in self.fail_tables:
                for bid in batch_ids or ():
                    self.inserted_counts[(table, bid)] = self.inserted_counts.get((table, bid), 0) + row_count
        if table in self.fail_tables:
            raise self.fail_tables[table]
        return row_count

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int:
        if table == "high_scale_batch_publications":
            states = sorted({str(r[8]) for r in rows})
            tag = states[0] if len(states) == 1 else "mixed"
            with self._lock:
                self.pub_inserts.append((tag, list(rows)))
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
        with self._lock:
            self.row_inserts.append((table, list(columns), list(rows)))
        if table in self.fail_tables:
            raise self.fail_tables[table]
        return len(rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        with self._lock:
            self.deleted.append((table, batch_id))

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str | None = None) -> None:
        return None


def _sample_payload(*, include_cmcd: bool = True, base: datetime = _CLOSED_TS) -> tuple[SourceObjectDescriptor, bytes]:
    wires: list[dict[str, Any]] = []
    for i in range(40):
        ts = base + timedelta(minutes=i % 2, seconds=i)
        wire: dict[str, Any] = {
            "timestamp": ts.isoformat(),
            "ts_ms": int(ts.timestamp()) * 1000 + (i * 17) % 900,
            "url": f"/assets/app_{i % 6}.js" if i % 2 == 0 else f"/api/v1/{i % 5}",
            "country": ("US", "GB", "DE", "JP")[i % 4],
            "region": ("CA", "LDN", "BE", "")[i % 4],
            "status": 200 if i % 8 else 503,
            "cache": ("MISS", "HIT", "PASS", "HIT-SYNTH")[i % 4],
            "ttfb": 0.04 + (i % 10) * 0.003,
            "ottfb": 900.0 + i * 25.0 if i % 4 != 0 else None,
            "ottlb": 3000.0 + i * 60.0 if i % 4 != 0 else None,
            "elapsed": 15000.0 + i * 80.0,
            "ost": 200 if i % 6 else 502,
            "obytes": 1000 + i * 20,
            "oip": f"192.0.2.{(i % 3) + 1}",
            "edge": i % 2 == 0,
            "resp_bytes": 12000 + i * 100,
            "content_encoding": ("gzip", "", "br", "")[i % 4],
            "ttl": 30 if i % 3 == 0 else 86400,
            "conn_requests": (1, 5, 20)[i % 3],
            "content_type": ("text/html", "application/json", "text/css")[i % 3],
            "waf_sig": "r1, r2" if i % 2 else "r2, r3",
            "c_speed": ("B", "M", "W")[i % 3],
            "pop": ("JFK", "LAX", "LHR")[i % 3],
            "asn": 13335 + (i % 4),
            "tcp_rtt": 20.0 + i,
            "ploss": 0.01 * (i % 4),
            "retrans": i % 2,
        }
        if i % 4 == 0:
            wire["waf_req_id"] = "waf-bot-1"
        elif i % 4 == 1:
            wire["ngwaf_bot"] = "ScraperBot"
            wire["ngwaf_bot_verification_state"] = "impersonator"
        if include_cmcd and i % 5 == 0:
            wire["cmcd"] = {"sid": f"s-{i}", "br": "1200", "ot": "v"}
            wire["cmcd_version"] = 1
        wires.append(wire)
    payload = ("\n".join(json.dumps(w) for w in wires) + "\n").encode("utf-8")
    desc = SourceObjectDescriptor("raw/request/v7.log", "sha256:v7wire", len(payload), "v1")
    return desc, payload


def _build_controller(
    ctrl: _FakeControl,
    serving_ch: _RecordingClickHouse,
    agg_ch: _RecordingClickHouse | None = None,
) -> tuple[HighScaleIngestController, ClickHouseBatchAdapter, AggregateBatchAdapter]:
    serving_adapter = ClickHouseBatchAdapter(serving_ch)  # type: ignore[arg-type]
    agg_adapter = AggregateBatchAdapter(agg_ch or serving_ch)  # type: ignore[arg-type]
    serving = ClickHousePublication(PostgresBatchManifestStore(ctrl), serving_adapter)
    aggregates = ClickHousePublication(PostgresBatchManifestStore(ctrl), agg_adapter)
    controller = HighScaleIngestController(
        control_plane=ctrl,  # type: ignore[arg-type]
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=serving,
        aggregates=aggregates,
        worker_id="w-v7",
        defer_archive_flush=True,
    )
    return controller, serving_adapter, agg_adapter


def _require_v7() -> None:
    if not _native.native_available() or _native.native_abi_version() < 7:
        pytest.skip("libhs_fast ABI v7 not built")


def _table_for_domain(domain: str) -> str:
    if domain == "request":
        return "request_facts"
    if domain == "cmcd":
        return "cmcd_projection_facts"
    if domain in _AGGREGATE_TABLES:
        return _AGGREGATE_TABLES[domain][0]
    return _ORIGIN_COLUMNS[domain][0]


def _decompress_by_table(ch: _RecordingClickHouse) -> dict[str, bytes]:
    dctx = zstd.ZstdDecompressor()
    out: dict[str, bytes] = {}
    for table, _cols, payload, _row_count, _bids, compressed in ch.rb_inserts:
        assert compressed is True
        raw = dctx.decompress(payload, max_output_size=8 * 1024 * 1024)
        out[table] = out.get(table, b"") + raw
    return out


_NGWAF_BOTS = {"waf-bot-1": ("GoodBot", "search", "Googlebot")}


def _stub_ngwaf(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bc_mod, "_lookup_high_scale_ngwaf_bots", lambda _events: _NGWAF_BOTS)
    monkeypatch.setattr(bc_mod, "_lookup_high_scale_ngwaf_bots_by_ids", lambda _ids: _NGWAF_BOTS)


def _run_python_baseline(
    monkeypatch: pytest.MonkeyPatch,
    desc: SourceObjectDescriptor,
    payload: bytes,
) -> tuple[dict[str, tuple[str, str, int]], dict[str, bytes], list[datetime]]:
    _stub_ngwaf(monkeypatch)
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "json")
    py_ctrl = _FakeControl()
    py_ch = _RecordingClickHouse()
    py_controller, _, _ = _build_controller(py_ctrl, py_ch)
    py_controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )
    encoded_by_table: dict[str, bytes] = {}
    for table, cols, rows in py_ch.row_inserts:
        if table == hr.HOURLY_V2_DIRTY_TABLE:
            continue
        if table == "cmcd_projection_facts":
            # ClickHouse Map is order-independent; sort keys to match Rust's canonical Map order.
            rows = [(*r[:6], dict(sorted(r[6].items())), *r[7:]) for r in rows]
        encoded_by_table[table] = rb_mod.encode_rowbinary(table, cols, rows)
    dirty_hours = [
        row[1] for table, _cols, rows in py_ch.row_inserts if table == hr.HOURLY_V2_DIRTY_TABLE for row in rows
    ]
    manifests = {
        m.domain: (m.batch_id, m.digest, m.expected_rows)
        for m in py_ctrl.rows.values()
        if m.status is PublicationStatus.VISIBLE
    }
    return manifests, encoded_by_table, dirty_hours


def test_v7_wire_end_to_end_zero_python_rb_and_bit_exact_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    _require_v7()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "false")
    desc, payload = _sample_payload(include_cmcd=True)

    py_manifests, py_rb_by_table, py_dirty_hours = _run_python_baseline(monkeypatch, desc, payload)
    assert set(py_manifests) == {"request", *_ALL_DERIVED_DOMAINS}
    assert py_dirty_hours

    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControl()
    ch = _RecordingClickHouse()
    controller, serving_adapter, _ = _build_controller(ctrl, ch)

    finalize_calls: list[dict[str, Any]] = []
    real_finalize = bc_mod.finalize_request_batch

    def _spy_finalize(*args: Any, **kwargs: Any) -> Any:
        finalize_calls.append(dict(kwargs))
        res = real_finalize(*args, **kwargs)
        assert res is not None
        assert res.projections is None
        assert res.cmcd_events == []
        return res

    def _forbid(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("ABI v7 wired path must not invoke Python encoders or projection builders")

    monkeypatch.setattr(bc_mod, "finalize_request_batch", _spy_finalize)
    monkeypatch.setattr(rb_mod, "encode_rowbinary", _forbid)
    monkeypatch.setattr(rp_mod, "build_request_projections", _forbid)
    monkeypatch.setattr(cmcd_mod, "project_cmcd", _forbid)
    monkeypatch.setattr(bc_mod, "_decode_with_budget", _forbid)

    res = controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )

    assert res.derived_publication_complete is True
    assert res.publication.status is PublicationStatus.VISIBLE
    assert len(finalize_calls) == 1
    assert finalize_calls[0]["omit_projections_json"] is True
    assert set(finalize_calls[0]["derived_batch_uuids"]) == set(_ALL_DERIVED_DOMAINS)

    # Coalesced single publication lookup, pending INSERT, and visible INSERT across all 12 domains.
    assert len(ch.pub_selects) == 1
    assert [tag for tag, _ in ch.pub_inserts] == ["pending", "visible"]
    assert {str(r[2]) for r in ch.pub_inserts[0][1]} == {"request", *_ALL_DERIVED_DOMAINS}
    assert {str(r[2]) for r in ch.pub_inserts[1][1]} == {"request", *_ALL_DERIVED_DOMAINS}
    assert ctrl.tx_calls == [True, False, False]

    rs_manifests = {
        m.domain: (m.batch_id, m.digest, m.expected_rows)
        for m in ctrl.rows.values()
        if m.status is PublicationStatus.VISIBLE
    }
    assert {k: v for k, v in rs_manifests.items() if k != "network_dimensions"} == {
        k: v for k, v in py_manifests.items() if k != "network_dimensions"
    }
    assert rs_manifests["network_dimensions"][0] == py_manifests["network_dimensions"][0]
    assert rs_manifests["network_dimensions"][2] > py_manifests["network_dimensions"][2]

    # Verify CH publication rows carry exact same batch_uuid, digest, expected_rows, visible_rows.
    for row in ch.pub_inserts[1][1]:
        dom = str(row[2])
        bid, dig, exp = rs_manifests[dom] if dom == "network_dimensions" else py_manifests[dom]
        assert str(row[0]) == publication_batch_uuid("svc-v7", dom, "1", bid)
        assert str(row[4]) == dig
        assert int(row[5]) == exp
        assert int(row[6]) == exp

    # Byte-exact RowBinary parity across all derived tables except v8-expanded network_dimensions.
    rs_rb_by_table = _decompress_by_table(ch)
    for dom in _ALL_DERIVED_DOMAINS:
        tbl = _table_for_domain(dom)
        if dom != "network_dimensions":
            assert rs_rb_by_table[tbl] == py_rb_by_table[tbl], f"RowBinary mismatch for {dom} ({tbl})"
        else:
            assert rs_rb_by_table[tbl]
        bid = py_manifests[dom][0]
        expected_uuid = publication_batch_uuid("svc-v7", dom, "1", bid)
        assert any(t == tbl and bids == {expected_uuid} and comp for t, _c, _p, _n, bids, comp in ch.rb_inserts)

    # Verify closed-hour dirty marking used touched_hours identically to Python.
    rs_dirty_hours = [
        row[1] for table, _cols, rows in ch.row_inserts if table == hr.HOURLY_V2_DIRTY_TABLE for row in rows
    ]
    assert sorted(rs_dirty_hours) == sorted(py_dirty_hours)
    assert all(table == hr.HOURLY_V2_DIRTY_TABLE for table, _cols, _rows in ch.row_inserts)

    # Derived tables must not pollute request_facts row-bytes EMA.
    rf_bytes = len(rs_rb_by_table["request_facts"])
    rf_rows = py_manifests["request"][2]
    assert serving_adapter._get_request_facts_row_bytes_ema() == pytest.approx(
        1024.0 + 0.5 * (rf_bytes / rf_rows - 1024.0)
        if rf_bytes / rf_rows > 1024.0
        else 1024.0 + 0.1 * (rf_bytes / rf_rows - 1024.0)
    )


def test_v7_wire_dual_write_v2_tables_and_oom_no_rf_split(monkeypatch: pytest.MonkeyPatch) -> None:
    _require_v7()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "0")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    desc, payload = _sample_payload(include_cmcd=True)

    ctrl = _FakeControl()
    ch = _RecordingClickHouse()
    controller, _, _ = _build_controller(ctrl, ch)

    res = controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )

    assert res.derived_publication_complete is True
    by_table: dict[str, tuple[bytes, set[str]]] = {}
    for table, _cols, blob, _n, bids, comp in ch.rb_inserts:
        assert comp is True
        by_table[table] = (blob, bids)

    assert "assets_dims" not in {str(r[2]) for r in ch.pub_inserts[0][1]}
    assert "assets_hotspots" not in {str(r[2]) for r in ch.pub_inserts[0][1]}
    assert by_table[REQUEST_AGGREGATES_V2_TABLE] == by_table["request_aggregates"]
    assert by_table[PERFORMANCE_DIMENSIONS_V2_TABLE] == by_table["performance_minute_dimensions"]

    # Retry on a pre-encoded aggregate batch must prune count() on bucket_start.
    agg_ch = _RecordingClickHouse(count_rows=0)
    agg_adapter = AggregateBatchAdapter(agg_ch)  # type: ignore[arg-type]
    pre_agg = _native.PreEncodedDerivedTable(
        domain="request_aggregate",
        rb_zstd=by_table["request_aggregates"][0],
        uncomp_bytes=len(zstd.ZstdDecompressor().decompress(by_table["request_aggregates"][0], max_output_size=10**6)),
        row_count=2,
        digest="sha256:" + "a" * 64,
        min_ts=_CLOSED_TS.replace(second=0),
        max_ts=(_CLOSED_TS + timedelta(minutes=1)).replace(second=0),
        touched_hours=(_CLOSED_TS.replace(minute=0, second=0),),
    )
    existing_row = {
        "batch_id": publication_batch_uuid("svc-v7", "request_aggregate", "1", "retry-1"),
        "service_id": "svc-v7",
        "domain": "request_aggregate",
        "generation": "1",
        "batch_digest": pre_agg.digest,
        "expected_rows": 2,
        "visible_rows": 0,
        "publication_state": "pending",
        "manifest_version": 1,
    }
    agg_ch.pub_latest[("request_aggregate", existing_row["batch_id"])] = existing_row
    agg_adapter.insert_pre_encoded(HighScaleBatch("retry-1", "svc-v7", "request_aggregate", "1", ()), pre_agg)
    count_queries = [(sql, p) for sql, p in agg_ch.executed if "SELECT count() AS row_count FROM" in sql]
    assert count_queries
    assert all("bucket_start >=" in sql and "bucket_start <=" in sql for sql, _ in count_queries)

    # Code: 241 OOM on a derived table must propagate directly without calling _split_request_facts_rowbinary.
    class _OomErr(RuntimeError):
        ch_code = 241

    oom_ch = _RecordingClickHouse(fail_tables={"network_minute_dimensions": _OomErr("oom")})
    oom_ctrl = _FakeControl()
    oom_controller, _, _ = _build_controller(oom_ctrl, oom_ch)
    split_called = False

    def _forbid_split(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal split_called
        split_called = True
        raise AssertionError("must not split derived RowBinary with request_facts splitter")

    monkeypatch.setattr("backend.high_scale.archive.clickhouse_batch._split_request_facts_rowbinary", _forbid_split)
    oom_res = oom_controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )
    assert oom_res.derived_publication_complete is False
    assert split_called is False


def test_v7_wire_skips_empty_derived_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    _require_v7()
    _stub_ngwaf(monkeypatch)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "0")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    desc, payload = _sample_payload(include_cmcd=False)

    ctrl = _FakeControl()
    ch = _RecordingClickHouse()
    controller, _, _ = _build_controller(ctrl, ch)

    # Also inject a defensive row_count=0 entry for security_dimensions to confirm skipping.
    real_finalize = bc_mod.finalize_request_batch

    def _inject_zero(*args: Any, **kwargs: Any) -> Any:
        res = real_finalize(*args, **kwargs)
        assert res is not None
        assert "cmcd" not in res.derived_rb
        patched = dict(res.derived_rb)
        patched["security_dimensions"] = _native.PreEncodedDerivedTable(
            domain="security_dimensions",
            rb_zstd=b"",
            uncomp_bytes=0,
            row_count=0,
            digest="sha256:" + "0" * 64,
            min_ts=_CLOSED_TS,
            max_ts=_CLOSED_TS,
        )
        return _native.FinalizedRequestObject(
            rb_zstd_chunks=res.rb_zstd_chunks,
            chunk_uncomp_bytes=res.chunk_uncomp_bytes,
            digest=res.digest,
            row_count=res.row_count,
            min_ts=res.min_ts,
            max_ts=res.max_ts,
            slim_rows=res.slim_rows,
            rb_zstd_chunks_v2=res.rb_zstd_chunks_v2,
            chunk_uncomp_bytes_v2=res.chunk_uncomp_bytes_v2,
            projections=res.projections,
            cmcd_events=res.cmcd_events,
            derived_rb=patched,
        )

    monkeypatch.setattr(bc_mod, "finalize_request_batch", _inject_zero)
    res = controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )

    assert res.derived_publication_complete is True
    domains = {str(r[2]) for r in ch.pub_inserts[0][1]}
    assert "cmcd" not in domains
    assert "security_dimensions" not in domains
    assert "request" in domains
    assert "request_aggregate" in domains
    inserted_tables = {t for t, *_ in ch.rb_inserts}
    assert "cmcd_projection_facts" not in inserted_tables
    assert "security_minute_dimensions" not in inserted_tables


def test_v7_wire_falls_back_cleanly_when_v7_finalize_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    _require_v7()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    desc, payload = _sample_payload(include_cmcd=True)
    py_manifests, py_rb_by_table, py_dirty_hours = _run_python_baseline(monkeypatch, desc, payload)

    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControl()
    ch = _RecordingClickHouse()
    controller, _, _ = _build_controller(ctrl, ch)

    calls: list[dict[str, Any]] = []
    real_finalize = bc_mod.finalize_request_batch

    def _fail_v7_once(*args: Any, **kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        if kwargs.get("omit_projections_json"):
            return None
        return real_finalize(*args, **kwargs)

    monkeypatch.setattr(bc_mod, "finalize_request_batch", _fail_v7_once)
    res = controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )

    assert res.derived_publication_complete is True
    assert len(calls) == 2
    assert calls[0].get("omit_projections_json") is True
    assert "derived_batch_uuids" in calls[0]
    assert "omit_projections_json" not in calls[1]
    assert "derived_batch_uuids" not in calls[1]

    got_manifests = {
        m.domain: (m.batch_id, m.digest, m.expected_rows)
        for m in ctrl.rows.values()
        if m.status is PublicationStatus.VISIBLE
    }
    assert {k: v for k, v in got_manifests.items() if k != "network_dimensions"} == {
        k: v for k, v in py_manifests.items() if k != "network_dimensions"
    }
    assert got_manifests["network_dimensions"][0] == py_manifests["network_dimensions"][0]
    fallback_rb_by_table = {
        table: rb_mod.encode_rowbinary(table, cols, rows)
        for table, cols, rows in ch.row_inserts
        if table != hr.HOURLY_V2_DIRTY_TABLE
    }
    for dom in _ALL_DERIVED_DOMAINS:
        tbl = _table_for_domain(dom)
        if dom != "network_dimensions":
            assert fallback_rb_by_table[tbl] == py_rb_by_table[tbl]
        else:
            assert fallback_rb_by_table[tbl]
    rs_dirty_hours = [
        row[1] for table, _cols, rows in ch.row_inserts if table == hr.HOURLY_V2_DIRTY_TABLE for row in rows
    ]
    assert sorted(rs_dirty_hours) == sorted(py_dirty_hours)


def test_v7_wire_non_coalesced_aggregates_still_use_derived_rb(monkeypatch: pytest.MonkeyPatch) -> None:
    _require_v7()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    desc, payload = _sample_payload(include_cmcd=True)
    py_manifests, py_rb_by_table, py_dirty_hours = _run_python_baseline(monkeypatch, desc, payload)

    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")
    ctrl = _FakeControl()
    serving_ch = _RecordingClickHouse()
    agg_ch = _RecordingClickHouse()
    controller, _, _ = _build_controller(ctrl, serving_ch, agg_ch=agg_ch)

    def _forbid_py_rb(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("non-coalesced AggregateBatchAdapter should still use pre-encoded v7 RowBinary")

    monkeypatch.setattr(rb_mod, "encode_rowbinary", _forbid_py_rb)
    res = controller.ingest_batch(
        service_id="svc-v7",
        domain="request",
        sources_payloads=[(desc, payload)],
        claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
    )

    assert res.derived_publication_complete is True
    assert {str(r[2]) for r in serving_ch.pub_inserts[0][1]} == {"request", "cmcd"}
    assert {str(r[2]) for r in agg_ch.pub_inserts[0][1]} == set(_ALL_DERIVED_DOMAINS) - {"cmcd"}
    got_manifests = {
        m.domain: (m.batch_id, m.digest, m.expected_rows)
        for m in ctrl.rows.values()
        if m.status is PublicationStatus.VISIBLE
    }
    assert {k: v for k, v in got_manifests.items() if k != "network_dimensions"} == {
        k: v for k, v in py_manifests.items() if k != "network_dimensions"
    }
    assert got_manifests["network_dimensions"][0] == py_manifests["network_dimensions"][0]
    combined_rb = {**_decompress_by_table(serving_ch), **_decompress_by_table(agg_ch)}
    for dom in _ALL_DERIVED_DOMAINS:
        tbl = _table_for_domain(dom)
        if dom != "network_dimensions":
            assert combined_rb[tbl] == py_rb_by_table[tbl]
        else:
            assert combined_rb[tbl]
    rs_dirty_hours = [
        row[1] for table, _cols, rows in agg_ch.row_inserts if table == hr.HOURLY_V2_DIRTY_TABLE for row in rows
    ]
    assert sorted(rs_dirty_hours) == sorted(py_dirty_hours)


def test_v7_wire_secondary_heartbeat_uses_pre_encoded_digest_and_cleans_up_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_v7()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    ch = _RecordingClickHouse(fail_tables={REQUEST_AGGREGATES_V2_TABLE: RuntimeError("v2 down")})
    adapter = AggregateBatchAdapter(ch)  # type: ignore[arg-type]
    digest = "sha256:" + "b" * 64
    pre = _native.PreEncodedDerivedTable(
        domain="request_aggregate",
        rb_zstd=zstd.ZstdCompressor(level=1).compress(b"rb"),
        uncomp_bytes=2,
        row_count=3,
        digest=digest,
        min_ts=_CLOSED_TS.replace(second=0),
        max_ts=_CLOSED_TS.replace(second=0),
        touched_hours=(_CLOSED_TS.replace(minute=0, second=0),),
    )
    monkeypatch.setattr("backend.high_scale.archive.clickhouse_batch.PUBLICATION_HEARTBEAT_S", -1.0)
    with pytest.raises(RuntimeError, match="v2 down"):
        adapter.insert_pre_encoded(HighScaleBatch("hb-1", "svc-v7", "request_aggregate", "1", ()), pre)
    pending_rows = [r for tag, rows in ch.pub_inserts if tag == "pending" for r in rows]
    assert len(pending_rows) >= 2
    assert all(str(r[4]) == digest and int(r[5]) == 3 for r in pending_rows)
    assert all(t != "request_aggregates_v2" for t, _ in ch.deleted)

    # Also confirm sec_table is cleaned up if a subsequent chunk fails after inserting one chunk.
    calls = 0
    orig_insert_rb = ch.insert_rowbinary

    def _fail_second_v2(
        table: str,
        columns: Sequence[str],
        payload: bytes,
        row_count: int,
        *,
        batch_ids: set[str] | None = None,
        compressed: bool = True,
    ) -> int:
        nonlocal calls
        if table == REQUEST_AGGREGATES_V2_TABLE:
            calls += 1
            if calls == 2:
                raise RuntimeError("v2 chunk 2 down")
            return row_count
        return orig_insert_rb(table, columns, payload, row_count, batch_ids=batch_ids, compressed=compressed)

    ch2 = _RecordingClickHouse()
    ch2.insert_rowbinary = _fail_second_v2  # type: ignore[method-assign]
    adapter2 = AggregateBatchAdapter(ch2)  # type: ignore[arg-type]
    pre_rf = bc_mod.PreEncodedRequestFacts(
        rb_zstd_chunks=(
            (zstd.ZstdCompressor(level=1).compress(b"a"), 1),
            (zstd.ZstdCompressor(level=1).compress(b"b"), 1),
        ),
        digest=digest,
        row_count=2,
        min_ts=_CLOSED_TS.replace(second=0),
        max_ts=_CLOSED_TS.replace(second=0),
    )
    with pytest.raises(RuntimeError, match="v2 chunk 2 down"):
        adapter2._sync_secondary_tables(
            table="request_aggregates",
            secondary_tables=(REQUEST_AGGREGATES_V2_TABLE,),
            columns=["service_id", "bucket_start"],
            mapped_rows=None,
            batch=HighScaleBatch("hb-2", "svc-v7", "request_aggregate", "1", ()),
            batch_uuid=publication_batch_uuid("svc-v7", "request_aggregate", "1", "hb-2"),
            existing=None,
            version=1,
            last_publication_at=None,
            pre_encoded=pre_rf,
        )
    assert (
        REQUEST_AGGREGATES_V2_TABLE,
        publication_batch_uuid("svc-v7", "request_aggregate", "1", "hb-2"),
    ) in ch2.deleted
