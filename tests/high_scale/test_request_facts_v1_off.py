"""Tests for HIGH_SCALE_REQUEST_FACTS_V1_WRITE (v2-only request_facts mode)."""

from __future__ import annotations

import ipaddress
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import pytest
import zstandard as zstd

from backend.core.clickhouse import constants as ch_const
from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_TABLES,
    REQUEST_FACTS_V2_TABLE,
    ClickHouseError,
)
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import publication_reaper
from backend.high_scale.archive import clickhouse_batch as cb
from backend.high_scale.archive.clickhouse_batch import (
    ClickHouseBatchAdapter,
    HighScaleBatch,
    PreEncodedRequestFacts,
    promote_cf_columns_and_mvs,
)
from backend.high_scale.ingest_controller.batch_coordinator import (
    HighScaleIngestController,
    _FinalizedNativeRequest,
)
from backend.high_scale.request_facts_v2_migration import (
    _CF_BOOL_DEFAULT_ZERO,
    _CF_NULLABLE_BOOL,
    _CF_NULLABLE_FLOAT64,
    _CF_NULLABLE_INT64,
    _CF_NULLABLE_UINT8,
    _CF_NULLABLE_UINT16,
    _CF_NULLABLE_UINT32,
    _CF_NULLABLE_UINT64,
    _CF_UINT32_DEFAULT_ZERO,
    REQUEST_FACTS_V2_COLUMN_TYPES,
    REQUEST_FACTS_V2_COLUMNS,
)
from backend.utils.runtime_modes import request_facts_v1_write_enabled

pytestmark = pytest.mark.no_postgres

_B1 = str(UUID(int=101))
_B2 = str(UUID(int=102))
_E1 = str(UUID(int=201))
_E2 = str(UUID(int=202))
_NOW = datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC)
_V2_NULLABLE = frozenset(
    (
        *_CF_NULLABLE_UINT8,
        *_CF_NULLABLE_UINT16,
        *_CF_NULLABLE_UINT32,
        *_CF_NULLABLE_UINT64,
        *_CF_NULLABLE_INT64,
        *_CF_NULLABLE_BOOL,
        *_CF_NULLABLE_FLOAT64,
    )
)
_V2_ZERO = frozenset((*_CF_UINT32_DEFAULT_ZERO, *_CF_BOOL_DEFAULT_ZERO))


def _enable_v2_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")


def _v2_schema_rows() -> list[dict[str, str]]:
    return [
        {
            "name": col,
            "type": REQUEST_FACTS_V2_COLUMN_TYPES[col],
            "default_kind": "DEFAULT" if col == "url_is_probe" else "",
        }
        for col in REQUEST_FACTS_V2_COLUMNS
    ]


def _make_v2_row_tuple(event_id: str, url: str = "/api/items") -> tuple[object, ...]:
    base: dict[str, object] = {
        "service_id": "svc-1",
        "event_id": UUID(event_id),
        "event_timestamp": _NOW,
        "ingest_timestamp": _NOW,
        "source_object_key": "logs/a.gz",
        "source_object_version": "v1",
        "line_ordinal": 1,
        "transform_version": "t1",
        "batch_id": UUID(_B1),
        "country": "US",
        "client_ip": ipaddress.IPv6Address("::ffff:192.0.2.1"),
        "url": url,
        "url_is_probe": 0,
        "custom_fields": {"alpha": "1"},
        "cmcd": {"br": "500"},
        "capture_v1": 0,
    }
    return tuple(
        base.get(c, None if c in _V2_NULLABLE else (0 if c in _V2_ZERO else "")) for c in REQUEST_FACTS_V2_COLUMNS
    )


class _V2OnlyClient:
    def __init__(
        self,
        *,
        v2_ready: bool = True,
        fail_first_rb_oom: bool = False,
        v2_compact_limit: int = cb._WHOLE_BATCH_MIN_BYTES_FOR_WIDE_PART,
    ) -> None:
        self.v2_ready = v2_ready
        self.fail_first_rb_oom = fail_first_rb_oom
        self.v2_compact_limit = v2_compact_limit
        self.executed: list[str] = []
        self.rb_inserts: list[tuple[str, list[str], bytes, int]] = []
        self.row_inserts: list[tuple[str, list[str], list[tuple[object, ...]]]] = []
        self.deleted: list[tuple[str, str]] = []
        self._oom_raised = False

    def execute(self, sql: str, params: dict[str, object] | None = None, **_kw: object) -> list[dict[str, object]]:
        self.executed.append(sql)
        if "system.columns" in sql and "table = 'request_facts_v2'" in sql:
            return _v2_schema_rows() if self.v2_ready else []  # type: ignore[return-value]
        if "system.tables" in sql and "'request_facts_v2'" in sql:
            return [
                {
                    "name": "request_facts_v2",
                    "engine_full": f"MergeTree SETTINGS min_bytes_for_wide_part = {self.v2_compact_limit}",
                }
            ]
        if "high_scale_batch_publications" in sql and "SELECT" in sql:
            return []
        if "SELECT count() AS row_count FROM `request_facts_v2`" in sql:
            return [{"row_count": sum(n for t, _, _, n in self.rb_inserts if t == REQUEST_FACTS_V2_TABLE)}]
        return []

    def insert_rowbinary(
        self,
        table: str,
        columns: list[str],
        payload: bytes,
        row_count: int,
        **_kw: object,
    ) -> int:
        if self.fail_first_rb_oom and not self._oom_raised:
            self._oom_raised = True
            raise ClickHouseError("memory limit exceeded", query_id="q-oom", status_code=500, ch_code=241)
        self.rb_inserts.append((table, list(columns), payload, row_count))
        return row_count

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[object, ...]], **_kw: object) -> int:
        self.row_inserts.append((table, list(columns), list(rows)))
        return len(rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self.deleted.append((table, batch_id))

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str) -> None:
        self.deleted.append((f"derived:{table}", batch_id))


def test_request_facts_v1_write_defaults_true(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    assert request_facts_v1_write_enabled() is True
    assert ch_const.effective_request_facts_v1_write_enabled() is True


@pytest.mark.parametrize(
    ("dual_write", "read_v2"),
    [("false", "false"), ("true", "false"), ("false", "true")],
)
def test_v1_write_false_ignored_with_warning_unless_both_v2_flags_true(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    dual_write: str,
    read_v2: str,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", dual_write)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", read_v2)
    ch_const._rf_v1_off_warned_state = None
    with caplog.at_level(logging.WARNING, logger="backend.core.clickhouse.constants"):
        assert request_facts_v1_write_enabled() is False
        assert ch_const.effective_request_facts_v1_write_enabled() is True
        assert ch_const.effective_request_facts_v1_write_enabled() is True
    warnings = [r for r in caplog.records if "HIGH_SCALE_REQUEST_FACTS_V1_WRITE=false ignored" in r.getMessage()]
    assert len(warnings) == 1


def test_v1_write_false_active_when_both_v2_flags_true(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    assert request_facts_v1_write_enabled() is False
    assert ch_const.effective_request_facts_v1_write_enabled() is False


def test_pre_encoded_v2_only_writes_only_v2_without_v1_chunks_or_cf_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    client = _V2OnlyClient(v2_ready=True)
    adapter = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
    raw_v2 = encode_rowbinary(
        REQUEST_FACTS_V2_TABLE,
        REQUEST_FACTS_V2_COLUMNS,
        [_make_v2_row_tuple(_E1, "/a"), _make_v2_row_tuple(_E2, "/b")],
    )
    zstd_v2 = zstd.ZstdCompressor(level=1).compress(raw_v2)
    batch = HighScaleBatch("b-v2-only", "svc-1", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=(),
        digest="sha256:v2only",
        row_count=2,
        min_ts=_NOW,
        max_ts=_NOW,
        rb_zstd_chunks_v2=((zstd_v2, 2),),
    )

    with patch.object(adapter, "_direct_cf_columns_ready", return_value=False):
        assert adapter.supports_pre_encoded_request_facts() is True
        receipt = adapter.insert_pre_encoded(batch, pre)

    assert receipt.rows_inserted == 2
    assert len(client.rb_inserts) == 1
    table, cols, payload, n = client.rb_inserts[0]
    assert table == REQUEST_FACTS_V2_TABLE
    assert cols == list(REQUEST_FACTS_V2_COLUMNS)
    assert payload == zstd_v2
    assert n == 2
    assert not any(t == "request_facts" for t, _, _ in client.row_inserts)
    assert adapter._get_request_facts_row_bytes_ema() is not None
    assert not any("table = 'request_facts'" in sql for sql in client.executed)
    assert not any("`request_facts`" in sql for sql in client.executed)


def test_pre_encoded_v2_only_oom_splits_via_v2_rowbinary(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    client = _V2OnlyClient(v2_ready=True, fail_first_rb_oom=True)
    adapter = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
    row1 = _make_v2_row_tuple(_E1, "/first")
    row2 = _make_v2_row_tuple(_E2, "/second")
    raw_v2 = encode_rowbinary(REQUEST_FACTS_V2_TABLE, REQUEST_FACTS_V2_COLUMNS, [row1, row2])
    zstd_v2 = zstd.ZstdCompressor(level=1).compress(raw_v2)
    batch = HighScaleBatch("b-v2-oom", "svc-1", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=(),
        digest="sha256:v2oom",
        row_count=2,
        min_ts=_NOW,
        max_ts=_NOW,
        rb_zstd_chunks_v2=((zstd_v2, 2),),
    )

    receipt = adapter.insert_pre_encoded(batch, pre)
    assert receipt.rows_inserted == 2
    assert [(t, n) for t, _, _, n in client.rb_inserts] == [
        (REQUEST_FACTS_V2_TABLE, 1),
        (REQUEST_FACTS_V2_TABLE, 1),
    ]
    dctx = zstd.ZstdDecompressor()
    recombined = b"".join(dctx.decompress(p) for _, _, p, _ in client.rb_inserts)
    assert recombined == raw_v2


def test_pre_encoded_v2_only_rejects_missing_v2_table_or_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    batch = HighScaleBatch("b-bad", "svc-1", "request", "1", ())

    not_ready = ClickHouseBatchAdapter(_V2OnlyClient(v2_ready=False))  # type: ignore[arg-type]
    assert not_ready.supports_pre_encoded_request_facts() is False
    with pytest.raises(RuntimeError, match="request_facts_v2 table is absent or incomplete"):
        not_ready.insert_pre_encoded(
            batch,
            PreEncodedRequestFacts(
                rb_zstd_chunks=(),
                digest="sha256:bad",
                row_count=1,
                min_ts=_NOW,
                max_ts=_NOW,
                rb_zstd_chunks_v2=((b"z", 1),),
            ),
        )

    ready = ClickHouseBatchAdapter(_V2OnlyClient(v2_ready=True))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="request_facts_v2 payload is missing or invalid"):
        ready.insert_pre_encoded(
            batch,
            PreEncodedRequestFacts(
                rb_zstd_chunks=((b"v1", 1),),
                digest="sha256:bad",
                row_count=1,
                min_ts=_NOW,
                max_ts=_NOW,
                rb_zstd_chunks_v2=(),
            ),
        )


def test_non_pre_encoded_v2_only_maps_directly_and_skips_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    client = _V2OnlyClient(v2_ready=True)
    adapter = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
    raw_row = {
        "event_id": _E1,
        "timestamp": "2026-12-25T14:00:00Z",
        "ts_ms": 1798207200345,
        "source_object_key": "logs/a.gz",
        "source_object_version": "v1",
        "line_ordinal": 7,
        "transform_version": "t1",
        "country": "US",
        "client_ip": "198.51.100.9",
        "url": "/.env",
        "custom_fields": {"z_key": "2", "a_key": "1", "cmcd_br": "500", "status": "200"},
        "cmcd": {"su": "1", "br": "500"},
    }
    batch = HighScaleBatch("b-v2-rows", "svc-1", "request", "1", (raw_row,))
    assert REQUEST_FACTS_V2_TABLE in CLICKHOUSE_HIGH_SCALE_TABLES

    with (
        patch.object(cb, "_rows_for_domain", side_effect=AssertionError("must not map v1 rows")),
        patch.object(cb, "_v1_request_rows_to_v2", side_effect=AssertionError("must not convert v1 rows")),
    ):
        receipt = adapter.insert(batch)

    assert receipt.rows_inserted == 1
    assert client.rb_inserts == []
    assert not any(t == "request_facts" for t, _, _ in client.row_inserts)
    v2_inserts = [x for x in client.row_inserts if x[0] == REQUEST_FACTS_V2_TABLE]
    assert len(v2_inserts) == 1
    table, cols, rows = v2_inserts[0]
    assert table == REQUEST_FACTS_V2_TABLE
    assert cols == list(REQUEST_FACTS_V2_COLUMNS)
    assert len(rows) == 1
    row = dict(zip(cols, rows[0], strict=True))
    assert row["event_timestamp"] == datetime(2026, 12, 25, 14, 0, 0, 345000, tzinfo=UTC)
    assert row["client_ip"] == ipaddress.IPv6Address("::ffff:198.51.100.9").packed
    assert row["url_is_probe"] == 1
    assert list(row["custom_fields"].items()) == [("a_key", "1"), ("z_key", "2")]
    assert list(row["cmcd"].items()) == [("br", "500"), ("su", "1")]
    assert row["_cf_status"] == 200
    assert not any("`request_facts`" in sql for sql in client.executed)


def test_request_facts_stay_compact_and_startup_ddl_skip_v1_in_v2_only(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    client = _V2OnlyClient(v2_ready=True, v2_compact_limit=cb._WHOLE_BATCH_MIN_BYTES_FOR_WIDE_PART)
    adapter = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
    assert adapter._request_facts_stay_compact() is True
    assert any("name IN ('request_facts_v2')" in sql for sql in client.executed)
    assert not any("'request_facts'" in sql for sql in client.executed)

    ddl_queries: list[str] = []

    class _DdlClient:
        def execute(self, sql: str, *_a: object, **_kw: object) -> list[dict[str, object]]:
            ddl_queries.append(sql)
            return []

    promote_cf_columns_and_mvs(_DdlClient(), logging.getLogger("test"))  # type: ignore[arg-type]
    assert not any("table = 'request_facts'" in sql for sql in ddl_queries)
    assert not any("ALTER TABLE request_facts" in sql for sql in ddl_queries)
    assert any("request_facts_v2" in sql for sql in ddl_queries)


def test_batch_coordinator_clears_v1_chunks_in_v2_only(monkeypatch: pytest.MonkeyPatch) -> None:
    _enable_v2_only(monkeypatch)
    captured: list[PreEncodedRequestFacts] = []

    class _Serving:
        def publish(self, batch: HighScaleBatch, *, pre_encoded: PreEncodedRequestFacts) -> object:
            captured.append(pre_encoded)
            return SimpleNamespace(batch_id=batch.batch_id, status="visible", row_count=pre_encoded.row_count)

    coord = object.__new__(HighScaleIngestController)
    coord._serving = _Serving()  # type: ignore[assignment]
    coord._aggregates = None  # type: ignore[assignment]
    finalized = SimpleNamespace(
        rb_zstd_chunks=((b"v1-discard", 1),),
        rb_zstd_chunks_v2=((b"v2-keep", 1),),
        digest="sha256:native",
        row_count=1,
        min_ts=_NOW,
        max_ts=_NOW,
        cmcd_events=[],
        projections=None,
        derived_rb={},
    )
    res = _FinalizedNativeRequest(
        finalized=finalized,  # type: ignore[arg-type]
        used_derived_rb=True,
        derived_domains=(),
        emit_assets=False,
    )
    HighScaleIngestController._publish_finalized_native_request(
        coord,
        service_id="svc-1",
        domain="request",
        publication_id="pub-1",
        batch_id="b-1",
        owner_epoch=1,
        object_keys=("k1",),
        result=res,
        can_coalesce_serving=True,
        serving_adapter=SimpleNamespace(_client=object()),
        agg_adapter=None,
        claim_fence=None,
    )
    assert len(captured) == 1
    assert captured[0].rb_zstd_chunks == ()
    assert captured[0].rb_zstd_chunks_v2 == ((b"v2-keep", 1),)


def test_publication_reaper_freezes_request_facts_only_in_v2_only(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    ch_const._rf_v1_off_warned_state = None
    assert publication_reaper._is_frozen_v1_table("request_facts") is False

    _enable_v2_only(monkeypatch)
    assert publication_reaper._is_frozen_v1_table("request_facts") is True
    assert publication_reaper._publication_tables_for_domain("request") == ("request_facts", REQUEST_FACTS_V2_TABLE)

    calls: list[str] = []

    class _RealLikeClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, object] | None = None, **_kw: object) -> list[dict[str, str]]:
            calls.append(sql)
            if "system.data_skipping_indices" in sql:
                return [{"table": "request_facts"}, {"table": "request_facts_v2"}]
            return []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_RealLikeClient())
    assert checker.batch("svc-1", {"request": {_B1}}) == frozenset({_B1})  # type: ignore[attr-defined]
    assert sum("`request_facts`" in s for s in calls) == 1
    calls.clear()
    assert checker.batch("svc-1", {"request": {_B1}}) == frozenset({_B1})  # type: ignore[attr-defined]
    assert [s for s in calls if "`request_facts`" in s] == []


@pytest.mark.parametrize(
    ("abi_version", "v1_off", "emit_v2", "expected_omit_v1"),
    [
        (13, True, True, True),
        (12, True, True, False),
        (13, False, True, False),
        (13, True, False, False),
    ],
)
def test_finalize_native_request_batch_omit_v1_gating(
    monkeypatch: pytest.MonkeyPatch,
    abi_version: int,
    v1_off: bool,
    emit_v2: bool,
    expected_omit_v1: bool,
) -> None:
    from backend.high_scale.ingest_controller import batch_coordinator as bc

    if v1_off:
        _enable_v2_only(monkeypatch)
    else:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "true")
    monkeypatch.setattr(bc, "native_abi_version", lambda: abi_version)
    monkeypatch.setattr(bc, "assets_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "value_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "cmcd_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "session_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "_weighted_rollups_write_enabled", lambda: False)

    seen_omit_v1: list[bool] = []

    def _fake_finalize(*_args: object, **kwargs: object) -> object:
        seen_omit_v1.append(bool(kwargs["omit_v1"]))
        return SimpleNamespace(
            rb_zstd_chunks=() if kwargs["omit_v1"] else ((b"v1", 1),),
            rb_zstd_chunks_v2=((b"v2", 1),) if kwargs["emit_v2"] else (),
            digest="sha256:ok",
            row_count=1,
            min_ts=_NOW,
            max_ts=_NOW,
            projections=object(),
            cmcd_events=[],
            derived_rb={},
        )

    monkeypatch.setattr(bc, "finalize_request_batch", _fake_finalize)
    coord = object.__new__(HighScaleIngestController)
    res = coord._finalize_native_request_batch(
        service_id="svc-1",
        domain="request",
        publication_id="pub-1",
        batch_uuid=_B1,
        owner_epoch=1,
        prepared=object(),  # type: ignore[arg-type]
        source_indices=(0,),
        expected_rows=1,
        ngwaf_bots={},
        max_chunk_bytes=1024,
        emit_v2=emit_v2,
        can_use_derived_rb=True,
    )
    assert res is not None
    assert seen_omit_v1 == [expected_omit_v1]


def test_finalize_native_request_batch_passes_omit_v1_to_all_calls_and_rejects_v1_chunks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.ingest_controller import batch_coordinator as bc

    _enable_v2_only(monkeypatch)
    monkeypatch.setattr(bc, "native_abi_version", lambda: 13)
    monkeypatch.setattr(bc, "assets_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "value_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "cmcd_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "session_rollup_write_enabled", lambda: False)
    monkeypatch.setattr(bc, "_weighted_rollups_write_enabled", lambda: False)

    seen_calls: list[tuple[bool, bool, bool]] = []

    def _always_none(*_args: object, **kwargs: object) -> None:
        seen_calls.append(
            (
                bool(kwargs["omit_v1"]),
                bool(kwargs.get("derived_batch_uuids") is not None),
                bool(kwargs.get("omit_projections_json", False)),
            )
        )
        return None

    monkeypatch.setattr(bc, "finalize_request_batch", _always_none)
    coord = object.__new__(HighScaleIngestController)
    assert (
        coord._finalize_native_request_batch(
            service_id="svc-1",
            domain="request",
            publication_id="pub-1",
            batch_uuid=_B1,
            owner_epoch=1,
            prepared=object(),  # type: ignore[arg-type]
            source_indices=(0,),
            expected_rows=1,
            ngwaf_bots={},
            max_chunk_bytes=1024,
            emit_v2=True,
            can_use_derived_rb=True,
            require_derived_rb=True,
        )
        is None
    )
    assert seen_calls == [(True, True, True), (True, True, False)]

    seen_calls.clear()
    assert (
        coord._finalize_native_request_batch(
            service_id="svc-1",
            domain="request",
            publication_id="pub-1",
            batch_uuid=_B1,
            owner_epoch=1,
            prepared=object(),  # type: ignore[arg-type]
            source_indices=(0,),
            expected_rows=1,
            ngwaf_bots={},
            max_chunk_bytes=1024,
            emit_v2=True,
            can_use_derived_rb=False,
            require_derived_rb=False,
        )
        is None
    )
    assert seen_calls == [(True, False, False)]

    # Rejects non-empty v1 chunks when omit_v1=True.
    monkeypatch.setattr(
        bc,
        "finalize_request_batch",
        lambda *_a, **_kw: SimpleNamespace(
            rb_zstd_chunks=((b"unexpected-v1", 1),),
            rb_zstd_chunks_v2=((b"v2", 1),),
            digest="sha256:bad",
            row_count=1,
            min_ts=_NOW,
            max_ts=_NOW,
            projections=object(),
            cmcd_events=[],
            derived_rb={},
        ),
    )
    assert (
        coord._finalize_native_request_batch(
            service_id="svc-1",
            domain="request",
            publication_id="pub-1",
            batch_uuid=_B1,
            owner_epoch=1,
            prepared=object(),  # type: ignore[arg-type]
            source_indices=(0,),
            expected_rows=1,
            ngwaf_bots={},
            max_chunk_bytes=1024,
            emit_v2=True,
            can_use_derived_rb=True,
        )
        is None
    )
