from __future__ import annotations

import threading
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.high_scale.archive import clickhouse_batch
from backend.high_scale.archive.clickhouse_batch import (
    ClickHouseBatchAdapter,
    HighScaleBatch,
    PreEncodedRequestFacts,
)
from backend.high_scale.ingest_controller import deferred_archive
from backend.high_scale.query import MAX_DECOMPRESSED_OBJECT_BYTES

pytestmark = pytest.mark.no_postgres


def test_batch_decoded_max_bytes_env_override_and_clamp(monkeypatch: pytest.MonkeyPatch) -> None:
    assert MAX_DECOMPRESSED_OBJECT_BYTES == 128 * 1024 * 1024
    assert deferred_archive.HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES == 1024 * 1024 * 1024

    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", "1024")
    assert deferred_archive._resolve_batch_decoded_max_bytes() == 1024

    above_single_object = MAX_DECOMPRESSED_OBJECT_BYTES + 1024
    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", str(above_single_object))
    assert deferred_archive._resolve_batch_decoded_max_bytes() == above_single_object

    monkeypatch.setenv(
        "HIGH_SCALE_BATCH_DECODED_MAX_BYTES",
        str(deferred_archive.HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES + 1024),
    )
    assert (
        deferred_archive._resolve_batch_decoded_max_bytes() == deferred_archive.HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES
    )

    monkeypatch.setenv("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", "invalid")
    assert deferred_archive._resolve_batch_decoded_max_bytes() == 64 * 1024 * 1024


def _make_pre_encoded(chunks: tuple[tuple[bytes, int], ...]) -> tuple[HighScaleBatch, PreEncodedRequestFacts]:
    now = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    total_rows = sum(n for _, n in chunks)
    batch = HighScaleBatch("b-conc", "svc", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=chunks,
        digest="sha256:" + "a" * 64,
        row_count=total_rows,
        min_ts=now,
        max_ts=now,
    )
    return batch, pre


def _make_mock_client(insert_fn) -> tuple[MagicMock, list[tuple]]:
    pub_rows: list[tuple] = []
    client = MagicMock()
    client.execute.side_effect = [
        [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS],
        [],
        [{"row_count": 0}],
    ]
    client.insert_rowbinary.side_effect = insert_fn
    client.insert_rows.side_effect = lambda _tbl, _cols, rows: pub_rows.extend(rows)
    return client, pub_rows


def test_concurrent_insert_dispatches_chunks_in_parallel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(clickhouse_batch, "HIGH_SCALE_INSERT_CHUNK_CONCURRENCY", 2)
    barrier = threading.Barrier(2, timeout=2.0)

    def _insert_rb(_tbl: str, _cols: list[str], _data: bytes, n: int, **_kw: object) -> int:
        barrier.wait()
        return n

    comp = zstd.ZstdCompressor(level=1)
    batch, pre = _make_pre_encoded(((comp.compress(b"a" * 10), 10), (comp.compress(b"b" * 10), 12)))
    client, pub_rows = _make_mock_client(_insert_rb)

    receipt = ClickHouseBatchAdapter(client).insert_pre_encoded(batch, pre)
    assert receipt.rows_inserted == 22
    assert client.insert_rowbinary.call_count == 2
    assert pub_rows[-1][6] == 22 and pub_rows[-1][8] == "visible"


def test_concurrent_insert_code_241_oom_split_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    class _ChOomErr(RuntimeError):
        ch_code = 241

    monkeypatch.setattr(clickhouse_batch, "HIGH_SCALE_INSERT_CHUNK_CONCURRENCY", 2)
    monkeypatch.setattr(
        clickhouse_batch,
        "_split_request_facts_rowbinary",
        lambda raw_rb, chunk_rows, _n_promoted: (
            (raw_rb[:1], chunk_rows // 2),
            (raw_rb[1:], chunk_rows - chunk_rows // 2),
        ),
    )

    lock = threading.Lock()
    raised_once = False
    recorded_rows: list[int] = []

    def _insert_rb(_tbl: str, _cols: list[str], _data: bytes, n: int, **_kw: object) -> int:
        nonlocal raised_once
        with lock:
            if n == 10 and not raised_once:
                raised_once = True
                raise _ChOomErr("Code: 241 memory limit")
            recorded_rows.append(n)
        return n

    comp = zstd.ZstdCompressor(level=1)
    batch, pre = _make_pre_encoded(((comp.compress(b"ab"), 10), (comp.compress(b"cd"), 6)))
    client, pub_rows = _make_mock_client(_insert_rb)
    client.execute.side_effect = [
        [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS],
        [],
        [{"row_count": 16}],
    ]

    receipt = ClickHouseBatchAdapter(client).insert_pre_encoded(batch, pre)
    assert receipt.rows_inserted == 16
    assert sorted(recorded_rows) == [5, 5, 6]
    assert client.insert_rowbinary.call_count == 4
    assert pub_rows[-1][6] == 16 and pub_rows[-1][8] == "visible"
