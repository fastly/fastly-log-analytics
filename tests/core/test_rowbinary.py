"""Unit tests for ClickHouse RowBinary encoding."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.core.clickhouse.rowbinary import can_encode_rowbinary, encode_rowbinary

pytestmark = pytest.mark.no_postgres


def _read_varuint(buf: bytes, pos: int) -> tuple[int, int]:
    val = 0
    shift = 0
    while True:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if b < 0x80:
            return val, pos
        shift += 7


def test_uuid_uses_clickhouse_little_endian_halves() -> None:
    u = uuid.UUID("01020304-0506-0708-090a-0b0c0d0e0f10")
    cols = ["service_id", "bucket_start", "dimension", "value", "request_count", "batch_id", "publication_state"]
    assert can_encode_rowbinary("request_aggregates", cols)
    body = encode_rowbinary(
        "request_aggregates",
        cols,
        [("svc", datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "status", "200", 42, str(u), "visible")],
    )
    pos = 0
    svc_len, pos = _read_varuint(body, pos)
    assert body[pos : pos + svc_len] == b"svc"
    pos += svc_len + 4  # bucket_start UInt32
    dim_len, pos = _read_varuint(body, pos)
    pos += dim_len
    val_len, pos = _read_varuint(body, pos)
    pos += val_len + 8  # request_count UInt64
    raw_uuid = body[pos : pos + 16]
    assert raw_uuid == bytes.fromhex("0807060504030201100f0e0d0c0b0a09")
    assert body[pos + 16 : pos + 17] == b"\x02"


def test_request_facts_direct_cf_and_invalid_values_rejected() -> None:
    cols = [
        "service_id",
        "event_id",
        "event_timestamp",
        "ingest_timestamp",
        "source_object_key",
        "source_object_version",
        "line_ordinal",
        "transform_version",
        "batch_id",
        "publication_state",
        "capture_v1",
        "country",
        "client_ip",
        "url",
        "custom_fields",
        "cmcd",
        *PROMOTED_CF_COLUMNS,
    ]
    assert can_encode_rowbinary("request_facts", cols)
    now = datetime(2026, 12, 22, 12, 0, 1, 234000, tzinfo=UTC)
    row = (
        "svc",
        str(uuid.uuid4()),
        now,
        now,
        "raw/k.gz",
        "v1",
        7,
        "t1",
        str(uuid.uuid4()),
        "visible",
        123,
        "US",
        "198.51.100.1",
        "/ok",
        {"custom": "val"},
        {"sid": "s1"},
        *("" for _ in PROMOTED_CF_COLUMNS),
    )
    body = encode_rowbinary("request_facts", cols, [row])
    assert len(body) > 100

    with pytest.raises(ValueError):
        encode_rowbinary("request_facts", cols, [row[:-1]])
    with pytest.raises(ValueError):
        encode_rowbinary(
            "performance_minute_summary",
            ["edge_processing_sum_ms"],
            [(float("nan"),)],
        )
    with pytest.raises(ValueError):
        encode_rowbinary(
            "request_aggregates",
            ["request_count"],
            [(-1,)],
        )
    with pytest.raises(ValueError):
        encode_rowbinary(
            "request_aggregates",
            ["publication_state"],
            [("invalid",)],
        )
    with pytest.raises(ValueError, match="invalid datetime string"):
        encode_rowbinary(
            "request_aggregates",
            ["bucket_start"],
            [("not-a-timestamp",)],
        )


def test_datetime_encoding_uses_utc_helpers_for_strings_naive_and_dates() -> None:
    from datetime import date, timedelta, timezone

    expected = encode_rowbinary("request_aggregates", ["bucket_start"], [(datetime(2026, 12, 22, 12, 0, tzinfo=UTC),)])
    assert encode_rowbinary("request_aggregates", ["bucket_start"], [("2026-12-22T12:00:00Z",)]) == expected
    assert encode_rowbinary("request_aggregates", ["bucket_start"], [(datetime(2026, 12, 22, 12, 0),)]) == expected
    assert (
        encode_rowbinary(
            "request_aggregates",
            ["bucket_start"],
            [(datetime(2026, 12, 22, 14, 0, tzinfo=timezone(timedelta(hours=2))),)],
        )
        == expected
    )
    expected_date = encode_rowbinary(
        "request_aggregates", ["bucket_start"], [(datetime(2026, 12, 22, 0, 0, tzinfo=UTC),)]
    )
    assert encode_rowbinary("request_aggregates", ["bucket_start"], [(date(2026, 12, 22),)]) == expected_date


def test_performance_summary_ttl_columns_rowbinary_encoding() -> None:
    import struct

    cols = ["ttl_lt_60s", "ttl_1m_1h", "ttl_1h_1d", "ttl_gt_1d", "ttl_semantic_version"]
    assert can_encode_rowbinary("performance_minute_summary", cols)
    body = encode_rowbinary("performance_minute_summary", cols, [(1, 2, 3, 4, 1)])
    assert body == struct.pack("<QQQQB", 1, 2, 3, 4, 1)
    with pytest.raises(ValueError):
        encode_rowbinary("performance_minute_summary", ["ttl_lt_60s"], [(-1,)])
    with pytest.raises(ValueError):
        encode_rowbinary("performance_minute_summary", ["ttl_semantic_version"], [(256,)])
    with pytest.raises(ValueError):
        encode_rowbinary("performance_minute_summary", ["ttl_gt_1d"], [(True,)])


def test_request_aggregates_v2_encodes_identically_to_v1() -> None:
    cols = ["service_id", "bucket_start", "dimension", "value", "request_count", "batch_id", "publication_state"]
    rows = [
        (
            "svc",
            datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "status",
            "200",
            42,
            "01020304-0506-0708-090a-0b0c0d0e0f10",
            "visible",
        )
    ]
    assert can_encode_rowbinary("request_aggregates_v2", cols)
    assert encode_rowbinary("request_aggregates_v2", cols, rows) == encode_rowbinary("request_aggregates", cols, rows)
    with pytest.raises(ValueError):
        encode_rowbinary("request_aggregates_v2", ["request_count"], [(-1,)])


def test_performance_minute_dimensions_v2_encodes_identically_to_v1() -> None:
    cols = [
        "service_id",
        "bucket_start",
        "dimension",
        "value",
        "requests",
        "latency_count",
        "latency_sum_ms",
        "latency_p50_ms",
        "latency_p95_ms",
        "latency_p99_ms",
        "latency_min_us",
        "latency_max_us",
        "latency_sk_v",
        "latency_sk_w",
        "semantic_version",
        "batch_id",
        "publication_state",
    ]
    rows = [
        (
            "svc",
            datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "url",
            "/api",
            10,
            10,
            12500.0,
            1000.0,
            2000.0,
            3000.0,
            500.0,
            3500.0,
            [1000.0, 2000.0],
            [6, 4],
            2,
            "01020304-0506-0708-090a-0b0c0d0e0f10",
            "visible",
        )
    ]
    assert can_encode_rowbinary("performance_minute_dimensions_v2", cols)
    assert encode_rowbinary("performance_minute_dimensions_v2", cols, rows) == encode_rowbinary(
        "performance_minute_dimensions", cols, rows
    )
    with pytest.raises(ValueError):
        encode_rowbinary("performance_minute_dimensions_v2", ["latency_count"], [(-1,)])


def test_assets_rollup_tables_encode_rowbinary_and_validate() -> None:
    dims_cols = [
        "service_id",
        "bucket_start",
        "asset_type",
        "cache_status",
        "content_encoding_norm",
        "is_compressed",
        "is_compressible",
        "requests",
        "bytes",
        "missing_ttl",
        "missing_encoding",
        "capture_v1",
        "semantic_version",
        "batch_id",
        "publication_state",
    ]
    dims_rows = [
        (
            "svc",
            datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "JavaScript/CSS",
            "MISS",
            "uncompressed",
            0,
            1,
            5,
            100000,
            0,
            0,
            42,
            1,
            "01020304-0506-0708-090a-0b0c0d0e0f10",
            "visible",
        )
    ]
    assert can_encode_rowbinary("assets_minute_dims", dims_cols)
    assert len(encode_rowbinary("assets_minute_dims", dims_cols, dims_rows)) > 0
    with pytest.raises(ValueError):
        encode_rowbinary("assets_minute_dims", ["bytes"], [(-1,)])

    hs_cols = [
        "service_id",
        "bucket_start",
        "kind",
        "url",
        "status",
        "asset_type",
        "requests",
        "bytes",
        "ttl_sum",
        "ttl_count",
        "semantic_version",
        "batch_id",
        "publication_state",
    ]
    hs_rows = [
        (
            "svc",
            datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "large",
            "/app.js",
            200,
            "JavaScript/CSS",
            3,
            90000,
            0.0,
            0,
            1,
            "01020304-0506-0708-090a-0b0c0d0e0f10",
            "visible",
        ),
        (
            "svc",
            datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
            "low_ttl",
            "/app.js",
            0,
            "JavaScript/CSS",
            2,
            0,
            120.5,
            2,
            1,
            "01020304-0506-0708-090a-0b0c0d0e0f10",
            "visible",
        ),
    ]
    assert can_encode_rowbinary("assets_minute_hotspots", hs_cols)
    assert len(encode_rowbinary("assets_minute_hotspots", hs_cols, hs_rows)) > 0
    with pytest.raises(ValueError):
        encode_rowbinary("assets_minute_hotspots", ["kind"], [("invalid",)])
    with pytest.raises(ValueError):
        encode_rowbinary("assets_minute_hotspots", ["ttl_sum"], [(float("nan"),)])
