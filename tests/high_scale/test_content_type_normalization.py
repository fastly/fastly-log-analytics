"""Shared Rust/Python parity tests for ``normalize_content_type``."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale._common import normalize_content_type, normalize_request_dimension_values
from backend.high_scale._native import encode_request_facts_rb_zstd, native_available
from backend.high_scale.archive.clickhouse_batch import (
    _DOMAIN_COLUMNS,
    HighScaleBatch,
    _rows_for_domain,
)
from backend.high_scale.query import _normalize_serving_fields

pytestmark = pytest.mark.no_postgres

_VECTORS_PATH = (
    Path(__file__).resolve().parents[2] / "compute" / "common" / "tests" / "fixtures" / "content_type_vectors.json"
)


def _load_vectors() -> list[tuple[str, str]]:
    data = json.loads(_VECTORS_PATH.read_text(encoding="utf-8"))
    assert data
    return [(raw, expected) for raw, expected in data]


def _read_varuint(b: bytes, pos: int) -> tuple[int, int]:
    v = s = 0
    while True:
        x = b[pos]
        pos += 1
        v |= (x & 0x7F) << s
        if x < 0x80:
            return v, pos
        s += 7


def _read_str(b: bytes, pos: int) -> tuple[str, int]:
    n, pos = _read_varuint(b, pos)
    return b[pos : pos + n].decode("utf-8"), pos + n


def _decode_request_row(b: bytes, pos: int) -> tuple[dict[str, object], int]:
    out: dict[str, object] = {}
    out["service_id"], pos = _read_str(b, pos)
    pos += 16  # event_id
    pos += 8  # event_ms
    pos += 8  # ingest_ms
    out["src_key"], pos = _read_str(b, pos)
    out["src_ver"], pos = _read_str(b, pos)
    pos += 8  # line_ord
    out["xform"], pos = _read_str(b, pos)
    pos += 16  # batch_id
    pos += 1  # pub_state
    pos += 4  # capture_v1
    out["country"], pos = _read_str(b, pos)
    out["client_ip"], pos = _read_str(b, pos)
    out["url"], pos = _read_str(b, pos)
    ncf, pos = _read_varuint(b, pos)
    cf: dict[str, str] = {}
    for _ in range(ncf):
        k, pos = _read_str(b, pos)
        v, pos = _read_str(b, pos)
        cf[k] = v
    out["custom_fields"] = cf
    ncm, pos = _read_varuint(b, pos)
    cm: dict[str, str] = {}
    for _ in range(ncm):
        k, pos = _read_str(b, pos)
        v, pos = _read_str(b, pos)
        cm[k] = v
    out["cmcd"] = cm
    for col in PROMOTED_CF_COLUMNS:
        out[col], pos = _read_str(b, pos)
    return out, pos


def test_python_normalize_content_type_matches_shared_vectors_and_is_idempotent() -> None:
    for raw, expected in _load_vectors():
        got = normalize_content_type(raw)
        assert got == expected, f"raw={raw!r}"
        assert normalize_content_type(got) == expected, f"idempotency raw={raw!r}"
        assert normalize_request_dimension_values("content_type", raw) == ((expected,) if expected else ()), (
            f"dimension raw={raw!r}"
        )


def test_hs_fast_matches_python_on_all_shared_content_type_vectors() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    vectors = _load_vectors()
    base = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
    rows: list[dict[str, object]] = []
    for i, (raw_ct, _expected) in enumerate(vectors):
        wire = {
            "timestamp": (base + timedelta(milliseconds=i)).isoformat(),
            "url": f"/ct/{i}",
            "country": "US",
            "client_ip": "198.51.100.1",
            "status": 200,
            "content_type": raw_ct,
        }
        event: dict[str, object] = {
            **wire,
            "event_id": f"ct-{i}",
            "source_object_key": "raw/ct.gz",
            "source_object_version": "v1",
            "line_ordinal": i,
            "transform_version": "t1",
            "raw_json": json.dumps(wire),
        }
        _normalize_serving_fields(event, "request")
        rows.append(event)

    batch_uuid = "00000000-0000-4000-8000-000000000002"
    cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
    mapped = _rows_for_domain(HighScaleBatch("b", "svc", "request", "1", tuple(rows)), batch_uuid, direct_cf=True)
    py_rb = encode_rowbinary("request_facts", cols, mapped)
    rs_encoded = encode_request_facts_rb_zstd("svc", batch_uuid, rows)
    assert rs_encoded is not None
    rs_rb = zstd.ZstdDecompressor().decompress(rs_encoded[0], max_output_size=4_000_000)

    pp = rp = 0
    for i, (raw_ct, expected) in enumerate(vectors):
        pd, pp = _decode_request_row(py_rb, pp)
        rd, rp = _decode_request_row(rs_rb, rp)
        assert pd == rd, f"row {i} raw={raw_ct!r} expected={expected!r}"
        assert rd["custom_fields"] == pd["custom_fields"]
        assert rd["_cf_content_type"] == expected, f"row {i} raw={raw_ct!r}"
    assert pp == len(py_rb) and rp == len(rs_rb)
