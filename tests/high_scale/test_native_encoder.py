"""Parity and fallback tests for the native Rust ``hs_fast`` encoder."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale._native import encode_request_facts_rb_zstd, native_available
from backend.high_scale.archive.clickhouse_batch import _DOMAIN_COLUMNS, HighScaleBatch, _rows_for_domain

pytestmark = pytest.mark.no_postgres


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


def _decode_request_row(b: bytes, pos: int) -> tuple[dict, int]:
    out: dict = {}
    out["service_id"], pos = _read_str(b, pos)
    out["event_id"] = b[pos : pos + 16]
    pos += 16
    out["event_ms"] = int.from_bytes(b[pos : pos + 8], "little", signed=True)
    pos += 8
    out["ingest_ms"] = int.from_bytes(b[pos : pos + 8], "little", signed=True)
    pos += 8
    out["src_key"], pos = _read_str(b, pos)
    out["src_ver"], pos = _read_str(b, pos)
    out["line_ord"] = int.from_bytes(b[pos : pos + 8], "little")
    pos += 8
    out["xform"], pos = _read_str(b, pos)
    out["batch_id"] = b[pos : pos + 16]
    pos += 16
    out["pub_state"] = b[pos]
    pos += 1
    out["capture_v1"] = int.from_bytes(b[pos : pos + 4], "little")
    pos += 4
    out["country"], pos = _read_str(b, pos)
    out["client_ip"], pos = _read_str(b, pos)
    out["url"], pos = _read_str(b, pos)
    ncf, pos = _read_varuint(b, pos)
    cf = {}
    for _ in range(ncf):
        k, pos = _read_str(b, pos)
        v, pos = _read_str(b, pos)
        cf[k] = v
    out["custom_fields"] = cf
    ncm, pos = _read_varuint(b, pos)
    cm = {}
    for _ in range(ncm):
        k, pos = _read_str(b, pos)
        v, pos = _read_str(b, pos)
        cm[k] = v
    out["cmcd"] = cm
    for col in PROMOTED_CF_COLUMNS:
        out[col], pos = _read_str(b, pos)
    return out, pos


def test_native_encoder_matches_python_rowbinary_field_for_field() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    base = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    rows = []
    for i in range(16):
        wire = {
            "timestamp": (base + timedelta(milliseconds=i * 5)).isoformat(),
            "url": f"/api/item/{i}",
            "country": "US",
            "client_ip": f"198.51.100.{i}",
            "status": 200 if i % 2 else 500,
            "cache": "HIT" if i % 3 == 0 else "MISS",
            "p_type": "browser" if i % 2 else None,
            "is_ssl": True,
            "is_shield": False,
            "retrans": 0 if i % 3 else 1.5,
            "waf_logged_rules": "" if i % 4 == 0 else None,
            "content_encoding": "gzip" if i % 4 == 0 else "",
            "resp_header_content_encoding": "br" if i % 4 else "",
            "custom_fields": {"custom_k": f"val-{i}", "nested_null": None} if i % 5 == 0 else {},
        }
        raw = json.dumps(wire)
        rows.append(
            {
                **wire,
                "event_id": f"evt-{i}",
                "source_object_key": "raw/k.gz",
                "source_object_version": "v1",
                "line_ordinal": i,
                "transform_version": "t1",
                "raw_json": raw,
                "cmcd": {"sid": "s1", "br": "1200"} if i % 3 == 0 else {},
            }
        )
    batch_uuid = "00000000-0000-4000-8000-000000000001"
    cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
    mapped = _rows_for_domain(HighScaleBatch("b", "svc", "request", "1", tuple(rows)), batch_uuid, direct_cf=True)
    py_rb = encode_rowbinary("request_facts", cols, mapped)
    rs_encoded = encode_request_facts_rb_zstd("svc", batch_uuid, rows)
    assert rs_encoded is not None
    rs_z, min_dt, max_dt = rs_encoded
    assert min_dt <= max_dt
    rs_rb = zstd.ZstdDecompressor().decompress(rs_z, max_output_size=1_000_000)

    pp = rp = 0
    for idx in range(len(rows)):
        pd, pp = _decode_request_row(py_rb, pp)
        rd, rp = _decode_request_row(rs_rb, rp)
        assert pd == rd, f"mismatch at row {idx}"
    assert pp == len(py_rb) and rp == len(rs_rb)


def test_native_encoder_returns_none_for_fallback_cases() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    batch_uuid = "00000000-0000-4000-8000-000000000001"
    assert encode_request_facts_rb_zstd("svc", batch_uuid, [{"event_id": "e1"}]) is None
    assert (
        encode_request_facts_rb_zstd(
            "svc",
            batch_uuid,
            [{"event_id": "e1", "_record_kind": "event", "raw_json": "{}", "timestamp": "2026-12-22T00:00:00Z"}],
        )
        is None
    )
