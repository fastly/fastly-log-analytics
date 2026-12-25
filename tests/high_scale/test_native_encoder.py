"""Parity and fallback tests for the native Rust ``hs_fast`` encoder."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import _native, capture
from backend.high_scale._native import encode_request_facts_rb_zstd, native_available
from backend.high_scale.archive.clickhouse_batch import _DOMAIN_COLUMNS, HighScaleBatch, _rows_for_domain
from backend.high_scale.capture import _WIRE_COUNTERS, _retrans_counter, covers
from backend.high_scale.ingest_controller.ngwaf_enrichment import _apply_high_scale_ngwaf_bots
from backend.high_scale.query import _normalize_serving_fields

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


def _assert_parity(rows: list[dict]) -> None:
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
    _assert_parity(rows)


def test_native_encoder_preserves_normalization_and_ngwaf_enrichment() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    base = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    raw_wires: list[dict] = [
        {
            "timestamp": base.isoformat(),
            "url": "/doc",
            "country": "US",
            "client_ip": "198.51.100.1",
            "status": "00200",
            "ttfb": "12",
            "is_ipv6": "true",
            "edge": "0",
            "is_ssl": "true",
            "is_shield": "0",
            "p_type": "A",
            "c_speed": "B",
            "p_desc": "v",
            "content_type": "text/html; charset=utf-8",
            "cc_flags": "stale-while-revalidate=30, public, no-cache=Set-Cookie",
            "resp_vary": "Origin, Accept-Encoding, " + "x-long-" * 12,
            "waf_req_id": "req-bot-1",
            "retrans": "001.00",
            "top_null_extra": None,
            "cmcd_br": "1200",
            "waf_logged_rules": None,
            "custom_fields": {
                "waf_logged_rules": "stale-rule",
                "p_type": "C",
                "content_type": "application/json; charset=utf-8",
            },
        },
        {
            "timestamp": (base + timedelta(milliseconds=10)).isoformat(),
            "url": "/api",
            "country": "GB",
            "client_ip": "198.51.100.2",
            "status": "00404",
            "ttfb": "0",
            "is_ipv6": "false",
            "edge": "yes",
            "is_ssl": "false",
            "is_shield": "yes",
            "p_type": None,
            "c_speed": "M",
            "p_desc": "x",
            "content_type": "application/problem+json",
            "cc_flags": "private, must-revalidate",
            "resp_vary": "User-Agent , Accept-Language",
            "retrans": 1.5,
            "top_null_extra": None,
            "content_encoding": "zstd",
            "custom_fields": {
                "c_speed": "C",
                "p_desc": "g",
                "cc_flags": "no-store, public",
                "resp_vary": " Cookie , Origin ",
                "cmcd-ot": "v",
            },
        },
        {
            "timestamp": (base + timedelta(milliseconds=20)).isoformat(),
            "url": "/mismatch",
            "country": "DE",
            "ip": "198.51.100.3",
            "status": 200,
            "retrans": 1.5,
            "waf_logged_rules": "",
            "cmcd.sid": "sess-9",
        },
    ]
    rows = []
    for i, wire in enumerate(raw_wires):
        event = {
            **json.loads(json.dumps(wire)),
            "event_id": f"norm-{i}",
            "source_object_key": "raw/norm.gz",
            "source_object_version": "v2",
            "line_ordinal": i,
            "transform_version": "t2",
            "raw_json": json.dumps(wire),
        }
        _normalize_serving_fields(event, "request")
        rows.append(event)
    # Simulate post-normalization retrans coercion mismatch against raw float token.
    rows[2]["retrans"] = 1
    _apply_high_scale_ngwaf_bots(rows, {"req-bot-1": ("GoodBot", "search", "Googlebot")})

    assert rows[0]["ngwaf_bot"] == "GoodBot"
    assert rows[0]["ngwaf_bot_category"] == "search"
    assert rows[0]["ngwaf_wellknown_bot"] == "Googlebot"
    assert rows[0]["p_type"] == "anonymous"
    assert rows[0]["c_speed"] == "broadband"
    assert rows[0]["p_desc"] == "vpn"
    assert rows[0]["content_type"] == "html"
    assert rows[0]["cc_flags"] == "public,no-cache,swr"
    assert rows[0]["status"] == 200
    assert rows[0]["ttfb"] == 12.0
    assert rows[0]["is_ipv6"] is True
    assert rows[0]["edge"] is False
    assert rows[1]["is_ipv6"] is False
    assert rows[1]["edge"] is True
    assert rows[0]["custom_fields"]["top_null_extra"] == ""
    assert "waf_logged_rules" not in rows[0]["custom_fields"]

    _assert_parity(rows)


@pytest.mark.parametrize("abi_version", [1, 2, 4])
def test_load_library_rejects_mismatched_abi_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, abi_version: int
) -> None:
    fake_so = tmp_path / "libhs_fast.so"
    fake_so.write_bytes(b"")
    fake_lib = MagicMock()
    fake_lib.hs_fast_version.return_value = abi_version
    monkeypatch.delenv("FLA_DISABLE_NATIVE_INGEST", raising=False)
    monkeypatch.setenv("FLA_HS_FAST_LIB", str(fake_so))
    monkeypatch.setattr(_native, "_LIB", None)
    monkeypatch.setattr(_native, "_HANDLE", None)
    monkeypatch.setattr(_native, "_LIB_CHECKED", False)
    monkeypatch.setattr(_native.ctypes, "CDLL", lambda _path: fake_lib)
    assert _native._load_library() is None


def test_load_library_falls_back_when_handle_create_fails(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fake_so = tmp_path / "libhs_fast.so"
    fake_so.write_bytes(b"")
    fake_lib = MagicMock()
    fake_lib.hs_fast_version.return_value = 3
    fake_lib.hs_fast_handle_create.return_value = 2
    monkeypatch.delenv("FLA_DISABLE_NATIVE_INGEST", raising=False)
    monkeypatch.setenv("FLA_HS_FAST_LIB", str(fake_so))
    monkeypatch.setattr(_native, "_LIB", None)
    monkeypatch.setattr(_native, "_HANDLE", None)
    monkeypatch.setattr(_native, "_LIB_CHECKED", False)
    monkeypatch.setattr(_native.ctypes, "CDLL", lambda _path: fake_lib)
    assert _native._load_library() is None


def test_native_retrans_verification_parity_and_no_python_wire_decode(monkeypatch: pytest.MonkeyPatch) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")

    def _forbid_decode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Python _WIRE_COUNTERS.decode must not run when hs_fast is active")

    monkeypatch.setattr(capture, "_WIRE_COUNTERS", MagicMock(decode=_forbid_decode))

    ts = "2026-12-22T12:00:00+00:00"
    cases: list[tuple[dict, str, bool]] = [
        ({"retrans": 0}, '{"retrans":0}', True),
        ({"retrans": 1}, '{"retrans":1.0}', True),
        ({"retrans": 1}, '{"retrans":1.5}', False),
        ({"retrans": 1.5}, '{"retrans":1.5}', False),
        ({"retrans": "001.00"}, '{"retrans":"001.00"}', True),
        ({"retrans": 1}, '{"retrans":"001.00"}', True),
        ({"retrans": 1}, '{"retrans":true}', False),
        ({"retrans": True}, '{"retrans":1}', False),
        ({"retrans": False}, '{"retrans":0}', False),
        ({"retrans": 1}, '{"retrans":false}', False),
        ({"retrans": 2}, '{"retrans":0,"retrans":2}', True),
        ({"retrans": 1}, '{"retrans":1,"retrans":0}', False),
        ({"retrans": 1}, '{"retrans":1,"retrans":1.5}', False),
        ({"retrans": 1}, '{"retrans":1,"retrans":null}', False),
        ({"retrans": 3}, '{"re\\u0074rans":3}', True),
        ({"retrans": 2**63 - 1}, f'{{"retrans":{2**63 - 1}}}', True),
        ({"retrans": 2**63}, f'{{"retrans":{2**63}}}', False),
        ({"retrans": 1}, '{"retrans":1,"bad":', False),
        ({"retrans": 1}, '{"retrans":1} trailing', False),
        ({"retrans": 1}, '{"retrans":01}', False),
        # Strict JSON rejects decoy nested keys even though capture.py's substring fast path does not.
        ({"retrans": 1}, '{"foo":{"retrans":1}}', False),
        ({"retrans": 1}, '{"custom_fields":{"sub":{"retrans":1}}}', False),
        ({"custom_fields": {"retrans": 4}}, '{"custom_fields":{"retrans":4}}', True),
        ({"retrans": None, "custom_fields": {"retrans": 4}}, '{"retrans":null,"custom_fields":{"retrans":4}}', False),
        ({"retrans": 1}, '{"url":"/\\"retrans\\":1"}', False),
        ({}, '{"url":"/"}', False),
    ]
    batch_uuid = "00000000-0000-4000-8000-000000000001"
    rows = []
    for idx, (fields, raw_json, expected) in enumerate(cases):
        row = {
            "event_id": f"rt-{idx}",
            "timestamp": ts,
            "url": "/",
            "country": "US",
            "client_ip": "198.51.100.1",
            "source_object_key": "raw/rt.gz",
            "source_object_version": "v1",
            "line_ordinal": idx,
            "transform_version": "t1",
            "raw_json": raw_json,
            **fields,
        }
        rows.append(row)
        # Confirm each case's expectation matches the real wire JSON decoder semantics.
        wire = _WIRE_COUNTERS.decode(raw_json) if idx not in {17, 18, 19} else None
        row_counter = _retrans_counter(row)
        wire_ok = isinstance(wire, dict) and row_counter is not None and _retrans_counter(wire) == row_counter
        assert wire_ok is expected, f"case {idx} expectation mismatch: {raw_json}"

    batch = HighScaleBatch("b-rt", "svc", "request", "1", tuple(rows))
    digest_before = batch.digest
    encoded = encode_request_facts_rb_zstd("svc", batch_uuid, rows)
    assert encoded is not None
    assert batch.digest == digest_before
    raw_rb = zstd.ZstdDecompressor().decompress(encoded[0], max_output_size=1_000_000)
    pos = 0
    for idx, ((_, raw_json, expected), row) in enumerate(zip(cases, rows, strict=True)):
        decoded, pos = _decode_request_row(raw_rb, pos)
        assert covers(decoded["capture_v1"], "retrans_verified") is expected, f"case {idx}: {raw_json}"
        assert "_capture_masks" not in row
    assert pos == len(raw_rb)


def test_native_encoder_handle_is_thread_safe_across_concurrent_encodes() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    base = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]

    def _run(worker_id: int) -> None:
        svc = f"svc-{worker_id}"
        batch_uuid = f"00000000-0000-4000-8000-{worker_id:012x}"
        rows = []
        for i in range(8):
            wire = {
                "timestamp": (base + timedelta(milliseconds=worker_id * 100 + i)).isoformat(),
                "url": f"/w/{worker_id}/{i}",
                "country": "US",
                "client_ip": f"198.51.100.{worker_id}",
                "status": 200,
                "retrans": i % 2,
                "custom_fields": {"k": f"v-{worker_id}-{i}"},
            }
            rows.append(
                {
                    **wire,
                    "event_id": f"w{worker_id}-e{i}",
                    "source_object_key": f"raw/{worker_id}.gz",
                    "source_object_version": "v1",
                    "line_ordinal": i,
                    "transform_version": "t1",
                    "raw_json": json.dumps(wire),
                }
            )
        mapped = _rows_for_domain(HighScaleBatch("b", svc, "request", "1", tuple(rows)), batch_uuid, direct_cf=True)
        py_rb = encode_rowbinary("request_facts", cols, mapped)
        rs_encoded = encode_request_facts_rb_zstd(svc, batch_uuid, rows)
        assert rs_encoded is not None
        rs_rb = zstd.ZstdDecompressor().decompress(rs_encoded[0], max_output_size=1_000_000)
        pp = rp = 0
        for _ in range(len(rows)):
            pd, pp = _decode_request_row(py_rb, pp)
            rd, rp = _decode_request_row(rs_rb, rp)
            assert pd == rd
        assert pp == len(py_rb) and rp == len(rs_rb)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_run, range(12)))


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
    assert (
        encode_request_facts_rb_zstd(
            "svc",
            batch_uuid,
            [
                {
                    "event_id": "e1",
                    "source_object_key": "raw/k.gz",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "raw_json": "{}",
                    "timestamp": "2026-12-22T00:00:00Z",
                    "custom_fields": {"bad": {"nested": 1}},
                }
            ],
        )
        is None
    )
    assert (
        encode_request_facts_rb_zstd(
            "svc",
            batch_uuid,
            [
                {
                    "event_id": "e1",
                    "source_object_key": "raw/k.gz",
                    "source_object_version": "v1",
                    "line_ordinal": 0,
                    "transform_version": "t1",
                    "raw_json": "{}",
                    "timestamp": "2026-12-22T00:00:00Z",
                    "top_non_scalar": {"nested": [1, 2]},
                }
            ],
        )
        is None
    )
