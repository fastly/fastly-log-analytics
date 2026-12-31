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
from backend.high_scale._common import recover_request_timestamp
from backend.high_scale._native import (
    PROMOTED_V2_TYPES,
    encode_request_facts_rb_zstd,
    finalize_request_batch,
    finalize_request_object,
    native_available,
    prepare_request_batch,
    prepare_request_object,
)
from backend.high_scale.archive import ArchiveSourceObject
from backend.high_scale.archive.clickhouse_batch import (
    _DOMAIN_COLUMNS,
    ClickHouseBatchAdapter,
    HighScaleBatch,
    PreEncodedRequestFacts,
    _rows_for_domain,
)
from backend.high_scale.capture import _WIRE_COUNTERS, _retrans_counter, covers
from backend.high_scale.cmcd import project_cmcd
from backend.high_scale.ingest_controller import ngwaf_enrichment
from backend.high_scale.ingest_controller.ngwaf_enrichment import (
    _apply_high_scale_ngwaf_bots,
    _lookup_high_scale_ngwaf_bots_by_ids,
)
from backend.high_scale.query import _normalize_serving_fields, decode_source_object
from backend.high_scale.request_projections import build_request_projections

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


@pytest.mark.parametrize("abi_version", [1, 2, 3, 4, 5, 8])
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
    fake_lib.hs_fast_version.return_value = 6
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


def test_phase_b_full_parity_rowbinary_digest_event_id_and_slim_projections() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    import gzip

    service_id = "svc-café-🚀"
    obj_key = "logs/2026/中文-part-1.gz"
    obj_ver = "ver-λ-1"
    xform_ver = "xf-π-v2"
    batch_uuid = "00000000-0000-4000-8000-000000000042"
    base = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)
    base_ms = int(base.timestamp() * 1000)

    raw_lines = [
        json.dumps(
            {
                "timestamp": base.isoformat(),
                "ts_ms": base_ms + 345,
                "url": "/café/🚀?a=1",
                "country": "US",
                "client_ip": "198.51.100.1",
                "status": "00200",
                "ttfb": "12",
                "elapsed": 15000,
                "ottfb": 4000,
                "ottlb": 9000,
                "ttl": 120,
                "resp_bytes": "2048",
                "cache": "MISS",
                "pop": "JFK",
                "asn": "13335",
                "is_ipv6": "true",
                "edge": "0",
                "p_type": "A",
                "c_speed": "B",
                "p_desc": "v",
                "content_type": "text/html; charset=utf-8",
                "cc_flags": "stale-while-revalidate=30, public, no-cache=Set-Cookie",
                "resp_vary": "Origin ,  Accept-Encoding, café-" + "é-" * 40,
                "waf_req_id": "req-bot-1",
                "retrans": "001.00",
                "waf_logged_rules": None,
                "cmcd_br": "1200",
                "cmcd.sid": "sess-1",
                "cmcd-ot": "v",
                "CMCD_BL": 400,
                "custom_fields": {
                    "waf_logged_rules": "stale-rule",
                    "p_type": "C",
                    "content_type": "application/json; charset=utf-8",
                    "keep_nested": "ignored-by-slim",
                },
                "extra_utf8": 'hello/world\x00\x01\x08\t\n\f\r\x1f\x7f"\\\u2028\u2029中文🚀',
                "extra_neg_zero": -0.0,
                "extra_pos_zero": 0.0,
                "extra_int_float": 1.0,
                "extra_sci_small": 1e-5,
                "extra_sci_tiny": 1e-6,
                "extra_sci_15": 1e15,
                "extra_sci_16": 1e16,
                "extra_sci_20": 1e20,
                "extra_subnormal": 5e-324,
                "extra_max_f64": 1.7976931348623157e308,
                "extra_i64_min": -(1 << 63),
                "extra_u64_max": (1 << 64) - 1,
                "extra_wide_pos": 999999999999999999999999999,
                "extra_wide_neg": -999999999999999999999999999,
                "extra_int_pos": 42,
                "extra_int_neg": -42,
                "extra_bool_t": True,
                "extra_bool_f": False,
                "extra_null": None,
            },
            ensure_ascii=False,
        ).encode("utf-8"),
        # Duplicate keys (last-write-wins) + out-of-window ts_ms + decoy retrans in string + NGWAF empty cat/null wk.
        (
            f'{{"timestamp":"{(base + timedelta(seconds=1)).isoformat()}","ts_ms":{base_ms + 9999},'
            '"status":404,"status":201,"url":"/dup?x=\\"retrans\\":1","country":"DE","ip":"198.51.100.2",'
            '"waf_req_id":"req-bot-2","retrans":1,"c_speed":"M","p_desc":"x",'
            '"content_encoding":"zstd","content_type":"application/problem+json","cc_flags":"private, must-revalidate",'
            '"resp_vary":"User-Agent , Accept-Language","cmcd_empty":"","retrans_dup_check":1}'
        ).encode(),
        # Valid timestamp with microseconds (ts_ms must not override) + invalid JSON dead-letter interleaved.
        b'{"bad": NaN}',
        (
            f'{{"timestamp":"{(base + timedelta(seconds=2, microseconds=123000)).isoformat()}","ts_ms":{base_ms + 2999},'
            '"url":"/retrans-ok","country":"GB","client_ip":"198.51.100.3","status":500,'
            '"re\\u0074rans":3,"waf_req_id":"req-bot-1","cmcd":{"custom":"x"}}'
        ).encode(),
        b"   \t  ",
        b"[1,2,3]",
        b'{"timestamp":"'
        + (base + timedelta(seconds=3)).isoformat().encode("utf-8")
        + b'","url":"/no-cmcd","retrans":1.5}',
    ]
    payload = gzip.compress(b"\n".join(raw_lines) + b"\n") + (b"\x00" * 12)
    src = ArchiveSourceObject(
        service_id=service_id,
        domain="request",
        object_key=obj_key,
        checksum="chk-1",
        size_bytes=len(payload),
        version=obj_ver,
    )
    py_decoded = decode_source_object(src, payload, transform_version=xform_ver, domain="request")
    ngwaf_bots = {
        "req-bot-1": ("GoodBot", "search", "Googlebot"),
        "req-bot-2": ("PlainBot", "", None),
    }

    with prepare_request_object(
        payload,
        service_id=service_id,
        source_object_key=obj_key,
        source_object_version=obj_ver,
        transform_version=xform_ver,
    ) as prepared:
        assert prepared is not None
        assert prepared.decoded_rows == py_decoded.decoded_rows
        assert prepared.accepted_rows == py_decoded.accepted_rows
        assert prepared.quarantined_rows == py_decoded.quarantined_rows
        assert prepared.decoded_bytes == py_decoded.decoded_bytes
        assert prepared.log_lines == py_decoded.log_lines
        assert set(prepared.waf_req_ids) == {str(e["waf_req_id"]) for e in py_decoded.events if e.get("waf_req_id")}
        assert [(d[0], d[1]) for d in prepared.dead_letters] == [
            (d.line_ordinal, d.raw_line) for d in py_decoded.dead_letters
        ]
        assert all(reason for _, _, reason in prepared.dead_letters)

        # Call finalize twice with different NGWAF maps to prove prepared stays immutable.
        fin_empty = finalize_request_object(prepared, batch_uuid, ngwaf_bots=None)
        fin = finalize_request_object(prepared, batch_uuid, ngwaf_bots=ngwaf_bots)
        assert fin_empty is not None and fin is not None
        assert fin_empty.digest != fin.digest

    py_events = [e.copy() for e in py_decoded.events]
    _apply_high_scale_ngwaf_bots(py_events, ngwaf_bots)
    py_batch = HighScaleBatch("b-phase-b", service_id, "request", "1", tuple(py_events))
    assert fin.digest == py_batch.digest
    assert fin.row_count == len(py_events)

    py_ts = [
        recover_request_timestamp(datetime.fromisoformat(e["timestamp"]), e.get("ts_ms"))
        if isinstance(e.get("ts_ms"), int) and not isinstance(e.get("ts_ms"), bool)
        else datetime.fromisoformat(e["timestamp"])
        for e in py_events
    ]
    assert fin.min_ts == min(py_ts)
    assert fin.max_ts == max(py_ts)

    cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
    mapped = _rows_for_domain(py_batch, batch_uuid, direct_cf=True)
    py_rb = encode_rowbinary("request_facts", cols, mapped)
    rs_rb = b"".join(zstd.ZstdDecompressor().decompress(z, max_output_size=1_000_000) for z, _ in fin.rb_zstd_chunks)
    assert sum(n for _, n in fin.rb_zstd_chunks) == len(py_events)

    pp = rp = 0
    for idx in range(len(py_events)):
        pd, pp = _decode_request_row(py_rb, pp)
        rd, rp = _decode_request_row(rs_rb, rp)
        assert pd == rd, f"RowBinary mismatch at row {idx}"
    assert pp == len(py_rb) and rp == len(rs_rb)

    # Verify event_id multi-byte char-length parity directly.
    assert [r["event_id"] for r in fin.slim_rows] == [e["event_id"] for e in py_events]
    for slim in fin.slim_rows:
        assert "raw_json" not in slim
        if "cmcd" in slim:
            assert slim["cmcd"]
    assert "cmcd" not in fin.slim_rows[-1]

    assert build_request_projections(tuple(fin.slim_rows)) == build_request_projections(tuple(py_events))
    assert [project_cmcd(r) for r in fin.slim_rows if r.get("cmcd")] == [
        project_cmcd(e) for e in py_events if e.get("cmcd")
    ]


def test_phase_b_compression_chunk_split_dead_letters_and_depth_limit() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    import gzip

    ts = "2026-12-22T12:00:00+00:00"
    line1 = json.dumps({"timestamp": ts, "url": "/a", "country": "US", "client_ip": "198.51.100.1"}).encode()
    line2 = json.dumps({"timestamp": ts, "url": "/b", "country": "GB", "client_ip": "198.51.100.2"}).encode()

    # Multi-member gzip + trailing NULs.
    multi_gz = gzip.compress(line1 + b"\n") + gzip.compress(line2 + b"\n") + b"\x00\x00\x00"
    with prepare_request_object(
        multi_gz,
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.accepted_rows == 2
        assert prep.decoded_bytes == len(line1) + 1 + len(line2) + 1
        # Force 1-row pre-split chunks via tiny max_chunk_bytes.
        fin = finalize_request_object(prep, "00000000-0000-4000-8000-000000000009", max_chunk_bytes=1)
        assert fin is not None
        assert len(fin.rb_zstd_chunks) == 2
        assert [n for _, n in fin.rb_zstd_chunks] == [1, 1]

    # Zstd payload.
    zstd_payload = zstd.ZstdCompressor(level=1).compress(line1 + b"\r\n" + line2 + b"\r")
    with prepare_request_object(
        zstd_payload,
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.accepted_rows == 2

    # Corrupt/trailing garbage/oversized payloads raise ValueError.
    with pytest.raises(ValueError, match="gzip"):
        prepare_request_object(
            gzip.compress(line1 + b"\n") + b"junk",
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
        )
    with pytest.raises(ValueError, match="maximum allowed size"):
        prepare_request_object(
            multi_gz,
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
            max_decompressed_bytes=len(line1) + 5,
        )
    with pytest.raises(ValueError, match="maximum allowed size"):
        prepare_request_object(
            zstd_payload,
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
            max_decompressed_bytes=10,
        )
    with pytest.raises(ValueError, match="zstd"):
        prepare_request_object(
            b"\x28\xb5\x2f\xfdnot-valid-zstd",
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
        )

    # Dead-letters and depth limits (<=1024 accepted, >1024 dead-lettered).
    depth_ok = b'{"timestamp":"' + ts.encode() + b'","d":' + b"[" * 1020 + b"]" * 1020 + b"}"
    depth_bad = b'{"timestamp":"' + ts.encode() + b'","d":' + b"[" * 1030 + b"]" * 1030 + b"}"
    mixed = b"\n".join(
        [
            b'{"a":Infinity}',
            b'{"a":-Infinity}',
            b'{"a":1e309}',
            b'{"a":"\\uD800"}',
            b'{"a":01}',
            b"\xff\xfe",
            b'{"cmcd":null,"timestamp":"' + ts.encode() + b'","url":"/cmcd-null-ok"}',
            b'{"cmcd":null,"cmcd_br":"100","timestamp":"' + ts.encode() + b'"}',
            depth_bad,
        ]
    )
    src = ArchiveSourceObject(
        service_id="svc", domain="request", object_key="k", checksum="c", size_bytes=len(mixed), version="v1"
    )
    py_dec = decode_source_object(src, mixed, transform_version="t1", domain="request")
    with prepare_request_object(
        mixed,
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.accepted_rows == py_dec.accepted_rows == 1
        assert prep.quarantined_rows == py_dec.quarantined_rows == 8
        assert [d[0] for d in prep.dead_letters] == [d.line_ordinal for d in py_dec.dead_letters]

    # Deep nesting <= 1024 and custom_fields=null dead-lettering (non-scalar action 6 triggers None fallback).
    assert (
        prepare_request_object(
            depth_ok,
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
        )
        is None
    )
    depth_ok_nested_cf = (
        b'{"timestamp":"' + ts.encode() + b'","custom_fields":{"d":' + b"[" * 1020 + b"]" * 1020 + b"}}"
    )
    with prepare_request_object(
        depth_ok_nested_cf,
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.accepted_rows == 1
    with prepare_request_object(
        b'{"custom_fields":null,"timestamp":"' + ts.encode() + b'"}',
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.accepted_rows == 0 and prep.quarantined_rows == 1

    # Non-scalar value in action 4/5/6 triggers clean None fallback.
    assert (
        prepare_request_object(
            b'{"timestamp":"' + ts.encode() + b'","url":["not-a-str"]}',
            service_id="svc",
            source_object_key="k",
            source_object_version="v1",
            transform_version="t1",
        )
        is None
    )


def test_lookup_ngwaf_bots_by_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.metadata import base as pg_connection

    cur = MagicMock()
    cur.fetchall.return_value = [
        {"waf_req_id": "w1", "bot_name": "BotA", "category": "search", "wellknown_bot_name": "Googlebot"},
        ("w2", "BotB", "", None),
    ]
    conn = MagicMock()
    conn.execute.return_value = cur
    monkeypatch.setattr(pg_connection, "get_pg_readonly_connection", lambda: conn)

    assert _lookup_high_scale_ngwaf_bots_by_ids([]) == {}
    got = _lookup_high_scale_ngwaf_bots_by_ids(["w1", "w2", ""])
    assert got == {
        "w1": ("BotA", "search", "Googlebot"),
        "w2": ("BotB", "", None),
    }
    conn.close.assert_called_once()

    def _boom() -> object:
        raise RuntimeError("pg down")

    monkeypatch.setattr(pg_connection, "get_pg_readonly_connection", _boom)
    assert ngwaf_enrichment._lookup_high_scale_ngwaf_bots([{"waf_req_id": "w1"}]) == {}


def test_clickhouse_adapter_insert_pre_encoded_and_oom_split(monkeypatch: pytest.MonkeyPatch) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")

    ts = (datetime.now(UTC) - timedelta(hours=3)).replace(minute=0, second=0, microsecond=0).isoformat()
    raw = "\n".join(
        json.dumps({"timestamp": ts, "url": f"/p/{i}", "country": "US", "client_ip": f"198.51.100.{i}"})
        for i in range(4)
    ).encode()
    batch_uuid_placeholder = "00000000-0000-4000-8000-000000000099"
    with prepare_request_object(
        raw,
        service_id="svc",
        source_object_key="k",
        source_object_version="v1",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        fin = finalize_request_object(prep, batch_uuid_placeholder)
        assert fin is not None
        assert fin.min_ts is not None and fin.max_ts is not None

    class _NoDigestBatch(HighScaleBatch):
        @property
        def digest(self) -> str:  # type: ignore[override]
            raise AssertionError("pre-encoded path must not compute HighScaleBatch.digest")

    def _forbid_native(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("pre-encoded path must not re-encode via _native.encode_request_facts_rb_zstd")

    monkeypatch.setattr(_native, "encode_request_facts_rb_zstd", _forbid_native)

    batch = _NoDigestBatch("b-pre", "svc", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=fin.rb_zstd_chunks,
        digest=fin.digest,
        row_count=fin.row_count,
        min_ts=fin.min_ts,
        max_ts=fin.max_ts,
    )

    class _ChOomErr(RuntimeError):
        ch_code = 241

    inserted_chunks: list[tuple[bytes, int]] = []
    pub_rows: list[tuple] = []
    dirty_rows: list[tuple] = []
    raised_oom = False

    def _insert_rb(_table: str, _cols: list[str], data: bytes, n: int, **_kw: object) -> int:
        nonlocal raised_oom
        if not raised_oom and n == 4:
            raised_oom = True
            raise _ChOomErr("Code: 241 memory limit")
        inserted_chunks.append((data, n))
        return n

    def _insert_rows(tbl: str, _cols: list[str], rows: list[tuple]) -> int:
        if tbl == "high_scale_batch_publications":
            pub_rows.extend(rows)
        elif tbl == "request_insight_hourly_settled_v1_dirty":
            dirty_rows.extend(rows)
        else:
            raise AssertionError(f"unexpected insert_rows table: {tbl}")
        return len(rows)

    client = MagicMock()
    client.execute.side_effect = [
        [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS],
        [],
        [{"row_count": 4}],
    ]
    client.insert_rowbinary.side_effect = _insert_rb
    client.insert_rows.side_effect = _insert_rows

    adapter = ClickHouseBatchAdapter(client)
    receipt = adapter.insert_pre_encoded(batch, pre)
    assert receipt.batch_id == "b-pre"
    assert receipt.rows_inserted == 4
    assert receipt.digest == fin.digest
    assert [n for _, n in inserted_chunks] == [2, 2]
    assert len(dirty_rows) == 1
    assert pub_rows[0][4] == fin.digest and pub_rows[0][5] == 4 and pub_rows[0][8] == "pending"
    assert pub_rows[1][4] == fin.digest and pub_rows[1][6] == 4 and pub_rows[1][8] == "visible"

    orig_rb = zstd.ZstdDecompressor().decompress(fin.rb_zstd_chunks[0][0], max_output_size=1_000_000)
    split_rb = b"".join(zstd.ZstdDecompressor().decompress(c, max_output_size=1_000_000) for c, _ in inserted_chunks)
    assert split_rb == orig_rb

    # Digest mismatch on existing pending publication must still fail closed.
    client2 = MagicMock()
    client2.execute.side_effect = [
        [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS],
        [
            {
                "service_id": "svc",
                "domain": "request",
                "generation": "1",
                "batch_digest": "sha256:" + "0" * 64,
                "expected_rows": 4,
                "publication_state": "pending",
                "manifest_version": 1,
            }
        ],
    ]
    with pytest.raises(ValueError, match="digest mismatch"):
        ClickHouseBatchAdapter(client2).insert_pre_encoded(batch, pre)


def test_phase_b2_multi_source_budget_corrupt_fallback_and_v2_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    import gzip
    import uuid as _uuid

    from backend.high_scale import request_facts_v2_migration as mig
    from backend.high_scale.archive.clickhouse_batch import (
        _split_request_facts_v2_rowbinary,
        _v1_request_rows_to_v2,
        prepare_schema_sql,
    )

    chdb_session = pytest.importorskip("chdb.session")
    sql_root = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
    base = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
    base_ms = int(base.timestamp() * 1000)

    src_a_lines = [
        json.dumps(
            {
                "timestamp": base.isoformat(),
                "ts_ms": str(base_ms + 345),
                "url": "/v4",
                "country": "US",
                "client_ip": "1.2.3.4",
                "custom_fields": {"status": True, "retrans": 1.0},
                "oretries": "3",
                "asn": "64500",
                "edge_score_exec_us": -1234,
                "ttfb": "12.5",
                "is_bot": "yes",
                "waf": "",
                "edge": "0",
                "is_ssl": "true",
                "is_shield": "1",
                "ipv6": "false",
                "content_encoding": "gzip",
                "ua": "Agent/1.0",
                "waf_req_id": "w-a",
                "null_empty_cf": None,
                "empty_str_cf": "",
            }
        ).encode(),
        json.dumps(
            {
                "timestamp": (base + timedelta(seconds=1)).isoformat(),
                "ts_ms": base_ms + 1789,
                "url": "/v6",
                "country": "GB",
                "client_ip": "2001:db8::1",
                "status": 200,
                "bytes": (1 << 64) - 1,
                "retrans": "abc",
                "edge_score": "nan",
                "edge_score_l1": "inf",
                "edge_score_l2": "-inf",
                "lat": -0.0,
                "p_type": "A",
            }
        ).encode(),
    ]
    src_b_lines = [
        json.dumps(
            {
                "timestamp": (base + timedelta(seconds=2, microseconds=250000)).isoformat(),
                "ts_ms": base_ms + 2999,
                "url": "/invalid-ip",
                "country": "DE",
                "client_ip": "not-an-ip",
                "status": 99999,
                "waf_req_id": "w-b",
                "cmcd_br": "1500",
                "cmcd_sid": "sess-v2",
            }
        ).encode(),
        json.dumps(
            {
                "timestamp": (base + timedelta(seconds=3)).isoformat(),
                "url": "/mapped-ip",
                "country": "JP",
                "client_ip": "::ffff:01.02.03.04",
                "status": 404,
            }
        ).encode(),
    ]
    p_a = gzip.compress(b"\n".join(src_a_lines) + b"\n")
    p_b = gzip.compress(b"\n".join(src_b_lines) + b"\n")
    batch_uuid = "00000000-0000-4000-8000-000000000555"

    # 1. Multi-source prepare + finalize with emit_v2=False emits zero chunks_v2.
    with prepare_request_batch(
        [("raw/a.gz", "v1", p_a), ("raw/corrupt.gz", "v1", b"\x1f\x8bbad"), ("raw/b.gz", "v2", p_b)],
        service_id="svc-v2",
        transform_version="t1",
    ) as prep:
        assert prep is not None
        assert prep.deferred_from_index is None
        assert [s.error is not None for s in prep.sources] == [False, True, False]
        assert set(prep.waf_req_ids) == {"w-a", "w-b"}

        fin_no_v2 = finalize_request_batch(prep, (0, 2), batch_uuid, emit_v2=False)
        assert fin_no_v2 is not None
        assert fin_no_v2.rb_zstd_chunks_v2 == ()
        assert fin_no_v2.chunk_uncomp_bytes_v2 == ()

        fin_v2 = finalize_request_batch(prep, (0, 2), batch_uuid, max_chunk_bytes=1, emit_v2=True)
        assert fin_v2 is not None
        assert fin_v2.digest == fin_no_v2.digest
        assert [n for _, n in fin_v2.rb_zstd_chunks] == [1, 1, 1, 1]
        assert [n for _, n in fin_v2.rb_zstd_chunks_v2] == [1, 1, 1, 1]

        # Single-chunk v2 split check.
        fin_v2_one = finalize_request_batch(prep, (0, 2), batch_uuid, max_chunk_bytes=10_000_000, emit_v2=True)
        assert fin_v2_one is not None
        assert len(fin_v2_one.rb_zstd_chunks_v2) == 1
        raw_v2_one = zstd.ZstdDecompressor().decompress(fin_v2_one.rb_zstd_chunks_v2[0][0], max_output_size=1_000_000)
        (left_rb, left_n), (right_rb, right_n) = _split_request_facts_v2_rowbinary(raw_v2_one, 4, PROMOTED_V2_TYPES)
        assert (left_n, right_n) == (2, 2)
        assert left_rb + right_rb == raw_v2_one

        # Invalid source indices fail cleanly (None).
        assert finalize_request_batch(prep, (1,), batch_uuid, emit_v2=False) is None
        assert finalize_request_batch(prep, (0, 0), batch_uuid, emit_v2=False) is None

    # 2. Budget deferral: source 0 exceeding raises ValueError; source k>0 sets deferred_from_index.
    with pytest.raises(ValueError, match="maximum allowed size"):
        prepare_request_batch(
            [("raw/a.gz", "v1", p_a)],
            service_id="svc-v2",
            transform_version="t1",
            max_batch_decoded_bytes=10,
        )
    with prepare_request_batch(
        [("raw/a.gz", "v1", p_a), ("raw/b.gz", "v2", p_b)],
        service_id="svc-v2",
        transform_version="t1",
        max_batch_decoded_bytes=len(b"\n".join(src_a_lines)) + 5,
    ) as prep_def:
        assert prep_def is not None
        assert len(prep_def.sources) == 1
        assert prep_def.deferred_from_index == 1

    # 3. Single corrupt raises ValueError; Fallback in source 1 returns None for whole batch.
    with pytest.raises(ValueError, match="gzip"):
        prepare_request_batch(
            [("raw/bad.gz", "v1", b"\x1f\x8bbad")],
            service_id="svc-v2",
            transform_version="t1",
        )
    p_fb = b'{"timestamp":"2026-12-25T12:00:00Z","url":["bad"]}\n'
    assert (
        prepare_request_batch(
            [("raw/a.gz", "v1", p_a), ("raw/fb.log", "v1", p_fb)],
            service_id="svc-v2",
            transform_version="t1",
        )
        is None
    )

    # 4. Real chDB parity test for BOTH Rust single-pass v1+v2 AND Python fallback conversion.
    db_name = f"rf_v2_dual_{_uuid.uuid4().hex[:10]}"
    v1_cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
    v2_cols = list(mig.REQUEST_FACTS_V2_COLUMNS)
    v1_sql_cols = ", ".join(f"`{c}`" for c in v1_cols)
    v2_sql_cols = ", ".join(f"`{c}`" for c in v2_cols)

    def _exec_ddl(db: object, filename: str, only_table: str) -> None:
        ddl = prepare_schema_sql((sql_root / filename).read_text("utf-8"), replicated=False)
        for stmt in ddl.split(";"):
            cleaned = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--")).strip()
            if cleaned and (
                f"CREATE TABLE IF NOT EXISTS {only_table}\n" in cleaned
                or cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {only_table} ")
            ):
                db.query(cleaned)  # type: ignore[attr-defined]

    class _ChdbClient:
        def __init__(self, db: object) -> None:
            self._db = db

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            from backend.core.clickhouse.params import _date_value

            bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
            raw = str(self._db.query(sql, "JSON", params=bound)).strip()  # type: ignore[attr-defined]
            return [] if not raw else json.loads(raw)["data"]

    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _exec_ddl(db, "request_schema.sql", "request_facts")
            _exec_ddl(db, "request_facts_v2_schema.sql", "request_facts_v2")
            v1_raw = b"".join(
                zstd.ZstdDecompressor().decompress(z, max_output_size=1_000_000) for z, _ in fin_v2.rb_zstd_chunks
            )
            v2_raw = b"".join(
                zstd.ZstdDecompressor().decompress(z, max_output_size=1_000_000) for z, _ in fin_v2.rb_zstd_chunks_v2
            )
            import tempfile

            with tempfile.TemporaryDirectory() as tmp:
                p1 = Path(tmp) / "v1.rb"
                p2 = Path(tmp) / "v2.rb"
                p1.write_bytes(v1_raw)
                p2.write_bytes(v2_raw)
                types_v1 = {
                    r["name"]: r["type"]
                    for r in json.loads(str(db.query("DESCRIBE TABLE request_facts", "JSON")))["data"]
                }
                types_v2 = {
                    r["name"]: r["type"]
                    for r in json.loads(str(db.query("DESCRIBE TABLE request_facts_v2", "JSON")))["data"]
                }
                schema_v1 = ", ".join(f"`{c}` {types_v1[c]}" for c in v1_cols)
                schema_v2 = ", ".join(f"`{c}` {types_v2[c]}" for c in v2_cols)
                db.query(
                    f"INSERT INTO request_facts ({v1_sql_cols}) "
                    f"SELECT {v1_sql_cols} FROM file('{p1}', 'RowBinary', '{schema_v1.replace(chr(39), chr(92) + chr(39))}')"
                )
                db.query(
                    f"INSERT INTO request_facts_v2 ({v2_sql_cols}) "
                    f"SELECT {v2_sql_cols} FROM file('{p2}', 'RowBinary', '{schema_v2.replace(chr(39), chr(92) + chr(39))}')"
                )
                parity = mig.verify_parity(
                    _ChdbClient(db),
                    service_id="svc-v2",
                    start=base,
                    end=base + timedelta(hours=1),
                    now=base + timedelta(hours=1),
                )
                assert parity.ok is True, parity.to_dict()
                assert parity.source_rows == 4 and parity.v2_rows == 4

                # Verify key typed values directly in request_facts_v2.
                v2_rows = json.loads(
                    str(
                        db.query(
                            "SELECT url, toUnixTimestamp64Milli(event_timestamp) AS ts_ms, "
                            "toString(client_ip) AS ip, _cf_status, _cf_retrans, "
                            "toString(_cf_bytes) AS bytes, _cf_oretries, _cf_edge_score_exec_us, "
                            "_cf_is_bot, _cf_waf, toString(_cf_edge_score) AS es, "
                            "toString(_cf_edge_score_l1) AS es1, toString(_cf_edge_score_l2) AS es2 "
                            "FROM request_facts_v2 ORDER BY url",
                            "JSON",
                        )
                    )
                )["data"]
                by_url = {r["url"]: r for r in v2_rows}
                assert by_url["/v4"]["ip"] == "::ffff:1.2.3.4"
                assert int(by_url["/v4"]["ts_ms"]) == base_ms + 345
                assert by_url["/v4"]["_cf_status"] is None
                assert by_url["/v4"]["_cf_retrans"] is None
                assert by_url["/v4"]["_cf_oretries"] == 3
                assert int(by_url["/v4"]["_cf_edge_score_exec_us"]) == -1234
                assert by_url["/v4"]["_cf_is_bot"] == 1
                assert by_url["/v4"]["_cf_waf"] == 0
                assert by_url["/v6"]["_cf_waf"] is None
                assert by_url["/v6"]["ip"] == "2001:db8::1"
                assert int(by_url["/v6"]["ts_ms"]) == base_ms + 1789
                assert by_url["/v6"]["bytes"] == str((1 << 64) - 1)
                assert by_url["/v6"]["es"] == "nan"
                assert by_url["/v6"]["es1"] == "inf"
                assert by_url["/v6"]["es2"] == "-inf"
                assert by_url["/invalid-ip"]["ip"] is None
                assert by_url["/invalid-ip"]["_cf_status"] is None
                assert by_url["/mapped-ip"]["ip"] == "::ffff:1.2.3.4"

                # Verify Python fallback encoder produces byte-for-byte identical v2 RowBinary.
                py_a = decode_source_object(
                    ArchiveSourceObject("svc-v2", "request", "raw/a.gz", "c", len(p_a), "v1"),
                    p_a,
                    transform_version="t1",
                    domain="request",
                )
                py_b = decode_source_object(
                    ArchiveSourceObject("svc-v2", "request", "raw/b.gz", "c", len(p_b), "v2"),
                    p_b,
                    transform_version="t1",
                    domain="request",
                )
                py_events = (*py_a.events, *py_b.events)
                py_v1_rows = _rows_for_domain(
                    HighScaleBatch("b-py", "svc-v2", "request", "1", py_events), batch_uuid, direct_cf=True
                )
                py_v2_rows = _v1_request_rows_to_v2(v1_cols, py_v1_rows)
                py_v2_rb = encode_rowbinary("request_facts_v2", v2_cols, py_v2_rows)
                assert py_v2_rb == v2_raw
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)


def test_clickhouse_adapter_v2_dual_write_fail_closed_and_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")

    from backend.high_scale.request_facts_v2_migration import (
        REQUEST_FACTS_V2_COLUMN_TYPES,
        REQUEST_FACTS_V2_COLUMNS,
    )

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
    ts = (datetime.now(UTC) - timedelta(hours=3)).replace(minute=0, second=0, microsecond=0).isoformat()
    raw = json.dumps({"timestamp": ts, "url": "/ok", "country": "US", "client_ip": "1.2.3.4", "status": 200}).encode()
    with prepare_request_batch([("raw/k", "v1", raw)], service_id="svc", transform_version="t1") as prep:
        assert prep is not None
        fin = finalize_request_batch(prep, (0,), "00000000-0000-4000-8000-0000000000aa", emit_v2=True)
        assert fin is not None and fin.min_ts is not None and fin.max_ts is not None

    batch = HighScaleBatch("b-v2", "svc", "request", "1", ())
    pre = PreEncodedRequestFacts(
        rb_zstd_chunks=fin.rb_zstd_chunks,
        digest=fin.digest,
        row_count=fin.row_count,
        min_ts=fin.min_ts,
        max_ts=fin.max_ts,
        rb_zstd_chunks_v2=fin.rb_zstd_chunks_v2,
    )

    # 1. Fail closed when request_facts_v2 table is absent.
    absent_client = MagicMock()
    absent_client.execute.side_effect = [
        [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS],
        [],
    ]
    with pytest.raises(RuntimeError, match="request_facts_v2 table is absent"):
        ClickHouseBatchAdapter(absent_client).insert_pre_encoded(batch, pre)

    # 2. Retry when v1 already has row_count=1 and v2 has row_count=0 inserts v2 only before flipping visible.
    events: list[str] = []
    retry_client = MagicMock()

    def _retry_exec(sql: str, *_a: object, **_kw: object) -> list[dict]:
        if "table = 'request_facts'" in sql:
            return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
        if "table = 'request_facts_v2'" in sql:
            return [{"name": col, "type": REQUEST_FACTS_V2_COLUMN_TYPES[col]} for col in REQUEST_FACTS_V2_COLUMNS]
        if "high_scale_batch_publications" in sql:
            return [
                {
                    "service_id": "svc",
                    "domain": "request",
                    "generation": "1",
                    "batch_digest": fin.digest,
                    "expected_rows": 1,
                    "publication_state": "pending",
                    "manifest_version": 1,
                }
            ]
        if "FROM `request_facts` " in sql:
            events.append("count:v1")
            return [{"row_count": 1}]
        if "FROM `request_facts_v2` " in sql:
            count = 1 if "insert:request_facts_v2" in events else 0
            events.append(f"count:v2={count}")
            return [{"row_count": count}]
        raise AssertionError(f"unexpected SQL: {sql}")

    retry_client.execute.side_effect = _retry_exec
    retry_client.insert_rowbinary.side_effect = lambda tbl, _cols, _data, n, **_kw: (
        events.append(f"insert:{tbl}"),
        n,
    )[1]

    def _retry_insert_rows(tbl: str, _cols: list[str], rows: list[tuple]) -> int:
        if tbl == "high_scale_batch_publications":
            events.append(f"pub:{rows[0][8]}")
        elif tbl == "request_insight_hourly_settled_v1_dirty":
            events.append(f"dirty:{tbl}")
        else:
            raise AssertionError(f"unexpected insert_rows table: {tbl}")
        return len(rows)

    retry_client.insert_rows.side_effect = _retry_insert_rows

    receipt = ClickHouseBatchAdapter(retry_client).insert_pre_encoded(batch, pre)
    assert receipt.rows_inserted == 1
    assert events == [
        "count:v1",
        "count:v2=0",
        "pub:pending",
        "insert:request_facts_v2",
        "count:v2=1",
        "dirty:request_insight_hourly_settled_v1_dirty",
        "pub:visible",
    ]

    # 3. Missing chunks_v2 on pre_encoded fails closed.
    pre_missing_v2 = PreEncodedRequestFacts(
        rb_zstd_chunks=fin.rb_zstd_chunks,
        digest=fin.digest,
        row_count=fin.row_count,
        min_ts=fin.min_ts,
        max_ts=fin.max_ts,
        rb_zstd_chunks_v2=(),
    )
    with pytest.raises(ValueError, match="request_facts_v2 payload is missing"):
        ClickHouseBatchAdapter(retry_client).insert_pre_encoded(batch, pre_missing_v2)


def test_phase_c_projections_full_parity_small_and_large_assets_capture_and_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    import ctypes
    import struct

    from backend.high_scale._common import HIST_BOUNDS
    from backend.high_scale.capture import _BITS

    base = datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC)
    batch_uuid = "00000000-0000-4000-8000-000000000666"
    ngwaf_bots = {
        "w-override": ("GoodBot", "search", "Googlebot"),
        "w-empty-cat": ("PlainBot", "", None),
    }

    # Diverse rows exercising all special normalizers, capture_v1 edge cases, assets,
    # NGWAF precedence, histogram boundaries, cache states, and CMCD filtering.
    small_wires: list[dict] = [
        {
            "timestamp": base.isoformat(),
            "url": "/assets/app.js?v=1#top",
            "country": "US",
            "client_ip": "198.51.100.1",
            "status": 200,
            "cache": "  miss-cluster ",
            "ttfb": 0.12,
            "ottfb": 40_000,
            "ottlb": 90_000,
            "elapsed": 150_000,
            "ost": 200,
            "obytes": 4096,
            "oip": "203.0.113.10",
            "resp_bytes": "8192",
            "ttl": " 12.5 ",
            "age": 2.5,
            "conn_requests": 1.5,
            "asn": 13335,
            "tcp_rtt": 25.0,
            "ploss": 0.5,
            "pop": "JFK",
            "region": "US-NY",
            "edge": True,
            "is_ipv6": "YES",
            "waf": "0",
            "ddos_detected": "f",
            "req_is_range": "1",
            "c_speed": "B",
            "p_type": "A",
            "p_desc": "v",
            "content_type": "application/problem+json; charset=utf-8",
            "cc_flags": "stale-while-revalidate=60, public, no-cache=Set-Cookie, immutable",
            "resp_vary": "Origin ,  Accept-Encoding, " + "é-" * 40,
            "waf_sig": " sig-a , , none , sig-b ",
            "edge_score_reason": "r1, r2, NULL",
            "retrans": 1,
            "waf_logged_rules": None,
            "waf_blocked_rules": "",
            "waf_req_id": "w-override",
            "_ngwaf_bot_name": "StaleBot",
            "ngwaf_bot_category": "stale-cat",
            "ngwaf_wellknown_bot": "StaleWK",
            "ngwaf_bot_verification_state": "impersonator",
            "cmcd_br": "1500",
            "cmcd_sid": "sess-c1",
            "custom_fields": {
                "waf_logged_rules": "nested-rule",
                "p_type": "C",
            },
        },
        {
            "timestamp": base.isoformat(),
            "url": "/assets/style.css",
            "country": "GB",
            "client_ip": "198.51.100.2",
            "status": 304,
            "cache": "HIT-REFRESH",
            "ttfb": 0.05,
            "ottfb": -1,
            "ottlb": 100.0,
            "elapsed": 100.0,
            "ost": 600,
            "obytes": -5,
            "oip": "203.0.113.11",
            "resp_bytes": "not-an-int",
            "ttl": "1_000",
            "age": True,
            "conn_requests": "2-5",
            "asn": 64500.0,
            "tcp_rtt": 0.0,
            "ploss": 0.0,
            "pop": "LHR",
            "edge": False,
            "is_ipv6": "custom-bool",
            "c_speed": "Z",
            "p_type": None,
            "p_desc": "z",
            "content_encoding": "deflate",
            "content_type": "text/html; charset=utf-8",
            "cc_flags": "private, must-revalidate, swr",
            "resp_vary": "User-Agent ,  Host",
            "waf_req_id": "w-empty-cat",
            "ngwaf_bot_category": "keep-cat",
            "ngwaf_wellknown_bot": "keep-wk",
            "cmcd": {"sid": ""},
        },
        {
            "timestamp": base.isoformat(),
            "url": "/assets/logo.png",
            "country": "DE",
            "client_ip": "198.51.100.3",
            "status": 200,
            "cache": "HIT-CLUSTER",
            "ttfb": 0.01,
            "elapsed": 60_000_000.0,
            "resp_bytes": 1024,
            "conn_requests": "6\u201320",
            "asn": 1.5,
            "resp_header_content_encoding": "gzip",
            "content_type": "image/png",
            "waf_logged_rules": "",
            "_ngwaf_bot_name": "ImpBot",
            "ngwaf_bot_verification_state": "impersonator",
            "_ngwaf_bot_category": "crawler",
            "_ngwaf_wellknown_bot_name": "ImpWK",
            "host": "  null  ",
            "method": "none",
            "custom_fields": {"p_type": "H", "ttl": "nan"},
        },
        {
            "timestamp": base.isoformat(),
            "url": "/assets/data.json",
            "country": "JP",
            "status": 204,
            "cache": "MISS",
            "ttfb": 0.001,
            "ottfb": 0.0,
            "elapsed": 0.0,
            "ttl": 86400,
            "conn_requests": "21+",
            "resp_header_content_encoding": "custom-enc",
            "content_type": "application/xml",
            "_ngwaf_bot_name": "ImpBot",
            "ngwaf_bot_verification_state": "unknown-state",
            "_record_kind": "event",
        },
        {
            "timestamp": base.isoformat(),
            "url": "/api/hit-neg",
            "country": "CA",
            "cache": "HIT",
            "ttfb": 0.2,
            "elapsed": -100.0,
            "ottfb": 100.0001,
            "ottlb": HIST_BOUNDS[10],
            "conn_requests": 0.5,
            "ttl": 3600,
            "content_encoding": "br;q=1.0",
        },
        {
            "timestamp": base.isoformat(),
            "url": "/assets/movie.webm",
            "country": "FR",
            "cache": "ERROR-LOSTHDR",
            "elapsed": 90_000_000.0,
            "ttl": 59.9,
            "conn_requests": 21,
            "content_encoding": "zstd",
        },
        # Minute +1: empty URLs ONLY -> assets coverage sentinel when emit_assets_rollup=True.
        {
            "timestamp": (base + timedelta(minutes=1)).isoformat(),
            "url": "",
            "country": "AU",
            "status": 500,
            "cache": "PASS",
            "elapsed": 100.0,
            "ottfb": 59_999_999.0,
            "ottlb": -0.0,
            "conn_requests": True,
            "ttl": 0,
        },
    ]
    raw_small = "\n".join(json.dumps(w) for w in small_wires).encode("utf-8")

    # 1. Small batch (<500 rows): assets off, assets on, v2 off, v2 on.
    with prepare_request_batch([("raw/s.log", "v1", raw_small)], service_id="svc-c", transform_version="t1") as prep:
        assert prep is not None
        fin_slim = finalize_request_batch(prep, (0,), batch_uuid, ngwaf_bots=ngwaf_bots, emit_v2=False)
        assert fin_slim is not None
        assert fin_slim.projections is None
        assert fin_slim.cmcd_events == []

        for emit_v2 in (False, True):
            for emit_assets in (False, True):
                monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1" if emit_assets else "0")
                py_proj = build_request_projections(tuple(fin_slim.slim_rows))
                fin_proj = finalize_request_batch(
                    prep,
                    (0,),
                    batch_uuid,
                    ngwaf_bots=ngwaf_bots,
                    emit_v2=emit_v2,
                    emit_projections=True,
                    emit_assets_rollup=emit_assets,
                )
                assert fin_proj is not None
                assert fin_proj.slim_rows == []
                assert fin_proj.digest == fin_slim.digest
                assert fin_proj.row_count == fin_slim.row_count
                assert fin_proj.rb_zstd_chunks == fin_slim.rb_zstd_chunks
                assert bool(fin_proj.rb_zstd_chunks_v2) == emit_v2
                assert fin_proj.projections is not None
                for attr in ("dimension_counts", "origin", "performance", "security", "assets"):
                    assert getattr(fin_proj.projections, attr) == getattr(py_proj, attr), attr
                assert all(r.get("semantic_version") == 2 for r in fin_proj.projections.network.dimension_rows)
                assert fin_proj.cmcd_events == [r for r in fin_slim.slim_rows if r.get("cmcd")]
                assert [project_cmcd(r) for r in fin_proj.cmcd_events] == [
                    project_cmcd(r) for r in fin_slim.slim_rows if r.get("cmcd")
                ]

                if emit_assets:
                    # Verify empty-URL minute sentinel and retrans_verified cleared in projection capture_v1.
                    sentinels = [r for r in fin_proj.projections.assets.dimension_rows if r["asset_type"] == ""]
                    assert len(sentinels) == 1
                    assert sentinels[0]["bucket_start"] == (base + timedelta(minutes=1)).isoformat()
                    assert sentinels[0]["requests"] == 0
                    assert all(
                        (r["capture_v1"] & _BITS["retrans_verified"]) == 0
                        for r in fin_proj.projections.assets.dimension_rows
                        if r["requests"] > 0
                    )
                else:
                    assert fin_proj.projections.assets.dimension_rows == ()
                    assert fin_proj.projections.assets.hotspot_rows == ()

                assert all(
                    (r["capture_v1"] & _BITS["retrans_verified"]) == 0 for r in fin_proj.projections.origin.summary_rows
                )
                assert all(
                    (r["capture_v1"] & _BITS["retrans_verified"]) == 0
                    for r in fin_proj.projections.origin.dimension_rows
                )

        # Verify raw v6 envelope literally omits "slim_rows" when emit_projections bit is set,
        # unknown flags return 1, and v5 wrapper still emits slim_rows.
        indices_arr = (ctypes.c_size_t * 1)(0)
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        assert (
            prep._lib.hs_fast_finalize_request_batch_v6(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                0,
                1 << 7,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v6(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                0,
                _native.FINALIZE_FLAG_EMIT_PROJECTIONS | _native.FINALIZE_FLAG_EMIT_ASSETS_ROLLUP,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        env = _native._take_native_bytes(prep._lib, out_ptr, out_len)
        (meta_len,) = struct.unpack_from("<I", env, 0)
        meta_json = json.loads(env[4 : 4 + meta_len])
        assert "slim_rows" not in meta_json
        assert "projections" in meta_json
        assert "cmcd_events" in meta_json

        assert (
            prep._lib.hs_fast_finalize_request_batch_v5(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                0,
                0,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        env_v5 = _native._take_native_bytes(prep._lib, out_ptr, out_len)
        (meta_len_v5,) = struct.unpack_from("<I", env_v5, 0)
        meta_v5 = json.loads(env_v5[4 : 4 + meta_len_v5])
        assert "slim_rows" in meta_v5
        assert "projections" not in meta_v5

    # Verify request_facts RowBinary still carries retrans_verified=1 for row 0.
    rs_rb = zstd.ZstdDecompressor().decompress(fin_slim.rb_zstd_chunks[0][0], max_output_size=1_000_000)
    row0, _ = _decode_request_row(rs_rb, 0)
    assert (row0["capture_v1"] & _BITS["retrans_verified"]) != 0

    # 2. Large batch (>=500 rows): tests dimension_counts >=500 grouping path and scatter_rows 300-row cap + ordering.
    large_lines = [
        json.dumps(
            {
                "timestamp": (base + timedelta(minutes=i % 2, seconds=i % 60)).isoformat(),
                "url": f"/assets/file_{i % 20}.js" if i % 3 else f"/api/{i % 10}",
                "country": ("US", "GB", "DE", "JP")[i % 4],
                "status": 200 if i % 10 else 503,
                "cache": ("MISS", "HIT", "PASS")[i % 3],
                "ttfb": 0.05 + (i % 50) * 0.002,
                "ottfb": 1000.0 + i * 50.0,
                "ottlb": 5000.0 + i * 80.0,
                "elapsed": 20_000.0 + i * 100.0,
                "resp_bytes": 500 + i,
                "ttl": 30 if i % 4 == 0 else 7200,
                "conn_requests": (1, 3, 10, 25)[i % 4],
                "content_type": ("text/html", "application/json", "text/css")[i % 3],
                "waf_sig": "a, b" if i % 2 else "b, c",
                "c_speed": ("B", "M", "W")[i % 3],
                "pop": ("JFK", "LAX", "LHR")[i % 3],
                "asn": 13335 + (i % 5),
                "retrans": i % 2,
                "cmcd_br": "1200" if i % 25 == 0 else "",
            }
        ).encode("utf-8")
        for i in range(520)
    ]
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    with prepare_request_batch(
        [("raw/large.log", "v1", b"\n".join(large_lines))],
        service_id="svc-large",
        transform_version="t1",
    ) as prep_l:
        assert prep_l is not None
        fin_l_slim = finalize_request_batch(prep_l, (0,), batch_uuid, emit_projections=False)
        fin_l_proj = finalize_request_batch(prep_l, (0,), batch_uuid, emit_projections=True, emit_assets_rollup=True)
        assert fin_l_slim is not None and fin_l_proj is not None
        assert fin_l_proj.projections is not None
        py_l_proj = build_request_projections(tuple(fin_l_slim.slim_rows))
        for attr in ("dimension_counts", "origin", "performance", "security", "assets"):
            assert getattr(fin_l_proj.projections, attr) == getattr(py_l_proj, attr), attr
        assert all(r.get("semantic_version") == 2 for r in fin_l_proj.projections.network.dimension_rows)
        assert len(fin_l_proj.projections.performance.scatter_rows) == 300
        assert len(fin_l_proj.cmcd_events) == len([r for r in fin_l_slim.slim_rows if r.get("cmcd")])

    # 3. Missing projection_config triggers clean rc=2 (None fallback).
    minimal_cfg = json.dumps(
        {
            "event_ns_hex": "6ba7b8109dad11d180b400c04fd430c8",
            "promoted_keys": ["status"],
            "presence_bits": [["url", 1]],
            "insight_bits": [],
            "core_keys": ["url", "custom_fields", "raw_json"],
            "waf_rule_fields": [],
            "encoding_bit": 8,
            "retrans_bit": 16,
            "map_verified_bit": 32,
            "ip_bit": 64,
            "proxy_type_bit": 128,
            "zstd_level": 1,
        }
    ).encode("utf-8")
    loaded = _native._load_library()
    assert loaded is not None
    lib, _ = loaded
    min_handle = ctypes.c_void_p()
    assert lib.hs_fast_handle_create(minimal_cfg, len(minimal_cfg), ctypes.byref(min_handle)) == 0
    try:
        with prepare_request_batch(
            [("raw/s.log", "v1", raw_small)],
            service_id="svc-c",
            transform_version="t1",
        ) as prep_min:
            assert prep_min is not None
            indices_arr = (ctypes.c_size_t * 1)(0)
            out_ptr = ctypes.c_void_p()
            out_len = ctypes.c_size_t()
            assert (
                lib.hs_fast_finalize_request_batch_v6(
                    min_handle,
                    prep_min._ptr,
                    indices_arr,
                    1,
                    bytes(16),
                    None,
                    0,
                    0,
                    _native.FINALIZE_FLAG_EMIT_PROJECTIONS,
                    ctypes.byref(out_ptr),
                    ctypes.byref(out_len),
                )
                == 2
            )
    finally:
        lib.hs_fast_handle_free(min_handle)


def test_url_is_probe_v11_rust_python_and_chdb_parity() -> None:
    chdb_session = pytest.importorskip("chdb.session")
    import ctypes
    import struct
    import tempfile
    import uuid as _uuid

    from backend.high_scale import request_facts_v2_migration as mig
    from backend.high_scale.archive.clickhouse_batch import _v1_request_rows_to_v2, prepare_schema_sql
    from backend.repositories.insights.shaping import NEW_PROBES

    if not native_available():
        pytest.skip("libhs_fast not built")
    assert _native.native_abi_version() >= 11

    urls: list[str] = []
    for needle in NEW_PROBES:
        urls.append(f"/{needle}")
        urls.append(f"/p/{needle.upper()}/x")
        urls.append("".join(ch.upper() if i % 2 == 0 else ch.lower() for i, ch in enumerate(needle)))
    urls.extend(
        [
            "",
            "/",
            "/index.html",
            "/static/app.js",
            "/products/widget",
            "/admi",
            "/\u212aonfig",
            "/\u017fhell",
            "/\u0130dmin",
        ]
    )
    base_ts = "2026-12-29T12:00:00Z"
    payload = (
        b"\n".join(json.dumps({"timestamp": base_ts, "url": u, "status": 200}).encode("utf-8") for u in urls) + b"\n"
    )
    batch_uuid = str(_uuid.uuid4())
    batch_uuid_bytes = _uuid.UUID(batch_uuid).bytes

    with prepare_request_batch([("raw/p.log", "v1", payload)], service_id="svc-probe", transform_version="t1") as prep:
        assert prep is not None
        fin = finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True)
        assert fin is not None and fin.row_count == len(urls)
        v2_raw = b"".join(
            zstd.ZstdDecompressor().decompress(z, max_output_size=1_000_000) for z, _ in fin.rb_zstd_chunks_v2
        )

        # ABI v10 stays on the legacy 111-col wire format (1 byte shorter per row).
        indices_arr = (ctypes.c_size_t * 1)(0)
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        assert (
            prep._lib.hs_fast_finalize_request_batch_v10(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                batch_uuid_bytes,
                None,
                0,
                None,
                0,
                0,
                _native.FINALIZE_FLAG_EMIT_V2,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        env_v10 = _native._take_native_bytes(prep._lib, out_ptr, out_len)
        (meta_len_10,) = struct.unpack_from("<I", env_v10, 0)
        meta_10 = json.loads(env_v10[4 : 4 + meta_len_10])
        off_10 = 4 + meta_len_10 + sum(int(e["zstd_len"]) for e in meta_10["chunks"])
        v2_raw_v10_parts: list[bytes] = []
        for e in meta_10["chunks_v2"]:
            zlen = int(e["zstd_len"])
            v2_raw_v10_parts.append(
                zstd.ZstdDecompressor().decompress(env_v10[off_10 : off_10 + zlen], max_output_size=1_000_000)
            )
            off_10 += zlen
        v2_raw_v10 = b"".join(v2_raw_v10_parts)
        assert len(v2_raw) == len(v2_raw_v10) + len(urls)

        # Guard: Python refuses emit_v2 on pre-v11 handles so ClickHouse never sees a 111-col stream.
        old_abi = prep._abi_version
        prep._abi_version = 10
        try:
            assert finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True) is None
        finally:
            prep._abi_version = old_abi

    py_dec = decode_source_object(
        ArchiveSourceObject("svc-probe", "request", "raw/p.log", "c", len(payload), "v1"),
        payload,
        transform_version="t1",
        domain="request",
    )
    v1_cols = [*_DOMAIN_COLUMNS["request"], *PROMOTED_CF_COLUMNS]
    v2_cols = list(mig.REQUEST_FACTS_V2_COLUMNS)
    py_v1_rows = _rows_for_domain(
        HighScaleBatch("b-py", "svc-probe", "request", "1", py_dec.events), batch_uuid, direct_cf=True
    )
    py_v2_rb = encode_rowbinary("request_facts_v2", v2_cols, _v1_request_rows_to_v2(v1_cols, py_v1_rows))
    assert py_v2_rb == v2_raw

    sql_root = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
    db_name = f"url_probe_v11_{_uuid.uuid4().hex[:10]}"
    with chdb_session.Session() as db, tempfile.TemporaryDirectory() as tmp:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            ddl = prepare_schema_sql((sql_root / "request_facts_v2_schema.sql").read_text("utf-8"), replicated=False)
            db.query(ddl)
            p2 = Path(tmp) / "v2.rb"
            p2.write_bytes(v2_raw)
            types_v2 = {
                r["name"]: r["type"]
                for r in json.loads(str(db.query("DESCRIBE TABLE request_facts_v2", "JSON")))["data"]
            }
            v2_sql_cols = ", ".join(f"`{c}`" for c in v2_cols)
            schema_v2 = ", ".join(f"`{c}` {types_v2[c]}" for c in v2_cols)
            db.query(
                f"INSERT INTO request_facts_v2 ({v2_sql_cols}) "
                f"SELECT {v2_sql_cols} FROM file('{p2}', 'RowBinary', '{schema_v2.replace(chr(39), chr(92) + chr(39))}')"
            )
            rows = json.loads(
                str(
                    db.query(
                        f"SELECT url, url_is_probe, {mig.URL_IS_PROBE_EXPR_SQL} AS ch_probe FROM request_facts_v2",
                        "JSON",
                    )
                )
            )["data"]
            assert len(rows) == len(urls)
            for row in rows:
                assert int(row["url_is_probe"]) == int(row["ch_probe"]), f"mismatch for {row['url']!r}"
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_finalize_request_object_forwards_all_batch_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    import inspect

    batch_kw = {
        name: (param.annotation, param.default)
        for name, param in inspect.signature(finalize_request_batch).parameters.items()
        if param.kind is inspect.Parameter.KEYWORD_ONLY
    }
    obj_kw = {
        name: (param.annotation, param.default)
        for name, param in inspect.signature(finalize_request_object).parameters.items()
        if param.kind is inspect.Parameter.KEYWORD_ONLY
    }
    assert obj_kw == batch_kw

    seen: dict[str, object] = {}
    sentinel = object()

    def _fake_finalize_batch(prepared: object, indices: tuple[int, ...], batch_uuid: str, **kwargs: object) -> object:
        seen["prepared"] = prepared
        seen["indices"] = indices
        seen["batch_uuid"] = batch_uuid
        seen["kwargs"] = kwargs
        return sentinel

    monkeypatch.setattr(_native, "finalize_request_batch", _fake_finalize_batch)
    fake_batch = object()
    fake_obj = MagicMock(_batch=fake_batch)
    out = finalize_request_object(
        fake_obj,
        "00000000-0000-4000-8000-0000000000bb",
        emit_v2=True,
        emit_projections=True,
        derived_batch_uuids={"cmcd": "00000000-0000-4000-8000-0000000000cc"},
        emit_cmcd_cols=True,
        omit_v1=True,
    )
    assert out is sentinel
    assert seen["prepared"] is fake_batch
    assert seen["indices"] == (0,)
    assert seen["batch_uuid"] == "00000000-0000-4000-8000-0000000000bb"
    assert isinstance(seen["kwargs"], dict)
    assert seen["kwargs"]["emit_cmcd_cols"] is True
    assert seen["kwargs"]["omit_v1"] is True
