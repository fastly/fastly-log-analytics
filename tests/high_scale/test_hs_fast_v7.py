"""Parity, compatibility, and concurrency tests for ``hs_fast`` ABI v7 derived RowBinary+zstd encoding."""

from __future__ import annotations

import ctypes
import json
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import ROLLUP_HOUR_DIMENSIONS
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import _native
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_OMIT_PROJECTIONS_JSON,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive.clickhouse_batch import (
    _DOMAIN_COLUMNS,
    HighScaleBatch,
    _rows_for_domain,
    publication_batch_uuid,
)
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from backend.high_scale.cmcd import project_cmcd
from backend.high_scale.hourly_rollup import _hour_utc
from backend.high_scale.ingest_controller.service import _AGGREGATE_TABLES, _ORIGIN_COLUMNS, _bucket_start
from backend.high_scale.request_projections import build_request_projections

pytestmark = pytest.mark.no_postgres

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


def _derived_uuids(service_id: str, manifest_id: str, epoch: str, *, include_assets: bool = True) -> dict[str, str]:
    domains = _ALL_DERIVED_DOMAINS if include_assets else tuple(d for d in _ALL_DERIVED_DOMAINS if "assets" not in d)
    return {
        dom: publication_batch_uuid(service_id, dom, epoch, build_batch_id_from_manifest_id(f"{manifest_id}:{dom}"))
        for dom in domains
    }


def _py_encode_derived(
    service_id: str,
    domain: str,
    rows: tuple[dict, ...],
    batch_uuid: str,
) -> tuple[bytes, str]:
    batch = HighScaleBatch(f"b-{domain}", service_id, domain, "1", rows)
    if domain == "cmcd":
        # ABI v7/v9 pre-encoded CMCD omits Round 9's additive sample_prob column.
        columns = [c for c in _DOMAIN_COLUMNS["cmcd"] if c != "sample_prob"]
        mapped = [r[: len(columns)] for r in _rows_for_domain(batch, batch_uuid)]
        return encode_rowbinary("cmcd_projection_facts", columns, mapped), batch.digest
    if domain in _AGGREGATE_TABLES:
        table, metric_col = _AGGREGATE_TABLES[domain]
        columns = ["service_id", "bucket_start", "dimension", "value", metric_col, "batch_id", "publication_state"]
        ordered = sorted(rows, key=lambda r: r["dimension"] not in ROLLUP_HOUR_DIMENSIONS)
        mapped = [
            (
                service_id,
                _bucket_start(r["bucket_start"]),
                str(r["dimension"]),
                str(r["value"]),
                int(r["count"]),
                batch_uuid,
                "visible",
            )
            for r in ordered
        ]
        return encode_rowbinary(table, columns, mapped), batch.digest
    table, metric_cols = _ORIGIN_COLUMNS[domain]
    columns = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
    mapped = [
        (service_id, _bucket_start(r["bucket_start"]), *(r[c] for c in metric_cols), batch_uuid, "visible")
        for r in rows
    ]
    return encode_rowbinary(table, columns, mapped), batch.digest


def _sample_wires(base: datetime, count: int) -> list[dict]:
    wires: list[dict] = []
    for i in range(count):
        ts = base + timedelta(minutes=i % 3, seconds=i % 60)
        wire: dict = {
            "timestamp": ts.isoformat(),
            "ts_ms": (int(ts.timestamp()) * 1000) + (i % 900),
            "url": "" if i == 1 else (f"/assets/app_{i % 15}.js" if i % 3 == 0 else f"/api/v1/{i % 12}"),
            "country": ("US", "GB", "DE", " JP ")[i % 4],
            "region": ("CA", "LDN", "BE", "")[i % 4],
            "status": 200 if i % 9 else 503,
            "cache": ("MISS", "HIT", "PASS", "HIT-SYNTH")[i % 4],
            "ttfb": 0.04 + (i % 40) * 0.002,
            "ottfb": 800.0 + i * 35.0 if i % 5 != 0 else None,
            "ottlb": 3500.0 + i * 70.0 if i % 5 != 0 else None,
            "elapsed": 18_000.0 + i * 90.0,
            "ost": 200 if i % 7 else 502,
            "obytes": 1200 + i * 10,
            "oip": f"192.0.2.{(i % 5) + 1}",
            "edge": i % 2 == 0,
            "resp_bytes": 500 + i * 13,
            "content_encoding": ("gzip", "br", "", "zstd")[i % 4],
            "ttl": 30 if i % 4 == 0 else (300 if i % 4 == 1 else 86_400),
            "conn_requests": (1, 3, 10, 25)[i % 4],
            "content_type": ("text/html", "application/json", "text/css")[i % 3],
            "waf_sig": "r1, r2" if i % 2 else "r2, r3",
            "c_speed": ("B", "M", "W")[i % 3],
            "pop": ("JFK", "LAX", "LHR")[i % 3],
            "asn": 13335 + (i % 6) if i % 10 != 0 else "64512",
            "tcp_rtt": 25.0 + (i % 30) * 1.5,
            "ploss": 0.01 * (i % 5),
            "retrans": i % 2,
        }
        if i % 4 == 0:
            wire["waf_req_id"] = "waf-bot-1"
        elif i % 4 == 1:
            wire["ngwaf_bot"] = "ScraperBot"
            wire["ngwaf_bot_verification_state"] = "impersonator"
        if i % 6 == 0:
            wire["cmcd"] = {"sid": f"s-{i}", "br": "1200", "ot": "v", "empty": "", "nil": None}
            wire["cmcd_version"] = 1
        elif i % 6 == 2:
            wire["cmcd"] = {"cmcd_sid": f"fallback-{i}", "mtp": "2400"}
        elif i % 6 == 3:
            # All empty/null values: emitted in cmcd_events slim list, skipped by project_cmcd().
            wire["cmcd"] = {"sid": "", "br": None}
        wires.append(wire)
    return wires


@pytest.mark.parametrize("count", [40, 520])
def test_v7_derived_tables_byte_exact_rowbinary_and_digest_parity(monkeypatch: pytest.MonkeyPatch, count: int) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    assert native_abi_version() >= 7

    base = datetime(2026, 12, 24, 14, 5, 0, tzinfo=UTC)
    service_id = "svc-v7-parity"
    manifest_id = f"m-v7-{count}"
    epoch = "1"
    request_batch_uuid = publication_batch_uuid(
        service_id, "request", epoch, build_batch_id_from_manifest_id(manifest_id)
    )
    ngwaf_bots = {"waf-bot-1": ("GoodBot", "search", "Googlebot")}
    derived_uuids = _derived_uuids(service_id, manifest_id, epoch, include_assets=True)
    raw = "\n".join(json.dumps(w) for w in _sample_wires(base, count)).encode("utf-8")

    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    with prepare_request_batch([("raw/v7.log", "v1", raw)], service_id=service_id, transform_version="t1") as prep:
        assert prep is not None
        fin_slim = finalize_request_batch(prep, (0,), request_batch_uuid, ngwaf_bots=ngwaf_bots, emit_projections=False)
        fin_v7 = finalize_request_batch(
            prep,
            (0,),
            request_batch_uuid,
            ngwaf_bots=ngwaf_bots,
            emit_v2=True,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
        )
        fin_both = finalize_request_batch(
            prep,
            (0,),
            request_batch_uuid,
            ngwaf_bots=ngwaf_bots,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=False,
        )
        assert fin_slim is not None and fin_v7 is not None and fin_both is not None
        assert fin_v7.digest == fin_slim.digest
        assert fin_v7.projections is None
        assert fin_v7.cmcd_events == []
        assert fin_v7.slim_rows == []
        assert fin_v7.derived_rb == fin_both.derived_rb
        assert set(fin_v7.derived_rb.keys()) == set(_ALL_DERIVED_DOMAINS)

        py_proj = build_request_projections(tuple(fin_slim.slim_rows))
        assert fin_both.projections is not None
        for attr in ("dimension_counts", "origin", "performance", "security", "assets"):
            assert getattr(fin_both.projections, attr) == getattr(py_proj, attr), attr
        py_cmcd = tuple(p for r in fin_slim.slim_rows if r.get("cmcd") and (p := project_cmcd(r)) is not None)
        expected_rows_by_domain: dict[str, tuple[dict, ...]] = {
            "request_aggregate": py_proj.dimension_counts,
            "origin_summary": py_proj.origin.summary_rows,
            "origin_dimensions": py_proj.origin.dimension_rows,
            "performance_dimensions": py_proj.performance.dimension_rows,
            "performance_summary": py_proj.performance.summary_rows,
            "performance_scatter": py_proj.performance.scatter_rows,
            "security_dimensions": py_proj.security.dimension_rows,
            "network_dimensions": fin_both.projections.network.dimension_rows,
            "assets_dims": py_proj.assets.dimension_rows,
            "assets_hotspots": py_proj.assets.hotspot_rows,
            "cmcd": py_cmcd,
        }

        dctx = zstd.ZstdDecompressor()
        for domain, expected_rows in expected_rows_by_domain.items():
            assert expected_rows, f"expected non-empty rows for {domain}"
            got = fin_v7.derived_rb[domain]
            py_rb, py_digest = _py_encode_derived(service_id, domain, expected_rows, derived_uuids[domain])
            rs_rb = dctx.decompress(got.rb_zstd, max_output_size=got.uncomp_bytes)
            assert got.row_count == len(expected_rows), f"{domain} row_count mismatch"
            assert got.uncomp_bytes == len(py_rb), f"{domain} uncomp_bytes mismatch"
            assert got.digest == py_digest, f"{domain} digest mismatch"
            assert rs_rb == py_rb, f"{domain} RowBinary bytes mismatch"

        expected_hours = tuple(sorted({_hour_utc(_bucket_start(r["bucket_start"])) for r in py_proj.dimension_counts}))
        assert fin_v7.derived_rb["request_aggregate"].touched_hours == expected_hours

        # Verify omit_projections_json=True literally omits projections/cmcd_events/slim_rows from raw envelope.
        indices_arr = (ctypes.c_size_t * 1)(0)
        derived_json = json.dumps(derived_uuids).encode("utf-8")
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        flags = (
            FINALIZE_FLAG_EMIT_PROJECTIONS
            | _native.FINALIZE_FLAG_EMIT_ASSETS_ROLLUP
            | FINALIZE_FLAG_EMIT_DERIVED_RB
            | FINALIZE_FLAG_OMIT_PROJECTIONS_JSON
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v7(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                flags,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        env = _native._take_native_bytes(prep._lib, out_ptr, out_len)
        (meta_len,) = struct.unpack_from("<I", env, 0)
        meta = json.loads(env[4 : 4 + meta_len])
        assert "slim_rows" not in meta
        assert "projections" not in meta
        assert "cmcd_events" not in meta
        assert "derived_rb" in meta


def test_v7_assets_disabled_and_error_guards() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    base = datetime(2026, 12, 24, 15, 0, 0, tzinfo=UTC)
    raw = json.dumps({"timestamp": base.isoformat(), "url": "/a.js", "status": 200, "cache": "HIT"}).encode("utf-8")
    uuids = _derived_uuids("svc", "m-no-assets", "1", include_assets=True)
    with prepare_request_batch([("raw/a.log", "v1", raw)], service_id="svc", transform_version="t1") as prep:
        assert prep is not None
        fin = finalize_request_batch(
            prep,
            (0,),
            "00000000-0000-4000-8000-000000000001",
            emit_projections=True,
            emit_assets_rollup=False,
            derived_batch_uuids=uuids,
            omit_projections_json=True,
        )
        assert fin is not None
        assert "assets_dims" not in fin.derived_rb
        assert "assets_hotspots" not in fin.derived_rb
        assert "cmcd" not in fin.derived_rb
        assert "request_aggregate" in fin.derived_rb

        with pytest.raises(ValueError, match="emit_projections=True"):
            finalize_request_batch(prep, (0,), "00000000-0000-4000-8000-000000000001", derived_batch_uuids=uuids)
        with pytest.raises(ValueError, match="derived_batch_uuids"):
            finalize_request_batch(
                prep,
                (0,),
                "00000000-0000-4000-8000-000000000001",
                emit_projections=True,
                omit_projections_json=True,
            )

        # Invalid flag combinations return rc=1; unknown domain / bad UUID return rc=2.
        indices_arr = (ctypes.c_size_t * 1)(0)
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        assert (
            prep._lib.hs_fast_finalize_request_batch_v7(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                None,
                0,
                0,
                FINALIZE_FLAG_EMIT_DERIVED_RB,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v7(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                None,
                0,
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_OMIT_PROJECTIONS_JSON,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        bad_domain = b'{"bogus":"00000000-0000-4000-8000-000000000001"}'
        assert (
            prep._lib.hs_fast_finalize_request_batch_v7(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                bad_domain,
                len(bad_domain),
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_DERIVED_RB,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 2
        )
        bad_uuid = b'{"cmcd":"not-a-uuid"}'
        assert (
            prep._lib.hs_fast_finalize_request_batch_v7(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                bytes(16),
                None,
                0,
                bad_uuid,
                len(bad_uuid),
                0,
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_DERIVED_RB,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 2
        )


def test_v6_library_backwards_compatibility(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fake_so = tmp_path / "libhs_fast_v6.so"
    fake_so.write_bytes(b"")
    fake_lib = MagicMock(
        spec=[
            "hs_fast_version",
            "hs_fast_free",
            "hs_fast_handle_create",
            "hs_fast_handle_free",
            "hs_fast_encode_request_facts_v3",
            "hs_fast_prepare_request_batch_v5",
            "hs_fast_prepared_batch_free",
            "hs_fast_finalize_request_batch_v5",
            "hs_fast_finalize_request_batch_v6",
        ]
    )
    fake_lib.hs_fast_version.return_value = 6

    def _create(_cfg: bytes, _len: int, out_handle: object) -> int:
        ctypes.cast(out_handle, ctypes.POINTER(ctypes.c_void_p))[0] = ctypes.c_void_p(0x1234)
        return 0

    fake_lib.hs_fast_handle_create.side_effect = _create
    monkeypatch.delenv("FLA_DISABLE_NATIVE_INGEST", raising=False)
    monkeypatch.setenv("FLA_HS_FAST_LIB", str(fake_so))
    monkeypatch.setattr(_native, "_LIB", None)
    monkeypatch.setattr(_native, "_HANDLE", None)
    monkeypatch.setattr(_native, "_LIB_CHECKED", False)
    monkeypatch.setattr(_native.ctypes, "CDLL", lambda _path: fake_lib)

    loaded = _native._load_library()
    assert loaded is not None
    assert _native.native_abi_version() == 6
    prep = _native.PreparedRequestBatch(
        lib=fake_lib,
        handle=ctypes.c_void_p(0x1234),
        ptr=ctypes.c_void_p(0x5678),
        sources=(),
        waf_req_ids=(),
        deferred_from_index=None,
        abi_version=6,
    )
    assert (
        finalize_request_batch(
            prep,
            (0,),
            "00000000-0000-4000-8000-000000000001",
            emit_projections=True,
            derived_batch_uuids={"request_aggregate": "00000000-0000-4000-8000-000000000002"},
        )
        is None
    )
    prep._ptr = None


def test_v7_concurrent_finalize_with_thread_local_zstd() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    base = datetime(2026, 12, 24, 16, 0, 0, tzinfo=UTC)
    raw = "\n".join(json.dumps(w) for w in _sample_wires(base, 120)).encode("utf-8")
    uuids = _derived_uuids("svc-mt", "m-mt", "1", include_assets=True)
    req_uuid = "00000000-0000-4000-8000-000000000099"
    with prepare_request_batch([("raw/mt.log", "v1", raw)], service_id="svc-mt", transform_version="t1") as prep:
        assert prep is not None

        def _run(_idx: int) -> tuple[str, dict[str, str]]:
            fin = finalize_request_batch(
                prep,
                (0,),
                req_uuid,
                emit_projections=True,
                emit_assets_rollup=True,
                derived_batch_uuids=uuids,
                omit_projections_json=True,
            )
            assert fin is not None
            return fin.digest, {k: v.digest for k, v in fin.derived_rb.items()}

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(_run, range(8)))
        assert all(r == results[0] for r in results[1:])
