"""Unit, ABI v10 parity, DigestWriter, adapter, coordinator, and recovery tests for Round 9 IPW rollups."""

from __future__ import annotations

import ctypes
import json
import math
import struct
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
import zstandard as zstd

from backend.core.clickhouse.rowbinary import (
    _enc_arr_f64,
    _enc_arr_u32,
    _enc_asset_kind,
    _enc_dt_s,
    _enc_f64,
    _enc_i32,
    _enc_i64,
    _enc_ipv6,
    _enc_map_u16_u64,
    _enc_nullable_f64,
    _enc_pub_state,
    _enc_str,
    _enc_u8,
    _enc_u16,
    _enc_u32,
    _enc_u64,
    _enc_uuid,
    _encode_varuint,
)
from backend.high_scale import _native, recovery
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_ASSETS_ROLLUP,
    FINALIZE_FLAG_EMIT_CMCD_ROLLUP,
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_EMIT_SESSION_ROLLUP,
    FINALIZE_FLAG_EMIT_VALUE_ROLLUP,
    FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive import (
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    ArchiveState,
    ClickHousePublication,
    HighScaleBatch,
    InMemoryBatchManifestStore,
    InMemoryObjectStore,
    write_batch_archive_checkpoint,
)
from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller import batch_coordinator as bc_mod
from backend.high_scale.ingest_controller.service import (
    _AGGREGATE_TABLES,
    _ORIGIN_COLUMNS,
    _WEIGHTED_AGGREGATE_COLUMNS,
    _WEIGHTED_ORIGIN_COLUMNS,
    AggregateBatchAdapter,
    compute_dimension_counts,
)
from backend.high_scale.request_projections import build_request_projections
from backend.high_scale.sampling import (
    _weighted_rollups_write_enabled,
    canonical_sample_weight,
    request_sample_weight,
    rum_sample_weight,
)

pytestmark = pytest.mark.no_postgres

_V10_DERIVED_DOMAINS = (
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
    "value_summary",
    "cmcd_summary",
    "cmcd_dims",
    "cmcd_session_minute",
    "session_gap_buckets",
    "cmcd",
)


def _enc_map_u16_f64(out: bytearray, value: dict[int, float]) -> None:
    _encode_varuint(out, len(value))
    for k in sorted(value):
        _enc_u16(out, k)
        _enc_f64(out, value[k])


def _derived_uuids(service_id: str, manifest_id: str, epoch: str = "1") -> dict[str, str]:
    return {
        dom: publication_batch_uuid(service_id, dom, epoch, build_batch_id_from_manifest_id(f"{manifest_id}:{dom}"))
        for dom in _V10_DERIVED_DOMAINS
    }


def _col_encoder(domain: str, col: str) -> Any:
    if col in ("service_id", "dimension", "value", "asset_type", "cache_status", "content_encoding_norm", "url"):
        return _enc_str
    if col == "kind":
        return _enc_asset_kind
    if col in ("wellknown_bot_name", "bot_category", "c_speed", "cache", "ot", "cid", "country", "sf", "st", "ja4"):
        return _enc_str
    if col in ("bucket_start", "gap_bucket"):
        return _enc_dt_s
    if col == "batch_id":
        return _enc_uuid
    if col == "publication_state":
        return _enc_pub_state
    if col == "client_ip":
        return _enc_ipv6
    if col in ("is_compressed", "is_compressible", "semantic_version", "ttl_semantic_version", "has_ip"):
        return _enc_u8
    if col == "ladder_mask":
        return _enc_u16
    if col in ("capture_v1", "presence_bits", "asn"):
        return _enc_u32
    if col == "status":
        return _enc_i32 if domain == "assets_hotspots" else _enc_str
    if col in ("bandwidth_saved", "total_bytes", "first_ts_ms", "last_ts_ms", "b_min_ms", "b_max_ms"):
        return _enc_i64
    if col in ("elapsed_hist", "bl_hist", "mtp_hist", "mtp_hist_v", "mtp_hist_all"):
        return _enc_map_u16_u64
    if col in ("w_elapsed_hist", "w_bl_hist", "w_mtp_hist", "w_mtp_hist_v", "w_mtp_hist_all"):
        return _enc_map_u16_f64
    if col.endswith("_sk_v"):
        return _enc_arr_f64
    if col.endswith("_sk_w"):
        return _enc_arr_u32
    if col.endswith("_sk_wf"):
        return _enc_arr_f64
    if col in (
        "latency_p50_us",
        "latency_p75_us",
        "latency_p95_us",
        "latency_p99_us",
        "ttlb_p50_us",
        "ttlb_p95_us",
        "cdn_overhead_p50_us",
        "origin_bytes_p50",
        "latency_sum_ms",
        "latency_p50_ms",
        "latency_p95_ms",
        "latency_p99_ms",
        "latency_min_us",
        "latency_max_us",
        "tcp_rtt_sum",
        "tcp_rtt_p50_us",
        "tcp_rtt_p95_us",
        "tcp_rtt_p99_us",
        "ploss_sum",
        "ttfb_p50_us",
        "ttfb_p95_us",
        "lat",
        "lon",
    ):
        return _enc_nullable_f64
    if col.startswith("w_") or col in (
        "edge_processing_sum_ms",
        "origin_wait_sum_ms",
        "origin_download_sum_ms",
        "client_download_sum_ms",
        "origin_ms",
        "edge_ms",
        "ttl_sum",
        "delivery_rate_sum",
        "sum_hit_elapsed",
        "sum_miss_elapsed",
        "br_sum",
        "bl_sum",
        "util_sum",
        "br_sum_v",
        "br_sum_all",
        "bl_sum_v",
        "bl_sum_all",
    ):
        return _enc_f64
    return _enc_u64


def _encode_expected_rb(
    service_id: str,
    domain: str,
    rows: list[dict[str, Any]],
    batch_uuid: str,
    *,
    weighted: bool,
) -> tuple[bytes, str]:
    batch = HighScaleBatch(f"b-{domain}", service_id, domain, "1", tuple(rows))
    out = bytearray()
    if domain == "request_aggregate":
        ordered = sorted(rows, key=lambda r: r["dimension"] not in ("cache", "status"))
        for row in ordered:
            _enc_str(out, service_id)
            _enc_dt_s(out, row["bucket_start"])
            _enc_str(out, row["dimension"])
            _enc_str(out, row["value"])
            _enc_u64(out, int(row["count"]))
            if weighted:
                _enc_f64(out, float(row["w_count"]))
            _enc_uuid(out, batch_uuid)
            _enc_pub_state(out, "visible")
        return bytes(out), batch.digest
    _table, base_cols = _ORIGIN_COLUMNS[domain]
    w_cols = _WEIGHTED_ORIGIN_COLUMNS.get(domain, ()) if weighted else ()
    time_col = "gap_bucket" if domain == "session_gap_buckets" else "bucket_start"
    cols = ["service_id", time_col, *base_cols, *w_cols, "batch_id", "publication_state"]
    encs = [_col_encoder(domain, c) for c in cols]
    for row in rows:
        vals = [
            service_id,
            row[time_col],
            *(row[c] for c in base_cols),
            *(row[c] for c in w_cols),
            batch_uuid,
            "visible",
        ]
        for enc, val in zip(encs, vals, strict=True):
            enc(out, val)
    return bytes(out), batch.digest


def _sample_wires(base: datetime, count: int) -> list[dict[str, Any]]:
    probs: tuple[Any, ...] = (0.25, 0.5, 1.0, 0.1, None, 0.0, -1.0, 2.0)
    wires: list[dict[str, Any]] = []
    for i in range(count):
        ts = base + timedelta(minutes=i % 2, seconds=i % 50)
        wire: dict[str, Any] = {
            "timestamp": ts.isoformat(),
            "ts_ms": int(ts.timestamp()) * 1000 + (i * 19) % 900,
            "url": f"/assets/app_{i % 6}.js" if i % 2 == 0 else f"/api/v1/{i % 5}",
            "country": ("US", "GB", "DE", "JP")[i % 4],
            "region": ("CA", "LDN", "BE", "")[i % 4],
            "city": "San Jose" if i % 2 == 0 else "London",
            "metro": 807 if i % 2 == 0 else None,
            "lat": 37.3382 if i % 2 == 0 else 51.5072,
            "lon": -121.8863 if i % 2 == 0 else -0.1276,
            "client_ip": "198.51.100.1" if i % 2 == 0 else "2001:db8::1",
            "ja4": "t13d1516h2" if i % 2 == 0 else "t13d190900",
            "status": 200 if i % 7 else 503,
            "cache": ("MISS", "HIT", "PASS", "HIT-SYNTH")[i % 4],
            "ttfb": 0.04 + (i % 10) * 0.003,
            "ottfb": 900.0 + i * 25.0 if i % 4 != 0 else None,
            "ottlb": 3000.0 + i * 60.0 if i % 4 != 0 else None,
            "elapsed": 15000.0 + i * 80.0,
            "ost": 200 if i % 6 else 502,
            "obytes": 1000 + i * 20,
            "oip": f"192.0.2.{(i % 3) + 1}",
            "edge": i % 2 == 0,
            "is_shield": i % 4 == 1,
            "resp_bytes": 12000 + i * 100,
            "content_encoding": ("gzip", "", "br", "")[i % 4],
            "ttl": 30 if i % 4 == 0 else (300 if i % 4 == 1 else (7200 if i % 4 == 2 else 90000)),
            "conn_requests": (1, 5, 20)[i % 3],
            "content_type": ("text/html", "application/json", "text/css")[i % 3],
            "waf": i % 3 != 0,
            "waf_resp": 406 if i % 6 == 1 else 200,
            "waf_sig": "bot-analysis, SQLI" if i % 3 == 1 else "verified-bot.googlebot",
            "proto": ("3", "2.0", "1.1", "1.0")[i % 4],
            "is_ssl": i % 2 == 0,
            "tls_version": "tls1.3" if i % 3 else "",
            "is_ipv6": i % 2 == 1,
            "_bot_name": "Googlebot" if i % 3 == 0 else "",
            "ua": "Agent/1.0",
            "c_speed": ("B", "M", "W")[i % 3],
            "pop": ("SJC", "JFK", "LHR")[i % 3],
            "asn": 13335 + (i % 4),
            "tcp_rtt": 20000.0 + i * 100.0,
            "rtt_min": 15000.0 + i * 50.0,
            "rtt_var": 2000.0 + i * 10.0,
            "ploss": 0.01 * (i % 4),
            "delivery_rate": 250000.0 + i * 1000.0,
            "transport": "tcp" if i % 3 else ("quic" if i % 2 else "other"),
            "retrans": i % 2 if i % 3 else 1.5,
        }
        p = probs[i % len(probs)]
        if p is not None:
            wire["sample_prob"] = p
        if i % 4 == 0:
            wire["waf_req_id"] = "waf-bot-1"
        elif i % 4 == 1:
            wire["ngwaf_bot"] = "ScraperBot"
            wire["ngwaf_bot_verification_state"] = "impersonator"
        if i % 5 == 0:
            wire["cmcd"] = {
                "sid": f"s-{i % 2}",
                "cid": "vid1",
                "ot": "v" if i % 10 == 0 else "",
                "sf": "h",
                "st": "v",
                "bl": "4000",
                "br": "1500" if i % 10 == 0 else "12000",
                "mtp": "5000",
                "tb": "3000",
                "bs": "true" if i % 10 == 0 else "false",
                "su": "1",
            }
            wire["cmcd_version"] = 1
        wires.append(wire)
    return wires


def test_weighted_flag_and_sample_weight_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", raising=False)
    assert not _weighted_rollups_write_enabled()
    monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", "1")
    assert _weighted_rollups_write_enabled()

    assert canonical_sample_weight(0.25) == 4.0
    assert canonical_sample_weight("0.5") == 2.0
    assert canonical_sample_weight(1.0) == 1.0
    for bad in (None, "", True, False, 0, -0.5, 1.5, math.nan, math.inf, "bad", 1e-320):
        assert canonical_sample_weight(bad) == 1.0

    # Precedence: sample_prob > _cf_sample_prob > custom_fields["sample_prob"]; invalid non-empty does not fall through.
    assert request_sample_weight({"sample_prob": 0.25, "_cf_sample_prob": 0.5}) == 4.0
    assert request_sample_weight({"sample_prob": "", "_cf_sample_prob": "0.5"}) == 2.0
    assert request_sample_weight({"custom_fields": {"sample_prob": "0.1"}}) == pytest.approx(10.0)
    assert request_sample_weight({"sample_prob": 0.0, "custom_fields": {"sample_prob": 0.25}}) == 1.0
    assert request_sample_weight({}) == 1.0

    assert rum_sample_weight({"sample_rate": 0.2}) == pytest.approx(5.0)
    assert rum_sample_weight({"sample_rate": 0.0}) == 1.0


@pytest.mark.parametrize("count", [40, 520])
def test_v10_weighted_rollups_parity_and_v9_invariance(monkeypatch: pytest.MonkeyPatch, count: int) -> None:
    if not native_available() or native_abi_version() < 10:
        pytest.skip("libhs_fast ABI v10 not built")

    base = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
    service_id = "svc-v10"
    manifest_id = f"m-v10-{count}"
    req_uuid = "00000000-0000-4000-8000-000000000001"
    ngwaf_bots = {"waf-bot-1": ("GoodBot", "search", "Googlebot")}
    uuids = _derived_uuids(service_id, manifest_id)
    raw = "\n".join(json.dumps(w) for w in _sample_wires(base, count)).encode("utf-8")

    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    with prepare_request_batch([("raw/v10.log", "v1", raw)], service_id=service_id, transform_version="t1") as prep:
        assert prep is not None
        fin_slim = finalize_request_batch(prep, (0,), req_uuid, ngwaf_bots=ngwaf_bots, emit_projections=False)
        fin_v10_unw = finalize_request_batch(
            prep,
            (0,),
            req_uuid,
            ngwaf_bots=ngwaf_bots,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=uuids,
            omit_projections_json=False,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
            emit_weighted_rollups=False,
        )
        fin_v10_w = finalize_request_batch(
            prep,
            (0,),
            req_uuid,
            ngwaf_bots=ngwaf_bots,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=uuids,
            omit_projections_json=False,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
            emit_weighted_rollups=True,
        )
        fin_v10_omit = finalize_request_batch(
            prep,
            (0,),
            req_uuid,
            ngwaf_bots=ngwaf_bots,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=uuids,
            omit_projections_json=True,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
            emit_weighted_rollups=True,
        )
        assert fin_slim and fin_v10_unw and fin_v10_w and fin_v10_omit
        assert fin_v10_w.digest == fin_slim.digest
        assert fin_v10_w.derived_rb == fin_v10_omit.derived_rb
        assert all(not d.weighted for d in fin_v10_unw.derived_rb.values())
        assert fin_v10_w.derived_rb["cmcd"].weighted is False
        assert fin_v10_w.derived_rb["performance_scatter"].weighted is False
        for dom in _V10_DERIVED_DOMAINS:
            if dom not in ("cmcd", "performance_scatter"):
                assert fin_v10_w.derived_rb[dom].weighted is True, dom

        py_unw = build_request_projections(tuple(fin_slim.slim_rows), emit_weighted=False)
        py_w = build_request_projections(tuple(fin_slim.slim_rows), emit_weighted=True)
        assert fin_v10_unw.projections == py_unw
        assert fin_v10_w.projections == py_w

        # Semantic version contract: unweighted keeps v9 versions; weighted bumps only the 8 specified versions.
        assert fin_v10_unw.projections.origin.summary_rows[0]["semantic_version"] == 2
        assert fin_v10_w.projections.origin.summary_rows[0]["semantic_version"] == 3
        assert fin_v10_unw.projections.origin.dimension_rows[0]["semantic_version"] == 2
        assert fin_v10_w.projections.origin.dimension_rows[0]["semantic_version"] == 3
        assert fin_v10_unw.projections.performance.dimension_rows[0]["semantic_version"] == 2
        assert fin_v10_w.projections.performance.dimension_rows[0]["semantic_version"] == 3
        assert fin_v10_unw.projections.performance.summary_rows[0]["semantic_version"] == 3
        assert fin_v10_w.projections.performance.summary_rows[0]["semantic_version"] == 4
        assert fin_v10_unw.projections.performance.summary_rows[0]["ttl_semantic_version"] == 1
        assert fin_v10_w.projections.performance.summary_rows[0]["ttl_semantic_version"] == 2
        assert fin_v10_w.projections.performance.scatter_rows[0]["semantic_version"] == 2
        assert fin_v10_unw.projections.network.dimension_rows[0]["semantic_version"] == 2
        assert fin_v10_w.projections.network.dimension_rows[0]["semantic_version"] == 3
        assert fin_v10_unw.projections.assets.dimension_rows[0]["semantic_version"] == 1
        assert fin_v10_w.projections.assets.dimension_rows[0]["semantic_version"] == 2
        assert fin_v10_unw.projections.assets.hotspot_rows[0]["semantic_version"] == 1
        assert fin_v10_w.projections.assets.hotspot_rows[0]["semantic_version"] == 2

        # Verify zero w_* / *_sk_wf keys when unweighted.
        for r in fin_v10_unw.projections.origin.summary_rows:
            assert not any(k.startswith("w_") or k.endswith("_sk_wf") for k in r)

        # Verify byte-exact RowBinary and DigestWriter parity for all 10 projection domains.
        expected_map = {
            "request_aggregate": list(py_w.dimension_counts),
            "origin_summary": list(py_w.origin.summary_rows),
            "origin_dimensions": list(py_w.origin.dimension_rows),
            "performance_dimensions": list(py_w.performance.dimension_rows),
            "performance_summary": list(py_w.performance.summary_rows),
            "performance_scatter": list(py_w.performance.scatter_rows),
            "security_dimensions": list(py_w.security.dimension_rows),
            "network_dimensions": list(py_w.network.dimension_rows),
            "assets_dims": list(py_w.assets.dimension_rows),
            "assets_hotspots": list(py_w.assets.hotspot_rows),
        }
        dctx = zstd.ZstdDecompressor()
        for dom, rows in expected_map.items():
            got = fin_v10_w.derived_rb[dom]
            is_w = dom != "performance_scatter"
            py_rb, py_digest = _encode_expected_rb(service_id, dom, rows, uuids[dom], weighted=is_w)
            rs_rb = dctx.decompress(got.rb_zstd, max_output_size=got.uncomp_bytes)
            assert got.digest == py_digest, f"{dom} digest mismatch"
            assert rs_rb == py_rb, f"{dom} RowBinary mismatch"

        # Sanity-check value_summary, cmcd_*, session_gap_buckets semantic_version=2 and weighted > unweighted.
        for dom, extra_len in (
            ("value_summary", 32),
            ("cmcd_summary", 11),
            ("cmcd_dims", 4),
            ("cmcd_session_minute", 12),
            ("session_gap_buckets", 1),
        ):
            assert len(_WEIGHTED_ORIGIN_COLUMNS[dom]) == extra_len
            unw_rb = dctx.decompress(
                fin_v10_unw.derived_rb[dom].rb_zstd, max_output_size=fin_v10_unw.derived_rb[dom].uncomp_bytes
            )
            w_rb = dctx.decompress(
                fin_v10_w.derived_rb[dom].rb_zstd, max_output_size=fin_v10_w.derived_rb[dom].uncomp_bytes
            )
            assert len(w_rb) > len(unw_rb), dom
            assert fin_v10_w.derived_rb[dom].digest != fin_v10_unw.derived_rb[dom].digest, dom

        # Verify v9 entrypoint stays untouched (rejects bit 8 with rc=1), and v10 rejects bit 8 without bit 1.
        indices_arr = (ctypes.c_size_t * 1)(0)
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        assert (
            prep._lib.hs_fast_finalize_request_batch_v9(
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
                FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v10(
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
                FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        # Verify raw envelope literally emits "weighted":true only on weighted derived tables.
        derived_json = json.dumps(uuids).encode("utf-8")
        flags = (
            FINALIZE_FLAG_EMIT_PROJECTIONS
            | FINALIZE_FLAG_EMIT_ASSETS_ROLLUP
            | FINALIZE_FLAG_EMIT_DERIVED_RB
            | FINALIZE_FLAG_EMIT_VALUE_ROLLUP
            | FINALIZE_FLAG_EMIT_CMCD_ROLLUP
            | FINALIZE_FLAG_EMIT_SESSION_ROLLUP
            | FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v10(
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
        by_dom = {e["domain"]: e for e in meta["derived_rb"]}
        assert by_dom["value_summary"]["weighted"] is True
        assert "weighted" not in by_dom["cmcd"]
        assert "weighted" not in by_dom["performance_scatter"]


def test_python_v9_fallback_rum_weighting_adapter_and_recovery(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # 1. Calling finalize_request_batch(emit_weighted_rollups=True) on ABI v9 returns None cleanly.
    fake_prep = SimpleNamespace(_ptr=ctypes.c_void_p(1), _abi_version=9)
    assert (
        finalize_request_batch(
            fake_prep, (0,), "00000000-0000-4000-8000-000000000001", emit_projections=True, emit_weighted_rollups=True
        )
        is None
    )  # type: ignore[arg-type]

    # 2. RUM weighting for <500 and >=500 rows + AggregateBatchAdapter column placement.
    base = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
    vitals = (
        {"timestamp": base.isoformat(), "metric_name": "LCP", "sample_rate": 0.25},
        {"timestamp": base.isoformat(), "metric_name": "LCP", "sample_rate": 0.5},
    )
    errors = ({"timestamp": base.isoformat(), "error_message": "boom", "sample_rate": 0.2},)
    v_unw = compute_dimension_counts("rum_vitals", vitals, emit_weighted=False)
    v_w = compute_dimension_counts("rum_vitals", vitals, emit_weighted=True)
    e_w = compute_dimension_counts("rum_errors", errors, emit_weighted=True)
    assert "w_count" not in v_unw[0]
    assert v_w[0]["count"] == 2
    assert v_w[0]["w_count"] == pytest.approx(6.0)
    assert e_w[0]["w_count"] == pytest.approx(5.0)

    large_vitals = tuple(
        {"timestamp": base.isoformat(), "metric_name": "INP", "sample_rate": 0.5 if i % 2 == 0 else 0.25}
        for i in range(520)
    )
    lv_w = compute_dimension_counts("rum_vitals", large_vitals, emit_weighted=True)
    assert lv_w[0]["count"] == 520
    assert lv_w[0]["w_count"] == pytest.approx(260 * 2.0 + 260 * 4.0)

    adapter = AggregateBatchAdapter(MagicMock())
    for dom, rows, expected_w_col in (
        (
            "request_aggregate",
            [{"bucket_start": base.isoformat(), "dimension": "status", "value": "200", "count": 1, "w_count": 4.0}],
            "w_request_count",
        ),
        ("rum_vitals_aggregate", v_w, "w_event_count"),
        ("rum_errors_aggregate", e_w, "w_error_count"),
    ):
        prep_ins = adapter._prepare_batch_insert(
            HighScaleBatch(f"b-{dom}", "svc", dom, "1", tuple(rows)), "00000000-0000-4000-8000-000000000001"
        )
        assert prep_ins.columns[-3:] == [expected_w_col, "batch_id", "publication_state"]
        assert prep_ins.mapped_rows is not None
        assert prep_ins.mapped_rows[0][-3] == pytest.approx(rows[0]["w_count"])
        assert dom in _AGGREGATE_TABLES
        assert _WEIGHTED_AGGREGATE_COLUMNS[dom] == (expected_w_col,)

    # Pre-encoded weighted=True appends weighted columns; weighted=False omits them.
    pre_w = _native.PreEncodedDerivedTable(
        domain="session_gap_buckets",
        rb_zstd=b"x",
        uncomp_bytes=1,
        row_count=1,
        digest="sha256:0",
        min_ts=base,
        max_ts=base,
        weighted=True,
    )
    pre_unw = _native.PreEncodedDerivedTable(
        domain="session_gap_buckets",
        rb_zstd=b"x",
        uncomp_bytes=1,
        row_count=1,
        digest="sha256:0",
        min_ts=base,
        max_ts=base,
        weighted=False,
    )
    assert (
        "w_b_reqs"
        in adapter._prepare_batch_insert(
            HighScaleBatch("bw", "svc", "session_gap_buckets", "1", ()),
            "00000000-0000-4000-8000-000000000001",
            pre_encoded=pre_w,
        ).columns
    )
    assert (
        "w_b_reqs"
        not in adapter._prepare_batch_insert(
            HighScaleBatch("bu", "svc", "session_gap_buckets", "1", ()),
            "00000000-0000-4000-8000-000000000001",
            pre_encoded=pre_unw,
        ).columns
    )

    # 3. Coordinator logs warning and sends emit_weighted_rollups=False on ABI v9.
    monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", "1")
    monkeypatch.setattr(bc_mod, "native_abi_version", lambda: 9)
    seen_kwargs: list[dict[str, Any]] = []

    def _fake_finalize(*_args: Any, **kwargs: Any) -> Any:
        seen_kwargs.append(kwargs)
        return SimpleNamespace(
            min_ts=base, max_ts=base, projections=SimpleNamespace(), row_count=1, rb_zstd_chunks_v2=()
        )

    monkeypatch.setattr(bc_mod, "finalize_request_batch", _fake_finalize)
    ctrl = SimpleNamespace(
        _finalize_native_request_batch=bc_mod.HighScaleIngestController._finalize_native_request_batch,
    )
    bc_mod.HighScaleIngestController._finalize_native_request_batch(
        ctrl,  # type: ignore[arg-type]
        service_id="svc",
        domain="request",
        publication_id="pub",
        batch_uuid="00000000-0000-4000-8000-000000000001",
        owner_epoch=1,
        prepared=SimpleNamespace(),  # type: ignore[arg-type]
        source_indices=(0,),
        expected_rows=1,
        ngwaf_bots={},
        max_chunk_bytes=1024,
        emit_v2=False,
        can_use_derived_rb=False,
    )
    assert seen_kwargs and seen_kwargs[0]["emit_weighted_rollups"] is False

    # 4. Recovery emits weighted columns when HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE=1.
    store = InMemoryObjectStore()
    archive = ArchivePublication(store)
    src = ArchiveSourceObject("svc", "request", "raw/r.log", "sha256:r", 100, "v1")
    ev = {
        "_record_kind": "event",
        "timestamp": base.isoformat(),
        "url": "/p",
        "status": 200,
        "cache": "HIT",
        "sample_prob": 0.25,
        "elapsed": 1000.0,
        "ttfb": 0.01,
        "ngwaf_bot": "ScraperBot",
        "_ngwaf_bot_name": "ScraperBot",
        "ngwaf_bot_verification_state": "impersonator",
    }
    local_manifest: ArchiveManifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc",
        domain="request",
        source_batches=[(src, [ev])],
        archive_epoch=0,
        schema_version="archive.v1",
        transform_version="normalize.v1",
        coverage_start=base,
        coverage_end=base,
    )
    raw_parquet = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
    manifest = replace(
        local_manifest,
        artifact=replace(local_manifest.artifact, uri=f"s3://archive/{local_manifest.manifest_id}.parquet"),
        state=ArchiveState.MANIFEST_COMMITTED,
    )
    archive.publish(manifest, raw_parquet)
    published: list[HighScaleBatch] = []

    class _Pub(ClickHousePublication):
        def __init__(self) -> None:
            super().__init__(InMemoryBatchManifestStore(), MagicMock())

        def publish(self, batch: HighScaleBatch, **_kwargs: Any) -> Any:
            published.append(batch)
            return SimpleNamespace(rows_visible=len(batch.rows))

    monkeypatch.setattr("backend.high_scale.ingest_controller._enrich_high_scale_ngwaf_bots", lambda _rows: None)
    monkeypatch.setattr(recovery, "replay_cmcd_projections", lambda *_a, **_kw: None)
    pub = _Pub()
    recovery._replay_derived_projections(manifest, archive, pub, pub, "rb-1")
    by_dom = {b.domain: b.rows for b in published}
    assert by_dom["request_aggregate"][0]["w_count"] == pytest.approx(4.0)
    assert by_dom["security_dimensions"][0]["w_requests"] == pytest.approx(4.0)
    assert by_dom["network_dimensions"][0]["semantic_version"] == 3
    assert by_dom["performance_dimensions"][0]["semantic_version"] == 3
