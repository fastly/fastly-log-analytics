"""Parity and ABI guard tests for ``hs_fast`` ABI v13 ``FINALIZE_FLAG_OMIT_V1``."""

from __future__ import annotations

import ctypes
import json
import struct
import uuid

import pytest

from backend.high_scale import _native
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_ASSETS_ROLLUP,
    FINALIZE_FLAG_EMIT_CMCD_COLS,
    FINALIZE_FLAG_EMIT_CMCD_ROLLUP,
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_EMIT_SESSION_ROLLUP,
    FINALIZE_FLAG_EMIT_V2,
    FINALIZE_FLAG_EMIT_VALUE_ROLLUP,
    FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS,
    FINALIZE_FLAG_OMIT_PROJECTIONS_JSON,
    FINALIZE_FLAG_OMIT_V1,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)

pytestmark = pytest.mark.no_postgres


def _sample_payload() -> bytes:
    rows = [
        {
            "timestamp": "2026-12-30T14:00:00Z",
            "ts_ms": 1798639200250,
            "url": "/video/seg-1.m4s",
            "status": 200,
            "client_ip": "198.51.100.10",
            "ja4": "t13d1516h2_8daaf6152771_e5627efa2ab1",
            "country": "US",
            "zebra_ext": "z",
            "alpha_ext": "a",
            "middle_ext": "m",
            "cmcd": {"su": "1", "br": "2400", "ot": "v", "drop_me": None},
            "sample_prob": 0.5,
        },
        {
            "timestamp": "2026-12-30T14:00:05Z",
            "ts_ms": 1798639205500,
            "url": "/.env",
            "status": 404,
            "client_ip": "198.51.100.10",
            "ja4": "t13d1516h2_8daaf6152771_e5627efa2ab1",
            "country": "GB",
            "omega_ext": "o",
            "beta_ext": "b",
            "cmcd_br": 1200,
            "cmcd_bl": 3500,
            "cmcd_sf": "h",
        },
    ]
    return b"\n".join(json.dumps(r).encode("utf-8") for r in rows) + b"\n"


def _derived_uuids() -> dict[str, str]:
    domains = (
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
    return {dom: str(uuid.uuid4()) for dom in domains}


def test_v13_omit_v1_parity_with_derived_rollups_cmcd_and_slim() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    assert native_abi_version() >= 13

    payload = _sample_payload()
    batch_uuid = str(uuid.uuid4())
    derived_uuids = _derived_uuids()

    prep = prepare_request_batch([("raw/v13.log", "v1", payload)], service_id="svc-v13", transform_version="t1")
    assert prep is not None
    with prep:
        fin_both = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_v2=True,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
            emit_weighted_rollups=True,
            emit_cmcd_cols=True,
            omit_v1=False,
        )
        fin_v2 = finalize_request_batch(
            prep,
            (0,),
            batch_uuid,
            emit_v2=True,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
            emit_weighted_rollups=True,
            emit_cmcd_cols=True,
            omit_v1=True,
        )
        assert fin_both is not None and fin_v2 is not None
        assert fin_both.rb_zstd_chunks
        assert fin_v2.rb_zstd_chunks == ()
        assert fin_v2.chunk_uncomp_bytes == ()
        assert fin_v2.rb_zstd_chunks_v2 == fin_both.rb_zstd_chunks_v2
        assert fin_v2.chunk_uncomp_bytes_v2 == fin_both.chunk_uncomp_bytes_v2
        assert fin_v2.digest == fin_both.digest
        assert fin_v2.row_count == fin_both.row_count == 2
        assert fin_v2.min_ts == fin_both.min_ts
        assert fin_v2.max_ts == fin_both.max_ts
        assert fin_v2.derived_rb == fin_both.derived_rb
        assert "session_gap_buckets" in fin_v2.derived_rb
        assert fin_v2.derived_rb["cmcd"].cmcd_cols is True

        # Non-projection slim path keeps identical slim_rows and v2 chunks.
        slim_both = finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True, omit_v1=False)
        slim_v2 = finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True, omit_v1=True)
        assert slim_both is not None and slim_v2 is not None
        assert slim_both.rb_zstd_chunks
        assert slim_v2.rb_zstd_chunks == ()
        assert slim_v2.rb_zstd_chunks_v2 == slim_both.rb_zstd_chunks_v2
        assert slim_v2.digest == slim_both.digest
        assert slim_v2.slim_rows == slim_both.slim_rows

        # Raw envelope keeps "chunks":[] in meta JSON.
        indices_arr = (ctypes.c_size_t * 1)(0)
        derived_json = json.dumps(derived_uuids).encode("utf-8")
        out_ptr = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        all_flags = (
            FINALIZE_FLAG_EMIT_V2
            | FINALIZE_FLAG_EMIT_PROJECTIONS
            | FINALIZE_FLAG_EMIT_ASSETS_ROLLUP
            | FINALIZE_FLAG_EMIT_DERIVED_RB
            | FINALIZE_FLAG_OMIT_PROJECTIONS_JSON
            | FINALIZE_FLAG_EMIT_VALUE_ROLLUP
            | FINALIZE_FLAG_EMIT_CMCD_ROLLUP
            | FINALIZE_FLAG_EMIT_SESSION_ROLLUP
            | FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS
            | FINALIZE_FLAG_EMIT_CMCD_COLS
            | FINALIZE_FLAG_OMIT_V1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v13(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                all_flags,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 0
        )
        env = _native._take_native_bytes(prep._lib, out_ptr, out_len)
        (meta_len,) = struct.unpack_from("<I", env, 0)
        meta = json.loads(env[4 : 4 + meta_len])
        assert meta["chunks"] == []
        assert meta["chunks_v2"]

        # Guards: v12 rejects bit 10; v13 rejects bit 10 without bit 0 and unknown bit 11.
        assert (
            prep._lib.hs_fast_finalize_request_batch_v12(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                derived_json,
                len(derived_json),
                0,
                FINALIZE_FLAG_EMIT_V2 | FINALIZE_FLAG_OMIT_V1,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v13(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                None,
                0,
                0,
                FINALIZE_FLAG_OMIT_V1,
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )
        assert (
            prep._lib.hs_fast_finalize_request_batch_v13(
                prep._handle,
                prep._ptr,
                indices_arr,
                1,
                uuid.UUID(batch_uuid).bytes,
                None,
                0,
                None,
                0,
                0,
                FINALIZE_FLAG_EMIT_V2 | (1 << 11),
                ctypes.byref(out_ptr),
                ctypes.byref(out_len),
            )
            == 1
        )

        # Python guards.
        with pytest.raises(ValueError, match="omit_v1 requires emit_v2=True"):
            finalize_request_batch(prep, (0,), batch_uuid, emit_v2=False, omit_v1=True)

        old_abi = prep._abi_version
        prep._abi_version = 12
        try:
            assert finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True, omit_v1=True) is None
        finally:
            prep._abi_version = old_abi


def test_v13_omit_v1_rejects_invalid_cmcd_value() -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    assert native_abi_version() >= 13

    payload = (json.dumps({"timestamp": "2026-12-30T14:00:00Z", "url": "/bad", "cmcd": {"br": 123}}) + "\n").encode(
        "utf-8"
    )
    batch_uuid = str(uuid.uuid4())
    prep = prepare_request_batch([("raw/bad-cmcd.log", "v1", payload)], service_id="svc-v13", transform_version="t1")
    assert prep is not None
    with prep:
        assert finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True, omit_v1=False) is None
        assert finalize_request_batch(prep, (0,), batch_uuid, emit_v2=True, omit_v1=True) is None
