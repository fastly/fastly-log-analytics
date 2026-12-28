"""Exact-parity tests for CMCD sub-minute edge stitching with BLAKE2b session hashes."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from backend.core.clickhouse.constants import (
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
)
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import cmcd_rollup as hs_cmcd_rollup
from backend.models.analytics import CmcdAggregatesResponse, CmcdRequest
from tests.high_scale._ch_test_helpers import make_ch_test_service
from tests.high_scale.test_cmcd_rollup import (
    _ALL_SECTIONS,
    _SERVICE_ID,
    _assert_close_or_eq,
    _ChdbClient,
    _cmcd_wire,
    _ingest_batch,
    _isolated_chdb,
)

pytestmark = pytest.mark.no_postgres


def test_blake2b_64_be_sql_matches_python_hashlib_edge_cases() -> None:
    with _isolated_chdb() as (db, _):
        cases = [
            b"",
            b"a",
            b"1234567",
            b"12345678",
            b"a" * 63,
            b"a" * 64,
            b"a" * 127,
            b"a" * 128,
            b"a" * 129,
            b"a" * 255,
            b"a" * 256,
            b"a" * 257,
            b"a\x00b\x00\xff",
            "café-🎥-session".encode(),
        ]
        arr_sql = "[" + ",".join(f"unhex('{c.hex()}')" for c in cases) + "]"
        expr = hs_cmcd_rollup._blake2b_64_be_sql("s")
        raw = db.query(f"SELECT hex(s) AS hs, {expr} AS h FROM (SELECT arrayJoin({arr_sql}) AS s)", "JSON")
        rows = json.loads(str(raw))["data"]
        assert len(rows) == len(cases)
        for row in rows:
            payload = bytes.fromhex(row["hs"])
            expected = int.from_bytes(hashlib.blake2b(payload, digest_size=8).digest(), "big")
            assert int(row["h"]) == expected, f"mismatch for len={len(payload)}"


def test_exact_hist_median_from_maps_matches_clickhouse_sql() -> None:
    assert hs_cmcd_rollup._exact_hist_median_from_maps([]) is None
    assert hs_cmcd_rollup._exact_hist_median_from_maps([{}]) is None
    assert hs_cmcd_rollup._exact_hist_median_from_maps([{0: 2.0}]) == 0.0
    assert hs_cmcd_rollup._exact_hist_median_from_maps([{10: float("nan"), 20: 0.0}]) is None

    with _isolated_chdb() as (db, _):
        m1 = {256: 1.0, 500: 2.0}
        m2 = {500: 1.0, 900: 4.0}
        got = hs_cmcd_rollup._exact_hist_median_from_maps((m1, m2))
        m1_sql = "map(" + ",".join(f"toUInt16({k}), toFloat64({v})" for k, v in m1.items()) + ")"
        m2_sql = "map(" + ",".join(f"toUInt16({k}), toFloat64({v})" for k, v in m2.items()) + ")"
        med_expr = hs_cmcd_rollup._exact_hist_median_sql("_m")
        rows = json.loads(
            str(
                db.query(
                    f"SELECT {med_expr} AS med FROM (SELECT sumMap(m) AS _m FROM (SELECT {m1_sql} AS m UNION ALL SELECT {m2_sql} AS m))",
                    "JSON",
                )
            )
        )["data"]
        expected = float(rows[0]["med"])
        assert got is not None
        assert abs(got - expected) < 1e-9


@pytest.mark.parametrize(
    ("start_offset_s", "end_offset_s", "bucket_seconds"),
    [
        (15.5, 180.0, 60),
        (0.0, 225.25, 60),
        (15.5, 225.25, 60),
        (15.5, 345.25, 300),
    ],
)
def test_unaligned_edge_stitch_parity_all_sections_and_multi_value_sessions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    start_offset_s: float,
    end_offset_s: float,
    bucket_seconds: int,
) -> None:
    base = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    start = base + timedelta(seconds=start_offset_s)
    end = base + timedelta(seconds=end_offset_s)
    wires = [
        # Outside window before start.
        _cmcd_wire(base + timedelta(seconds=5), sid="s-pre", cid="c-pre", br="9900", bl="9900", mtp="9900"),
        # Leading edge (inside [12:00:15.5, 12:01:00) and [12:00:00, 12:01:00)).
        _cmcd_wire(
            base + timedelta(seconds=20),
            sid="s-straddle",
            cid="c-1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="2000",
            bl="1000",
            mtp="4000",
            bs="false",
        ),
        # Interior minutes: s-straddle switches cid/country/asn/sf/st mid-session.
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=10),
            sid="s-straddle",
            cid="c-2",
            country="GB",
            asn=20940,
            sf="d",
            st="l",
            br="4000",
            bl="3000",
            mtp="8000",
            bs="true",
        ),
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=30),
            sid="s-int",
            cid="c-1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="1200",
            bl="2500",
            mtp="6000",
            bs="false",
        ),
        # Trailing edge (inside [12:03:00, 12:03:45.25) and [12:05:00, 12:05:45.25)).
        _cmcd_wire(
            base + timedelta(minutes=3, seconds=40),
            sid="s-straddle",
            cid="c-1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="6000",
            bl="5000",
            mtp="12000",
            bs="false",
        ),
        _cmcd_wire(
            base + timedelta(minutes=5, seconds=30),
            sid="s-tail",
            cid="c-3",
            country="DE",
            asn=3320,
            sf="s",
            st="v",
            br="11000",
            bl="4000",
            mtp="9000",
            bs="false",
        ),
        # Outside window after end.
        _cmcd_wire(
            base + timedelta(minutes=6, seconds=1), sid="s-post", cid="c-post", br="9999", bl="9999", mtp="9999"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "edge-vis", wires)
        # Pending unfenced edge batch must remain invisible to both raw and stitched reads.
        pending = [
            _cmcd_wire(
                base + timedelta(seconds=25),
                sid="s-pending",
                cid="c-pend",
                country="FR",
                asn=5555,
                br="9500",
                bl="9500",
                mtp="15000",
                bs="true",
            )
        ]
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "edge-pend",
            pending,
            pub_states={d: "pending" for d in ("cmcd", "cmcd_summary", "cmcd_dims", "cmcd_session_minute")},
        )

        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=bucket_seconds, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        sqls = [sql for sql, _ in client.calls]
        assert any(CMCD_SUMMARY_TABLE in sql for sql in sqls)
        assert any(CMCD_DIMS_TABLE in sql for sql in sqls)
        assert any(CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:sessions_life_ts" in sql for sql in sqls)
        assert any(CMCD_SESSION_MINUTE_TABLE in sql and "cmcd_rollup:session_breakdowns" in sql for sql in sqls)
        assert not any("/* cmcd:timeseries */" in sql or "/* cmcd:sessions_and_breakdowns */" in sql for sql in sqls)

        CmcdAggregatesResponse.model_validate(roll_res)
        for key in (
            "sessions_ts",
            "bitrate_ts",
            "startup_ts",
            "session_duration_dist",
            "top_content",
            "rebuffer_by_asn",
            "object_type_dist",
            "streaming_format_dist",
            "bitrate_ladder",
            "stream_type_dist",
        ):
            assert roll_res[key] == raw_res[key], f"{key}"
        for key in (
            "active_sessions",
            "rebuffer_rate",
            "avg_bitrate",
            "avg_buffer_length",
            "peak_viewers",
            "avg_session_duration",
        ):
            assert roll_res["overview"][key] == raw_res["overview"][key], f"overview.{key}"
        _assert_close_or_eq(roll_res["overview"]["median_throughput"], raw_res["overview"]["median_throughput"])
        assert len(roll_res["rebuffer_by_country"]) == len(raw_res["rebuffer_by_country"])
        for got, exp in zip(roll_res["rebuffer_by_country"], raw_res["rebuffer_by_country"], strict=True):
            assert got["country"] == exp["country"]
            assert got["rebuffer_rate"] == exp["rebuffer_rate"]
            assert got["session_count"] == exp["session_count"]
            _assert_close_or_eq(got["median_throughput"], exp["median_throughput"])
        assert all(r["content_id"] != "c-pend" for r in roll_res["top_content"])

        # Overview-only request on unaligned window stitches median_throughput without raw fallback.
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        ov_only = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), {"overview"}, False)
        ov_sqls = [sql for sql, _ in client.calls]
        assert not any("/* cmcd:timeseries */" in sql or "/* cmcd:probe */" in sql for sql in ov_sqls)
        assert ov_only["overview"] == roll_res["overview"]


def test_unaligned_edge_with_interior_gap_keeps_raw_non_additive_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 28, 14, 0, tzinfo=UTC)
    start = base + timedelta(seconds=15)
    end = base + timedelta(minutes=4, seconds=30)
    covered = [
        _cmcd_wire(base + timedelta(seconds=20), sid="s1", cid="c1", br="2000", bl="2000", mtp="5000", bs="false"),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=10), sid="s1", cid="c1", br="3000", bl="2000", mtp="5000", bs="false"
        ),
        _cmcd_wire(
            base + timedelta(minutes=3, seconds=10), sid="s2", cid="c2", br="4000", bl="3000", mtp="7000", bs="true"
        ),
        _cmcd_wire(
            base + timedelta(minutes=4, seconds=10), sid="s2", cid="c2", br="5000", bl="3000", mtp="7000", bs="false"
        ),
    ]
    gap = [
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=10), sid="s3", cid="c3", br="6000", bl="4000", mtp="9000", bs="false"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "ig-cov", covered)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "ig-gap", gap, emit_domains=("cmcd",), emit_request_agg=True)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert any("/* cmcd:timeseries */" in sql or "/* cmcd:sessions_and_breakdowns */" in sql for sql in sqls)
        assert roll_res["overview"]["active_sessions"] == raw_res["overview"]["active_sessions"] == 3
        assert roll_res["top_content"] == raw_res["top_content"]


def test_unaligned_edge_with_missing_sid_and_cid_defers_top_content(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base = datetime(2026, 12, 28, 15, 0, tzinfo=UTC)
    start = base + timedelta(seconds=15)
    end = base + timedelta(minutes=2, seconds=30)
    wires = [
        _cmcd_wire(base + timedelta(seconds=20), sid="", cid="c1", br="2000", bl="1000", mtp="5000", bs="false"),
        _cmcd_wire(
            base + timedelta(minutes=1, seconds=10), sid="s1", cid="c1", br="4000", bl="3000", mtp="5000", bs="false"
        ),
        _cmcd_wire(
            base + timedelta(minutes=2, seconds=10), sid="s2", cid="c2", br="6000", bl="5000", mtp="5000", bs="false"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "ms-edge", wires)
        client = _ChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        hs_cmcd._memo.cache.clear()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        assert roll_res["top_content"] == raw_res["top_content"]
        assert roll_res["overview"]["active_sessions"] is None
        assert any("/* cmcd:top_content_raw */" in sql for sql, _ in client.calls)
