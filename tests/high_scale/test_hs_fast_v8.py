"""Parity, chDB RowBinary/DDL, retrans-bit, and v6/v7 compatibility tests for ``hs_fast`` ABI v8."""

from __future__ import annotations

import ctypes
import hashlib
import json
import logging
import math
import struct
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
import zstandard as zstd

from backend.core.clickhouse.constants import (
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
    VALUE_SUMMARY_TABLE,
    cmcd_rollup_read_enabled,
    cmcd_rollup_write_enabled,
    value_rollup_read_enabled,
    value_rollup_write_enabled,
)
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import _native
from backend.high_scale._native import (
    FINALIZE_FLAG_EMIT_CMCD_ROLLUP,
    FINALIZE_FLAG_EMIT_DERIVED_RB,
    FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_EMIT_VALUE_ROLLUP,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive.clickhouse_batch import (
    _NETWORK_DIMENSION_R45_COLUMNS,
    HighScaleBatch,
    _ensure_network_dimension_columns,
    prepare_schema_sql,
    publication_batch_uuid,
)
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS, _bucket_start

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_V8_DERIVED_DOMAINS = (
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
    "cmcd",
)
_LEGACY_NETWORK_COLS = (
    "dimension",
    "value",
    "c_speed",
    "requests",
    "errors",
    "tcp_rtt_count",
    "tcp_rtt_sum",
    "tcp_rtt_p50_us",
    "tcp_rtt_p95_us",
    "tcp_rtt_p99_us",
    "ploss_sum",
    "ploss_count",
    "ttfb_p50_us",
    "ttfb_p95_us",
)


@contextmanager
def _isolated_chdb() -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r45_v8_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            yield db, db_name
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _query_json(db: Any, sql: str) -> list[dict[str, Any]]:
    return json.loads(str(db.query(sql, "JSON")))["data"]


def _statements(filename: str) -> list[str]:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def _derived_uuids(service_id: str, manifest_id: str, epoch: str = "1") -> dict[str, str]:
    return {
        dom: publication_batch_uuid(service_id, dom, epoch, build_batch_id_from_manifest_id(f"{manifest_id}:{dom}"))
        for dom in _V8_DERIVED_DOMAINS
    }


def _read_varuint(buf: bytes, pos: int) -> tuple[int, int]:
    val = shift = 0
    while True:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if b < 0x80:
            return val, pos
        shift += 7


def _read_str(buf: bytes, pos: int) -> tuple[str, int]:
    n, pos = _read_varuint(buf, pos)
    return buf[pos : pos + n].decode("utf-8"), pos + n


def _blake2b_64_be(text: str) -> int:
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big")


def _log_hist_slot(val: float) -> int:
    if val <= 0.0:
        return 0
    raw_slot = math.floor((math.log(val / 100.0) / math.log(600_000.0)) * 672.0)
    return max(1, min(2047, raw_slot + 256))


def _ch_insert_rowbinary(db: Any, table: str, columns: list[str], raw_rb: bytes, tmp_path: Path) -> None:
    rb_file = tmp_path / f"{table}_{uuid4().hex[:8]}.rb"
    rb_file.write_bytes(raw_rb)
    col_list = ", ".join(columns)
    db.query(f"INSERT INTO {table} ({col_list}) FROM INFILE '{rb_file}' FORMAT RowBinary")


def _py_encode_domain(service_id: str, domain: str, rows: list[dict[str, Any]], batch_uuid: str) -> tuple[bytes, str]:
    table, metric_cols = _ORIGIN_COLUMNS[domain]
    columns = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
    mapped = [
        (service_id, _bucket_start(r["bucket_start"]), *(r[c] for c in metric_cols), batch_uuid, "visible")
        for r in rows
    ]
    batch = HighScaleBatch(f"b-{domain}", service_id, domain, "1", tuple(rows))
    return encode_rowbinary(table, columns, mapped), batch.digest


def test_default_r45_rollup_flags_are_false(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HIGH_SCALE_VALUE_ROLLUP_WRITE",
        "HIGH_SCALE_VALUE_ROLLUP_READ",
        "HIGH_SCALE_CMCD_ROLLUP_WRITE",
        "HIGH_SCALE_CMCD_ROLLUP_READ",
    ):
        monkeypatch.delenv(name, raising=False)
    assert not value_rollup_write_enabled()
    assert not value_rollup_read_enabled()
    assert not cmcd_rollup_write_enabled()
    assert not cmcd_rollup_read_enabled()


def test_r45_ddls_and_network_alter_execute_cleanly_in_chdb() -> None:
    with _isolated_chdb() as (db, db_name):
        for filename in ("network_schema.sql", "value_schema.sql", "cmcd_rollup_schema.sql"):
            for stmt in _statements(filename):
                db.query(stmt)

        tables = {
            r["name"]: r
            for r in _query_json(db, f"SELECT name, create_table_query FROM system.tables WHERE database = '{db_name}'")
        }
        for tbl in (
            "network_minute_dimensions",
            VALUE_SUMMARY_TABLE,
            CMCD_SUMMARY_TABLE,
            CMCD_DIMS_TABLE,
            CMCD_SESSION_MINUTE_TABLE,
        ):
            assert tbl in tables
            assert "ttl_only_drop_parts = 1" in tables[tbl]["create_table_query"], tbl

        assert (
            "ORDER BY (service_id, bucket_start, semantic_version, batch_id, publication_state)"
            in tables[VALUE_SUMMARY_TABLE]["create_table_query"]
        )

        # Verify SummingMergeTree and AggregatingMergeTree merge Map(UInt16, UInt64) + SimpleAggregateFunction columns.
        bid = "00000000-0000-4000-8000-000000000001"
        db.query(
            f"INSERT INTO {VALUE_SUMMARY_TABLE} (service_id, bucket_start, semantic_version, batch_id, publication_state, requests, elapsed_hist) VALUES "
            f"('s1', '2026-12-25 10:00:00', 1, '{bid}', 'visible', 2, {{9: 1, 256: 2}}), "
            f"('s1', '2026-12-25 10:00:00', 1, '{bid}', 'visible', 3, {{9: 4, 10: 1}})"
        )
        db.query(f"OPTIMIZE TABLE {VALUE_SUMMARY_TABLE} FINAL")
        val_rows = _query_json(db, f"SELECT requests, elapsed_hist FROM {VALUE_SUMMARY_TABLE}")
        assert len(val_rows) == 1
        assert int(val_rows[0]["requests"]) == 5
        assert {str(k): int(v) for k, v in val_rows[0]["elapsed_hist"].items()} == {"9": 5, "10": 1, "256": 2}

        db.query(
            f"INSERT INTO {CMCD_SUMMARY_TABLE} (service_id, bucket_start, ot, semantic_version, batch_id, publication_state, events, presence_bits, bl_hist, mtp_hist) VALUES "
            f"('s1', '2026-12-25 10:00:00', 'v', 1, '{bid}', 'visible', 1, 3, {{10: 1}}, {{256: 2}}), "
            f"('s1', '2026-12-25 10:00:00', 'v', 1, '{bid}', 'visible', 2, 5, {{10: 2, 20: 1}}, {{256: 1}})"
        )
        db.query(f"OPTIMIZE TABLE {CMCD_SUMMARY_TABLE} FINAL")
        cs_rows = _query_json(db, f"SELECT events, presence_bits, bl_hist, mtp_hist FROM {CMCD_SUMMARY_TABLE}")
        assert len(cs_rows) == 1
        assert int(cs_rows[0]["events"]) == 3
        assert int(cs_rows[0]["presence_bits"]) == 7
        assert {str(k): int(v) for k, v in cs_rows[0]["bl_hist"].items()} == {"10": 3, "20": 1}
        assert {str(k): int(v) for k, v in cs_rows[0]["mtp_hist"].items()} == {"256": 3}

        db.query(
            f"INSERT INTO {CMCD_SESSION_MINUTE_TABLE} "
            "(service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state, first_ts_ms, last_ts_ms, events, ladder_mask, mtp_hist_v) VALUES "
            f"('s1', '2026-12-25 10:00:00', 42, 'c1', 'US', 13335, 'h', 'v', 1, '{bid}', 'visible', 1000, 3000, 1, 1, {{256: 1}}), "
            f"('s1', '2026-12-25 10:00:00', 42, 'c1', 'US', 13335, 'h', 'v', 1, '{bid}', 'visible', 500, 9000, 2, 4, {{256: 2, 372: 1}})"
        )
        db.query(f"OPTIMIZE TABLE {CMCD_SESSION_MINUTE_TABLE} FINAL")
        sm_rows = _query_json(
            db, f"SELECT first_ts_ms, last_ts_ms, events, ladder_mask, mtp_hist_v FROM {CMCD_SESSION_MINUTE_TABLE}"
        )
        assert len(sm_rows) == 1
        assert int(sm_rows[0]["first_ts_ms"]) == 500
        assert int(sm_rows[0]["last_ts_ms"]) == 9000
        assert int(sm_rows[0]["events"]) == 3
        assert int(sm_rows[0]["ladder_mask"]) == 5
        assert {str(k): int(v) for k, v in sm_rows[0]["mtp_hist_v"].items()} == {"256": 3, "372": 1}

        # Self-healing ALTER from pre-R45 18-col network_minute_dimensions.
        db.query("DROP TABLE network_minute_dimensions")
        db.query(
            """
            CREATE TABLE network_minute_dimensions (
                service_id LowCardinality(String),
                bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
                dimension LowCardinality(String),
                value String CODEC(ZSTD(1)),
                c_speed LowCardinality(String),
                requests UInt64,
                errors UInt64,
                tcp_rtt_count UInt64,
                tcp_rtt_sum Nullable(Float64),
                tcp_rtt_p50_us Nullable(Float64),
                tcp_rtt_p95_us Nullable(Float64),
                tcp_rtt_p99_us Nullable(Float64),
                ploss_sum Nullable(Float64),
                ploss_count UInt64,
                ttfb_p50_us Nullable(Float64),
                ttfb_p95_us Nullable(Float64),
                batch_id UUID,
                publication_state Enum8('pending' = 1, 'visible' = 2),
                INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMMDD(bucket_start)
            ORDER BY (service_id, bucket_start, dimension, value, c_speed, batch_id)
            TTL bucket_start + INTERVAL 30 DAY
            SETTINGS ttl_only_drop_parts = 1
            """
        )

        class _ChAdapter:
            def execute(self, sql: str) -> list[dict[str, Any]]:
                res = str(db.query(sql, "JSON")).strip()
                return json.loads(res)["data"] if res else []

        log = logging.getLogger("test_r45")
        _ensure_network_dimension_columns(_ChAdapter(), log)  # type: ignore[arg-type]
        _ensure_network_dimension_columns(_ChAdapter(), log)  # type: ignore[arg-type]
        cols = [
            r["name"]
            for r in _query_json(
                db,
                f"SELECT name FROM system.columns WHERE database = '{db_name}' AND table = 'network_minute_dimensions'",
            )
        ]
        assert len(cols) == 18 + len(_NETWORK_DIMENSION_R45_COLUMNS) == 43
        assert cols[-1] == "semantic_version"


def test_v8_network_retrans_bit_value_and_cmcd_rollups_parity_and_chdb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    if not native_available():
        pytest.skip("libhs_fast not built")
    assert native_abi_version() >= 8

    base = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    wires: list[dict[str, Any]] = [
        # 0: TCP with verified positive retrans, shield hit, WAF blocked, HTTP/3, TLS, IPv6, bot, CMCD video session s1.
        {
            "timestamp": base.isoformat(),
            "url": "/video/seg1.ts",
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "metro": 807,
            "lat": 37.3382,
            "lon": -121.8863,
            "pop": "SJC",
            "asn": 13335,
            "c_speed": "B",
            "status": 200,
            "cache": "HIT",
            "edge": False,
            "is_shield": True,
            "resp_bytes": 1000,
            "elapsed": 12000.0,
            "ttfb": 0.02,
            "ottfb": 2000.0,
            "tcp_rtt": 25000.0,
            "rtt_min": 20000.0,
            "rtt_var": 3000.0,
            "ploss": 0.01,
            "delivery_rate": 500000.0,
            "transport": "tcp",
            "retrans": 2,
            "proto": "3",
            "is_ssl": True,
            "tls_version": "tls1.3",
            "is_ipv6": True,
            "waf": True,
            "waf_resp": 406,
            "waf_sig": "bot-analysis, SQLI, VERIFIED-BOT.googlebot",
            "_bot_name": "Googlebot",
            "ua": "Googlebot/2.1",
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "5000",
                "br": "1500",
                "mtp": "4000",
                "tb": "3000",
                "bs": "true",
                "su": "1",
            },
        },
        # 1: TCP with unverified float retrans (1.5 -> retrans_bit MUST stay cleared!), MISS, WAF logged, HTTP/2.
        {
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "url": "/api/items",
            "country": "US",
            "region": "NY",
            "city": "New York",
            "pop": "JFK",
            "asn": 13335,
            "c_speed": "M",
            "status": 503,
            "cache": "MISS",
            "edge": True,
            "resp_bytes": 500,
            "elapsed": 80000.0,
            "ttfb": 0.08,
            "tcp_rtt": 40000.0,
            "rtt_min": 30000.0,
            "rtt_var": 5000.0,
            "ploss": 0.02,
            "delivery_rate": 250000.0,
            "transport": "tcp",
            "retrans": 1.5,
            "proto": "2.0",
            "is_ssl": False,
            "is_ipv6": False,
            "waf": "1",
            "waf_resp": 200,
            "waf_sig": "XSS",
            "ngwaf_bot": "ScraperBot",
            "_ngwaf_bot_name": "ScraperBot",
            "cmcd": {
                "sid": "s1",
                "cid": "vid1",
                "ot": "v",
                "sf": "h",
                "st": "v",
                "bl": "2000",
                "br": "6000",
                "mtp": "8000",
                "tb": "12000",
                "bs": "false",
                "su": "0",
            },
        },
        # 2: QUIC (neither tcp nor non_tq!), PASS, WAF passed (info-only sig), HTTP/1.1, CMCD without sid.
        {
            "timestamp": (base + timedelta(seconds=20)).isoformat(),
            "url": "/page",
            "country": "GB",
            "pop": "LHR",
            "asn": 20940,
            "status": 200,
            "cache": "PASS",
            "edge": True,
            "bytes": 300,
            "elapsed": 500.0,
            "ttfb": 0.01,
            "transport": "quic",
            "proto": "1.1",
            "waf": "true",
            "waf_resp": 200,
            "waf_sig": "bot-analysis, site.ok_rule",
            "cmcd": {"br": "800", "mtp": "1000"},
        },
        # 3: Unknown transport (increments non_tq_count!), zero elapsed (bin 0), HIT-SYNTH, CMCD empty ot with br.
        {
            "timestamp": (base + timedelta(seconds=30)).isoformat(),
            "url": "/assets/app.js",
            "country": "DE",
            "pop": "FRA",
            "status": 200,
            "cache": "HIT-SYNTH",
            "elapsed": 0.0,
            "proto": "1.0",
            "cmcd": {"sid": "s2", "br": "12000"},
        },
    ]
    raw = "\n".join(json.dumps(w) for w in wires).encode("utf-8")
    service_id = "svc-v8"
    uuids = _derived_uuids(service_id, "m-v8")
    req_uuid = "00000000-0000-4000-8000-000000000001"
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")

    with prepare_request_batch([("raw/v8.log", "v1", raw)], service_id=service_id, transform_version="t1") as prep:
        assert prep is not None
        fin_v8 = finalize_request_batch(
            prep,
            (0,),
            req_uuid,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=uuids,
            omit_projections_json=True,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
        )
        fin_v8_json = finalize_request_batch(
            prep,
            (0,),
            req_uuid,
            emit_projections=True,
            emit_assets_rollup=True,
            derived_batch_uuids=uuids,
            omit_projections_json=False,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
        )
        assert fin_v8 is not None and fin_v8_json is not None
        assert set(fin_v8.derived_rb) == set(_V8_DERIVED_DOMAINS)

        dctx = zstd.ZstdDecompressor()
        net_rows = fin_v8_json.projections.network.dimension_rows  # type: ignore[union-attr]
        by_key = {(r["dimension"], r["value"], r["c_speed"]): r for r in net_rows}

        # Verify summary row and retrans_unverified_count inspecting row.mask directly (NOT cleared `captured`).
        summary = by_key[("summary", "", "")]
        assert summary["semantic_version"] == 2
        assert summary["requests"] == 4
        assert summary["errors"] == 1
        assert summary["bytes"] == 1500
        assert summary["cache_hits"] == 1
        assert summary["cache_cacheable"] == 2
        assert summary["tcp_count"] == 2
        assert summary["non_tq_count"] == 1
        # Row 1's raw float `1.5` truncates to `1` during normalization (so pos=2), while
        # `retrans_bit` stays cleared in `row.mask` (so unverified=1).
        assert summary["retrans_pos_count"] == 2
        assert summary["retrans_unverified_count"] == 1
        assert summary["delivery_rate_count"] == 2
        assert summary["delivery_rate_sum"] == pytest.approx(750000.0)
        assert summary["ttfb_count"] == 3

        assert ("proto", "HTTP/3", "") in by_key
        assert ("proto", "HTTP/2", "") in by_key
        assert ("proto", "HTTP/1.1", "") in by_key
        assert ("proto", "HTTP/1.0", "") in by_key
        geo_sj = by_key[("geo", "US\tSan Jose\tCA\t807", "")]
        assert geo_sj["lat"] == pytest.approx(37.3382)
        assert geo_sj["lon"] == pytest.approx(-121.8863)
        asn_b = next(r for r in net_rows if r["dimension"] == "asn" and r["value"] == "13335" and r["cache_hits"] == 1)
        assert asn_b["rtt_min_sk_w"] == [1]
        assert asn_b["rtt_cong_sk_w"] == [1]
        assert asn_b["rtt_var_sk_w"] == [1]
        assert asn_b["throughput_sk_w"] == [1]

        # Byte-exact RowBinary + digest parity for expanded network_minute_dimensions.
        net_got = fin_v8.derived_rb["network_dimensions"]
        net_py_rb, net_py_digest = _py_encode_domain(
            service_id, "network_dimensions", list(net_rows), uuids["network_dimensions"]
        )
        assert dctx.decompress(net_got.rb_zstd, max_output_size=net_got.uncomp_bytes) == net_py_rb
        assert net_got.digest == net_py_digest

        # Expected value_minute_summary row verifying exact parity incl. elapsed_hist key ordering.
        bkt_iso = base.isoformat()
        expected_val_row: dict[str, Any] = {
            "bucket_start": bkt_iso,
            "semantic_version": 1,
            "requests": 4,
            "hit_cnt": 1,
            "miss_cnt": 1,
            "pass_cnt": 1,
            "synth_cnt": 1,
            "origin_cnt": 2,
            "shield_hit": 1,
            "shield_cacheable": 1,
            "bandwidth_saved": 1000,
            "total_bytes": 1800,
            "sum_hit_elapsed": 12000.0,
            "cnt_hit_elapsed": 1,
            "sum_miss_elapsed": 80000.0,
            "cnt_miss_elapsed": 1,
            "elapsed_hist": {0: 1, _log_hist_slot(500.0): 1, _log_hist_slot(12000.0): 1, _log_hist_slot(80000.0): 1},
            "waf_sample_cnt": 3,
            "waf_inspected": 3,
            "waf_blocked": 1,
            "waf_logged": 1,
            "waf_passed": 1,
            "waf_sig_cnt": 3,
            "proto_sample_cnt": 4,
            "http3_cnt": 1,
            "h2_cnt": 1,
            "h11_cnt": 1,
            "tls_sample_cnt": 2,
            "tls_cnt": 1,
            "ipv6_sample_cnt": 2,
            "ipv6_cnt": 1,
            "bot_requests": 1,
            "verified_bots": 1,
            "ua_cnt": 1,
        }
        val_got = fin_v8.derived_rb["value_summary"]
        val_py_rb, val_py_digest = _py_encode_domain(
            service_id, "value_summary", [expected_val_row], uuids["value_summary"]
        )
        val_rs_rb = dctx.decompress(val_got.rb_zstd, max_output_size=val_got.uncomp_bytes)
        assert val_rs_rb == val_py_rb
        assert val_got.digest == val_py_digest

        # Expected cmcd_minute_summary, cmcd_minute_dims, cmcd_session_minute rows.
        expected_cs = [
            {
                "bucket_start": bkt_iso,
                "ot": "",
                "semantic_version": 1,
                "events": 2,
                "presence_bits": (1 << 1) | (1 << 3) | (1 << 10) | (1 << 11) | (1 << 12),
                "bs_true_cnt": 0,
                "su_true_cnt": 0,
                "br_sum": 12800.0,
                "br_cnt": 2,
                "bl_sum": 0.0,
                "bl_cnt": 0,
                "util_sum": 0.0,
                "util_cnt": 0,
                "bl_hist": {},
                "mtp_hist": {_log_hist_slot(1000.0): 1},
            },
            {
                "bucket_start": bkt_iso,
                "ot": "v",
                "semantic_version": 1,
                "events": 2,
                "presence_bits": sum(1 << b for b in range(12)),
                "bs_true_cnt": 1,
                "su_true_cnt": 1,
                "br_sum": 7500.0,
                "br_cnt": 2,
                "bl_sum": 7000.0,
                "bl_cnt": 2,
                "util_sum": 1.0,
                "util_cnt": 2,
                "bl_hist": {_log_hist_slot(2000.0): 1, _log_hist_slot(5000.0): 1},
                "mtp_hist": {_log_hist_slot(4000.0): 1, _log_hist_slot(8000.0): 1},
            },
        ]
        cs_got = fin_v8.derived_rb["cmcd_summary"]
        cs_py_rb, cs_py_digest = _py_encode_domain(service_id, "cmcd_summary", expected_cs, uuids["cmcd_summary"])
        cs_rs_rb = dctx.decompress(cs_got.rb_zstd, max_output_size=cs_got.uncomp_bytes)
        assert cs_rs_rb == cs_py_rb
        assert cs_got.digest == cs_py_digest

        expected_cd = [
            {
                "bucket_start": bkt_iso,
                "dimension": "ladder",
                "value": "2",
                "semantic_version": 1,
                "request_count": 1,
                "bs_true_cnt": 1,
                "br_sum": 1500.0,
                "br_cnt": 1,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "ladder",
                "value": "4",
                "semantic_version": 1,
                "request_count": 1,
                "bs_true_cnt": 0,
                "br_sum": 6000.0,
                "br_cnt": 1,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "ladder",
                "value": "all:1",
                "semantic_version": 1,
                "request_count": 1,
                "bs_true_cnt": 0,
                "br_sum": 800.0,
                "br_cnt": 1,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "ladder",
                "value": "all:5",
                "semantic_version": 1,
                "request_count": 1,
                "bs_true_cnt": 0,
                "br_sum": 12000.0,
                "br_cnt": 1,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "ot",
                "value": "v",
                "semantic_version": 1,
                "request_count": 2,
                "bs_true_cnt": 0,
                "br_sum": 0.0,
                "br_cnt": 0,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "sf",
                "value": "h",
                "semantic_version": 1,
                "request_count": 2,
                "bs_true_cnt": 0,
                "br_sum": 0.0,
                "br_cnt": 0,
            },
            {
                "bucket_start": bkt_iso,
                "dimension": "st",
                "value": "v",
                "semantic_version": 1,
                "request_count": 2,
                "bs_true_cnt": 0,
                "br_sum": 0.0,
                "br_cnt": 0,
            },
        ]
        cd_got = fin_v8.derived_rb["cmcd_dims"]
        cd_py_rb, cd_py_digest = _py_encode_domain(service_id, "cmcd_dims", expected_cd, uuids["cmcd_dims"])
        cd_rs_rb = dctx.decompress(cd_got.rb_zstd, max_output_size=cd_got.uncomp_bytes)
        assert cd_rs_rb == cd_py_rb
        assert cd_got.digest == cd_py_digest

        base_ms = int(base.timestamp() * 1000)
        expected_sm = sorted(
            [
                {
                    "bucket_start": bkt_iso,
                    "sid_h": _blake2b_64_be("s1"),
                    "cid": "vid1",
                    "country": "US",
                    "asn": 13335,
                    "sf": "h",
                    "st": "v",
                    "semantic_version": 1,
                    "first_ts_ms": base_ms,
                    "last_ts_ms": base_ms + 10_000,
                    "events": 2,
                    "bs_true_cnt": 1,
                    "ladder_mask": (1 << 1) | (1 << 3),
                    "br_sum_v": 7500.0,
                    "br_cnt_v": 2,
                    "br_sum_all": 7500.0,
                    "br_cnt_all": 2,
                    "bl_sum_v": 7000.0,
                    "bl_cnt_v": 2,
                    "bl_sum_all": 7000.0,
                    "bl_cnt_all": 2,
                    "mtp_hist_v": {_log_hist_slot(4000.0): 1, _log_hist_slot(8000.0): 1},
                    "mtp_hist_all": {_log_hist_slot(4000.0): 1, _log_hist_slot(8000.0): 1},
                },
                {
                    "bucket_start": bkt_iso,
                    "sid_h": _blake2b_64_be("s2"),
                    "cid": "",
                    "country": "DE",
                    "asn": 0,
                    "sf": "",
                    "st": "",
                    "semantic_version": 1,
                    "first_ts_ms": base_ms + 30_000,
                    "last_ts_ms": base_ms + 30_000,
                    "events": 1,
                    "bs_true_cnt": 0,
                    "ladder_mask": 1 << 9,
                    "br_sum_v": 0.0,
                    "br_cnt_v": 0,
                    "br_sum_all": 12000.0,
                    "br_cnt_all": 1,
                    "bl_sum_v": 0.0,
                    "bl_cnt_v": 0,
                    "bl_sum_all": 0.0,
                    "bl_cnt_all": 0,
                    "mtp_hist_v": {},
                    "mtp_hist_all": {},
                },
            ],
            key=lambda r: r["sid_h"],
        )
        sm_got = fin_v8.derived_rb["cmcd_session_minute"]
        sm_py_rb, sm_py_digest = _py_encode_domain(
            service_id, "cmcd_session_minute", expected_sm, uuids["cmcd_session_minute"]
        )
        sm_rs_rb = dctx.decompress(sm_got.rb_zstd, max_output_size=sm_got.uncomp_bytes)
        assert sm_rs_rb == sm_py_rb
        assert sm_got.digest == sm_py_digest

        # Ingest all 5 Rust-produced RowBinary blobs directly into real chDB!
        with _isolated_chdb() as (db, _db_name):
            for filename in ("network_schema.sql", "value_schema.sql", "cmcd_rollup_schema.sql"):
                for stmt in _statements(filename):
                    db.query(stmt)
            for domain, got, raw_rb in (
                ("network_dimensions", net_got, dctx.decompress(net_got.rb_zstd, max_output_size=net_got.uncomp_bytes)),
                ("value_summary", val_got, val_rs_rb),
                ("cmcd_summary", cs_got, cs_rs_rb),
                ("cmcd_dims", cd_got, cd_rs_rb),
                ("cmcd_session_minute", sm_got, sm_rs_rb),
            ):
                table, metric_cols = _ORIGIN_COLUMNS[domain]
                cols = ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"]
                _ch_insert_rowbinary(db, table, cols, raw_rb, tmp_path)
                cnt = int(_query_json(db, f"SELECT count() AS n FROM {table}")[0]["n"])
                assert cnt == got.row_count, table


def test_v7_c_entrypoint_stays_legacy_18_cols_and_v6_v7_python_compat(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    if native_available():
        base = datetime(2026, 12, 25, 11, 0, 0, tzinfo=UTC)
        raw = json.dumps(
            {"timestamp": base.isoformat(), "country": "US", "tcp_rtt": 1000.0, "transport": "tcp"}
        ).encode("utf-8")
        uuids = _derived_uuids("svc-c", "m-c")
        with prepare_request_batch([("raw/c.log", "v1", raw)], service_id="svc-c", transform_version="t1") as prep:
            assert prep is not None
            indices_arr = (ctypes.c_size_t * 1)(0)
            derived_json = json.dumps(uuids).encode("utf-8")
            out_ptr = ctypes.c_void_p()
            out_len = ctypes.c_size_t()
            # Direct v7 C entrypoint must keep legacy 18-col network_dimensions without summary/proto/geo.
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
                    FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_DERIVED_RB,
                    ctypes.byref(out_ptr),
                    ctypes.byref(out_len),
                )
                == 0
            )
            env = _native._take_native_bytes(prep._lib, out_ptr, out_len)
            (meta_len,) = struct.unpack_from("<I", env, 0)
            meta = json.loads(env[4 : 4 + meta_len])
            net_rows = meta["projections"]["network"]["dimension_rows"]
            assert [r["dimension"] for r in net_rows] == ["country"]
            assert "semantic_version" not in net_rows[0]
            assert "bytes" not in net_rows[0]
            assert set(net_rows[0].keys()) == {"bucket_start", *_LEGACY_NETWORK_COLS}

            # v8 must reject flags 5/6 without emit_derived_rb.
            for bad_flag in (FINALIZE_FLAG_EMIT_VALUE_ROLLUP, FINALIZE_FLAG_EMIT_CMCD_ROLLUP):
                assert (
                    prep._lib.hs_fast_finalize_request_batch_v8(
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
                        FINALIZE_FLAG_EMIT_PROJECTIONS | bad_flag,
                        ctypes.byref(out_ptr),
                        ctypes.byref(out_len),
                    )
                    == 1
                )

            with pytest.raises(ValueError, match="derived_batch_uuids"):
                finalize_request_batch(
                    prep,
                    (0,),
                    "00000000-0000-4000-8000-000000000001",
                    emit_projections=True,
                    emit_value_rollup=True,
                )

    # Mocked ABI v7 library returns None when v8 rollup flags are requested.
    fake_v7 = MagicMock(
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
            "hs_fast_finalize_request_batch_v7",
        ]
    )
    fake_v7.hs_fast_version.return_value = 7
    fake_so = tmp_path / "libhs_fast_v7.so"
    fake_so.write_bytes(b"")

    def _create(_cfg: bytes, _len: int, out_handle: object) -> int:
        ctypes.cast(out_handle, ctypes.POINTER(ctypes.c_void_p))[0] = ctypes.c_void_p(0x1234)
        return 0

    fake_v7.hs_fast_handle_create.side_effect = _create
    monkeypatch.delenv("FLA_DISABLE_NATIVE_INGEST", raising=False)
    monkeypatch.setenv("FLA_HS_FAST_LIB", str(fake_so))
    monkeypatch.setattr(_native, "_LIB", None)
    monkeypatch.setattr(_native, "_HANDLE", None)
    monkeypatch.setattr(_native, "_LIB_CHECKED", False)
    monkeypatch.setattr(_native.ctypes, "CDLL", lambda _path: fake_v7)
    assert _native.native_abi_version() == 7
    prep_v7 = _native.PreparedRequestBatch(
        lib=fake_v7,
        handle=ctypes.c_void_p(0x1234),
        ptr=ctypes.c_void_p(0x5678),
        sources=(),
        waf_req_ids=(),
        deferred_from_index=None,
        abi_version=7,
    )
    assert (
        finalize_request_batch(
            prep_v7,
            (0,),
            "00000000-0000-4000-8000-000000000001",
            emit_projections=True,
            derived_batch_uuids={"value_summary": "00000000-0000-4000-8000-000000000002"},
            emit_value_rollup=True,
        )
        is None
    )
    prep_v7._ptr = None
    prep_v6 = _native.PreparedRequestBatch(
        lib=fake_v7,
        handle=ctypes.c_void_p(0x1234),
        ptr=ctypes.c_void_p(0x5678),
        sources=(),
        waf_req_ids=(),
        deferred_from_index=None,
        abi_version=6,
    )
    assert (
        finalize_request_batch(
            prep_v6,
            (0,),
            "00000000-0000-4000-8000-000000000001",
            emit_projections=True,
            derived_batch_uuids={"cmcd_summary": "00000000-0000-4000-8000-000000000002"},
            emit_cmcd_rollup=True,
        )
        is None
    )
    prep_v6._ptr = None


def test_python_network_v2_matches_rust_v8_spec_and_chdb(tmp_path: Path) -> None:
    from backend.high_scale._common import sketch
    from backend.high_scale.archive.manifests import ArchiveSourceObject
    from backend.high_scale.network import build_network_projection_rows
    from backend.high_scale.query import decode_source_object
    from backend.high_scale.request_projections import build_request_projections

    base = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    wires: list[dict[str, Any]] = [
        # 0: TCP verified retrans, HIT, proto=3, geo with lat/lon and int metro.
        {
            "timestamp": base.isoformat(),
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "metro": 807,
            "lat": 37.3382,
            "lon": -121.8863,
            "pop": "SJC",
            "asn": 13335,
            "c_speed": "B",
            "status": 200,
            "cache": "HIT",
            "resp_bytes": 1000,
            "elapsed": 12000.0,
            "ttfb": 0.02,
            "tcp_rtt": 25000.0,
            "rtt_min": 20000.0,
            "rtt_var": 3000.0,
            "ploss": 0.01,
            "delivery_rate": 500000.0,
            "transport": "tcp",
            "retrans": 2,
            "proto": "3",
        },
        # 1: TCP float retrans (1.5 -> truncated to 1 by normalization, unverified via raw_json), MISS, negative rtt_cong.
        {
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "country": "US",
            "region": "NY",
            "city": "New York",
            "metro": " 501 ",
            "pop": "JFK",
            "asn": 13335,
            "c_speed": "M",
            "status": 503,
            "cache": "MISS",
            "resp_bytes": 500,
            "elapsed": 80000.0,
            "ttfb": 0.08,
            "tcp_rtt": 10000.0,
            "rtt_min": 20000.0,
            "rtt_var": 5000.0,
            "ploss": 0.02,
            "delivery_rate": 250000.0,
            "transport": "tcp",
            "retrans": 1.5,
            "proto": "2.0",
        },
        # 2: QUIC (neither tcp nor non_tq), PASS, missing metro -> "".
        {
            "timestamp": (base + timedelta(seconds=20)).isoformat(),
            "country": "GB",
            "city": "London",
            "pop": "LHR",
            "asn": 20940,
            "status": 200,
            "cache": "PASS",
            "resp_bytes": 300,
            "elapsed": 500.0,
            "ttfb": 0.01,
            "tcp_rtt": 5000.0,
            "transport": "quic",
            "proto": "1.1",
        },
        # 3: Unknown transport (non_tq_count), HIT with 0 resp_bytes still contributes 0.0 throughput for asn, proto=1.0.
        {
            "timestamp": (base + timedelta(seconds=30)).isoformat(),
            "country": "DE",
            "pop": "FRA",
            "asn": 64512,
            "status": 200,
            "cache": "HIT",
            "elapsed": 1000.0,
            "proto": "1.0",
        },
        # 4: No country/asn/pop/region, empty proto -> "Other", negative resp_bytes clamped to 0.
        {
            "timestamp": (base + timedelta(seconds=40)).isoformat(),
            "resp_bytes": -50,
            "status": 200,
            "cache": "HIT-SYNTH",
        },
    ]
    raw = "\n".join(json.dumps(w) for w in wires).encode("utf-8")
    src = ArchiveSourceObject("svc-v8-py", "request", "raw/v8-py.log", "sha256:v8py", len(raw), "v1")
    decoded = decode_source_object(src, raw, transform_version="t1", domain="request")
    net_proj = build_network_projection_rows(decoded.events)
    fused_proj = build_request_projections(decoded.events)
    assert fused_proj.network == net_proj

    by_key = {(r["dimension"], r["value"], r["c_speed"]): r for r in net_proj.dimension_rows}
    expected_keys = {"bucket_start", *_ORIGIN_COLUMNS["network_dimensions"][1]}
    assert len(expected_keys) == 40
    for row in net_proj.dimension_rows:
        assert list(row.keys()) == [
            "bucket_start",
            *_ORIGIN_COLUMNS["network_dimensions"][1],
        ]
        assert row["semantic_version"] == 2

    net_proj_w = build_network_projection_rows(decoded.events, emit_weighted=True)
    for row in net_proj_w.dimension_rows:
        assert row["semantic_version"] == 3
        assert len(row) == 62
        assert row["w_requests"] == pytest.approx(float(row["requests"]))

    summary = by_key[("summary", "", "")]
    assert summary["requests"] == 5
    assert summary["errors"] == 1
    assert summary["bytes"] == 1800
    assert summary["cache_hits"] == 2
    assert summary["cache_cacheable"] == 3
    assert summary["tcp_count"] == 2
    assert summary["non_tq_count"] == 2
    assert summary["retrans_pos_count"] == 2
    assert summary["retrans_unverified_count"] == 1
    assert summary["delivery_rate_count"] == 2
    assert summary["delivery_rate_sum"] == pytest.approx(750000.0)
    assert summary["ttfb_count"] == 3
    assert (summary["tcp_rtt_sk_v"], summary["tcp_rtt_sk_w"]) == sketch([25000.0, 10000.0, 5000.0])

    # decode_source_object normalizes " 501 " -> 501; missing metro becomes "".
    assert ("geo", "US\tSan Jose\tCA\t807", "") in by_key
    assert ("geo", "US\tNew York\tNY\t501", "") in by_key
    assert ("geo", "GB\tLondon\t\t", "") in by_key
    assert (
        by_key[("geo", "US\tSan Jose\tCA\t807", "")]["lat"],
        by_key[("geo", "US\tSan Jose\tCA\t807", "")]["lon"],
    ) == (pytest.approx(37.3382), pytest.approx(-121.8863))

    # Proto rows map wire codes identically to Rust clean_network_proto.
    for proto_label in ("HTTP/3", "HTTP/2", "HTTP/1.1", "HTTP/1.0", "Other"):
        assert ("proto", proto_label, "") in by_key
    assert by_key[("proto", "Other", "")]["delivery_rate_sum"] == 0.0
    assert by_key[("proto", "Other", "")]["delivery_rate_count"] == 0

    # ASN rows carry rtt_min/rtt_cong/rtt_var (incl. negative rtt_cong) and zero-byte HIT throughput.
    asn_m = by_key[("asn", "13335", "mobile")]
    assert (asn_m["rtt_cong_sk_v"], asn_m["rtt_cong_sk_w"]) == sketch([-10000.0])
    assert (asn_m["rtt_min_sk_v"], asn_m["rtt_min_sk_w"]) == sketch([20000.0])
    assert (asn_m["rtt_var_sk_v"], asn_m["rtt_var_sk_w"]) == sketch([5000.0])
    assert (asn_m["throughput_sk_v"], asn_m["throughput_sk_w"]) == ([], [])
    asn_b = by_key[("asn", "13335", "broadband")]
    assert (asn_b["throughput_sk_v"], asn_b["throughput_sk_w"]) == sketch([1000.0 * 1_000_000.0 / 12000.0])
    asn_zero_hit = by_key[("asn", "64512", "")]
    assert (asn_zero_hit["throughput_sk_v"], asn_zero_hit["throughput_sk_w"]) == ([0.0], [1])

    # First-non-None lat/lon behavior on geo rows, plus empty-dim batch emitting summary + proto.
    two_geo = build_network_projection_rows(
        (
            {
                "timestamp": base.isoformat(),
                "country": "US",
                "city": "SF",
                "region": "CA",
                "tcp_rtt": 100.0,
                "lat": 37.7,
                "lon": None,
            },
            {
                "timestamp": base.isoformat(),
                "country": "US",
                "city": "SF",
                "region": "CA",
                "tcp_rtt": 100.0,
                "lat": 38.0,
                "lon": -122.4,
            },
        )
    )
    geo_sf = next(r for r in two_geo.dimension_rows if r["dimension"] == "geo")
    assert geo_sf["lat"] == pytest.approx(37.7)
    assert geo_sf["lon"] == pytest.approx(-122.4)

    empty_dims = build_network_projection_rows(({"timestamp": base.isoformat()},))
    assert [(r["dimension"], r["value"]) for r in empty_dims.dimension_rows] == [("proto", "Other"), ("summary", "")]

    # Non-ASCII/edge metro values and non-finite resp_bytes/status handling match Rust.
    edge_proj = build_network_projection_rows(
        (
            {
                "timestamp": base.isoformat(),
                "country": "US",
                "tcp_rtt": 50.0,
                "metro": float("nan"),
                "resp_bytes": 1e39,
                "status": 1e39,
            },
            {
                "timestamp": base.isoformat(),
                "country": "US",
                "tcp_rtt": 50.0,
                "metro": True,
                "resp_bytes": 1 << 70,
            },
            {
                "timestamp": base.isoformat(),
                "country": "US",
                "tcp_rtt": 50.0,
                "metro": " 501 ",
            },
            {
                "timestamp": base.isoformat(),
                "country": "GB",
                "city": "London",
                "tcp_rtt": 50.0,
                "metro": ["bad"],
                "asn": ["bad"],
            },
        )
    )
    edge_by_key = {(r["dimension"], r["value"]): r for r in edge_proj.dimension_rows}
    assert ("geo", "US\t\t\t") in edge_by_key
    assert ("geo", "US\t\t\tTrue") in edge_by_key
    assert ("geo", "US\t\t\t 501 ") in edge_by_key
    assert ("geo", "GB\tLondon\t\t") in edge_by_key
    assert not any(dim == "asn" for dim, _ in edge_by_key)
    assert edge_by_key[("summary", "")]["bytes"] == (1 << 64) - 1
    assert edge_by_key[("summary", "")]["errors"] == 0

    # Round-trip Python RowBinary into chDB if available, and cross-check live Rust ABI v8+ if built.
    net_uuid = "00000000-0000-4000-8000-000000000099"
    py_rb, py_digest = _py_encode_domain("svc-v8-py", "network_dimensions", list(net_proj.dimension_rows), net_uuid)
    with _isolated_chdb() as (db, _db_name):
        for stmt in _statements("network_schema.sql"):
            db.query(stmt)
        _, metric_cols = _ORIGIN_COLUMNS["network_dimensions"]
        _ch_insert_rowbinary(
            db,
            "network_minute_dimensions",
            ["service_id", "bucket_start", *metric_cols, "batch_id", "publication_state"],
            py_rb,
            tmp_path,
        )
        assert int(_query_json(db, "SELECT count() AS n FROM network_minute_dimensions")[0]["n"]) == len(
            net_proj.dimension_rows
        )

    if native_available() and native_abi_version() >= 8:
        with prepare_request_batch(
            [("raw/v8-py.log", "v1", raw)], service_id="svc-v8-py", transform_version="t1"
        ) as prep:
            assert prep is not None
            fin = finalize_request_batch(
                prep,
                (0,),
                "00000000-0000-4000-8000-000000000001",
                emit_projections=True,
                derived_batch_uuids={"network_dimensions": net_uuid},
                omit_projections_json=False,
            )
            assert fin is not None and fin.projections is not None
            assert fin.projections.network == net_proj
            got = fin.derived_rb["network_dimensions"]
            assert got.digest == py_digest
            assert zstd.ZstdDecompressor().decompress(got.rb_zstd, max_output_size=got.uncomp_bytes) == py_rb


def test_retry_archived_publications_reuses_visible_network_dimensions_v2_with_exact_digest(tmp_path: Path) -> None:
    from dataclasses import replace
    from types import SimpleNamespace

    from backend.high_scale.archive import (
        ArchivePublication,
        ArchiveSourceObject,
        BatchManifest,
        ClickHousePublication,
        InMemoryBatchManifestStore,
        InMemoryObjectStore,
        InsertReceipt,
        PublicationStatus,
        write_batch_archive_checkpoint,
    )
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller.batch_coordinator import _build_ingest_publication_id
    from backend.high_scale.ingest_controller.fos_lister import SourceObjectDescriptor
    from backend.high_scale.query import decode_source_object
    from backend.high_scale.request_projections import build_request_projections

    service_id = "svc-v8-retry"
    base = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    wires = [
        {
            "timestamp": base.isoformat(),
            "url": "/video/seg1.ts",
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "metro": 807,
            "lat": 37.3382,
            "lon": -121.8863,
            "pop": "SJC",
            "asn": 13335,
            "c_speed": "B",
            "status": 200,
            "cache": "HIT",
            "resp_bytes": 1000,
            "elapsed": 12000.0,
            "ttfb": 0.02,
            "tcp_rtt": 25000.0,
            "rtt_min": 20000.0,
            "rtt_var": 3000.0,
            "ploss": 0.01,
            "delivery_rate": 500000.0,
            "transport": "tcp",
            "retrans": 2,
            "proto": "3",
        },
        {
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "url": "/api/items",
            "country": "US",
            "region": "NY",
            "city": "New York",
            "pop": "JFK",
            "asn": 13335,
            "c_speed": "M",
            "status": 503,
            "cache": "MISS",
            "resp_bytes": 500,
            "elapsed": 80000.0,
            "ttfb": 0.08,
            "tcp_rtt": 40000.0,
            "rtt_min": 30000.0,
            "rtt_var": 5000.0,
            "ploss": 0.02,
            "delivery_rate": 250000.0,
            "transport": "tcp",
            "retrans": 1.5,
            "proto": "2.0",
        },
    ]
    payload = ("\n".join(json.dumps(w) for w in wires) + "\n").encode("utf-8")
    desc = SourceObjectDescriptor("raw/request/v8-retry.log", "sha256:v8retry", len(payload), "v1")
    src = ArchiveSourceObject(service_id, "request", desc.object_key, desc.checksum, desc.size_bytes, desc.version)
    decoded = decode_source_object(src, payload, transform_version="normalize.v1", domain="request")
    archive_rows = [dict(e, _record_kind="event") for e in decoded.events]
    manifest_id = _build_ingest_publication_id(service_id, "request", [(desc, payload)], "archive.v1", "normalize.v1")

    archive = ArchivePublication(InMemoryObjectStore())
    local_manifest = write_batch_archive_checkpoint(
        tmp_path / "ckpt",
        service_id=service_id,
        domain="request",
        source_batches=[(src, archive_rows)],
        archive_epoch=1,
        schema_version="archive.v1",
        transform_version="normalize.v1",
        coverage_start=base,
        coverage_end=base,
        deletion_grace_seconds=0,
        manifest_id=manifest_id,
    )
    artifact = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
    manifest = replace(
        local_manifest,
        artifact=replace(local_manifest.artifact, uri=f"s3://archive/{local_manifest.manifest_id}.parquet"),
    )
    archive.publish(manifest, artifact, skip_precheck=True)

    manifests = InMemoryBatchManifestStore()
    req_batch_id = build_batch_id_from_manifest_id(manifest_id)
    req_batch = HighScaleBatch(req_batch_id, service_id, "request", "1", decoded.events)
    manifests.put(
        BatchManifest(
            req_batch_id,
            service_id,
            "request",
            "1",
            req_batch.digest,
            len(decoded.events),
            PublicationStatus.VISIBLE,
            len(decoded.events),
        )
    )

    # Independently build the expected ABI v8/v9 network_dimensions v2 rows matching Rust projections.rs.
    bkt_iso = base.isoformat()
    base_zero_net: dict[str, Any] = {
        "bucket_start": bkt_iso,
        "c_speed": "",
        "requests": 1,
        "errors": 0,
        "tcp_rtt_count": 1,
        "tcp_rtt_sum": 0.0,
        "tcp_rtt_p50_us": 0.0,
        "tcp_rtt_p95_us": 0.0,
        "tcp_rtt_p99_us": 0.0,
        "ploss_sum": 0.0,
        "ploss_count": 1,
        "ttfb_p50_us": 0.0,
        "ttfb_p95_us": 0.0,
        "bytes": 0,
        "cache_hits": 0,
        "cache_cacheable": 1,
        "delivery_rate_sum": 0.0,
        "delivery_rate_count": 1,
        "non_tq_count": 0,
        "retrans_pos_count": 1,
        "retrans_unverified_count": 0,
        "tcp_count": 1,
        "lat": None,
        "lon": None,
        "ttfb_count": 1,
        "tcp_rtt_sk_v": [],
        "tcp_rtt_sk_w": [],
        "ttfb_sk_v": [],
        "ttfb_sk_w": [],
        "rtt_min_sk_v": [],
        "rtt_min_sk_w": [],
        "rtt_cong_sk_v": [],
        "rtt_cong_sk_w": [],
        "rtt_var_sk_v": [],
        "rtt_var_sk_w": [],
        "throughput_sk_v": [],
        "throughput_sk_w": [],
        "semantic_version": 2,
    }
    from backend.high_scale._common import sketch

    r0_rtt_sk = sketch([25000.0])
    r0_ttfb_sk = sketch([0.02])
    r0_min_sk = sketch([20000.0])
    r0_cong_sk = sketch([5000.0])
    r0_var_sk = sketch([3000.0])
    r0_tp_sk = sketch([1000.0 * 1_000_000.0 / 12000.0])
    r1_rtt_sk = sketch([40000.0])
    r1_ttfb_sk = sketch([0.08])
    r1_min_sk = sketch([30000.0])
    r1_cong_sk = sketch([10000.0])
    r1_var_sk = sketch([5000.0])
    both_rtt_sk = sketch([25000.0, 40000.0])
    both_ttfb_sk = sketch([0.02, 0.08])
    row_b = {
        **base_zero_net,
        "tcp_rtt_sum": 25000.0,
        "tcp_rtt_p50_us": 25000.0,
        "tcp_rtt_p95_us": 25000.0,
        "tcp_rtt_p99_us": 25000.0,
        "ploss_sum": 0.01,
        "ttfb_p50_us": 0.02,
        "ttfb_p95_us": 0.02,
        "bytes": 1000,
        "cache_hits": 1,
        "delivery_rate_sum": 500000.0,
        "tcp_rtt_sk_v": r0_rtt_sk[0],
        "tcp_rtt_sk_w": r0_rtt_sk[1],
        "ttfb_sk_v": r0_ttfb_sk[0],
        "ttfb_sk_w": r0_ttfb_sk[1],
    }
    row_m = {
        **base_zero_net,
        "errors": 1,
        "tcp_rtt_sum": 40000.0,
        "tcp_rtt_p50_us": 40000.0,
        "tcp_rtt_p95_us": 40000.0,
        "tcp_rtt_p99_us": 40000.0,
        "ploss_sum": 0.02,
        "ttfb_p50_us": 0.08,
        "ttfb_p95_us": 0.08,
        "bytes": 500,
        "delivery_rate_sum": 250000.0,
        "retrans_unverified_count": 1,
        "tcp_rtt_sk_v": r1_rtt_sk[0],
        "tcp_rtt_sk_w": r1_rtt_sk[1],
        "ttfb_sk_v": r1_ttfb_sk[0],
        "ttfb_sk_w": r1_ttfb_sk[1],
    }
    row_both = {
        **base_zero_net,
        "requests": 2,
        "errors": 1,
        "tcp_rtt_count": 2,
        "tcp_rtt_sum": 65000.0,
        "tcp_rtt_p50_us": 32500.0,
        "tcp_rtt_p95_us": 39250.0,
        "tcp_rtt_p99_us": 39850.0,
        "ploss_sum": 0.03,
        "ploss_count": 2,
        "ttfb_p50_us": 0.05,
        "ttfb_p95_us": 0.077,
        "bytes": 1500,
        "cache_hits": 1,
        "cache_cacheable": 2,
        "delivery_rate_sum": 750000.0,
        "delivery_rate_count": 2,
        "retrans_pos_count": 2,
        "retrans_unverified_count": 1,
        "tcp_count": 2,
        "ttfb_count": 2,
        "tcp_rtt_sk_v": both_rtt_sk[0],
        "tcp_rtt_sk_w": both_rtt_sk[1],
        "ttfb_sk_v": both_ttfb_sk[0],
        "ttfb_sk_w": both_ttfb_sk[1],
    }
    expected_net_rows = (
        {
            **row_b,
            "dimension": "asn",
            "value": "13335",
            "c_speed": "broadband",
            "rtt_min_sk_v": r0_min_sk[0],
            "rtt_min_sk_w": r0_min_sk[1],
            "rtt_cong_sk_v": r0_cong_sk[0],
            "rtt_cong_sk_w": r0_cong_sk[1],
            "rtt_var_sk_v": r0_var_sk[0],
            "rtt_var_sk_w": r0_var_sk[1],
            "throughput_sk_v": r0_tp_sk[0],
            "throughput_sk_w": r0_tp_sk[1],
        },
        {
            **row_m,
            "dimension": "asn",
            "value": "13335",
            "c_speed": "mobile",
            "rtt_min_sk_v": r1_min_sk[0],
            "rtt_min_sk_w": r1_min_sk[1],
            "rtt_cong_sk_v": r1_cong_sk[0],
            "rtt_cong_sk_w": r1_cong_sk[1],
            "rtt_var_sk_v": r1_var_sk[0],
            "rtt_var_sk_w": r1_var_sk[1],
        },
        {**row_both, "dimension": "country", "value": "US"},
        {**row_m, "dimension": "geo", "value": "US\tNew York\tNY\t"},
        {**row_b, "dimension": "geo", "value": "US\tSan Jose\tCA\t807", "lat": 37.3382, "lon": -121.8863},
        {**row_m, "dimension": "pop", "value": "JFK"},
        {**row_b, "dimension": "pop", "value": "SJC"},
        {**row_m, "dimension": "proto", "value": "HTTP/2"},
        {**row_b, "dimension": "proto", "value": "HTTP/3"},
        {**row_b, "dimension": "region", "value": "CA"},
        {**row_m, "dimension": "region", "value": "NY"},
        {**row_both, "dimension": "summary", "value": ""},
    )
    proj = build_request_projections(decoded.events)
    net_batch_id = build_batch_id_from_manifest_id(f"{manifest_id}:network_dimensions")
    net_batch = HighScaleBatch(net_batch_id, service_id, "network_dimensions", "1", expected_net_rows)
    manifests.put(
        BatchManifest(
            net_batch_id,
            service_id,
            "network_dimensions",
            "1",
            net_batch.digest,
            len(expected_net_rows),
            PublicationStatus.VISIBLE,
            len(expected_net_rows),
        )
    )

    agg_batch_id = build_batch_id_from_manifest_id(f"{manifest_id}:request_aggregate")
    agg_batch = HighScaleBatch(agg_batch_id, service_id, "request_aggregate", "1", proj.dimension_counts)
    manifests.put(
        BatchManifest(
            agg_batch_id,
            service_id,
            "request_aggregate",
            "1",
            agg_batch.digest,
            len(proj.dimension_counts),
            PublicationStatus.PENDING,
            0,
        )
    )

    inserted: list[str] = []

    class _FakeCh:
        def insert(self, batch: HighScaleBatch) -> InsertReceipt:
            inserted.append(batch.domain)
            return InsertReceipt(batch.batch_id, len(batch.rows), batch.digest)

    acked: list[tuple[str, ...]] = []
    released: list[str] = []

    class _FakeControl:
        def owner(self, _sid: str) -> Any:
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1)

        def claim_archived_publication_retries(self, *_a: Any, **_kw: Any) -> tuple[Any, ...]:
            return (
                SimpleNamespace(
                    manifest_id=manifest_id,
                    object_keys=(desc.object_key,),
                    publication_epoch=1,
                    claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
                ),
            )

        def archive_manifest(self, _mid: str) -> Any:
            return SimpleNamespace(manifest=manifest)

        def acknowledge_sources_batch(self, _sid: str, keys: Any, **_kw: Any) -> None:
            acked.append(tuple(keys))

        def release_archived_publication_retry(self, *_a: Any, **kw: Any) -> None:
            released.append(str(kw.get("error")))

    controller = HighScaleIngestController(
        control_plane=_FakeControl(),  # type: ignore[arg-type]
        archive=archive,
        serving=ClickHousePublication(manifests, _FakeCh()),  # type: ignore[arg-type]
        aggregates=ClickHousePublication(manifests, _FakeCh()),  # type: ignore[arg-type]
        worker_id="w-retry",
        defer_archive_flush=True,
    )
    retry_res = controller.retry_archived_publications(service_id, limit=4, min_idle_seconds=0)
    assert (retry_res.acknowledged, retry_res.failed, retry_res.released_to_raw) == (1, 0, 0)
    assert released == []
    assert acked == [(desc.object_key,)]
    assert "network_dimensions" not in inserted
    assert "request_aggregate" in inserted
    assert manifests.get(agg_batch_id).status is PublicationStatus.VISIBLE  # type: ignore[union-attr]
    assert manifests.get(net_batch_id).status is PublicationStatus.VISIBLE  # type: ignore[union-attr]
    assert manifests.get(net_batch_id).digest == net_batch.digest  # type: ignore[union-attr]

    # _validate_existing must remain strict against genuine digest mismatches.
    mismatched = BatchManifest(
        net_batch_id,
        service_id,
        "network_dimensions",
        "1",
        "sha256:" + "0" * 64,
        len(proj.network.dimension_rows),
        PublicationStatus.VISIBLE,
        len(proj.network.dimension_rows),
    )
    with pytest.raises(ValueError, match="batch digest does not match existing manifest"):
        ClickHousePublication._validate_existing(mismatched, net_batch)


def _make_replay_http_client(
    *,
    rb_inserts: list[tuple[str, bytes, int]],
    row_inserts: list[tuple[str, list[str], list[tuple[object, ...]]]],
) -> MagicMock:
    from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS

    client = MagicMock()

    def _execute(sql: str, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
        if "system.columns" in sql:
            return [{"name": col, "default_kind": ""} for col in PROMOTED_CF_COLUMNS]
        if "high_scale_batch_publications" in sql:
            return []
        raise AssertionError(f"unexpected execute SQL: {sql}")

    def _insert_rb(table: str, _cols: list[str], data: bytes, n: int, **_kw: object) -> int:
        rb_inserts.append((table, data, n))
        return n

    def _insert_rows(tbl: str, cols: list[str], rows: list[tuple[object, ...]]) -> int:
        row_inserts.append((tbl, list(cols), list(rows)))
        return len(rows)

    client.execute.side_effect = _execute
    client.insert_rowbinary.side_effect = _insert_rb
    client.insert_rows.side_effect = _insert_rows
    return client


def _make_archive_manifest_and_store(
    tmp_path: Path,
    *,
    service_id: str,
    manifest_id: str,
    base: datetime,
    source_batches: list[tuple[Any, list[dict[str, Any]]]],
) -> tuple[Any, Any]:
    from dataclasses import replace

    from backend.high_scale.archive import ArchivePublication, InMemoryObjectStore, write_batch_archive_checkpoint

    archive = ArchivePublication(InMemoryObjectStore())
    local_manifest = write_batch_archive_checkpoint(
        tmp_path / "ckpt",
        service_id=service_id,
        domain="request",
        source_batches=source_batches,
        archive_epoch=1,
        schema_version="archive.v1",
        transform_version="normalize.v1",
        coverage_start=base,
        coverage_end=base,
        deletion_grace_seconds=0,
        manifest_id=manifest_id,
    )
    artifact = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
    manifest = replace(
        local_manifest,
        artifact=replace(local_manifest.artifact, uri=f"s3://archive/{local_manifest.manifest_id}.parquet"),
    )
    archive.publish(manifest, artifact, skip_precheck=True)
    return archive, manifest


def test_retry_archived_publications_replays_native_v9_rollups_with_exact_digest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace
    from unittest.mock import patch

    from backend.core.clickhouse.constants import (
        CMCD_DIMS_TABLE,
        CMCD_SESSION_MINUTE_TABLE,
        CMCD_SUMMARY_TABLE,
        REQUEST_FACTS_TABLE,
        SESSION_GAP_BUCKETS_TABLE,
        VALUE_SUMMARY_TABLE,
    )
    from backend.high_scale.archive import (
        ArchiveSourceObject,
        BatchManifest,
        ClickHousePublication,
        InMemoryBatchManifestStore,
        PublicationStatus,
    )
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter
    from backend.high_scale.ingest_controller import HighScaleIngestController, ngwaf_enrichment
    from backend.high_scale.ingest_controller.batch_coordinator import _build_ingest_publication_id
    from backend.high_scale.ingest_controller.fos_lister import SourceObjectDescriptor
    from backend.high_scale.ingest_controller.service import AggregateBatchAdapter
    from backend.high_scale.query import decode_source_object

    if not native_available() or native_abi_version() < 9:
        pytest.skip("libhs_fast ABI v9 not built")

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_VALUE_ROLLUP_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_WRITE", "1")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")

    service_id = "svc-v9-native-retry"
    base = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
    wires_a = [
        {
            "timestamp": base.isoformat(),
            "ts_ms": int(base.timestamp() * 1000),
            "url": "/video/seg1.ts",
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "pop": "SJC",
            "asn": 13335,
            "c_speed": "B",
            "status": 200,
            "cache": "HIT",
            "resp_bytes": 1000,
            "elapsed": 12000.0,
            "ttfb": 0.02,
            "tcp_rtt": 25000.0,
            "sid": "sess-1",
            "waf_req_id": "w-marked-bot",
            "cmcd": {"sid": "cmcd-s1", "cid": "cid-1", "br": "1200", "ot": "v", "bl": "5000", "mtp": "3000"},
            "cmcd_version": 1,
        },
        {
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "ts_ms": int((base + timedelta(seconds=10)).timestamp() * 1000),
            "url": "/api/human",
            "country": "US",
            "region": "NY",
            "pop": "JFK",
            "asn": 13335,
            "status": 200,
            "cache": "MISS",
            "resp_bytes": 500,
            "elapsed": 18000.0,
            "ttfb": 0.04,
            "sid": "sess-1",
            "waf_req_id": "w-marked-empty",
        },
    ]
    wires_b = [
        {
            "timestamp": (base + timedelta(seconds=20)).isoformat(),
            "ts_ms": int((base + timedelta(seconds=20)).timestamp() * 1000),
            "url": "/api/unmarked",
            "country": "GB",
            "pop": "LHR",
            "asn": 15169,
            "status": 503,
            "cache": "MISS",
            "resp_bytes": 250,
            "elapsed": 80000.0,
            "ttfb": 0.08,
            "sid": "sess-2",
            "waf_req_id": "w-unmarked",
        },
    ]
    payload_a = ("\n".join(json.dumps(w) for w in wires_a) + "\nnot-valid-json\n").encode("utf-8")
    payload_b = ("\n".join(json.dumps(w) for w in wires_b) + "\n").encode("utf-8")
    desc_a = SourceObjectDescriptor("raw/request/v9-a.log", "sha256:v9a", len(payload_a), "v1")
    desc_b = SourceObjectDescriptor("raw/request/v9-b.log", "sha256:v9b", len(payload_b), "v2")
    src_a = ArchiveSourceObject(service_id, "request", desc_a.object_key, desc_a.checksum, desc_a.size_bytes, "v1")
    src_b = ArchiveSourceObject(service_id, "request", desc_b.object_key, desc_b.checksum, desc_b.size_bytes, "v2")

    manifest_id = _build_ingest_publication_id(
        service_id, "request", [(desc_a, payload_a), (desc_b, payload_b)], "archive.v1", "normalize.v1"
    )
    req_batch_id = build_batch_id_from_manifest_id(manifest_id)
    req_batch_uuid = publication_batch_uuid(service_id, "request", "1", req_batch_id)
    v9_domains = (
        "request_aggregate",
        "origin_summary",
        "origin_dimensions",
        "performance_dimensions",
        "performance_summary",
        "performance_scatter",
        "security_dimensions",
        "network_dimensions",
        "value_summary",
        "cmcd_summary",
        "cmcd_dims",
        "cmcd_session_minute",
        "session_gap_buckets",
        "cmcd",
    )
    derived_uuids = {
        dom: publication_batch_uuid(service_id, dom, "1", build_batch_id_from_manifest_id(f"{manifest_id}:{dom}"))
        for dom in v9_domains
    }
    expected_bots: dict[str, tuple[Any, Any, Any]] = {
        "w-marked-bot": ("MarkedBot", "search", "MarkedWK"),
        "w-unmarked": ("LookupBot", "monitor", "LookupWK"),
    }

    prepared = prepare_request_batch(
        [(desc_a.object_key, "v1", payload_a), (desc_b.object_key, "v2", payload_b)],
        service_id=service_id,
        transform_version="normalize.v1",
    )
    assert prepared is not None
    with prepared:
        live_finalized = finalize_request_batch(
            prepared,
            [0, 1],
            req_batch_uuid,
            ngwaf_bots=expected_bots,
            emit_projections=True,
            derived_batch_uuids=derived_uuids,
            omit_projections_json=True,
            emit_value_rollup=True,
            emit_cmcd_rollup=True,
            emit_session_rollup=True,
        )
    assert live_finalized is not None
    for dom in ("value_summary", "cmcd_summary", "cmcd_dims", "cmcd_session_minute", "session_gap_buckets"):
        assert live_finalized.derived_rb[dom].row_count > 0

    def _to_rows(src: ArchiveSourceObject, payload: bytes, markers: dict[int, str]) -> list[dict[str, Any]]:
        decoded = decode_source_object(src, payload, transform_version="normalize.v1", domain="request")
        rows: list[dict[str, Any]] = []
        for event in decoded.events:
            row = dict(event, _record_kind="event")
            ordinal = int(event["line_ordinal"])
            if ordinal in markers:
                row["_ngwaf_enrichment"] = markers[ordinal]
            rows.append(row)
        rows.extend(
            {
                "_record_kind": "dead_letter",
                "source_object_key": item.source_object_key,
                "line_ordinal": item.line_ordinal,
                "raw_line_base64": item.raw_line_base64,
                "reason": item.reason,
            }
            for item in decoded.dead_letters
        )
        return rows

    archive, manifest = _make_archive_manifest_and_store(
        tmp_path,
        service_id=service_id,
        manifest_id=manifest_id,
        base=base,
        source_batches=[
            (
                src_a,
                _to_rows(
                    src_a,
                    payload_a,
                    {
                        0: json.dumps(["MarkedBot", "search", "MarkedWK"], separators=(",", ":")),
                        1: "[]",
                    },
                ),
            ),
            (src_b, _to_rows(src_b, payload_b, {})),
        ],
    )

    manifests = InMemoryBatchManifestStore()
    manifests.put(
        BatchManifest(
            req_batch_id,
            service_id,
            "request",
            "1",
            live_finalized.digest,
            live_finalized.row_count,
            PublicationStatus.VISIBLE,
            live_finalized.row_count,
        )
    )
    for dom in ("network_dimensions", "value_summary"):
        pre_dom = live_finalized.derived_rb[dom]
        dom_bid = build_batch_id_from_manifest_id(f"{manifest_id}:{dom}")
        manifests.put(
            BatchManifest(
                dom_bid,
                service_id,
                dom,
                "1",
                pre_dom.digest,
                pre_dom.row_count,
                PublicationStatus.VISIBLE,
                pre_dom.row_count,
            )
        )
    for dom in ("cmcd_summary", "cmcd_dims", "cmcd_session_minute", "session_gap_buckets"):
        pre_dom = live_finalized.derived_rb[dom]
        dom_bid = build_batch_id_from_manifest_id(f"{manifest_id}:{dom}")
        manifests.put(
            BatchManifest(
                dom_bid,
                service_id,
                dom,
                "1",
                pre_dom.digest,
                pre_dom.row_count,
                PublicationStatus.PENDING,
                0,
            )
        )

    rb_inserts: list[tuple[str, bytes, int]] = []
    row_inserts: list[tuple[str, list[str], list[tuple[object, ...]]]] = []
    http_client = _make_replay_http_client(rb_inserts=rb_inserts, row_inserts=row_inserts)
    acked: list[tuple[str, ...]] = []
    released: list[str] = []

    class _FakeControl:
        def owner(self, _sid: str) -> Any:
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1)

        def claim_archived_publication_retries(self, *_a: Any, **_kw: Any) -> tuple[Any, ...]:
            return (
                SimpleNamespace(
                    manifest_id=manifest_id,
                    object_keys=(desc_a.object_key, desc_b.object_key),
                    publication_epoch=1,
                    claim_tokens=(
                        SimpleNamespace(object_key=desc_a.object_key, lease_generation=1),
                        SimpleNamespace(object_key=desc_b.object_key, lease_generation=1),
                    ),
                ),
            )

        def archive_manifest(self, _mid: str) -> Any:
            return SimpleNamespace(manifest=manifest)

        def acknowledge_sources_batch(self, _sid: str, keys: Any, **_kw: Any) -> None:
            acked.append(tuple(keys))

        def release_archived_publication_retry(self, *_a: Any, **kw: Any) -> None:
            released.append(str(kw.get("error")))

    controller = HighScaleIngestController(
        control_plane=_FakeControl(),  # type: ignore[arg-type]
        archive=archive,
        serving=ClickHousePublication(manifests, ClickHouseBatchAdapter(http_client)),
        aggregates=ClickHousePublication(manifests, AggregateBatchAdapter(http_client)),
        worker_id="w-v9-retry",
        defer_archive_flush=True,
    )

    lookup_calls: list[list[str]] = []

    def _fake_lookup(ids: Any) -> dict[str, tuple[Any, Any, Any]]:
        got = list(ids)
        lookup_calls.append(got)
        return {
            "w-marked-empty": ("WrongBot", "bad", "WrongWK"),
            "w-unmarked": ("LookupBot", "monitor", "LookupWK"),
        }

    with patch.object(ngwaf_enrichment, "_lookup_high_scale_ngwaf_bots_by_ids", side_effect=_fake_lookup):
        retry_res = controller.retry_archived_publications(service_id, limit=4, min_idle_seconds=0)

    assert (retry_res.acknowledged, retry_res.failed, retry_res.released_to_raw) == (1, 0, 0)
    assert released == []
    assert acked == [(desc_a.object_key, desc_b.object_key)]
    assert lookup_calls == [["w-unmarked"]]

    inserted_tables = {table for table, _, _ in rb_inserts}
    assert REQUEST_FACTS_TABLE not in inserted_tables
    assert "network_minute_dimensions" not in inserted_tables
    assert VALUE_SUMMARY_TABLE not in inserted_tables
    assert {
        CMCD_SUMMARY_TABLE,
        CMCD_DIMS_TABLE,
        CMCD_SESSION_MINUTE_TABLE,
        SESSION_GAP_BUCKETS_TABLE,
    } <= inserted_tables

    for dom, pre_dom in live_finalized.derived_rb.items():
        if pre_dom.row_count <= 0:
            continue
        dom_bid = build_batch_id_from_manifest_id(f"{manifest_id}:{dom}")
        stored = manifests.get(dom_bid)
        assert stored is not None
        assert stored.status is PublicationStatus.VISIBLE
        assert stored.digest == pre_dom.digest


def test_retry_archived_publications_conflicting_ngwaf_markers_falls_back_to_python(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace
    from unittest.mock import patch

    from backend.high_scale.archive import (
        ArchiveSourceObject,
        ClickHousePublication,
        InMemoryBatchManifestStore,
        PublicationStatus,
    )
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter
    from backend.high_scale.ingest_controller import HighScaleIngestController
    from backend.high_scale.ingest_controller import batch_coordinator as bc_mod
    from backend.high_scale.ingest_controller.batch_coordinator import _build_ingest_publication_id
    from backend.high_scale.ingest_controller.fos_lister import SourceObjectDescriptor
    from backend.high_scale.ingest_controller.service import AggregateBatchAdapter
    from backend.high_scale.query import decode_source_object

    if not native_available() or native_abi_version() < 8:
        pytest.skip("libhs_fast ABI v8 not built")

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "false")
    monkeypatch.setenv("CLICKHOUSE_INSERT_FORMAT", "auto")

    service_id = "svc-ngwaf-conflict"
    base = datetime(2026, 12, 26, 13, 0, 0, tzinfo=UTC)
    wires = [
        {"timestamp": base.isoformat(), "url": "/a", "status": 200, "waf_req_id": "w-conflict"},
        {
            "timestamp": (base + timedelta(seconds=1)).isoformat(),
            "url": "/b",
            "status": 200,
            "waf_req_id": "w-conflict",
        },
    ]
    payload = ("\n".join(json.dumps(w) for w in wires) + "\n").encode("utf-8")
    desc = SourceObjectDescriptor("raw/request/conflict.log", "sha256:conflict", len(payload), "v1")
    src = ArchiveSourceObject(service_id, "request", desc.object_key, desc.checksum, desc.size_bytes, "v1")
    decoded = decode_source_object(src, payload, transform_version="normalize.v1", domain="request")
    archive_rows = [
        dict(decoded.events[0], _record_kind="event", _ngwaf_enrichment='["BotA","cat-a","wk-a"]'),
        dict(decoded.events[1], _record_kind="event", _ngwaf_enrichment='["BotB","cat-b","wk-b"]'),
    ]
    manifest_id = _build_ingest_publication_id(service_id, "request", [(desc, payload)], "archive.v1", "normalize.v1")
    archive, manifest = _make_archive_manifest_and_store(
        tmp_path,
        service_id=service_id,
        manifest_id=manifest_id,
        base=base,
        source_batches=[(src, archive_rows)],
    )

    manifests = InMemoryBatchManifestStore()
    rb_inserts: list[tuple[str, bytes, int]] = []
    row_inserts: list[tuple[str, list[str], list[tuple[object, ...]]]] = []
    http_client = _make_replay_http_client(rb_inserts=rb_inserts, row_inserts=row_inserts)
    acked: list[tuple[str, ...]] = []

    class _FakeControl:
        def owner(self, _sid: str) -> Any:
            return SimpleNamespace(current_owner="high_scale", owner_epoch=1)

        def claim_archived_publication_retries(self, *_a: Any, **_kw: Any) -> tuple[Any, ...]:
            return (
                SimpleNamespace(
                    manifest_id=manifest_id,
                    object_keys=(desc.object_key,),
                    publication_epoch=1,
                    claim_tokens=(SimpleNamespace(object_key=desc.object_key, lease_generation=1),),
                ),
            )

        def archive_manifest(self, _mid: str) -> Any:
            return SimpleNamespace(manifest=manifest)

        def acknowledge_sources_batch(self, _sid: str, keys: Any, **_kw: Any) -> None:
            acked.append(tuple(keys))

        def release_archived_publication_retry(self, *_a: Any, **_kw: Any) -> None:
            raise AssertionError("retry should succeed via Python fallback")

    controller = HighScaleIngestController(
        control_plane=_FakeControl(),  # type: ignore[arg-type]
        archive=archive,
        serving=ClickHousePublication(manifests, ClickHouseBatchAdapter(http_client)),
        aggregates=ClickHousePublication(manifests, AggregateBatchAdapter(http_client)),
        worker_id="w-conflict",
        defer_archive_flush=True,
    )

    with patch.object(bc_mod, "finalize_request_batch", wraps=bc_mod.finalize_request_batch) as spy_finalize:
        retry_res = controller.retry_archived_publications(service_id, limit=4, min_idle_seconds=0)

    assert (retry_res.acknowledged, retry_res.failed, retry_res.released_to_raw) == (1, 0, 0)
    assert acked == [(desc.object_key,)]
    assert spy_finalize.call_count == 0
    assert {table for table, _, _ in rb_inserts} <= {"request_facts"}
    sec_rows = [row for tbl, cols, rows in row_inserts if tbl == "security_minute_dimensions" for row in rows if cols]
    assert sec_rows
    bot_values = {
        str(row[cols.index("value")])
        for tbl, cols, rows in row_inserts
        if tbl == "security_minute_dimensions"
        for row in rows
        if row[cols.index("dimension")] == "ngwaf_bot"
    }
    assert {"BotA", "BotB"} <= bot_values
    assert manifests.get(build_batch_id_from_manifest_id(manifest_id)).status is PublicationStatus.VISIBLE  # type: ignore[union-attr]
