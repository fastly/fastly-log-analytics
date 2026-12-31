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

    retired = encode_rowbinary(
        "request_aggregates",
        cols,
        [("svc", datetime(2026, 12, 22, 12, 0, tzinfo=UTC), "status", "200", 0, str(u), "retired")],
    )
    assert retired[-1:] == b"\x03"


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


def test_request_facts_v2_encodes_all_112_columns_and_validates() -> None:
    import ipaddress

    from backend.high_scale.request_facts_v2_migration import REQUEST_FACTS_V2_COLUMNS

    assert len(REQUEST_FACTS_V2_COLUMNS) == 112
    assert can_encode_rowbinary("request_facts_v2", REQUEST_FACTS_V2_COLUMNS)
    now = datetime(2026, 12, 22, 12, 0, 1, 234000, tzinfo=UTC)
    values_by_col: dict[str, object] = {
        "service_id": "svc",
        "event_id": str(uuid.uuid4()),
        "event_timestamp": now,
        "ingest_timestamp": now,
        "source_object_key": "raw/k.gz",
        "source_object_version": "v1",
        "line_ordinal": 7,
        "transform_version": "t1",
        "batch_id": str(uuid.uuid4()),
        "country": "US",
        "client_ip": ipaddress.IPv4Address("1.2.3.4"),
        "url": "/ok",
        "url_is_probe": 0,
        "custom_fields": {"k": "v"},
        "cmcd": {"sid": "s1"},
        "capture_v1": 42,
        "_cf__fla_encoding_captured_v1": 1,
        "_cf__fla_insight_capture_v1": 9,
        "_cf_status": 200,
        "_cf_oretries": 2,
        "_cf_asn": 13335,
        "_cf_retrans": (1 << 64) - 1,
        "_cf_edge_score_exec_us": -50,
        "_cf_is_bot": 1,
        "_cf_ttfb": float("nan"),
    }
    row = tuple(
        values_by_col.get(
            col,
            None
            if col
            in {
                "_cf_age",
                "_cf_bytes",
                "_cf_conn_requests",
                "_cf_data_segs_out",
                "_cf_ddos_detected",
                "_cf_delivery_rate",
                "_cf_edge",
                "_cf_edge_score",
                "_cf_edge_score_l1",
                "_cf_edge_score_l2",
                "_cf_edge_score_rtt_us",
                "_cf_elapsed",
                "_cf_hits",
                "_cf_ipv6",
                "_cf_is_ipv6",
                "_cf_is_shield",
                "_cf_is_ssl",
                "_cf_lat",
                "_cf_lon",
                "_cf_metro",
                "_cf_obytes",
                "_cf_oconnect_ms",
                "_cf_ost",
                "_cf_ottfb",
                "_cf_ottlb",
                "_cf_ploss",
                "_cf_req_bytes",
                "_cf_req_header_bytes",
                "_cf_req_is_range",
                "_cf_resp_bytes",
                "_cf_rtt_min",
                "_cf_rtt_var",
                "_cf_sample_prob",
                "_cf_tcp_rtt",
                "_cf_ttl",
                "_cf_vcl_generation",
                "_cf_waf",
                "_cf_waf_ms",
                "_cf_waf_resp",
            }
            else "",
        )
        for col in REQUEST_FACTS_V2_COLUMNS
    )
    body = encode_rowbinary("request_facts_v2", REQUEST_FACTS_V2_COLUMNS, [row])
    assert len(body) > 100
    with pytest.raises(ValueError, match="IPv6"):
        encode_rowbinary("request_facts_v2", ["client_ip"], [("not-an-ip",)])
    with pytest.raises(ValueError, match="UInt16"):
        encode_rowbinary("request_facts_v2", ["_cf_status"], [(70000,)])
    with pytest.raises(ValueError, match="UInt32"):
        encode_rowbinary("request_facts_v2", ["_cf_metro"], [(1 << 32,)])


def test_request_facts_v2_rowbinary_metro_uint32_roundtrip_chdb(tmp_path) -> None:
    import ipaddress
    import json
    from pathlib import Path

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
    from backend.high_scale.request_facts_v2_migration import REQUEST_FACTS_V2_COLUMNS

    chdb_session = pytest.importorskip("chdb.session")
    ddl_path = Path(__file__).resolve().parents[2] / "backend/high_scale/sql/request_facts_v2_schema.sql"
    ddl = prepare_schema_sql(ddl_path.read_text("utf-8"), replicated=False)
    ts = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    bid = str(uuid.uuid4())
    values_by_col = {
        "service_id": "svc-metro",
        "event_id": str(uuid.uuid4()),
        "event_timestamp": ts,
        "ingest_timestamp": ts,
        "source_object_key": "k",
        "source_object_version": "v1",
        "line_ordinal": 1,
        "transform_version": "t3",
        "batch_id": bid,
        "country": "US",
        "client_ip": ipaddress.IPv4Address("1.2.3.4"),
        "url": "/",
        "url_is_probe": 0,
        "custom_fields": {"metro": "826047"},
        "cmcd": {},
        "capture_v1": 0,
        "_cf__fla_encoding_captured_v1": 0,
        "_cf__fla_insight_capture_v1": 0,
        "_cf_metro": 826047,
    }
    row = tuple(
        values_by_col.get(
            col,
            None
            if col
            in {
                "_cf_age",
                "_cf_asn",
                "_cf_bytes",
                "_cf_conn_requests",
                "_cf_data_segs_out",
                "_cf_ddos_detected",
                "_cf_delivery_rate",
                "_cf_edge",
                "_cf_edge_score",
                "_cf_edge_score_exec_us",
                "_cf_edge_score_l1",
                "_cf_edge_score_l2",
                "_cf_edge_score_rtt_us",
                "_cf_elapsed",
                "_cf_hits",
                "_cf_ipv6",
                "_cf_is_bot",
                "_cf_is_ipv6",
                "_cf_is_shield",
                "_cf_is_ssl",
                "_cf_lat",
                "_cf_lon",
                "_cf_obytes",
                "_cf_oconnect_ms",
                "_cf_oretries",
                "_cf_ost",
                "_cf_ottfb",
                "_cf_ottlb",
                "_cf_ploss",
                "_cf_req_bytes",
                "_cf_req_header_bytes",
                "_cf_req_is_range",
                "_cf_resp_bytes",
                "_cf_retrans",
                "_cf_rtt_min",
                "_cf_rtt_var",
                "_cf_sample_prob",
                "_cf_status",
                "_cf_tcp_rtt",
                "_cf_ttfb",
                "_cf_ttl",
                "_cf_vcl_generation",
                "_cf_waf",
                "_cf_waf_ms",
                "_cf_waf_resp",
            }
            else "",
        )
        for col in REQUEST_FACTS_V2_COLUMNS
    )
    body = encode_rowbinary("request_facts_v2", REQUEST_FACTS_V2_COLUMNS, [row])
    rb_file = tmp_path / "rf_v2_metro.rb"
    rb_file.write_bytes(body)
    with chdb_session.Session() as db:
        db_name = f"test_metro_rb_{uuid.uuid4().hex[:8]}"
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(ddl)
            cols_sql = ", ".join(f"`{c}`" if c.startswith("_cf_") else c for c in REQUEST_FACTS_V2_COLUMNS)
            db.query(f"INSERT INTO request_facts_v2 ({cols_sql}) FROM INFILE '{rb_file}' FORMAT RowBinary")
            got = json.loads(str(db.query("SELECT `_cf_metro` FROM request_facts_v2", "JSONEachRow")))
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")
    assert got == {"_cf_metro": 826047}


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


def test_high_scale_batch_publications_rowbinary_validation_and_chdb_roundtrip(tmp_path) -> None:
    import json
    from pathlib import Path

    from backend.high_scale.archive.clickhouse_batch import _PUBLICATION_COLUMNS, prepare_schema_sql

    cols = list(_PUBLICATION_COLUMNS)
    assert can_encode_rowbinary("high_scale_batch_publications", cols)
    ts_pending = datetime(2026, 12, 22, 12, 0, 1, 234000, tzinfo=UTC)
    ts_visible = datetime(2026, 12, 22, 12, 0, 2, 567000, tzinfo=UTC)
    rows = [
        ("b-1", "svc-1", "request", "1", "sha256:aaa", 100, 0, 0, "pending", 1, ts_pending),
        ("b-2", "svc-1", "request", "1", "sha256:bbb", 100, 100, 1, "visible", 2, ts_visible),
    ]
    body = encode_rowbinary("high_scale_batch_publications", cols, rows)
    assert len(body) > 0

    with pytest.raises(ValueError):
        encode_rowbinary("high_scale_batch_publications", ["publication_state"], [("invalid",)])
    with pytest.raises(ValueError):
        encode_rowbinary("high_scale_batch_publications", ["expected_rows"], [(-1,)])
    with pytest.raises(ValueError):
        encode_rowbinary("high_scale_batch_publications", ["quorum_acked"], [(256,)])
    with pytest.raises(ValueError):
        encode_rowbinary("high_scale_batch_publications", ["manifest_version"], [(True,)])
    with pytest.raises(ValueError):
        encode_rowbinary("high_scale_batch_publications", ["updated_at"], [("not-a-ts",)])

    chdb_session = pytest.importorskip("chdb.session")
    ddl_path = Path(__file__).resolve().parents[2] / "backend/high_scale/sql/publication_schema.sql"
    ddl = prepare_schema_sql(ddl_path.read_text("utf-8"), replicated=False)
    rb_file = tmp_path / "pubs.rb"
    rb_file.write_bytes(body)
    db = chdb_session.Session()
    try:
        db_name = f"test_pub_{tmp_path.name.replace('-', '_')}"
        db.query(f"CREATE DATABASE IF NOT EXISTS {db_name}")
        db.query(f"USE {db_name}")
        db.query(ddl)
        quoted = ", ".join(f"`{c}`" for c in cols)
        db.query(f"INSERT INTO high_scale_batch_publications ({quoted}) FROM INFILE '{rb_file}' FORMAT RowBinary")
        res = db.query(
            "SELECT batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version, "
            "formatDateTime(updated_at, '%Y-%m-%dT%H:%i:%S.%fZ', 'UTC') AS updated_at "
            "FROM high_scale_batch_publications ORDER BY manifest_version ASC",
            "JSONEachRow",
        )
        got = [json.loads(line) for line in str(res).splitlines() if line.strip()]
    finally:
        db.close()

    assert got == [
        {
            "batch_id": "b-1",
            "service_id": "svc-1",
            "domain": "request",
            "generation": "1",
            "batch_digest": "sha256:aaa",
            "expected_rows": 100,
            "visible_rows": 0,
            "quorum_acked": 0,
            "publication_state": "pending",
            "manifest_version": 1,
            "updated_at": "2026-12-22T12:00:01.234000Z",
        },
        {
            "batch_id": "b-2",
            "service_id": "svc-1",
            "domain": "request",
            "generation": "1",
            "batch_digest": "sha256:bbb",
            "expected_rows": 100,
            "visible_rows": 100,
            "quorum_acked": 1,
            "publication_state": "visible",
            "manifest_version": 2,
            "updated_at": "2026-12-22T12:00:02.567000Z",
        },
    ]


def test_round9_weighted_rowbinary_validation_and_chdb_roundtrip(tmp_path) -> None:
    import json
    from pathlib import Path

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    ts = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    bid = "01020304-0506-0708-090a-0b0c0d0e0f10"
    assert can_encode_rowbinary("value_minute_summary", ["w_requests", "w_elapsed_hist"])
    assert can_encode_rowbinary("cmcd_minute_summary", ["w_events", "w_bl_hist", "w_mtp_hist"])
    assert can_encode_rowbinary("cmcd_session_minute", ["w_events", "w_mtp_hist_v", "w_mtp_hist_all"])
    assert can_encode_rowbinary("network_minute_dimensions", ["w_tcp_rtt_sum", "w_ploss_sum", "tcp_rtt_sk_wf"])
    assert can_encode_rowbinary("cmcd_projection_facts", ["sample_prob"])

    with pytest.raises(ValueError, match="non-finite Float64"):
        encode_rowbinary("value_minute_summary", ["w_elapsed_hist"], [({10: float("nan")},)])
    with pytest.raises(ValueError, match="expected Map"):
        encode_rowbinary("cmcd_minute_summary", ["w_bl_hist"], [([1.0],)])
    with pytest.raises(ValueError, match="UInt16"):
        encode_rowbinary("cmcd_session_minute", ["w_mtp_hist_v"], [({70000: 1.5},)])
    with pytest.raises(ValueError, match="expected Float64"):
        encode_rowbinary("cmcd_projection_facts", ["sample_prob"], [(True,)])
    with pytest.raises(ValueError, match="expected Array"):
        encode_rowbinary("network_minute_dimensions", ["throughput_sk_wf"], [("bad",)])

    chdb_session = pytest.importorskip("chdb.session")
    sql_root = Path(__file__).resolve().parents[2] / "backend/high_scale/sql"
    db = chdb_session.Session()
    try:
        db_name = f"test_r9_rb_{uuid.uuid4().hex[:8]}"
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        for filename in ("value_schema.sql", "cmcd_rollup_schema.sql", "cmcd_schema.sql", "network_schema.sql"):
            ddl = prepare_schema_sql((sql_root / filename).read_text("utf-8"), replicated=False)
            cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
            for stmt in cleaned.split(";"):
                if stmt.strip():
                    db.query(stmt.strip())

        val_cols = [
            "service_id",
            "bucket_start",
            "semantic_version",
            "batch_id",
            "publication_state",
            "w_requests",
            "w_elapsed_hist",
        ]
        val_rb = encode_rowbinary(
            "value_minute_summary",
            val_cols,
            [
                ("svc", ts, 1, bid, "visible", 2.5, {20: 1.25, 10: 2.5}),
                ("svc", ts, 1, bid, "visible", 1.5, {10: 0.5, 30: 3.0}),
            ],
        )
        p = tmp_path / "val.rb"
        p.write_bytes(val_rb)
        db.query(f"INSERT INTO value_minute_summary ({', '.join(val_cols)}) FROM INFILE '{p}' FORMAT RowBinary")
        db.query("OPTIMIZE TABLE value_minute_summary FINAL")
        val_got = json.loads(
            str(db.query("SELECT w_requests, w_elapsed_hist FROM value_minute_summary", "JSONEachRow"))
        )
        assert val_got["w_requests"] == 4.0
        assert {str(k): float(v) for k, v in val_got["w_elapsed_hist"].items()} == {"10": 3.0, "20": 1.25, "30": 3.0}

        cmcd_cols = [
            "service_id",
            "bucket_start",
            "ot",
            "semantic_version",
            "batch_id",
            "publication_state",
            "w_events",
            "w_bl_hist",
            "w_mtp_hist",
        ]
        cmcd_rb = encode_rowbinary(
            "cmcd_minute_summary",
            cmcd_cols,
            [("svc", ts, "v", 1, bid, "visible", 4.5, {5: 2.5}, {7: 1.75})],
        )
        p2 = tmp_path / "cmcd.rb"
        p2.write_bytes(cmcd_rb)
        db.query(f"INSERT INTO cmcd_minute_summary ({', '.join(cmcd_cols)}) FROM INFILE '{p2}' FORMAT RowBinary")
        cmcd_got = json.loads(
            str(db.query("SELECT w_events, w_bl_hist, w_mtp_hist FROM cmcd_minute_summary", "JSONEachRow"))
        )
        assert cmcd_got["w_events"] == 4.5
        assert {str(k): float(v) for k, v in cmcd_got["w_bl_hist"].items()} == {"5": 2.5}
        assert {str(k): float(v) for k, v in cmcd_got["w_mtp_hist"].items()} == {"7": 1.75}

        net_cols = [
            "service_id",
            "bucket_start",
            "dimension",
            "value",
            "c_speed",
            "requests",
            "batch_id",
            "publication_state",
            "w_requests",
            "w_tcp_rtt_sum",
            "w_ploss_sum",
            "tcp_rtt_sk_wf",
        ]
        net_rb = encode_rowbinary(
            "network_minute_dimensions",
            net_cols,
            [("svc", ts, "pop", "JFK", "B", 2, bid, "visible", 8.5, None, 0.25, [4.0, 4.5])],
        )
        p3 = tmp_path / "net.rb"
        p3.write_bytes(net_rb)
        db.query(f"INSERT INTO network_minute_dimensions ({', '.join(net_cols)}) FROM INFILE '{p3}' FORMAT RowBinary")
        net_got = json.loads(
            str(
                db.query(
                    "SELECT w_requests, w_tcp_rtt_sum, w_ploss_sum, tcp_rtt_sk_wf FROM network_minute_dimensions",
                    "JSONEachRow",
                )
            )
        )
        assert net_got == {"w_requests": 8.5, "w_tcp_rtt_sum": None, "w_ploss_sum": 0.25, "tcp_rtt_sk_wf": [4, 4.5]}
    finally:
        db.close()
