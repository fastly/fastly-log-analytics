from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from chdb import session as chdb_session

from backend.high_scale.insights import batches, sql_queries

_B_VIS = "11111111-1111-1111-1111-111111111111"
_B_PEND = "22222222-2222-2222-2222-222222222222"
_B_START = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
_W_START = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
_W_END = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)


def _bind(params: dict[str, Any]) -> dict[str, str]:
    return {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}


def _query(
    db: Any, sql: str, params: dict[str, Any], *, analyzer: int, table: str, use_v2: bool
) -> list[dict[str, Any]]:
    bound = _bind(params)
    rewritten = sql_queries.rewrite_materialized_cf(sql, bound, use_cf=use_v2, table=table)
    return json.loads(str(db.query(f"{rewritten} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]


def _seed_tables(db: Any) -> None:
    db.query("SET session_timezone = 'UTC'")
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(
        f"INSERT INTO high_scale_batch_publications VALUES "
        f"('svc1', 'request', 1, '{_B_VIS}', 'visible', 1), "
        f"('svc1', 'request', 1, '{_B_PEND}', 'pending', 1)"
    )
    db.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "client_ip Nullable(IPv6), url String, custom_fields Map(String, String), capture_v1 UInt32, "
        "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32), "
        "`_cf_status` Nullable(UInt16), `_cf_referer` LowCardinality(String), `_cf_edge_sid` String, "
        "INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp) SETTINGS index_granularity = 1000"
    )
    db.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, url String, "
        "custom_fields Map(String, String), capture_v1 UInt32"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
    )


def test_ip_candidate_in_clause_v2_canonicalizes_and_rejects_invalid() -> None:
    params: dict[str, Any] = {}
    clause = batches._ip_candidate_in_clause(
        [
            "198.51.100.1",
            "::ffff:198.51.100.1",
            "0.0.0.0",
            "::ffff:0.0.0.0",
            "2001:0DB8:0000:0000::1",
            "2001:db8::1",
            "::",
            "::1",
            "fe80::1%eth0",
            "",
            "not-an-ip",
            "198.51.100.1' OR 1=1 --",
            "198.51.100.1\n",
        ],
        "cand_ip",
        params,
        is_v2=True,
    )
    assert "arrayFilter" not in clause
    assert "toIPv6OrNull" not in clause
    assert (
        clause
        == "client_ip IN (SELECT arrayJoin(arrayMap(x -> toIPv6(x), JSONExtract({cand_ip_0:String}, 'Array(String)'))))"
    )
    assert json.loads(params["cand_ip_0"]) == ["198.51.100.1", "0.0.0.0", "2001:db8::1", "::", "::1"]

    empty_params: dict[str, Any] = {}
    assert batches._ip_candidate_in_clause(["", "bad", "fe80::1%eth0"], "cand_ip", empty_params, is_v2=True) == "0 = 1"
    assert empty_params == {}


def test_ip_candidate_in_clause_v2_all_invalid_baseline_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    spec = batches._build_ip_outlier_baseline(
        {"request_size_anomaly", "connection_abuse"},
        [
            {"k": "not-an-ip", "rs_w_total": 5, "max_bytes": 1000.0, "ca_w_total": 6, "max_reqs": 60.0},
            {"k": "fe80::1%eth0", "rs_w_total": 5, "max_bytes": 1000.0, "ca_w_total": 0, "max_reqs": 0.0},
            {"k": "", "rs_w_total": 0, "max_bytes": 0.0, "ca_w_total": 6, "max_reqs": 60.0},
        ],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=_B_START,
        window_start=_W_START,
    )
    assert spec is None


@pytest.mark.parametrize("analyzer", [0, 1])
def test_ip_v2_in_subquery_chdb_parity_and_multi_chunk_scale(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    sample_rows = [
        ("198.51.100.1", "198.51.100.1", 400, 10, _B_VIS),
        ("::ffff:198.51.100.1", "198.51.100.1", 100, 30, _B_VIS),
        ("0.0.0.0", "0.0.0.0", 500, 20, _B_VIS),
        ("::", "::", 600, 40, _B_VIS),
        ("2001:db8::1", "2001:db8::1", 700, 50, _B_VIS),
        ("::1.2.3.4", "::1.2.3.4", 800, 60, _B_VIS),
        ("198.51.100.1", "198.51.100.1", 999, 999, _B_PEND),
        ("192.0.2.99", "192.0.2.99", 999, 999, _B_VIS),
        (None, "", 999, 999, _B_VIS),
    ]
    # Include >2,000 IPs so JSON chunking produces arrayConcat(...) across multiple 64 KiB params.
    bulk_win = [
        {
            "k": f"10.{(i // 65536) % 256}.{(i // 256) % 256}.{i % 256}",
            "rs_w_total": 5,
            "max_bytes": 1000.0,
            "ca_w_total": 6,
            "max_reqs": 60.0,
        }
        for i in range(6500)
    ]
    special_win = [
        {"k": "198.51.100.1", "rs_w_total": 5, "max_bytes": 900.0, "ca_w_total": 6, "max_reqs": 60.0},
        {"k": "::ffff:198.51.100.1", "rs_w_total": 5, "max_bytes": 1200.0, "ca_w_total": 6, "max_reqs": 90.0},
        {"k": "0.0.0.0", "rs_w_total": 5, "max_bytes": 1500.0, "ca_w_total": 6, "max_reqs": 60.0},
        {"k": "::", "rs_w_total": 5, "max_bytes": 1800.0, "ca_w_total": 6, "max_reqs": 60.0},
        {"k": "2001:0DB8::1", "rs_w_total": 5, "max_bytes": 2100.0, "ca_w_total": 6, "max_reqs": 60.0},
        {"k": "::1.2.3.4", "rs_w_total": 5, "max_bytes": 2400.0, "ca_w_total": 6, "max_reqs": 60.0},
        {"k": "fe80::1%eth0", "rs_w_total": 5, "max_bytes": 100.0, "ca_w_total": 6, "max_reqs": 100.0},
        {"k": "invalid", "rs_w_total": 5, "max_bytes": 100.0, "ca_w_total": 6, "max_reqs": 100.0},
    ]
    win_rows = bulk_win + special_win
    cand_ips = [str(r["k"]) for r in win_rows]

    with chdb_session.Session(path=str(tmp_path / f"r45_ip_{analyzer}")) as db:
        _seed_tables(db)
        v2_vals = []
        v1_vals = []
        for idx, (v2_ip, v1_ip, rs_b, ca_r, bid) in enumerate(sample_rows):
            ip_sql = "NULL" if v2_ip is None else f"toIPv6OrNull('{v2_ip}')"
            v2_vals.append(
                f"('svc1', '2026-12-29 10:00:{idx:02d}.000', '{bid}', {ip_sql}, '/p/{idx}', map(), 0, {rs_b}, {ca_r}, 404, '-', 'sid1')"
            )
            pub = "visible" if bid == _B_VIS else "pending"
            v1_vals.append(
                f"('svc1', '2026-12-29 10:00:{idx:02d}.000', '{bid}', '{pub}', '{v1_ip}', '/p/{idx}', "
                f"map('req_header_bytes', '{rs_b}', 'conn_requests', '{ca_r}', 'status', '404', 'referer', '-', 'edge_sid', 'sid1'), 0)"
            )
        db.query(f"INSERT INTO request_facts_v2 VALUES {', '.join(v2_vals)}")
        db.query(f"INSERT INTO request_facts VALUES {', '.join(v1_vals)}")

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
        io_v2_sql, io_v2_params = batches._build_ip_outlier_baseline(
            {"request_size_anomaly", "connection_abuse"},
            win_rows,
            filter_clause="",
            baseline_hours=2.0,
            baseline_start=_B_START,
            window_start=_W_START,
        )  # type: ignore[misc]
        assert "arrayFilter" not in io_v2_sql
        assert "toIPv6OrNull" not in io_v2_sql
        assert "assumeNotNull(client_ip) AS ip" in io_v2_sql
        assert "arrayConcat(" in io_v2_sql

        t0 = time.perf_counter()
        v2_io = _query(
            db,
            io_v2_sql,
            {"service_id": "svc1", "baseline_start": _B_START, "window_start": _W_START, **io_v2_params},
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        assert (time.perf_counter() - t0) < 5.0

        # Reference comparison against v1 (deduping ::ffff:198.51.100.1 -> 198.51.100.1 / 2001:0DB8::1 -> 2001:db8::1).
        v2_by_ip = {
            r["ip"]: (int(r["rs_b_total"]), int(r["rs_b_hi"]), int(r["ca_b_total"]), int(r["ca_b_hi"])) for r in v2_io
        }
        assert v2_by_ip == {
            "198.51.100.1": (2, 1, 2, 1),
            "0.0.0.0": (1, 1, 1, 1),
            "::": (1, 1, 1, 1),
            "2001:db8::1": (1, 1, 1, 1),
            "::1.2.3.4": (1, 1, 1, 1),
        }

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
        v1_norm_win = [
            {"k": "198.51.100.1", "rs_w_total": 5, "max_bytes": 1200.0, "ca_w_total": 6, "max_reqs": 90.0},
            {"k": "0.0.0.0", "rs_w_total": 5, "max_bytes": 1500.0, "ca_w_total": 6, "max_reqs": 60.0},
            {"k": "::", "rs_w_total": 5, "max_bytes": 1800.0, "ca_w_total": 6, "max_reqs": 60.0},
            {"k": "2001:db8::1", "rs_w_total": 5, "max_bytes": 2100.0, "ca_w_total": 6, "max_reqs": 60.0},
            {"k": "::1.2.3.4", "rs_w_total": 5, "max_bytes": 2400.0, "ca_w_total": 6, "max_reqs": 60.0},
        ]
        io_v1_sql, io_v1_params = batches._build_ip_outlier_baseline(
            {"request_size_anomaly", "connection_abuse"},
            bulk_win + v1_norm_win,
            filter_clause="",
            baseline_hours=2.0,
            baseline_start=_B_START,
            window_start=_W_START,
        )  # type: ignore[misc]
        v1_io = _query(
            db,
            io_v1_sql,
            {"service_id": "svc1", "baseline_start": _B_START, "window_start": _W_START, **io_v1_params},
            analyzer=analyzer,
            table="request_facts",
            use_v2=False,
        )
        v1_by_ip = {
            r["ip"]: (int(r["rs_b_total"]), int(r["rs_b_hi"]), int(r["ca_b_total"]), int(r["ca_b_hi"])) for r in v1_io
        }
        assert v2_by_ip == v1_by_ip

        # Verify _ip_candidate_in_clause on request_facts_v2 (used by batch_ip_abuse and standalone callers).
        ip_params: dict[str, Any] = {}
        ip_pred = batches._ip_candidate_in_clause(cand_ips, "cand_ip", ip_params, is_v2=True)
        assert "arrayFilter" not in ip_pred and "toIPv6OrNull" not in ip_pred
        assert "arrayConcat(" in ip_pred
        got = _query(
            db,
            f"SELECT {batches._column_expr('ip', 'request_facts_v2')} AS ip "
            f"FROM request_facts_v2 PREWHERE service_id={{service_id:String}} AND ({ip_pred}) "
            f"WHERE batch_id = toUUID('{_B_VIS}')",
            {"service_id": "svc1", **ip_params},
            analyzer=analyzer,
            table="request_facts_v2",
            use_v2=True,
        )
        assert sorted(r["ip"] for r in got) == sorted(
            ["198.51.100.1", "198.51.100.1", "0.0.0.0", "::", "2001:db8::1", "::1.2.3.4"]
        )


@pytest.mark.parametrize("analyzer", [0, 1])
def test_ip_v2_in_subquery_preserves_bloom_filter_pruning(tmp_path: Path, analyzer: int) -> None:
    with chdb_session.Session(path=str(tmp_path / f"r45_bloom_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE rf_bloom ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), "
            "client_ip Nullable(IPv6), "
            "INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp) SETTINGS index_granularity = 1000"
        )
        db.query(
            "INSERT INTO rf_bloom SELECT 'svc1', "
            "toDateTime64('2026-12-29 09:00:00.000', 3, 'UTC') + INTERVAL number SECOND, "
            "if(number = 5000, toIPv6('::ffff:198.51.100.7'), "
            "toIPv6(concat('::ffff:10.0.', toString((number DIV 256) % 256), '.', toString(number % 256)))) "
            "FROM numbers(10000)"
        )
        params: dict[str, Any] = {"service_id": "svc1"}
        pred = batches._ip_candidate_in_clause(["198.51.100.7"], "cand_ip", params, is_v2=True)
        plan = str(
            db.query(
                f"EXPLAIN indexes = 1 SELECT count() FROM rf_bloom PREWHERE service_id={{service_id:String}} AND {pred} "
                f"SETTINGS enable_analyzer={analyzer}",
                "TabSeparated",
                params=params,
            )
        )
        assert "idx_client_ip" in plan
        assert "Granules: 4/10" in plan
