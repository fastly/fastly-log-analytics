from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.clickhouse.params import _date_value
from backend.high_scale.insights import batches
from backend.high_scale.insights.sql_queries import (
    BaselineSamplePlan,
    _column_expr,
    _pk_range_or_expr,
    build_pk_time_sample_clause,
    rewrite_materialized_cf,
    split_visible_fact_clauses,
)
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres


def _old_build_ip_outlier_fallback(
    active: set[str],
    *,
    filter_clause: str = "",
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    window_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    stride = max(1, row_sample_stride)
    ip_hash_pre = f"{ip_not_empty} AND cityHash64({ip_expr}) % {stride} = 0" if stride > 1 else ""
    b_stride, _, b_scale = batches._baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = batches._window_sample_stride(window_hours)
    w_scale = "" if window_sample_plan is not None else (f" * {w_stride}" if w_stride > 1 else "")
    w_plan_windows = list(window_sample_plan[0]) if window_sample_plan is not None else []
    has_rs = "request_size_anomaly" in active
    has_ca = "connection_abuse" in active
    if not has_rs and not has_ca:
        has_rs = has_ca = True
    sp_proj: list[tuple[str, str]] = [("ip", ip_expr)]
    non_empty_parts: list[str] = []
    pos_parts: list[str] = []
    agg_cols = ["ip"]
    having_parts: list[str] = []
    if has_rs:
        sp_proj.append(("rs_val", _column_expr("req_header_bytes", table)))
        non_empty_parts.append(
            "isNotNull(`_cf_req_header_bytes`)" if is_v2 else "custom_fields['req_header_bytes'] != ''"
        )
        pos_parts.append("rs_val > 0")
        agg_cols.extend(
            [
                "maxIf(rs_val, is_w AND rs_val > 0) AS max_bytes",
                "avgIf(rs_val, is_w AND rs_val > 0) AS avg_bytes",
                f"countIf(is_w AND rs_val > 0){w_scale} AS rs_w_total",
                "quantileTDigestIf(0.95)(rs_val, is_b AND rs_val > 0) AS rs_b_p95",
                f"countIf(is_b AND rs_val > 0){b_scale} AS rs_b_total",
            ]
        )
        having_parts.append("(rs_w_total >= 3 AND rs_b_total > 0 AND max_bytes > rs_b_p95 * 3)")
    if has_ca:
        sp_proj.append(("ca_val", _column_expr("conn_requests", table)))
        non_empty_parts.append("isNotNull(`_cf_conn_requests`)" if is_v2 else "custom_fields['conn_requests'] != ''")
        pos_parts.append("ca_val > 0")
        agg_cols.extend(
            [
                "maxIf(ca_val, is_w AND ca_val > 0) AS max_reqs",
                "avgIf(ca_val, is_w AND ca_val > 0) AS avg_reqs",
                f"countIf(is_w AND ca_val > 0){w_scale} AS ca_w_total",
                "quantileTDigestIf(0.95)(ca_val, is_b AND ca_val > 0) AS ca_b_p95",
                f"countIf(is_b AND ca_val > 0){b_scale} AS ca_b_total",
            ]
        )
        having_parts.append("(ca_w_total >= 5 AND ca_b_total > 0 AND max_reqs >= 50 AND max_reqs > ca_b_p95 * 3)")
    sp_non_empty = non_empty_parts[0] if len(non_empty_parts) == 1 else f"({' OR '.join(non_empty_parts)})"
    sp_pos = pos_parts[0] if len(pos_parts) == 1 else f"({' OR '.join(pos_parts)})"
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    win_sample = (
        f" AND {_pk_range_or_expr(w_plan_windows)}"
        if w_plan_windows
        else build_pk_time_sample_clause(
            w_stride=1 if window_sample_plan is not None else w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
    )
    min_w_rows = 3 if has_rs else 5
    win_where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    win_where = f" WHERE {' AND '.join(win_where_parts)}" if win_where_parts else ""
    win_having = (
        "" if (window_sample_plan is None and w_stride >= min_w_rows) else f" HAVING count(){w_scale} >= {min_w_rows}"
    )
    win_ips = (
        f"SELECT client_ip FROM {table} "
        f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample} "
        f"AND ({ip_hash_pre or ip_not_empty}){win_where} "
        f"GROUP BY client_ip{win_having}"
    )
    sp_row_filter = f"client_ip IN ({win_ips})"
    sp_pre = f"{sp_non_empty} AND {ip_hash_pre}" if ip_hash_pre else f"{sp_non_empty} AND {ip_not_empty}"
    cte, _ = batches._base_cte(
        "ip_outlier",
        sp_proj,
        row_filter=sp_row_filter,
        prewhere_clause=sp_pre,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=1 if window_sample_plan is not None else w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        window_sample_plan=window_sample_plan,
        split_batch_fence=True,
    )
    return f"{cte} SELECT {', '.join(agg_cols)} FROM base WHERE {sp_pos} GROUP BY ip HAVING {' OR '.join(having_parts)}"


def _run_chdb(
    db: Any, sql: str, params: dict[str, Any], *, analyzer: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    parsed = json.loads(raw)
    return list(parsed["data"]), dict(parsed.get("statistics") or {})


def _setup_tables(db: Any, *, use_v2: bool, b_vis: str, b_pend: str) -> str:
    table = "request_facts_v2" if use_v2 else "request_facts"
    db.query("SET session_timezone = 'UTC'")
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(
        f"INSERT INTO high_scale_batch_publications VALUES "
        f"('svc1', 'request', 1, '{b_vis}', 'visible', 1), "
        f"('svc1', 'request', 1, '{b_pend}', 'pending', 1)"
    )
    if use_v2:
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), country LowCardinality(String), "
            "custom_fields Map(String, String), "
            "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
    else:
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
    return table


def _row_sql(
    ts_epoch: int,
    bid: str,
    state: str,
    ip: str | None,
    rs: int | str | None,
    ca: int | str | None,
    *,
    use_v2: bool,
    country: str = "US",
) -> str:
    ts = datetime.fromtimestamp(ts_epoch, UTC).strftime("%Y-%m-%d %H:%M:%S.000")
    cf_parts: list[str] = []
    if rs is not None:
        cf_parts.append(f"'req_header_bytes', '{rs}'")
    if ca is not None:
        cf_parts.append(f"'conn_requests', '{ca}'")
    cf_sql = f"map({', '.join(cf_parts)})"
    if use_v2:
        ip_sql = "NULL" if ip is None else (f"toIPv6('{ip}')" if ":" in ip else f"toIPv6('::ffff:{ip}')")
        rs_sql = "NULL" if (rs is None or not isinstance(rs, int)) else str(rs)
        ca_sql = "NULL" if (ca is None or not isinstance(ca, int)) else str(ca)
        return f"('svc1', '{ts}', '{bid}', '{state}', {ip_sql}, '{country}', {cf_sql}, {rs_sql}, {ca_sql})"
    ip_sql = "''" if ip is None else f"'{ip}'"
    return f"('svc1', '{ts}', '{bid}', '{state}', {ip_sql}, '{country}', {cf_sql})"


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_ip_outlier_fallback_parity_and_edges(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    w_ts = int(w_start.timestamp())
    b_ts = int(b_start.timestamp())
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    with chdb_session.Session(path=str(tmp_path / f"r31_io_{int(use_v2)}_{analyzer}")) as db:
        table = _setup_tables(db, use_v2=use_v2, b_vis=b_vis, b_pend=b_pend)
        rows_sql: list[str] = []

        def add(
            ts: int,
            ip: str | None,
            rs: int | str | None,
            ca: int | str | None,
            *,
            bid: str = b_vis,
            state: str = "visible",
            country: str = "US",
        ) -> None:
            rows_sql.append(_row_sql(ts, bid, state, ip, rs, ca, use_v2=use_v2, country=country))

        # rs-only outlier (ca_w_total == 3 < 5 so NEW must skip ca baseline TDigest).
        add(b_ts + 10, "198.51.100.1", 200, 10)
        add(b_ts + 11, "198.51.100.1", 200, 10)
        add(w_ts + 10, "198.51.100.1", 601, 5)
        add(w_ts + 11, "198.51.100.1", 200, 5)
        add(w_ts + 12, "198.51.100.1", 300, 5)

        # rs exact threshold miss (600 == 200 * 3).
        add(b_ts + 20, "198.51.100.2", 200, 10)
        for i in range(3):
            add(w_ts + 20 + i, "198.51.100.2", 600 if i == 0 else 200, 5)

        # rs_w_total == 2 miss (3rd row has 0 / non-numeric).
        add(b_ts + 30, "198.51.100.3", 100, 10)
        add(w_ts + 30, "198.51.100.3", 1000, 10)
        add(w_ts + 31, "198.51.100.3", 1000, 10)
        add(w_ts + 32, "198.51.100.3", 0, 10)
        add(w_ts + 33, "198.51.100.3", "abc", 10)

        # conn-only outlier with 4 small rows + 1 row == 50 (exact min max_reqs).
        add(b_ts + 40, "198.51.100.4", 200, 16)
        add(w_ts + 40, "198.51.100.4", 200, 50)
        for i in range(4):
            add(w_ts + 41 + i, "198.51.100.4", 200, 10)

        # conn miss: max_reqs == 49.
        add(b_ts + 50, "198.51.100.5", 200, 5)
        add(w_ts + 50, "198.51.100.5", 200, 49)
        for i in range(4):
            add(w_ts + 51 + i, "198.51.100.5", 200, 10)

        # conn miss: max_reqs == 50, baseline p95 == 17 (17 * 3 = 51 > 50).
        add(b_ts + 60, "198.51.100.6", 200, 17)
        add(w_ts + 60, "198.51.100.6", 200, 50)
        for i in range(4):
            add(w_ts + 61 + i, "198.51.100.6", 200, 10)

        # conn miss: ca_w_total == 4 (5th row NULL/non-numeric).
        add(b_ts + 70, "198.51.100.7", 200, 5)
        for i in range(4):
            add(w_ts + 70 + i, "198.51.100.7", 200, 80)
        add(w_ts + 74, "198.51.100.7", 200, "bad")

        # Dual IPv6 outlier.
        add(b_ts + 80, "2001:db8::1", 100, 5)
        add(w_ts + 80, "2001:db8::1", 900, 90)
        for i in range(4):
            add(w_ts + 81 + i, "2001:db8::1", 200, 10)

        # Pending-batch rows and NULL/empty client_ip must be ignored.
        add(b_ts + 90, "198.51.100.8", 100, 5)
        for i in range(3):
            add(w_ts + 90 + i, "198.51.100.8", 9000, 900, bid=b_pend, state="pending")
        add(b_ts + 95, None, 100, 5)
        for i in range(5):
            add(w_ts + 95 + i, None, 9000, 900)

        # Country-filtered outlier (only outlier in CA, excluded under country='US').
        add(b_ts + 100, "198.51.100.9", 100, 5, country="CA")
        for i in range(5):
            add(w_ts + 100 + i, "198.51.100.9", 5000, 500, country="CA")

        # Zero-metric noise rows + baseline-only IP.
        for i in range(5):
            add(w_ts + 120 + i, "198.51.100.10", None, None)
            add(b_ts + 120 + i, "198.51.100.11", 100, 5)

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows_sql))
        params: dict[str, Any] = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }

        for active, filter_clause, expected_rs, expected_ca in (
            (
                {"request_size_anomaly", "connection_abuse"},
                "",
                {"198.51.100.1", "2001:db8::1", "198.51.100.9"},
                {"198.51.100.4", "2001:db8::1", "198.51.100.9"},
            ),
            (
                {"request_size_anomaly", "connection_abuse"},
                "country = 'US'",
                {"198.51.100.1", "2001:db8::1"},
                {"198.51.100.4", "2001:db8::1"},
            ),
            (
                {"request_size_anomaly"},
                "",
                {"198.51.100.1", "2001:db8::1", "198.51.100.9"},
                set(),
            ),
            (
                {"connection_abuse"},
                "",
                set(),
                {"198.51.100.4", "2001:db8::1", "198.51.100.9"},
            ),
            (
                {"request_size_anomaly", "connection_abuse"},
                "country = 'ZZ'",
                set(),
                set(),
            ),
            (
                set(),
                "",
                {"198.51.100.1", "2001:db8::1", "198.51.100.9"},
                {"198.51.100.4", "2001:db8::1", "198.51.100.9"},
            ),
        ):
            old_sql = rewrite_materialized_cf(
                _old_build_ip_outlier_fallback(
                    active,
                    filter_clause=filter_clause,
                    baseline_hours=2.0,
                    window_hours=1.0,
                    baseline_start=b_start,
                    window_start=w_start,
                    window_end=now,
                ),
                params,
                use_cf=use_v2,
                table=table,
            )
            new_sql, src = batches._build_ip_outlier(
                active,
                present=set(ALL_FIELDS),
                rollup_span=None,
                filter_clause=filter_clause,
                baseline_hours=2.0,
                window_hours=1.0,
                candidates={"ip": None},
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            assert src == "fact"
            new_sql = rewrite_materialized_cf(new_sql, params, use_cf=use_v2, table=table)
            old_rows, _ = _run_chdb(db, old_sql, params, analyzer=analyzer)
            new_rows, _ = _run_chdb(db, new_sql, params, analyzer=analyzer)

            old_ext = batches._extract_ip_outlier(old_rows, active, window_hours=1.0, baseline_hours=2.0)
            new_ext = batches._extract_ip_outlier(new_rows, active, window_hours=1.0, baseline_hours=2.0)
            assert new_ext == old_ext
            assert {r[0] for r in new_ext["request_size_anomaly"]} == expected_rs
            assert {r[0] for r in new_ext["connection_abuse"]} == expected_ca

            if active == {"request_size_anomaly", "connection_abuse"} and not filter_clause:
                by_ip_new = {str(r["ip"]): r for r in new_rows}
                assert int(by_ip_new["198.51.100.1"]["ca_b_total"]) == 0
                assert by_ip_new["198.51.100.1"]["ca_b_p95"] is None
                assert int(by_ip_new["198.51.100.1"]["ca_w_total"]) == 3


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_ip_outlier_fallback_overflow_and_sampling_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    w_ts = int(w_start.timestamp())
    b_ts = int(b_start.timestamp())
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    # Simulate candidate overflow (> 20,000 rows) triggering _build_ip_outlier() fallback.
    overflow_rows = [{"k": f"10.0.{i // 250}.{i % 250}"} for i in range(20001)]
    assert batches._parse_ip_outlier_candidates({"request_size_anomaly", "connection_abuse"}, overflow_rows) == {
        "ip": None
    }

    with chdb_session.Session(path=str(tmp_path / f"r31_ov_{int(use_v2)}_{analyzer}")) as db:
        table = _setup_tables(db, use_v2=use_v2, b_vis=b_vis, b_pend=b_pend)
        ts_b = datetime.fromtimestamp(b_ts, UTC).strftime("%Y-%m-%d %H:%M:%S")
        ts_w = datetime.fromtimestamp(w_ts, UTC).strftime("%Y-%m-%d %H:%M:%S")
        if use_v2:
            # 20,050 window IPs (exceeds _IP_OUTLIER_CANDIDATE_LIMIT) + 10k zero-metric noise IPs + outliers.
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_w}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "toIPv6(concat('::ffff:10.2.', toString(intDiv(number % 20050, 250)), '.', toString((number % 20050) % 250))), "
                "'US', map(), toUInt32(200 + (number % 50)), toUInt32(1 + (number % 10)) FROM numbers(20050)"
            )
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_b}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "toIPv6(concat('::ffff:10.2.', toString(intDiv(number % 20050, 250)), '.', toString((number % 20050) % 250))), "
                "'US', map(), toUInt32(200 + (number % 50)), toUInt32(1 + (number % 10)) FROM numbers(20050)"
            )
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_w}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "toIPv6(concat('::ffff:10.3.', toString(intDiv(number % 10000, 250)), '.', toString((number % 10000) % 250))), "
                "'US', map(), NULL, toUInt32(1 + (number % 5)) FROM numbers(10000)"
            )
        else:
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_w}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "concat('10.2.', toString(intDiv(number % 20050, 250)), '.', toString((number % 20050) % 250)), "
                "'US', map('req_header_bytes', toString(200 + (number % 50)), 'conn_requests', toString(1 + (number % 10))) "
                "FROM numbers(20050)"
            )
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_b}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "concat('10.2.', toString(intDiv(number % 20050, 250)), '.', toString((number % 20050) % 250)), "
                "'US', map('req_header_bytes', toString(200 + (number % 50)), 'conn_requests', toString(1 + (number % 10))) "
                "FROM numbers(20050)"
            )
            db.query(
                f"INSERT INTO {table} "
                f"SELECT 'svc1', toDateTime64('{ts_w}', 3, 'UTC') + toIntervalSecond(number % 300), "
                f"toUUID('{b_vis}'), 'visible', "
                "concat('10.3.', toString(intDiv(number % 10000, 250)), '.', toString((number % 10000) % 250)), "
                "'US', map('conn_requests', toString(1 + (number % 5))) FROM numbers(10000)"
            )

        # Outliers placed inside the sampled 0th 300s block of baseline (b_ts) and window (w_ts).
        outliers_sql = [
            _row_sql(b_ts + 1, b_vis, "visible", "198.51.100.41", 200, 5, use_v2=use_v2),
            _row_sql(w_ts + 1, b_vis, "visible", "198.51.100.41", 1200, 5, use_v2=use_v2),
            _row_sql(b_ts + 2, b_vis, "visible", "198.51.100.42", 200, 10, use_v2=use_v2),
            _row_sql(w_ts + 2, b_vis, "visible", "198.51.100.42", 200, 80, use_v2=use_v2),
            _row_sql(w_ts + 3, b_vis, "visible", "198.51.100.42", 200, 10, use_v2=use_v2),
        ]
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(outliers_sql))

        params: dict[str, Any] = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }
        active = {"request_size_anomaly", "connection_abuse"}
        old_sql = rewrite_materialized_cf(
            _old_build_ip_outlier_fallback(
                active,
                baseline_hours=168.0,
                window_hours=24.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            ),
            params,
            use_cf=use_v2,
            table=table,
        )
        new_sql, _ = batches._build_ip_outlier(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        new_sql = rewrite_materialized_cf(new_sql, params, use_cf=use_v2, table=table)

        old_rows, old_stats = _run_chdb(db, old_sql, params, analyzer=analyzer)
        new_rows, new_stats = _run_chdb(db, new_sql, params, analyzer=analyzer)
        assert batches._extract_ip_outlier(new_rows, active, window_hours=24.0, baseline_hours=168.0) == (
            batches._extract_ip_outlier(old_rows, active, window_hours=24.0, baseline_hours=168.0)
        )
        ext = batches._extract_ip_outlier(new_rows, active, window_hours=24.0, baseline_hours=168.0)
        assert {r[0] for r in ext["request_size_anomaly"]} == {"198.51.100.41"}
        assert {r[0] for r in ext["connection_abuse"]} == {"198.51.100.42"}
        assert int(new_stats["rows_read"]) < int(old_stats["rows_read"])


def test_ip_outlier_fallback_sql_structure(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    for use_v2 in (False, True):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
        sql, src = batches._build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert src == "fact"
        assert sql.startswith("/* insight:batch_ip_outlier */ WITH win AS (")
        assert sql.count("INNER JOIN win AS w") == 1
        assert sql.count("FROM win") == 0
        win_part, base_part = sql.split(") SELECT ", 1)
        assert "HAVING rs_w_total >= 3 OR (ca_w_total >= 5 AND max_reqs >= 50)" in win_part
        assert "quantileTDigestIf(0.95)(b.rs_val, w.rs_w_total >= 3 AND b.rs_val > 0)" in base_part
        assert "quantileTDigestIf(0.95)(b.ca_val, w.ca_w_total >= 5 AND w.max_reqs >= 50 AND b.ca_val > 0)" in base_part
        assert "event_timestamp < {window_start:DateTime64(3)}" in base_part
        assert "{window_end:DateTime64(3)}" not in base_part
        for branch in (win_part, base_part):
            pre, where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
            assert "batch_id" in where or "high_scale_batch_publications" in where
