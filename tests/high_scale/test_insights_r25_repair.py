"""Focused chDB and unit tests for R25 High-Scale repair bloat and coverage pruning fixes."""

from __future__ import annotations

import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from chdb import session as chs

from backend.high_scale.insights import rollup, rollup_backfill

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r25"
_OTHER_SVC = "svc-other"


def _render_sql(sql: str, params: dict[str, Any]) -> str:
    def _sub(match: re.Match[str]) -> str:
        name, ch_type = match.group(1), match.group(2)
        val = params[name]
        if isinstance(val, datetime):
            utc = val.astimezone(UTC)
            return f"toDateTime64('{utc.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        if ch_type in ("Int64", "Int32", "UInt64", "UInt32"):
            return str(int(val))
        if ch_type == "Float64":
            return repr(float(val))
        escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"

    return re.sub(r"\{([A-Za-z0-9_]+):([^}]+)\}", _sub, sql)


class _ChdbClient:
    def __init__(self, session: Any, *, analyzer: int = 1, join_use_nulls: int = 0) -> None:
        self._session = session
        self._analyzer = analyzer
        self._join_use_nulls = join_use_nulls
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        q_params = dict(params or {})
        self.calls.append((sql, q_params))
        rendered = _render_sql(sql, q_params)
        if rendered.lstrip().upper().startswith("ALTER "):
            q = rendered
        else:
            q = f"{rendered} SETTINGS enable_analyzer={self._analyzer}, join_use_nulls={self._join_use_nulls}"
        raw = self._session.query(q, "JSONEachRow").data().strip()
        if not raw:
            return []
        return [json.loads(line) for line in raw.splitlines() if line.strip()]


def _create_tables(session: Any) -> None:
    rcols = (
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), shape LowCardinality(String), "
        "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), url String, "
        "country LowCardinality(String), cf_status LowCardinality(String), cf_cache LowCardinality(String), "
        "cf_transport LowCardinality(String), cf_ost LowCardinality(String), cf_p_type LowCardinality(String), "
        "cf_method LowCardinality(String), cf_c_type LowCardinality(String), cf_c_speed LowCardinality(String), "
        "cf_city LowCardinality(String), cf_region LowCardinality(String), cf_asn LowCardinality(String), "
        "cf_ua LowCardinality(String), cf_referer LowCardinality(String), cf_waf_sig LowCardinality(String), "
        "request_count Float64, row_count UInt64"
    )
    order = (
        "(service_id, shape, bucket_start, batch_id, publication_state, url, country, "
        "cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, "
        "cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig)"
    )
    session.query(
        "CREATE TABLE high_scale_batch_publications ("
        "batch_id UUID, service_id String, domain String, generation UInt64, batch_digest String, "
        "expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, domain, batch_id)"
    )
    session.query(
        f"CREATE TABLE request_insight_hourly_v2 ({rcols}) "
        f"ENGINE = SummingMergeTree() PARTITION BY toYYYYMMDD(bucket_start) ORDER BY {order}"
    )
    session.query(
        f"CREATE TABLE request_insight_hourly_v2_repair ({rcols}, repair_generation UInt64, source_checksum String) "
        f"ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) ORDER BY {order}"
    )
    session.query(
        "CREATE TABLE request_insight_hourly_v2_repair_marker ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), batch_id UUID, "
        "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0, written_at UInt64 DEFAULT 0"
        ") ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) "
        "ORDER BY (service_id, bucket_start, batch_id)"
    )
    session.query(
        "CREATE TABLE request_insight_hourly_settled_v1 ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), shape LowCardinality(String), "
        "url String, country LowCardinality(String), cf_status LowCardinality(String), cf_cache LowCardinality(String), "
        "cf_transport LowCardinality(String), cf_ost LowCardinality(String), cf_p_type LowCardinality(String), "
        "cf_method LowCardinality(String), cf_c_type LowCardinality(String), cf_c_speed LowCardinality(String), "
        "cf_city LowCardinality(String), cf_region LowCardinality(String), cf_asn LowCardinality(String), "
        "cf_ua LowCardinality(String), cf_referer LowCardinality(String), cf_waf_sig LowCardinality(String), "
        "generation UInt64, request_count Float64, row_count UInt64"
        ") ENGINE = MergeTree() PARTITION BY toYYYYMMDD(bucket_start) "
        "ORDER BY (service_id, shape, bucket_start, generation, url, country, cf_status, cf_cache, "
        "cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, "
        "cf_asn, cf_ua, cf_referer, cf_waf_sig)"
    )
    session.query(
        "CREATE TABLE request_insight_hourly_settled_v1_marker ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), generation UInt64, "
        "source_rows UInt64, batch_checksum UInt64, source_digest String, built_at UInt64"
        ") ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, bucket_start)"
    )
    session.query(
        "CREATE VIEW request_insight_hourly_v2_effective AS "
        "WITH latest_markers AS ("
        "SELECT service_id, bucket_start, batch_id, repair_generation "
        "FROM request_insight_hourly_v2_repair_marker FINAL"
        ") "
        "SELECT b.* FROM request_insight_hourly_v2 AS b "
        "WHERE (b.service_id, b.bucket_start, b.batch_id) NOT IN "
        "(SELECT service_id, bucket_start, batch_id FROM latest_markers) "
        "UNION ALL "
        "SELECT r.service_id, r.bucket_start, r.shape, r.batch_id, r.publication_state, r.url, r.country, "
        "r.cf_status, r.cf_cache, r.cf_transport, r.cf_ost, r.cf_p_type, r.cf_method, r.cf_c_type, "
        "r.cf_c_speed, r.cf_city, r.cf_region, r.cf_asn, r.cf_ua, r.cf_referer, r.cf_waf_sig, "
        "r.request_count, r.row_count "
        "FROM request_insight_hourly_v2_repair AS r FINAL "
        "INNER JOIN latest_markers AS m ON r.service_id = m.service_id AND r.bucket_start = m.bucket_start "
        "AND r.batch_id = m.batch_id AND r.repair_generation = m.repair_generation"
    )


def _norm_rows(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return sorted(tuple(sorted(row.items())) for row in rows)


def _norm_cov(rows: list[dict[str, Any]]) -> list[tuple[str, int, int, int]]:
    return sorted((str(r["shape"]), int(r["hour"]), int(r["covered_rows"]), int(r["batch_checksum"])) for r in rows)


def test_scoped_effective_rollup_prewhere_tuple_in_and_post_final_join(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    sql = rollup.scoped_effective_rollup_from_sql(
        "url_cache", "start", "end", columns=("url", "cf_cache", "request_count")
    )
    repair_branch = sql.split("FROM request_insight_hourly_v2_repair FINAL", 1)[1]
    prewhere_part, after_prewhere = repair_branch.split(" WHERE ", 1)
    assert "(bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in prewhere_part
    assert "repair_generation" not in prewhere_part
    assert "INNER JOIN latest_markers AS m" in after_prewhere
    assert "r.repair_generation = m.repair_generation" in after_prewhere

    session = chs.Session(str(tmp_path / "r25_eff"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r25_eff")
    session.query("USE r25_eff")
    _create_tables(session)
    b_clean = "00000000-0000-0000-0000-000000000101"
    b_rep = "00000000-0000-0000-0000-000000000102"
    b_unmarked_newer = "00000000-0000-0000-0000-000000000103"
    b_orphan = "00000000-0000-0000-0000-000000000104"
    b_tomb = "00000000-0000-0000-0000-000000000105"
    for bid in (b_clean, b_rep, b_unmarked_newer, b_orphan, b_tomb):
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
        )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{b_clean}','visible','/a','HIT',5.0,5),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_rep}','visible','/b','HIT',9.0,9),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_unmarked_newer}','visible','/c','HIT',4.0,4),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_orphan}','visible','/d','MISS',3.0,3),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_tomb}','visible','/e','PASS',8.0,8)"
    )
    start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    params = {"service_id": _SVC, "start": start, "end": end}
    eff_from = rollup.scoped_effective_rollup_from_sql(
        "url_cache", "start", "end", columns=("url", "cf_cache", "request_count")
    )
    scoped_q = f"SELECT url, cf_cache, sum(request_count) AS rc FROM {eff_from} GROUP BY url, cf_cache"
    view_q = (
        "SELECT url, cf_cache, sum(request_count) AS rc FROM request_insight_hourly_v2_effective "
        "WHERE service_id={service_id:String} AND shape='url_cache' "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
        "GROUP BY url, cf_cache"
    )

    # Empty latest_markers parity.
    for analyzer in (0, 1):
        for nulls in (0, 1):
            c = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            assert _norm_rows(c.execute(scoped_q, params)) == _norm_rows(c.execute(view_q, params))

    # Populate repairs: duplicate winning gen 2, stale gen 1, unmarked newer gen 2 on b_unmarked_newer,
    # orphan repair on b_orphan, and tombstone marker on b_tomb.
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count, repair_generation, source_checksum) VALUES "
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_rep}','visible','/b','HIT',99.0,99,1,'cs1'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_rep}','visible','/b','MISS',7.0,7,2,'cs2'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_rep}','visible','/b','MISS',7.0,7,2,'cs2'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_unmarked_newer}','visible','/c','PASS',11.0,11,1,'cs1'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_unmarked_newer}','visible','/c','PASS',999.0,999,2,'unmarked'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_orphan}','visible','/d','HIT',77.0,77,1,'orphan'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_tomb}','visible','/e','PASS',88.0,88,1,'old')"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{_SVC}','2026-12-20 11:00:00','{b_rep}',1,'cs1',1000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_rep}',2,'cs2',2000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_unmarked_newer}',1,'cs1',1000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_tomb}',1,'old',1000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_tomb}',2,'absent',2000)"
    )

    for analyzer in (0, 1):
        for nulls in (0, 1):
            c = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            got = _norm_rows(c.execute(scoped_q, params))
            want = _norm_rows(c.execute(view_q, params))
            assert got == want, (analyzer, nulls, got, want)
            assert {(r["url"], r["cf_cache"], r["rc"]) for r in c.execute(scoped_q, params)} == {
                ("/a", "HIT", 5),
                ("/b", "MISS", 7),
                ("/d", "MISS", 3),
            }
        plan = session.query(
            f"EXPLAIN actions=1 {_render_sql(scoped_q, params)} SETTINGS enable_analyzer={analyzer}"
        ).data()
        repair_plan = plan.split("request_insight_hourly_v2_repair)", 1)[1]
        assert "FINAL: 1" in repair_plan, (analyzer, plan)
        prewhere_line = next(line for line in repair_plan.splitlines() if "Prewhere filter column:" in line)
        assert "tuple(bucket_start, batch_id) IN" in prewhere_line, (analyzer, prewhere_line)
        assert "repair_generation" not in prewhere_line, (analyzer, prewhere_line)
        assert "repair_generation" in plan, (analyzer, plan)


def test_coverage_sql_for_spans_settled_hours_validation_and_chdb_parity(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    h0 = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
    h1 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    h3 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    h0_ts, h1_ts, h2_ts, h3_ts = int(h0.timestamp()), int(h1.timestamp()), int(h2.timestamp()), int(h3.timestamp())

    # Default parameters remain unchanged for existing callers.
    assert rollup.coverage_sql_for_spans([(h0_ts, h2_ts)], scoped_effective=True) == rollup.coverage_sql_for_spans(
        [(h0_ts, h2_ts)],
        scoped_effective=True,
        settled_hours=None,
        unsettled_spans=None,
    )

    with pytest.raises(ValueError, match="only supported for ROLLUP_TABLE"):
        rollup.coverage_sql_for_spans(
            [(h0_ts, h2_ts)],
            table=rollup.ROLLUP_BASE_TABLE,
            settled_hours=[(h0_ts, 10)],
            unsettled_spans=[(h1_ts, h2_ts)],
        )
    with pytest.raises(ValueError, match="must be positive"):
        rollup.coverage_sql_for_spans([(h0_ts, h2_ts)], settled_hours=[(h0_ts, 0)], unsettled_spans=[(h1_ts, h2_ts)])
    with pytest.raises(ValueError, match="unsettled_spans is required"):
        rollup.coverage_sql_for_spans([(h0_ts, h2_ts)], settled_hours=[(h0_ts, 10)])
    with pytest.raises(ValueError, match="At least one"):
        rollup.coverage_sql_for_spans([(h0_ts, h2_ts)], settled_hours=[], unsettled_spans=[])

    # 100% settled skips base, repair, and repair_marker completely.
    all_settled_sql = rollup.coverage_sql_for_spans(
        [(h0_ts, h1_ts)],
        scoped_effective=True,
        settled_hours=[(h0_ts, 100)],
        unsettled_spans=[],
    )
    assert rollup.ROLLUP_BASE_TABLE not in all_settled_sql
    assert rollup.ROLLUP_REPAIR_TABLE not in all_settled_sql
    assert rollup.ROLLUP_REPAIR_MARKER_TABLE not in all_settled_sql
    assert rollup.SETTLED_ROLLUP_MARKER_TABLE in all_settled_sql

    session = chs.Session(str(tmp_path / "r25_cov"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r25_cov")
    session.query("USE r25_cov")
    _create_tables(session)
    b1 = "00000000-0000-0000-0000-000000000201"
    b2 = "00000000-0000-0000-0000-000000000202"
    for bid in (b1, b2):
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
        )
    cs_b1 = int(
        json.loads(session.query(f"SELECT toString(cityHash64(toUUID('{b1}'))) AS c", "JSONEachRow").data())["c"]
    )
    cs_b2 = int(
        json.loads(session.query(f"SELECT toString(cityHash64(toUUID('{b2}'))) AS c", "JSONEachRow").data())["c"]
    )
    mask64 = (1 << 64) - 1
    # h0 (settled, gen=100): repaired batch b1 has 6 rows (base had 2 rows).
    # h1 (settled empty, gen=101): 0 rows.
    # h2 (unsettled): b1 clean 3 rows + b2 repaired 5 rows (base had 1 row, stale gen 1 had 99).
    values: list[str] = []
    for shape in rollup.ROLLUP_SHAPES:
        values.append(f"('{_SVC}','2026-12-20 09:00:00','{shape}','{b1}','visible','/',2.0,2)")
        values.append(f"('{_SVC}','2026-12-20 11:00:00','{shape}','{b1}','visible','/',3.0,3)")
        values.append(f"('{_SVC}','2026-12-20 11:00:00','{shape}','{b2}','visible','/',1.0,1)")
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, request_count, row_count) VALUES "
        + ", ".join(values)
    )
    rep_values: list[str] = []
    for shape in rollup.ROLLUP_SHAPES:
        rep_values.append(f"('{_SVC}','2026-12-20 09:00:00','{shape}','{b1}','visible','/',6.0,6,1,'cs0')")
        rep_values.append(f"('{_SVC}','2026-12-20 11:00:00','{shape}','{b2}','visible','/',99.0,99,1,'old')")
        rep_values.append(f"('{_SVC}','2026-12-20 11:00:00','{shape}','{b2}','visible','/',5.0,5,2,'new')")
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, request_count, row_count, repair_generation, source_checksum) VALUES "
        + ", ".join(rep_values)
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{_SVC}','2026-12-20 09:00:00','{b1}',1,'cs0',1000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b2}',1,'old',1000),"
        f"('{_SVC}','2026-12-20 11:00:00','{b2}',2,'new',2000)"
    )
    h0_checksum = (cs_b1 * 6) & mask64
    h2_checksum = (cs_b1 * 3 + cs_b2 * 5) & mask64
    # Include a duplicate marker insert at gen 100 to verify DISTINCT deduplication.
    session.query(
        "INSERT INTO request_insight_hourly_settled_v1_marker VALUES "
        f"('{_SVC}','2026-12-20 09:00:00',100,6,{h0_checksum},'d0',5000),"
        f"('{_SVC}','2026-12-20 09:00:00',100,6,{h0_checksum},'d0',5000),"
        f"('{_SVC}','2026-12-20 10:00:00',101,0,0,'d1',5000)"
    )
    params = {"service_id": _SVC, "coverage_start": h0, "coverage_end": h3}
    full_sql = rollup.coverage_sql_for_spans([(h0_ts, h3_ts)], scoped_effective=True)
    mixed_scoped_sql = rollup.coverage_sql_for_spans(
        [(h0_ts, h3_ts)],
        scoped_effective=True,
        settled_hours=[(h0_ts, 100), (h1_ts, 101)],
        unsettled_spans=[(h2_ts, h3_ts)],
    )
    mixed_view_sql = rollup.coverage_sql_for_spans(
        [(h0_ts, h3_ts)],
        scoped_effective=False,
        settled_hours=[(h0_ts, 100), (h1_ts, 101)],
        unsettled_spans=[(h2_ts, h3_ts)],
    )
    stale_gen_sql = rollup.coverage_sql_for_spans(
        [(h0_ts, h1_ts)],
        scoped_effective=True,
        settled_hours=[(h0_ts, 999)],
        unsettled_spans=[],
    )

    for analyzer in (0, 1):
        for nulls in (0, 1):
            c = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            want = _norm_cov(c.execute(full_sql, params))
            got_scoped = _norm_cov(c.execute(mixed_scoped_sql, params))
            got_view = _norm_cov(c.execute(mixed_view_sql, params))
            assert got_scoped == want, (analyzer, nulls, got_scoped, want)
            assert got_view == want, (analyzer, nulls, got_view, want)
            assert len(want) == 2 * len(rollup.ROLLUP_SHAPES)
            assert all(r[2] == 6 and r[3] == h0_checksum for r in want if r[1] == h0_ts)
            assert all(r[2] == 8 and r[3] == h2_checksum for r in want if r[1] == h2_ts)
            assert c.execute(all_settled_sql, {"service_id": _SVC, "coverage_start": h0, "coverage_end": h1})
            assert c.execute(stale_gen_sql, {"service_id": _SVC, "coverage_start": h0, "coverage_end": h1}) == []
        plan = session.query(
            f"EXPLAIN actions=1 {_render_sql(mixed_scoped_sql, params)} SETTINGS enable_analyzer={analyzer}",
            "TSV",
        ).data()
        repair_plan = plan.split("request_insight_hourly_v2_repair)", 1)[1]
        marker_plan = plan.split("request_insight_hourly_v2_repair_marker)", 1)[1]
        repair_prewhere = next(line for line in repair_plan.splitlines() if "Prewhere filter column:" in line)
        marker_prewhere = next(line for line in marker_plan.splitlines() if "Prewhere filter column:" in line)
        assert "2026-12-20 11:00:00" in repair_prewhere, (analyzer, repair_prewhere)
        assert "2026-12-20 11:00:00" in marker_prewhere, (analyzer, marker_prewhere)
        assert "tuple(bucket_start, batch_id) IN" in repair_prewhere, (analyzer, repair_prewhere)
        # Ensure settled hour h0 never appears inside latest_markers or repair FINAL bounds.
        assert f"bucket_start >= toDateTime({h2_ts}, 'UTC')" in mixed_scoped_sql
        assert (
            mixed_scoped_sql.split("UNION ALL SELECT toLowCardinality(shape)", 1)[0].count(
                f"toDateTime({h2_ts}, 'UTC')"
            )
            == 4
        )


def _wait_mutations(session: Any, db: str, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        raw = (
            session.query(
                f"SELECT count() AS pending FROM system.mutations WHERE database = '{db}' AND is_done = 0",
                "JSONEachRow",
            )
            .data()
            .strip()
        )
        if not raw or int(json.loads(raw)["pending"]) == 0:
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for ClickHouse mutations in {db}")


def test_cleanup_stale_repair_generations_safety_and_idempotency(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    now = datetime(2026, 12, 20, 15, 0, tzinfo=UTC)
    now_ms = int(now.timestamp() * 1000)
    old_ms = now_ms - 15 * 60 * 1000
    fresh_ms = now_ms - 5 * 60 * 1000

    # Validation checks.
    dummy = type("_Dummy", (), {"execute": lambda *_a, **_kw: []})()
    with pytest.raises(ValueError, match="invalid service id"):
        rollup_backfill.cleanup_stale_repair_generations(dummy, "bad id!", now=now)
    with pytest.raises(ValueError, match="days must be"):
        rollup_backfill.cleanup_stale_repair_generations(dummy, _SVC, days=0, now=now)
    with pytest.raises(ValueError, match="max_batches"):
        rollup_backfill.cleanup_stale_repair_generations(dummy, _SVC, max_batches=0, now=now)
    with pytest.raises(ValueError, match="grace_ms"):
        rollup_backfill.cleanup_stale_repair_generations(dummy, _SVC, grace_ms=-1, now=now)

    session = chs.Session(str(tmp_path / "r25_cleanup"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r25_cleanup")
    session.query("USE r25_cleanup")
    _create_tables(session)
    client = _ChdbClient(session)

    # Clean service: only queries repair_marker and issues no DELETE or repair scan.
    empty_report = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
    assert empty_report == rollup_backfill.RepairCleanupReport(service_id=_SVC)
    assert len(client.calls) == 1
    assert rollup_backfill.ROLLUP_REPAIR_MARKER_TABLE in client.calls[0][0]
    assert f"FROM {rollup_backfill.ROLLUP_REPAIR_TABLE} " not in client.calls[0][0]

    b_stale = "00000000-0000-0000-0000-000000000301"
    b_fresh = "00000000-0000-0000-0000-000000000302"
    b_zero_built = "00000000-0000-0000-0000-000000000303"
    b_merged_marker = "00000000-0000-0000-0000-000000000304"
    b_tomb = "00000000-0000-0000-0000-000000000305"
    b_unmarked = "00000000-0000-0000-0000-000000000306"
    b_single = "00000000-0000-0000-0000-000000000307"
    b_other = "00000000-0000-0000-0000-000000000308"

    for bid in (b_stale, b_fresh, b_zero_built, b_merged_marker, b_tomb, b_unmarked, b_single):
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
        )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count, repair_generation, source_checksum) VALUES "
        # A: stale gen 1 (HIT) + winning gen 2 (MISS) past grace -> delete gen 1 only.
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{b_stale}','visible','/a','HIT',1.0,1,1,'c1'),"
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{b_stale}','visible','/a','MISS',2.0,2,2,'c2'),"
        # B: winning gen 2 is only 5 min old -> keep both gens.
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{b_fresh}','visible','/b','HIT',1.0,1,1,'c1'),"
        f"('{_SVC}','2026-12-20 10:00:00','url_cache','{b_fresh}','visible','/b','MISS',2.0,2,2,'c2'),"
        # C: winning gen 2 has built_at=0 in an hour with no settled gen >= 2 -> keep both gens.
        f"('{_SVC}','2026-12-20 12:00:00','url_cache','{b_zero_built}','visible','/c','HIT',1.0,1,1,'c1'),"
        f"('{_SVC}','2026-12-20 12:00:00','url_cache','{b_zero_built}','visible','/c','MISS',2.0,2,2,'c2'),"
        # D: marker table already merged away gen 1, but repair still holds gen 1 (different sort key) -> delete gen 1.
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_merged_marker}','visible','/d','HIT',1.0,1,1,'c1'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_merged_marker}','visible','/d','MISS',2.0,2,2,'c2'),"
        # E: tombstone winner gen 2 past grace -> delete repair gen 1 and marker gen 1, keep tombstone marker gen 2.
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_tomb}','visible','/e','HIT',1.0,1,1,'c1'),"
        # F: unmarked orphan repair row -> untouched.
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_unmarked}','visible','/f','HIT',1.0,1,1,'c1'),"
        # G: single-gen duplicate insert -> untouched.
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_single}','visible','/g','HIT',1.0,1,3,'c3'),"
        f"('{_SVC}','2026-12-20 11:00:00','url_cache','{b_single}','visible','/g','HIT',1.0,1,3,'c3'),"
        # H: other service -> untouched.
        f"('{_OTHER_SVC}','2026-12-20 10:00:00','url_cache','{b_other}','visible','/h','HIT',1.0,1,1,'c1'),"
        f"('{_OTHER_SVC}','2026-12-20 10:00:00','url_cache','{b_other}','visible','/h','MISS',2.0,2,2,'c2')"
    )
    # Separate INSERTs place gen 1 and gen 2 in distinct ReplacingMergeTree parts so unmerged
    # stale marker rows actually exist when cleanup runs.
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','{b_stale}',1,'c1',{old_ms - 60_000}),"
        f"('{_SVC}','2026-12-20 10:00:00','{b_fresh}',1,'c1',{old_ms}),"
        f"('{_SVC}','2026-12-20 12:00:00','{b_zero_built}',1,'c1',{old_ms}),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_tomb}',1,'c1',{old_ms - 60_000}),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_single}',3,'c3',{old_ms}),"
        f"('{_OTHER_SVC}','2026-12-20 10:00:00','{b_other}',1,'c1',{old_ms - 60_000})"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{_SVC}','2026-12-20 10:00:00','{b_stale}',2,'c2',{old_ms}),"
        f"('{_SVC}','2026-12-20 10:00:00','{b_fresh}',2,'c2',{fresh_ms}),"
        f"('{_SVC}','2026-12-20 12:00:00','{b_zero_built}',2,'c2',0),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_merged_marker}',2,'c2',{old_ms}),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_tomb}',2,'absent',{old_ms}),"
        f"('{_SVC}','2026-12-20 11:00:00','{b_single}',3,'c3',{old_ms}),"
        f"('{_OTHER_SVC}','2026-12-20 10:00:00','{b_other}',2,'c2',{old_ms})"
    )

    eff_sql = (
        "SELECT url, cf_cache, sum(request_count) AS rc FROM request_insight_hourly_v2_effective "
        "WHERE service_id={service_id:String} GROUP BY url, cf_cache"
    )
    before_eff = _norm_rows(client.execute(eff_sql, {"service_id": _SVC}))

    mut_calls: list[tuple[str, dict[str, Any]]] = []
    client.calls.clear()
    report_limited = rollup_backfill.cleanup_stale_repair_generations(
        client, _SVC, max_batches=1, max_chunks=1, now=now
    )
    mut_calls.extend((s, p) for s, p in client.calls if s.startswith("ALTER TABLE "))
    assert report_limited.eligible_batches == 4
    assert report_limited.repair_batches_pruned == 1
    assert report_limited.marker_batches_pruned == 1
    assert all("SETTINGS mutations_sync=0" in s for s, _ in mut_calls)
    _wait_mutations(session, "r25_cleanup")

    # Full pass (idempotent across already-deleted batches).
    client.calls.clear()
    report_full = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
    assert report_full.eligible_batches == 4
    assert report_full.repair_batches_pruned == 2  # b_merged_marker and b_tomb remain
    assert report_full.marker_batches_pruned == 1  # b_tomb remains
    _wait_mutations(session, "r25_cleanup")
    assert _norm_rows(client.execute(eff_sql, {"service_id": _SVC})) == before_eff

    # Check repair and marker state directly.
    remaining_repairs = {
        (r["service_id"], str(r["batch_id"]), int(r["repair_generation"]))
        for r in client.execute(
            "SELECT service_id, toString(batch_id) AS batch_id, repair_generation FROM request_insight_hourly_v2_repair"
        )
    }
    assert (_SVC, b_stale, 1) not in remaining_repairs
    assert (_SVC, b_stale, 2) in remaining_repairs
    assert (_SVC, b_merged_marker, 1) not in remaining_repairs
    assert (_SVC, b_merged_marker, 2) in remaining_repairs
    assert (_SVC, b_tomb, 1) not in remaining_repairs
    assert (_SVC, b_fresh, 1) in remaining_repairs and (_SVC, b_fresh, 2) in remaining_repairs
    assert (_SVC, b_zero_built, 1) in remaining_repairs and (_SVC, b_zero_built, 2) in remaining_repairs
    assert (_SVC, b_unmarked, 1) in remaining_repairs
    assert (_SVC, b_single, 3) in remaining_repairs
    assert (_OTHER_SVC, b_other, 1) in remaining_repairs and (_OTHER_SVC, b_other, 2) in remaining_repairs

    remaining_markers = {
        (r["service_id"], str(r["batch_id"]), int(r["repair_generation"]))
        for r in client.execute(
            "SELECT service_id, toString(batch_id) AS batch_id, repair_generation "
            "FROM request_insight_hourly_v2_repair_marker"
        )
    }
    assert (_SVC, b_stale, 1) not in remaining_markers
    assert (_SVC, b_stale, 2) in remaining_markers
    assert (_SVC, b_tomb, 1) not in remaining_markers
    assert (_SVC, b_tomb, 2) in remaining_markers
    assert (_SVC, b_merged_marker, 2) in remaining_markers
    assert (_SVC, b_fresh, 1) in remaining_markers and (_SVC, b_fresh, 2) in remaining_markers
    assert (_SVC, b_zero_built, 1) in remaining_markers and (_SVC, b_zero_built, 2) in remaining_markers
    assert (_OTHER_SVC, b_other, 1) in remaining_markers and (_OTHER_SVC, b_other, 2) in remaining_markers

    # Third pass is a no-op (zero ALTER statements).
    client.calls.clear()
    report_noop = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
    assert report_noop == rollup_backfill.RepairCleanupReport(service_id=_SVC, eligible_batches=4)
    assert not any(s.startswith("ALTER TABLE ") for s, _ in client.calls)


def test_cleanup_stale_repair_generations_zero_built_at_uses_hour_settled_gen(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    now = datetime(2026, 12, 29, 13, 0, tzinfo=UTC)
    now_ms = int(now.timestamp() * 1000)
    old_ms = now_ms - 15 * 60 * 1000
    fresh_ms = now_ms - 5 * 60 * 1000

    # (a) multi-chunk gen 449: non-final chunk has built_at=0, final chunk has built_at <= cutoff -> prune < 449.
    b_449_chunk1 = "00000000-0000-0000-0000-000000000401"
    b_449_final = "00000000-0000-0000-0000-000000000402"
    # (b) earlier gens 444/446 with built_at=0 superseded at hour level by 449 (built_at <= cutoff) -> prune < max_gen.
    b_444_superseded = "00000000-0000-0000-0000-000000000403"
    b_446_superseded = "00000000-0000-0000-0000-000000000404"
    # (c) in-flight gen 468 with built_at=0 when only 449 settled <= cutoff -> MUST NOT prune.
    b_468_inflight = "00000000-0000-0000-0000-000000000405"
    # (d) separate hour where gen 449 chunk 1 has built_at=0 and gen 449 final chunk is > cutoff -> MUST NOT prune.
    b_fresh449_chunk1 = "00000000-0000-0000-0000-000000000406"
    b_fresh449_final = "00000000-0000-0000-0000-000000000407"
    # (e) other service settled at gen 999 in the same hour must not unlock _SVC's in-flight gen 468.
    b_other_settled = "00000000-0000-0000-0000-000000000408"

    for analyzer in (0, 1):
        for nulls in (0, 1):
            db = f"r28_cleanup_a{analyzer}_n{nulls}"
            session = chs.Session(str(tmp_path / db))
            request.addfinalizer(session.close)
            session.query(f"CREATE DATABASE {db}")
            session.query(f"USE {db}")
            _create_tables(session)
            client = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)

            for bid in (
                b_449_chunk1,
                b_449_final,
                b_444_superseded,
                b_446_superseded,
                b_468_inflight,
                b_fresh449_chunk1,
                b_fresh449_final,
            ):
                session.query(
                    "INSERT INTO high_scale_batch_publications VALUES "
                    f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
                )

            session.query(
                "INSERT INTO request_insight_hourly_v2_repair "
                "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, "
                "request_count, row_count, repair_generation, source_checksum) VALUES "
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_449_chunk1}','visible','/a1','HIT',1.0,1,440,'c0'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_449_chunk1}','visible','/a1','MISS',2.0,2,449,'c1'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_449_final}','visible','/a2','HIT',1.0,1,440,'c0'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_449_final}','visible','/a2','MISS',2.0,2,449,'c1'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_444_superseded}','visible','/b1','HIT',1.0,1,440,'c0'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_444_superseded}','visible','/b1','MISS',2.0,2,444,'c1'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_446_superseded}','visible','/b2','HIT',1.0,1,441,'c0'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_446_superseded}','visible','/b2','MISS',2.0,2,446,'c1'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_468_inflight}','visible','/c','HIT',1.0,1,446,'c0'),"
                f"('{_SVC}','2026-12-28 17:00:00','url_cache','{b_468_inflight}','visible','/c','MISS',2.0,2,468,'c1'),"
                f"('{_SVC}','2026-12-28 20:00:00','url_cache','{b_fresh449_chunk1}','visible','/d1','HIT',1.0,1,440,'c0'),"
                f"('{_SVC}','2026-12-28 20:00:00','url_cache','{b_fresh449_chunk1}','visible','/d1','MISS',2.0,2,449,'c1'),"
                f"('{_SVC}','2026-12-28 20:00:00','url_cache','{b_fresh449_final}','visible','/d2','HIT',1.0,1,440,'c0'),"
                f"('{_SVC}','2026-12-28 20:00:00','url_cache','{b_fresh449_final}','visible','/d2','MISS',2.0,2,449,'c1')"
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('{_SVC}','2026-12-28 17:00:00','{b_449_chunk1}',440,'c0',{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_449_final}',440,'c0',{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_444_superseded}',440,'c0',{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_446_superseded}',441,'c0',{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_468_inflight}',446,'c0',0),"
                f"('{_SVC}','2026-12-28 20:00:00','{b_fresh449_chunk1}',440,'c0',0),"
                f"('{_SVC}','2026-12-28 20:00:00','{b_fresh449_final}',440,'c0',0)"
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('{_SVC}','2026-12-28 17:00:00','{b_449_chunk1}',449,'c1',0),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_449_final}',449,'c1',{old_ms}),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_444_superseded}',444,'c1',0),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_446_superseded}',446,'c1',0),"
                f"('{_SVC}','2026-12-28 17:00:00','{b_468_inflight}',468,'c1',0),"
                f"('{_SVC}','2026-12-28 20:00:00','{b_fresh449_chunk1}',449,'c1',0),"
                f"('{_SVC}','2026-12-28 20:00:00','{b_fresh449_final}',449,'c1',{fresh_ms}),"
                f"('{_OTHER_SVC}','2026-12-28 17:00:00','{b_other_settled}',999,'c9',{old_ms})"
            )

            eff_sql = (
                "SELECT url, cf_cache, sum(request_count) AS rc FROM request_insight_hourly_v2_effective "
                "WHERE service_id={service_id:String} GROUP BY url, cf_cache"
            )
            before_eff = _norm_rows(client.execute(eff_sql, {"service_id": _SVC}))

            report = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
            assert report == rollup_backfill.RepairCleanupReport(
                service_id=_SVC,
                eligible_batches=4,
                repair_batches_pruned=4,
                marker_batches_pruned=4,
            ), (analyzer, nulls, report)
            _wait_mutations(session, db)
            assert _norm_rows(client.execute(eff_sql, {"service_id": _SVC})) == before_eff

            remaining_repairs = {
                (str(r["batch_id"]), int(r["repair_generation"]))
                for r in client.execute(
                    "SELECT toString(batch_id) AS batch_id, repair_generation "
                    "FROM request_insight_hourly_v2_repair WHERE service_id={service_id:String}",
                    {"service_id": _SVC},
                )
            }
            assert remaining_repairs == {
                (b_449_chunk1, 449),
                (b_449_final, 449),
                (b_444_superseded, 444),
                (b_446_superseded, 446),
                (b_468_inflight, 446),
                (b_468_inflight, 468),
                (b_fresh449_chunk1, 440),
                (b_fresh449_chunk1, 449),
                (b_fresh449_final, 440),
                (b_fresh449_final, 449),
            }, (analyzer, nulls, remaining_repairs)

            remaining_markers = {
                (str(r["batch_id"]), int(r["repair_generation"]))
                for r in client.execute(
                    "SELECT toString(batch_id) AS batch_id, repair_generation "
                    "FROM request_insight_hourly_v2_repair_marker WHERE service_id={service_id:String}",
                    {"service_id": _SVC},
                )
            }
            assert remaining_markers == {
                (b_449_chunk1, 449),
                (b_449_final, 449),
                (b_444_superseded, 444),
                (b_446_superseded, 446),
                (b_468_inflight, 446),
                (b_468_inflight, 468),
                (b_fresh449_chunk1, 440),
                (b_fresh449_chunk1, 449),
                (b_fresh449_final, 440),
                (b_fresh449_final, 449),
            }, (analyzer, nulls, remaining_markers)


def test_cleanup_stale_repair_generations_single_gen_prunes_clean_hours_and_catches_stale(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    now = datetime(2026, 12, 29, 15, 0, tzinfo=UTC)
    old_ms = int(now.timestamp() * 1000) - 20 * 60 * 1000
    b_clean = "00000000-0000-0000-0000-000000000501"
    b_orphan_hour = "00000000-0000-0000-0000-000000000502"
    b_orphan = "00000000-0000-0000-0000-000000000503"
    b_stale_merged = "00000000-0000-0000-0000-000000000504"
    b_multi_a = "00000000-0000-0000-0000-000000000505"
    b_multi_b = "00000000-0000-0000-0000-000000000506"

    for analyzer in (0, 1):
        for nulls in (0, 1):
            db = f"r30_clean_a{analyzer}_n{nulls}"
            session = chs.Session(str(tmp_path / db))
            request.addfinalizer(session.close)
            session.query(f"CREATE DATABASE {db}")
            session.query(f"USE {db}")
            _create_tables(session)
            client = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)

            # 10:00 clean single-gen (10), 11:00 single-gen (20) with unmarked orphan (5),
            # 12:00 single-gen (30) with merged-away stale repair (15), 13:00 multi-gen (40, 45).
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair "
                "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, "
                "request_count, row_count, repair_generation, source_checksum) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','url_cache','{b_clean}','visible','/a','HIT',1.0,1,10,'c1'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_orphan_hour}','visible','/b','HIT',1.0,1,20,'c2'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_orphan}','visible','/bo','HIT',1.0,1,5,'co'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_stale_merged}','visible','/c','HIT',1.0,1,15,'cs'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_stale_merged}','visible','/c','MISS',2.0,2,30,'cn'),"
                f"('{_SVC}','2026-12-29 13:00:00','url_cache','{b_multi_a}','visible','/ma','HIT',1.0,1,40,'c4'),"
                f"('{_SVC}','2026-12-29 13:00:00','url_cache','{b_multi_b}','visible','/mb','HIT',1.0,1,40,'c4s'),"
                f"('{_SVC}','2026-12-29 13:00:00','url_cache','{b_multi_b}','visible','/mb','MISS',2.0,2,45,'c5')"
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','{b_clean}',10,'c1',{old_ms}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_orphan_hour}',20,'c2',{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_stale_merged}',30,'cn',{old_ms}),"
                f"('{_SVC}','2026-12-29 13:00:00','{b_multi_a}',40,'c4',{old_ms}),"
                f"('{_SVC}','2026-12-29 13:00:00','{b_multi_b}',45,'c5',{old_ms})"
            )

            client.calls.clear()
            report = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
            assert report == rollup_backfill.RepairCleanupReport(
                service_id=_SVC,
                eligible_batches=5,
                repair_batches_pruned=2,
                marker_batches_pruned=0,
            ), (analyzer, nulls, report)
            min_queries = [
                q
                for q, _ in client.calls
                if "min(repair_generation) AS min_g " in q and "FROM request_insight_hourly_v2_repair " in q
            ]
            # url_cache-only fixtures probe shape='waf' first, then fall back for missing hours.
            assert len(min_queries) == 2 and all("batch_id" not in q for q in min_queries), client.calls
            assert "shape='waf'" in min_queries[0] and "shape='waf'" not in min_queries[1]
            join_queries = [q for q, _ in client.calls if "LIMIT {limit:UInt64}" in q]
            assert len(join_queries) == 1
            assert "NOT IN (SELECT bucket_start, batch_id, max_gen FROM eligible)" in join_queries[0]
            _wait_mutations(session, db)

            remaining = {
                (str(r["batch_id"]), int(r["repair_generation"]))
                for r in client.execute(
                    "SELECT toString(batch_id) AS batch_id, repair_generation "
                    "FROM request_insight_hourly_v2_repair WHERE service_id={service_id:String}",
                    {"service_id": _SVC},
                )
            }
            assert remaining == {
                (b_clean, 10),
                (b_orphan_hour, 20),
                (b_orphan, 5),
                (b_stale_merged, 30),
                (b_multi_a, 40),
                (b_multi_b, 45),
            }, (analyzer, nulls, remaining)

            # Second pass after deleting the stale row at 12:00 skips 10:00 and 12:00 in the join query.
            client.calls.clear()
            report2 = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
            assert report2 == rollup_backfill.RepairCleanupReport(service_id=_SVC, eligible_batches=5)
            assert not any(q.startswith("ALTER TABLE ") for q, _ in client.calls)
            join_calls2 = [(q, p) for q, p in client.calls if "LIMIT {limit:UInt64}" in q]
            assert len(join_calls2) == 1
            join_params2 = join_calls2[0][1]
            assert join_params2["range_start_0"] == datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
            assert join_params2["range_end_0"] == datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
            assert join_params2["range_start_1"] == datetime(2026, 12, 29, 13, 0, tzinfo=UTC)
            assert join_params2["range_end_1"] == datetime(2026, 12, 29, 14, 0, tzinfo=UTC)

            # When only clean single-gen hours exist, the repair join query is skipped completely.
            session.query("TRUNCATE TABLE request_insight_hourly_v2_repair_marker")
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','{b_clean}',10,'c1',{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_stale_merged}',30,'cn',{old_ms})"
            )
            client.calls.clear()
            report3 = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
            assert report3 == rollup_backfill.RepairCleanupReport(service_id=_SVC, eligible_batches=2)
            assert any("min(repair_generation) AS min_g " in q for q, _ in client.calls)
            assert not any("LIMIT {limit:UInt64}" in q for q, _ in client.calls)


def test_cleanup_stale_repair_generations_uses_waf_probe_without_fallback(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    now = datetime(2026, 12, 29, 15, 0, tzinfo=UTC)
    old_ms = int(now.timestamp() * 1000) - 20 * 60 * 1000
    b_clean = "00000000-0000-0000-0000-000000000701"
    b_stale_merged = "00000000-0000-0000-0000-000000000702"
    b_multi_a = "00000000-0000-0000-0000-000000000703"
    b_multi_b = "00000000-0000-0000-0000-000000000704"

    for analyzer in (0, 1):
        for nulls in (0, 1):
            db = f"r36_waf_a{analyzer}_n{nulls}"
            session = chs.Session(str(tmp_path / db))
            request.addfinalizer(session.close)
            session.query(f"CREATE DATABASE {db}")
            session.query(f"USE {db}")
            _create_tables(session)
            client = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)

            for bid in (b_clean, b_stale_merged, b_multi_a, b_multi_b):
                session.query(
                    "INSERT INTO high_scale_batch_publications VALUES "
                    f"('{bid}', '{_SVC}', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
                )

            rows = [
                ("2026-12-29 10:00:00", b_clean, "/a", "HIT", 10, "c1"),
                ("2026-12-29 12:00:00", b_stale_merged, "/c", "HIT", 15, "cs"),
                ("2026-12-29 12:00:00", b_stale_merged, "/c", "MISS", 30, "cn"),
                ("2026-12-29 13:00:00", b_multi_a, "/ma", "HIT", 40, "c4"),
                ("2026-12-29 13:00:00", b_multi_b, "/mb", "HIT", 40, "c4s"),
                ("2026-12-29 13:00:00", b_multi_b, "/mb", "MISS", 45, "c5"),
            ]
            values: list[str] = []
            for ts, bid, url, cache, gen, cs in rows:
                for shape in ("waf", "url_cache"):
                    values.append(f"('{_SVC}','{ts}','{shape}','{bid}','visible','{url}','{cache}',1.0,1,{gen},'{cs}')")
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair "
                "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, "
                "request_count, row_count, repair_generation, source_checksum) VALUES " + ",".join(values)
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','{b_clean}',10,'c1',{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_stale_merged}',30,'cn',{old_ms}),"
                f"('{_SVC}','2026-12-29 13:00:00','{b_multi_a}',40,'c4',{old_ms}),"
                f"('{_SVC}','2026-12-29 13:00:00','{b_multi_b}',45,'c5',{old_ms})"
            )

            eff_sql = (
                "SELECT shape, url, cf_cache, sum(request_count) AS rc "
                "FROM request_insight_hourly_v2_effective "
                "WHERE service_id={service_id:String} GROUP BY shape, url, cf_cache"
            )
            before_eff = _norm_rows(client.execute(eff_sql, {"service_id": _SVC}))

            client.calls.clear()
            report = rollup_backfill.cleanup_stale_repair_generations(client, _SVC, now=now)
            assert report == rollup_backfill.RepairCleanupReport(
                service_id=_SVC,
                eligible_batches=4,
                repair_batches_pruned=2,
                marker_batches_pruned=0,
            ), (analyzer, nulls, report)

            min_queries = [
                q
                for q, _ in client.calls
                if "min(repair_generation) AS min_g " in q and "FROM request_insight_hourly_v2_repair " in q
            ]
            join_queries = [q for q, _ in client.calls if "LIMIT {limit:UInt64}" in q]
            assert len(min_queries) == 1 and "shape='waf'" in min_queries[0]
            assert len(join_queries) == 1 and "r.shape='waf'" in join_queries[0]
            _wait_mutations(session, db)

            assert _norm_rows(client.execute(eff_sql, {"service_id": _SVC})) == before_eff
            remaining = {
                (str(r["shape"]), str(r["batch_id"]), int(r["repair_generation"]))
                for r in client.execute(
                    "SELECT shape, toString(batch_id) AS batch_id, repair_generation "
                    "FROM request_insight_hourly_v2_repair WHERE service_id={service_id:String}",
                    {"service_id": _SVC},
                )
            }
            assert remaining == {
                ("waf", b_clean, 10),
                ("url_cache", b_clean, 10),
                ("waf", b_stale_merged, 30),
                ("url_cache", b_stale_merged, 30),
                ("waf", b_multi_a, 40),
                ("url_cache", b_multi_a, 40),
                ("waf", b_multi_b, 45),
                ("url_cache", b_multi_b, 45),
            }, (analyzer, nulls, remaining)


def test_hoisted_publication_fence_single_subquery_and_chdb_parity(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    from datetime import timedelta

    from backend.high_scale.insights import batches
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    b_span = (b_start, w_start)
    w_span = (w_start, datetime(2026, 12, 20, 13, 0, tzinfo=UTC))
    b_settled = ((int(datetime(2026, 12, 20, 8, 0, tzinfo=UTC).timestamp()), 100),)
    b_unsettled = ((int(datetime(2026, 12, 20, 9, 0, tzinfo=UTC).timestamp()), int(w_start.timestamp())),)
    w_settled = ((int(w_start.timestamp()), 200),)
    w_unsettled: tuple[tuple[int, int], ...] = ()

    for builder, active, present in (
        (batches._build_url_cache, {"cache_collapse", "cacheability_regression"}, {"url", "cache"}),
        (batches._build_geo, {"new_country_traffic", "city_surges"}, {"country", "city", "region"}),
        (batches._build_misc, {"cache_hit_cliff", "method_drift"}, {"cache", "method"}),
        (batches._build_asn, {"asn_concentration", "new_asn_traffic"}, {"asn"}),
    ):
        sql, src = builder(
            active,
            present=present,
            rollup_span=b_span,
            window_rollup_span=w_span,
            settled_hours=b_settled,
            unsettled_spans=b_unsettled,
            window_settled_hours=w_settled,
            window_unsettled_spans=w_unsettled,
            filter_clause="",
            baseline_hours=4.0,
            window_hours=2.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
        )
        assert src == "mixed"
        assert sql.count("high_scale_batch_publications") == 3, sql
        assert sql.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1, sql
    eff_sql = rollup.scoped_effective_rollup_from_sql(
        "geo",
        "rollup_start",
        "rollup_end",
        columns=("country", "cf_city", "cf_region", "request_count"),
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
    )
    assert eff_sql.count("high_scale_batch_publications") == 2, eff_sql
    assert eff_sql.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1, eff_sql

    session = chs.Session(str(tmp_path / "r36_hoist_fence"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE r36_hoist_fence")
    session.query("USE r36_hoist_fence")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)

    b_vis_clean = "00000000-0000-0000-0000-000000000801"
    b_vis_rep = "00000000-0000-0000-0000-000000000802"
    b_pending = "00000000-0000-0000-0000-000000000803"
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
        f"('{b_vis_clean}','{_SVC}','request',1,'d',1,1,1,'visible',1),"
        f"('{b_vis_rep}','{_SVC}','request',1,'d',1,1,1,'visible',2),"
        f"('{b_pending}','{_SVC}','request',1,'d',1,1,1,'pending',3)"
    )
    # Settled hour 08:00 (already fenced, no batch_id).
    session.query(
        "INSERT INTO request_insight_hourly_settled_v1 "
        "(service_id, bucket_start, shape, url, country, cf_city, cf_region, cf_cache, generation, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 08:00:00','url_cache','/collapse','','','','HIT',100,15.0,15),"
        f"('{_SVC}','2026-12-20 08:00:00','geo','','US','Austin','TX','',100,10.0,10)"
    )
    # Unsettled baseline 09:00: clean visible + repaired visible + pending-in-publications.
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_city, cf_region, cf_cache, request_count, row_count) VALUES "
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_vis_clean}','visible','/collapse','','','','HIT',15.0,15),"
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_vis_rep}','visible','/collapse','','','','MISS',99.0,99),"
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_pending}','visible','/pending','','','','HIT',50.0,50),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_vis_clean}','visible','','US','Austin','TX','',10.0,10),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_vis_rep}','visible','','DE','Berlin','BE','',99.0,99),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_pending}','visible','','FR','Paris','IDF','',50.0,50)"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_city, cf_region, cf_cache, request_count, row_count, repair_generation, source_checksum) VALUES "
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_vis_rep}','visible','/collapse','','','','HIT',5.0,5,1,'s1'),"
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_vis_rep}','visible','/collapse','','','','HIT',10.0,10,2,'s2'),"
        f"('{_SVC}','2026-12-20 09:00:00','url_cache','{b_pending}','visible','/pending','','','','HIT',40.0,40,2,'sp'),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_vis_rep}','visible','','US','Austin','TX','',5.0,5,1,'s1'),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_vis_rep}','visible','','JP','Tokyo','13','',6.0,6,2,'s2'),"
        f"('{_SVC}','2026-12-20 09:00:00','geo','{b_pending}','visible','','ES','Madrid','MD','',40.0,40,2,'sp')"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{_SVC}','2026-12-20 09:00:00','{b_vis_rep}',1,'s1',1000),"
        f"('{_SVC}','2026-12-20 09:00:00','{b_vis_rep}',2,'s2',2000),"
        f"('{_SVC}','2026-12-20 09:00:00','{b_pending}',2,'sp',2000)"
    )
    # Raw window rows 13:00 (visible + pending).
    raw_rows: list[str] = []
    for i in range(10):
        ts = (w_start + timedelta(hours=1, minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
        eid = f"10000000-0000-0000-0000-{i:012d}"
        raw_rows.append(
            f"('{_SVC}','{b_vis_clean}','visible','{eid}','{ts}','/collapse','US',"
            "{'cache':'MISS','city':'Austin','region':'TX','status':'200'})"
        )
    for i in range(8):
        ts = (w_start + timedelta(hours=1, minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
        eid = f"20000000-0000-0000-0000-{i:012d}"
        raw_rows.append(
            f"('{_SVC}','{b_vis_clean}','visible','{eid}','{ts}','/new','CA',"
            "{'cache':'HIT','city':'Toronto','region':'ON','status':'200'})"
        )
    for i in range(12):
        ts = (w_start + timedelta(hours=1, minutes=i)).strftime("%Y-%m-%d %H:%M:%S")
        eid = f"30000000-0000-0000-0000-{i:012d}"
        raw_rows.append(
            f"('{_SVC}','{b_pending}','visible','{eid}','{ts}','/pending','IT',"
            "{'cache':'MISS','city':'Rome','region':'LAZ','status':'200'})"
        )
    session.query(
        "INSERT INTO request_facts "
        "(service_id, batch_id, publication_state, event_id, event_timestamp, url, country, custom_fields) VALUES "
        + ",".join(raw_rows)
    )
    params = {
        "service_id": _SVC,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": w_end,
        "rollup_start": b_span[0],
        "rollup_end": b_span[1],
        "baseline_hours": 4.0,
        "window_hours": 2.0,
    }
    uc_sql, _ = batches._build_url_cache(
        {"cache_collapse", "cacheability_regression"},
        present={"url", "cache"},
        rollup_span=b_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    geo_sql, _ = batches._build_geo(
        {"new_country_traffic", "new_city_traffic"},
        present={"country", "city", "region"},
        rollup_span=b_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    for analyzer in (0, 1):
        for nulls in (0, 1):
            client = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)
            uc_rows = client.execute(uc_sql, params)
            assert len(uc_rows) == 1, (analyzer, nulls, uc_rows)
            assert uc_rows[0]["url"] == "/collapse"
            assert int(float(uc_rows[0]["c_b_total"])) == 40
            assert int(float(uc_rows[0]["c_w_total"])) == 10
            assert float(uc_rows[0]["c_b_rate"]) == 1.0
            assert float(uc_rows[0]["c_w_rate"]) == 0.0

            geo_rows = client.execute(geo_sql, params)
            assert {
                (int(r["g_city"]), str(r["country"]), str(r["city"]), int(float(r["w_cnt"]))) for r in geo_rows
            } == {
                (1, "CA", "", 8),
                (0, "CA", "Toronto", 8),
            }, (analyzer, nulls, geo_rows)


def test_repair_marker_written_at_auto_migration_eligibility_and_multi_chunk_drain(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    now = datetime(2026, 12, 29, 16, 0, tzinfo=UTC)
    now_ms = int(now.timestamp() * 1000)
    old_ms = now_ms - 20 * 60 * 1000
    fresh_ms = now_ms - 5 * 60 * 1000

    # Validation check for max_chunks.
    dummy = type("_Dummy", (), {"execute": lambda *_a, **_kw: []})()
    with pytest.raises(ValueError, match="max_chunks"):
        rollup_backfill.cleanup_stale_repair_generations(dummy, _SVC, max_chunks=0, now=now)

    # 1. Legacy table without written_at auto-upgrades on cleanup and apply_hour.
    legacy_db = "r32_legacy_upgrade"
    legacy_session = chs.Session(str(tmp_path / legacy_db))
    request.addfinalizer(legacy_session.close)
    legacy_session.query(f"CREATE DATABASE {legacy_db}")
    legacy_session.query(f"USE {legacy_db}")
    legacy_session.query(
        "CREATE TABLE request_insight_hourly_v2_repair_marker ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), batch_id UUID, "
        "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0"
        ") ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) "
        "ORDER BY (service_id, bucket_start, batch_id)"
    )
    legacy_client = _ChdbClient(legacy_session)
    assert rollup_backfill.cleanup_stale_repair_generations(legacy_client, _SVC, now=now) == (
        rollup_backfill.RepairCleanupReport(service_id=_SVC)
    )
    assert any("ADD COLUMN IF NOT EXISTS written_at UInt64 DEFAULT 0" in q for q, _ in legacy_client.calls)

    # apply_hour on a legacy table also auto-adds written_at and populates it even when built_at=0.
    legacy_apply_db = "r32_legacy_apply"
    apply_session = chs.Session(str(tmp_path / legacy_apply_db))
    request.addfinalizer(apply_session.close)
    apply_session.query(f"CREATE DATABASE {legacy_apply_db}")
    apply_session.query(f"USE {legacy_apply_db}")
    apply_session.query(
        "CREATE TABLE request_insight_hourly_v2_repair_marker ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), batch_id UUID, "
        "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0"
        ") ENGINE = ReplacingMergeTree(repair_generation) PARTITION BY toYYYYMMDD(bucket_start) "
        "ORDER BY (service_id, bucket_start, batch_id)"
    )
    apply_session.query(
        "CREATE TABLE request_aggregates_1h_v2_dirty ("
        "service_id LowCardinality(String), bucket_start DateTime('UTC'), dirty_at UInt64"
        ") ENGINE = ReplacingMergeTree(dirty_at) ORDER BY (service_id, bucket_start)"
    )
    apply_client = _ChdbClient(apply_session)
    b_orphan_a = "00000000-0000-0000-0000-000000000601"
    b_orphan_b = "00000000-0000-0000-0000-000000000602"
    plan = rollup_backfill.HourPlan(
        hour=datetime(2026, 12, 29, 12, 0, tzinfo=UTC),
        orphan=[b_orphan_a, b_orphan_b],
        source_checksums={b_orphan_a: "absent", b_orphan_b: "absent"},
    )
    rollup_backfill.apply_hour(apply_client, _SVC, plan, batch_size=1, repair_generation=7, now=now)
    assert any("ADD COLUMN IF NOT EXISTS written_at UInt64 DEFAULT 0" in q for q, _ in apply_client.calls)
    written_rows = {
        str(r["batch_id"]): (int(r["built_at"]), int(r["written_at"]))
        for r in apply_client.execute(
            "SELECT toString(batch_id) AS batch_id, built_at, written_at FROM request_insight_hourly_v2_repair_marker"
        )
    }
    assert written_rows == {
        b_orphan_a: (0, now_ms),
        b_orphan_b: (now_ms, now_ms),
    }

    # 2. Eligibility and multi-chunk drain across analyzer/join_use_nulls variants.
    b_zero_old_written = "00000000-0000-0000-0000-000000000611"
    b_zero_fresh_written = "00000000-0000-0000-0000-000000000612"
    b_fresh_built_old_written = "00000000-0000-0000-0000-000000000613"
    b_legacy_settled = "00000000-0000-0000-0000-000000000614"
    b_settled_anchor = "00000000-0000-0000-0000-000000000615"
    b_chunk_a = "00000000-0000-0000-0000-000000000616"
    b_chunk_b = "00000000-0000-0000-0000-000000000617"
    b_chunk_c = "00000000-0000-0000-0000-000000000618"

    for analyzer in (0, 1):
        for nulls in (0, 1):
            db = f"r32_written_a{analyzer}_n{nulls}"
            session = chs.Session(str(tmp_path / db))
            request.addfinalizer(session.close)
            session.query(f"CREATE DATABASE {db}")
            session.query(f"USE {db}")
            _create_tables(session)
            client = _ChdbClient(session, analyzer=analyzer, join_use_nulls=nulls)

            session.query(
                "INSERT INTO request_insight_hourly_v2_repair "
                "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, "
                "request_count, row_count, repair_generation, source_checksum) VALUES "
                # 10:00: no built_at>0 anchor at all, yet b_zero_old_written becomes eligible via written_at <= cutoff.
                f"('{_SVC}','2026-12-29 10:00:00','url_cache','{b_zero_old_written}','visible','/w','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 10:00:00','url_cache','{b_zero_old_written}','visible','/w','MISS',2.0,2,2,'c2'),"
                # 11:00: anchor at gen 50 settles legacy gen 10 (both 0), but does NOT unlock written_at=fresh or built_at=fresh.
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_zero_fresh_written}','visible','/f','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_zero_fresh_written}','visible','/f','MISS',2.0,2,20,'c2'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_fresh_built_old_written}','visible','/fb','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_fresh_built_old_written}','visible','/fb','MISS',2.0,2,30,'c2'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_legacy_settled}','visible','/l','HIT',1.0,1,5,'c1'),"
                f"('{_SVC}','2026-12-29 11:00:00','url_cache','{b_legacy_settled}','visible','/l','MISS',2.0,2,10,'c2'),"
                # 12:00: 3 stale batches drained with max_batches=1, max_chunks=2 (leaves 1 for next pass).
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_a}','visible','/ca','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_a}','visible','/ca','MISS',2.0,2,2,'c2'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_b}','visible','/cb','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_b}','visible','/cb','MISS',2.0,2,2,'c2'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_c}','visible','/cc','HIT',1.0,1,1,'c1'),"
                f"('{_SVC}','2026-12-29 12:00:00','url_cache','{b_chunk_c}','visible','/cc','MISS',2.0,2,2,'c2')"
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at, written_at) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','{b_zero_old_written}',1,'c1',0,{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_zero_fresh_written}',1,'c1',0,0),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_fresh_built_old_written}',1,'c1',{old_ms - 60_000},{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_legacy_settled}',5,'c1',0,0),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_a}',1,'c1',0,{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_b}',1,'c1',0,{old_ms - 60_000}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_c}',1,'c1',0,{old_ms - 60_000})"
            )
            session.query(
                "INSERT INTO request_insight_hourly_v2_repair_marker "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at, written_at) VALUES "
                f"('{_SVC}','2026-12-29 10:00:00','{b_zero_old_written}',2,'c2',0,{old_ms}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_zero_fresh_written}',20,'c2',0,{fresh_ms}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_fresh_built_old_written}',30,'c2',{fresh_ms},{old_ms}),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_legacy_settled}',10,'c2',0,0),"
                f"('{_SVC}','2026-12-29 11:00:00','{b_settled_anchor}',50,'ca',{old_ms},{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_a}',2,'c2',0,{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_b}',2,'c2',0,{old_ms}),"
                f"('{_SVC}','2026-12-29 12:00:00','{b_chunk_c}',2,'c2',0,{old_ms})"
            )

            report1 = rollup_backfill.cleanup_stale_repair_generations(
                client, _SVC, max_batches=1, max_chunks=2, now=now
            )
            assert report1 == rollup_backfill.RepairCleanupReport(
                service_id=_SVC,
                eligible_batches=6,
                repair_batches_pruned=2,
                marker_batches_pruned=2,
            ), (analyzer, nulls, report1)
            _wait_mutations(session, db)

            # Drain remaining 3 batches across up to 4 chunks.
            report2 = rollup_backfill.cleanup_stale_repair_generations(
                client, _SVC, max_batches=1, max_chunks=4, now=now
            )
            assert report2 == rollup_backfill.RepairCleanupReport(
                service_id=_SVC,
                eligible_batches=6,
                repair_batches_pruned=3,
                marker_batches_pruned=3,
            ), (analyzer, nulls, report2)
            _wait_mutations(session, db)

            remaining_repairs = {
                (str(r["batch_id"]), int(r["repair_generation"]))
                for r in client.execute(
                    "SELECT toString(batch_id) AS batch_id, repair_generation "
                    "FROM request_insight_hourly_v2_repair WHERE service_id={service_id:String}",
                    {"service_id": _SVC},
                )
            }
            assert remaining_repairs == {
                (b_zero_old_written, 2),
                (b_zero_fresh_written, 1),
                (b_zero_fresh_written, 20),
                (b_fresh_built_old_written, 1),
                (b_fresh_built_old_written, 30),
                (b_legacy_settled, 10),
                (b_chunk_a, 2),
                (b_chunk_b, 2),
                (b_chunk_c, 2),
            }, (analyzer, nulls, remaining_repairs)
